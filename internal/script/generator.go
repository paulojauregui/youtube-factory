package script

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// Default connection and sampling parameters for the in-cluster vLLM
// (Qwen3.8-Flash-Next-FP4-Local) endpoint used by the script activity.
//
// Pre-conditions:
//   - None: these are compile-time constants consumed as defaults when the
//     caller supplies no explicit override.
//
// Post-conditions:
//   - DefaultVLLMURL is the cluster-internal base URL of the vLLM service.
//   - DefaultVLLMModel is the served model name requested in the payload.
//   - DefaultEnableThinking is the default Qwen3 reasoning toggle sent in every
//     chat completion request.
//   - DefaultTemperature is the default sampling temperature sent in every chat
//     completion request.
//   - DefaultMaxTokens is the default completion token budget sent in every
//     chat completion request.
//   - DefaultMaxRepairAttempts bounds the number of post-validation repair
//     round-trips after the initial generation attempt.
//   - DefaultMaxResponseBytes caps the number of response bytes read from the
//     upstream (1 MiB).
//   - ChatCompletionsPath is the OpenAI-compatible chat completions suffix.
const (
	// DefaultVLLMURL is the default base address of the vLLM service.
	DefaultVLLMURL = "http://vllm-dgx.ai-infra.svc.cluster.local:8000"
	// DefaultVLLMModel is the default served model identifier.
	DefaultVLLMModel = "nvidia/Qwen3.8-Flash-Next-FP4-Local"
	// DefaultEnableThinking is the default Qwen3 reasoning toggle sent in every chat completion request.
	DefaultEnableThinking = true
	// DefaultTemperature is the default sampling temperature.
	DefaultTemperature = 0.6
	// DefaultMaxTokens is the default completion token budget.
	DefaultMaxTokens = 32768
	// DefaultMaxRepairAttempts is the default number of repair retries
	// performed after the initial generation attempt fails validation.
	DefaultMaxRepairAttempts = 2
	// DefaultMaxResponseBytes is the default response read ceiling (1 MiB).
	DefaultMaxResponseBytes = int64(1 << 20)
	// ChatCompletionsPath is the OpenAI-compatible chat completions path.
	ChatCompletionsPath = "/v1/chat/completions"
)

// Limits that are local to the generator rather than the schema.
//
// Pre-conditions:
//   - None: compile-time constants.
//
// Post-conditions:
//   - maxAssistantEchoBytes bounds how much oversized assistant content is
//     replayed back into the repair conversation.
//   - maxBodySnippetBytes bounds the error-body snippet surfaced by
//     UpstreamError.
//   - temperatureMin/temperatureMax bound the accepted sampling temperature.
const (
	// maxAssistantEchoBytes truncates oversized assistant replies that are
	// appended to the repair conversation.
	maxAssistantEchoBytes = 4096
	// maxBodySnippetBytes truncates upstream error bodies before formatting.
	maxBodySnippetBytes = 512
	// temperatureMin is the lowest accepted sampling temperature.
	temperatureMin = 0.0
	// temperatureMax is the highest accepted sampling temperature.
	temperatureMax = 2.0
)

// networkTimeout groups the dial, handshake, header and idle timeouts applied
// to the default HTTP transport.
//
// Pre-conditions:
//   - None: compile-time durations.
//
// Post-conditions:
//   - networkResponseHeaderTimeout is 600s and networkClientTimeout is 630s, so
//     the overall client timeout exceeds ResponseHeaderTimeout and slow bodies
//     are still bounded.
const (
	networkDialTimeout           = 2 * time.Second
	networkTLSHandshakeTimeout   = 5 * time.Second
	networkResponseHeaderTimeout = 600 * time.Second
	networkIdleConnTimeout       = 90 * time.Second
	networkClientTimeout         = 630 * time.Second
)

// Sentinel errors reported by the generator. Callers match them with
// errors.Is; wrapped causes are always preserved.
//
// Pre-conditions:
//   - None: these are package level sentinels and must not be mutated.
//
// Post-conditions:
//   - ErrInvalidInput signals a contract violation by the caller (nil context,
//     blank topic/summary, malformed generator configuration).
//   - ErrUnsupportedNiche signals a niche outside the canonical set.
//   - ErrJSONExtraction signals that no balanced JSON object was recoverable.
//   - ErrUpstreamStatus signals a non-2xx upstream HTTP status.
//   - ErrEmptyResponse signals an empty choices array or assistant content.
//   - ErrExhaustedRetries signals that every repair attempt failed.
var (
	ErrInvalidInput     = errors.New("script: invalid generator input")
	ErrUnsupportedNiche = errors.New("script: unsupported niche")
	ErrJSONExtraction   = errors.New("script: failed to extract JSON object")
	ErrUpstreamStatus   = errors.New("script: upstream vLLM returned non-2xx status")
	ErrEmptyResponse    = errors.New("script: upstream vLLM returned empty response")
	ErrExhaustedRetries = errors.New("script: exhausted JSON/schema repair retries")
)

// UpstreamError describes a non-2xx response from the vLLM endpoint.
//
// Pre-conditions:
//   - Constructed only by Generator from an upstream HTTP response; StatusCode
//     holds the real status code and BodySnippet holds a truncated,
//     whitespace-normalised body prefix.
//
// Post-conditions:
//   - Error() never contains the configured API key or any Authorization
//     header material.
//   - Unwrap() reports ErrUpstreamStatus so errors.Is matches.
type UpstreamError struct {
	StatusCode  int
	BodySnippet string
}

// Error renders the status code and a truncated body snippet.
//
// Pre-conditions:
//   - None; the receiver may hold zero values.
//
// Post-conditions:
//   - The returned string mentions the status code and, when present, the
//     body snippet.
//   - The returned string never contains the API key.
func (e *UpstreamError) Error() string {
	if e == nil {
		return ErrUpstreamStatus.Error()
	}
	if e.BodySnippet == "" {
		return fmt.Sprintf("script: upstream vLLM returned status %d", e.StatusCode)
	}
	return fmt.Sprintf("script: upstream vLLM returned status %d: %s", e.StatusCode, e.BodySnippet)
}

// Unwrap reports the UpstreamError sentinel.
//
// Pre-conditions:
//   - None.
//
// Post-conditions:
//   - errors.Is(err, ErrUpstreamStatus) is true for any non-nil receiver.
func (e *UpstreamError) Unwrap() error {
	return ErrUpstreamStatus
}

// Niche is a canonical content vertical, aligned one to one with the channel
// entries in config/channels.yaml.
//
// Pre-conditions:
//   - Values produced by NormalizeNiche or by the canonical constants below.
//
// Post-conditions:
//   - Every Niche value is accepted by NicheDirective and lower-case stable.
type Niche string

// The seven canonical niches served by the factory.
//
// Pre-conditions:
//   - None: compile-time constants.
//
// Post-conditions:
//   - The set matches the niche values declared in config/channels.yaml.
//   - SupportedNiches returns exactly these values in this order.
const (
	NicheHistory      Niche = "history"
	NicheTechNews     Niche = "tech-news"
	NicheStockMarket  Niche = "stock-market"
	NicheCelebrity    Niche = "celebrity"
	NichePoliticsLaws Niche = "politics-laws"
	NicheScience      Niche = "science"
	NicheTrueCrime    Niche = "true-crime"
)

// nicheAliases maps every accepted raw niche spelling to its canonical value.
//
// Pre-conditions:
//   - Package level, populated at initialisation; keys are already trimmed and
//     lower-cased spellings.
//
// Post-conditions:
//   - Every canonical Niche value is present as a key.
//   - Lookups are case- and separator-insensitive for the documented aliases.
var nicheAliases = map[string]Niche{
	"history":          NicheHistory,
	"tech-news":        NicheTechNews,
	"tech_news":        NicheTechNews,
	"stock-market":     NicheStockMarket,
	"stock_market":     NicheStockMarket,
	"finance":          NicheStockMarket,
	"celebrity":        NicheCelebrity,
	"celebrity_gossip": NicheCelebrity,
	"celebrity-gossip": NicheCelebrity,
	"politics-laws":    NichePoliticsLaws,
	"politics_laws":    NichePoliticsLaws,
	"science":          NicheScience,
	"true-crime":       NicheTrueCrime,
	"true_crime":       NicheTrueCrime,
}

// nicheDirectives holds the zero-emoji creative directive for each niche.
//
// Pre-conditions:
//   - Keyed by canonical Niche; populated at initialisation.
//
// Post-conditions:
//   - Every canonical Niche value has a non-empty directive.
var nicheDirectives = map[Niche]string{
	NicheHistory: "Frame the story as a vivid historical moment: name the year and place, " +
		"lead with the decision or discovery that changed the outcome, and end by linking it " +
		"to a lesson the viewer recognises today. Avoid modern political editorialising.",
	NicheTechNews: "Frame the story as breaking technology news: state what shipped, who is " +
		"affected, and why the incumbent vendors should worry. Use concrete product and company " +
		"names, keep jargon explained in one clause, and never invent unreleased specifications.",
	NicheStockMarket: "Frame the story as a market movement: open with the ticker or index and " +
		"the size of the move, explain the driver in plain language, and close with the risk the " +
		"crowd is ignoring. Never present advice as a recommendation to buy or sell.",
	NicheCelebrity: "Frame the story as a celebrity news item: identify the person and the event, " +
		"keep claims attributable to reported sources, and stay factual and dry rather than gossipy " +
		"or defamatory. No personal attacks and no speculation presented as fact.",
	NichePoliticsLaws: "Frame the story as a policy or legal development: name the jurisdiction and " +
		"the rule or ruling, explain who is affected and how, and present the competing reading in " +
		"one neutral sentence. No partisan framing and no advocacy.",
	NicheScience: "Frame the story as a scientific finding: state the claim, the evidence behind it, " +
		"and the size of the effect. Use exact units, distinguish correlation from causation, and " +
		"flag what remains uncertain.",
	NicheTrueCrime: "Frame the story as a documented case: anchor on dates, locations, and verified " +
		"procedural detail, treat victims with restraint, avoid graphic description, and never assert " +
		"guilt beyond what the record supports.",
}

// SupportedNiches returns a fresh slice of every canonical niche.
//
// Pre-conditions:
//   - None.
//
// Post-conditions:
//   - The slice contains all 7 canonical Niche values in deterministic order.
//   - The returned slice is a copy, so mutating it cannot corrupt package
//     state.
func SupportedNiches() []Niche {
	out := make([]Niche, 0, len(nicheOrder))
	out = append(out, nicheOrder...)
	return out
}

// nicheOrder is the deterministic iteration order of the canonical niches.
//
// Pre-conditions:
//   - Package level; never mutated after initialisation.
//
// Post-conditions:
//   - Matches the order of the canonical Niche constant block.
var nicheOrder = []Niche{
	NicheHistory,
	NicheTechNews,
	NicheStockMarket,
	NicheCelebrity,
	NichePoliticsLaws,
	NicheScience,
	NicheTrueCrime,
}

// NormalizeNiche maps a raw, user-supplied niche spelling onto its canonical
// value, accepting the documented aliases.
//
// Pre-conditions:
//   - raw may be any string, including the empty string.
//
// Post-conditions:
//   - On success the returned Niche is one of the 7 canonical values and
//     err is nil.
//   - On failure the returned Niche is empty and err wraps ErrUnsupportedNiche.
//   - Matching trims surrounding whitespace and lower-cases before lookup.
func NormalizeNiche(raw string) (Niche, error) {
	key := strings.ToLower(strings.TrimSpace(raw))
	if canonical, ok := nicheAliases[key]; ok {
		return canonical, nil
	}
	return "", fmt.Errorf("%w: %q", ErrUnsupportedNiche, strings.TrimSpace(raw))
}

// NicheDirective returns the creative directive for a niche.
//
// Pre-conditions:
//   - niche is resolved through NormalizeNiche, so aliases are accepted.
//
// Post-conditions:
//   - On success a non-empty, emoji-free directive is returned and err is nil.
//   - On failure the returned string is empty and err wraps
//     ErrUnsupportedNiche.
func NicheDirective(niche Niche) (string, error) {
	canonical, err := NormalizeNiche(string(niche))
	if err != nil {
		return "", err
	}
	directive, ok := nicheDirectives[canonical]
	if !ok || directive == "" {
		return "", fmt.Errorf("%w: %q has no directive", ErrUnsupportedNiche, string(canonical))
	}
	return directive, nil
}

// safeZoneComposition describes the 1080x1920 YouTube Shorts chrome regions
// that visual and thumbnail prompts must keep clear of focal subjects and
// burned-in text.
//
// Pre-conditions:
//   - None: compile-time copy shared by the system prompt.
//
// Post-conditions:
//   - Coordinates match the documented top chrome, bottom chrome, right
//     engagement rail and left overscan exclusion rectangles.
const safeZoneComposition = "Compose every visual_prompt and thumbnail_prompt for 9:16 1080x1920 " +
	"vertical video inside the YouTube Shorts safe zone: keep all focal subjects and any burned-in " +
	"text out of the top chrome (y: 0..220px), the bottom chrome (y: 1500..1920px), the right " +
	"engagement rail (x: 900..1080px, y: 860..1500px) and the left overscan strip (x: 0..72px). " +
	"Place the primary subject between y: 220..1500 and x: 72..900."

// SystemPrompt returns the system message sent to Qwen3.8 for script generation.
//
// Pre-conditions:
//   - None.
//
// Post-conditions:
//   - The prompt demands ONLY a valid RFC 8259 JSON object with the ShortScript
//     keys title, hook, scenes, tags, description and thumbnail_prompt, with no
//     markdown fences and no commentary.
//   - The prompt states the 5..10 scene (targeting 6-9), 3..10s per scene and
//     30..60s total duration rules (targeting 35..50s), plus spoken word budgets
//     (at most 18 spoken words per scene, targeting 10-16 words / 4-7 seconds
//     per scene, and at most 130 total spoken words, targeting 80-125 words
//     across 6-9 scenes).
//   - The prompt states that hook is at most 3 seconds (at most 9 spoken words)
//     and must open scenes[0].narration verbatim.
//   - The prompt states that every scene carries a non-empty visual_prompt and
//     broll_search_query with visual variety across scenes.
//   - The prompt states that tags must include #Shorts and that the final scene
//     narration loops rhetorically back to the hook.
//   - The prompt states the 9:16 1080x1920 safe-zone composition rules.
//   - The prompt contains no emoji characters.
func SystemPrompt() string {
	var b strings.Builder
	b.WriteString("You are the script writer for a faceless YouTube Shorts factory. ")
	b.WriteString("Return ONLY a single valid RFC 8259 JSON object. ")
	b.WriteString("Do not wrap it in markdown code fences, do not add commentary, ")
	b.WriteString("do not add explanations, and do not emit any text before or after the object.\n")
	b.WriteString("The JSON object must have exactly this shape:\n")
	b.WriteString("{\n")
	b.WriteString("  \"title\": string,\n")
	b.WriteString("  \"hook\": string,\n")
	b.WriteString("  \"scenes\": [ { \"scene_number\": integer, \"narration\": string, \"visual_prompt\": string, \"broll_search_query\": string, \"duration_sec\": integer } ],\n")
	b.WriteString("  \"tags\": [string],\n")
	b.WriteString("  \"description\": string,\n")
	b.WriteString("  \"thumbnail_prompt\": string\n")
	b.WriteString("}\n")
	b.WriteString("Hard requirements:\n")
	b.WriteString("1. title: 3 to 100 characters, no hashtag symbols.\n")
	fmt.Fprintf(&b, "2. scenes: between %d and %d scenes (target 6-9 scenes); each duration_sec between %d and %d "+
		"(target 4-7 seconds per scene); scene_number values start at 1 and increase by exactly 1; the sum of duration_sec must be "+
		"between %d and %d seconds, and should target %d to %d seconds. Spoken word budget: at most %d spoken words per scene "+
		"(target 10-16 words / 4-7 seconds per scene) and at most %d total spoken words (target 80-125 words across 6-9 scenes).\n",
		MinScenes, MaxScenes, MinSceneDurationSec, MaxSceneDurationSec,
		MinTotalDurationSec, MaxTotalDurationSec, 35, 50,
		MaxSceneWords, MaxTotalWords)
	fmt.Fprintf(&b, "3. hook: at most %.0f second of speech, which is at most %d spoken words, "+
		"and it must appear verbatim as the opening words of scenes[0].narration.\n",
		MaxHookDurationSec, int(MaxHookDurationSec*HookWordsPerSecond))
	b.WriteString("4. Every scene needs a non-empty visual_prompt (at least 10 characters, a concrete ")
	b.WriteString("camera/composition/lighting description) and a non-empty broll_search_query ")
	b.WriteString("(2 to 6 keywords). Vary subject, angle and setting across scenes so no two ")
	b.WriteString("visual_prompts repeat.\n")
	fmt.Fprintf(&b, "5. tags: at least one tag and it must include %s.\n", ShortsTag)
	b.WriteString("6. description: a non-empty one or two sentence summary for the Shorts description field.\n")
	b.WriteString("7. thumbnail_prompt: a self-contained image prompt of at least 10 characters.\n")
	b.WriteString("8. " + safeZoneComposition + "\n")
	b.WriteString("9. The final scene narration must end with a rhetorical question or line that ")
	b.WriteString("loops back to the opening hook so the video replays seamlessly.\n")
	b.WriteString("10. Plain ASCII text only, no emoji, no markdown, no XML-style tags, ")
	b.WriteString("no chain-of-thought. Output the JSON object and nothing else.")
	return b.String()
}

// GenerateRequest carries the editorial inputs for one script generation call.
//
// Pre-conditions:
//   - Topic and Summary must be non-blank when passed to Generator.Generate.
//   - Niche must resolve through NormalizeNiche.
//   - BrandTokens is optional; a nil pointer simply omits brand guidance.
//
// Post-conditions:
//   - The struct is a passive value: Generate never mutates it.
type GenerateRequest struct {
	Topic       string
	Summary     string
	Niche       string
	BrandTokens *config.BrandTokens
}

// BuildUserPrompt renders the user message for a generation request.
//
// Pre-conditions:
//   - niche must resolve through NormalizeNiche; an unresolvable niche yields a
//     prompt whose directive line reports the rejection instead of fabricating one.
//   - req is read only and may carry a nil BrandTokens.
//
// Post-conditions:
//   - The prompt always names the niche and quotes req.Topic and req.Summary.
//   - When the niche resolves, the matching niche directive is embedded.
//   - When req.BrandTokens is non-nil, only its non-empty FluxStyleAnchor,
//     WanMotionProfile and SeriesBadgeLabel values are injected.
//   - The prompt contains no emoji and no secret material.
func BuildUserPrompt(req GenerateRequest, niche Niche) string {
	canonical, dirErr := NormalizeNiche(string(niche))
	directive := ""
	if dirErr == nil {
		directive = nicheDirectives[canonical]
	}

	var b strings.Builder
	b.WriteString("Write one YouTube Shorts script.\n")
	fmt.Fprintf(&b, "Niche: %s\n", string(canonical))
	if directive != "" {
		fmt.Fprintf(&b, "Niche directive: %s\n", directive)
	}
	fmt.Fprintf(&b, "Topic: %s\n", strings.TrimSpace(req.Topic))
	fmt.Fprintf(&b, "Summary: %s\n", strings.TrimSpace(req.Summary))
	if bt := req.BrandTokens; bt != nil {
		brand := make([]string, 0, 3)
		if v := strings.TrimSpace(bt.FluxStyleAnchor); v != "" {
			brand = append(brand, "flux style anchor: "+v)
		}
		if v := strings.TrimSpace(bt.WanMotionProfile); v != "" {
			brand = append(brand, "wan motion profile: "+v)
		}
		if v := strings.TrimSpace(bt.SeriesBadgeLabel); v != "" {
			brand = append(brand, "series badge label: "+v)
		}
		if len(brand) > 0 {
			b.WriteString("Channel branding, every visual_prompt and the thumbnail_prompt must stay " +
				"consistent with these locked tokens: " + strings.Join(brand, "; ") + ".\n")
		}
	}
	b.WriteString("Return the JSON object now.")
	return b.String()
}

// reasoningTag is the name of the chain-of-thought block some Qwen builds emit
// before the answer.
//
// Pre-conditions:
//   - Compile-time constant; never mutated.
//
// Post-conditions:
//   - reasoningOpenTag and reasoningCloseTag are built from this value so the
//     source never contains a literal XML tag.
const reasoningTag = "think"

const (
	reasoningOpenTag  = "<" + reasoningTag + ">"
	reasoningCloseTag = "</" + reasoningTag + ">"
)

// chatMessage is one entry of the OpenAI-compatible conversation.
//
// Pre-conditions:
//   - Role is "system", "user" or "assistant"; Content is raw model text.
//
// Post-conditions:
//   - JSON encoding produces the {"role":...,"content":...} wire shape.
type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// chatRequest is the outbound chat completions payload.
//
// Pre-conditions:
//   - Populated by Generator.Generate before each POST.
//
// Post-conditions:
//   - Encoding emits model, messages, temperature, max_tokens and
//     chat_template_kwargs.enable_thinking, where chat_template_kwargs.enable_thinking
//     reflects the Generator's configured enableThinking setting.
type chatRequest struct {
	Model              string         `json:"model"`
	Messages           []chatMessage  `json:"messages"`
	Temperature        float64        `json:"temperature"`
	MaxTokens          int            `json:"max_tokens"`
	ChatTemplateKwargs map[string]any `json:"chat_template_kwargs"`
}

// chatResponse models the subset of the chat completions reply that is needed.
//
// Pre-conditions:
//   - Populated by encoding/json from the upstream body.
//
// Post-conditions:
//   - Choices[0].Message.Content holds the assistant text when the upstream
//     produced a completion.
type chatResponse struct {
	Choices []struct {
		Message chatMessage `json:"message"`
		Finish  string      `json:"finish_reason"`
	} `json:"choices"`
}

// ExtractJSONObject recovers a single balanced JSON object from noisy model
// output.
//
// Pre-conditions:
//   - raw may contain chain-of-thought blocks, markdown fences, prose, or a
//     mixture of them.
//
// Post-conditions:
//   - Chain-of-thought blocks bounded by the reasoning open/close tags are
//     removed first, case-insensitively, including unterminated blocks.
//   - A leading markdown code fence (```json ... ``` or ``` ... ```) is unwrapped.
//   - The returned bytes are a balanced top-level object validated by
//     json.Valid, so braces and quotes inside string values are preserved.
//   - When no valid object exists the returned slice is nil and err wraps
//     ErrJSONExtraction.
func ExtractJSONObject(raw string) ([]byte, error) {
	text := stripReasoningBlocks(raw)
	text = unwrapCodeFence(text)
	for offset := 0; ; {
		candidate, end, ok := scanObjectFrom(text, offset)
		if !ok {
			return nil, fmt.Errorf("%w: no balanced top-level JSON object found", ErrJSONExtraction)
		}
		if json.Valid(candidate) {
			return candidate, nil
		}
		offset = end
	}
}

// stripReasoningBlocks removes every reasoning block from s.
//
// Pre-conditions:
//   - s is arbitrary model text.
//
// Post-conditions:
//   - All complete blocks delimited by the reasoning tags are removed
//     case-insensitively.
//   - A dangling open tag with no close tag drops the remainder of the string.
func stripReasoningBlocks(s string) string {
	for {
		lower := strings.ToLower(s)
		open := strings.Index(lower, strings.ToLower(reasoningOpenTag))
		if open < 0 {
			return s
		}
		rest := lower[open:]
		closeRel := strings.Index(rest, strings.ToLower(reasoningCloseTag))
		if closeRel < 0 {
			// Unterminated reasoning block: drop everything from the tag on.
			return s[:open]
		}
		end := open + closeRel + len(reasoningCloseTag)
		s = s[:open] + s[end:]
	}
}

// unwrapCodeFence removes a surrounding markdown code fence if present.
//
// Pre-conditions:
//   - s is the raw (reasoning-stripped) model output.
//
// Post-conditions:
//   - If s starts with a triple backtick fence, the fence line and the closing
//     fence are removed and the inner body is trimmed.
//   - Otherwise s is returned trimmed of surrounding whitespace only.
func unwrapCodeFence(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	body := trimmed[len("```"):]
	// Drop an optional language tag on the fence line.
	if idx := strings.IndexByte(body, '\n'); idx >= 0 {
		body = body[idx+1:]
	} else {
		// Single-line fence, treat the remainder as the payload.
		body = strings.TrimSpace(body)
	}
	if end := strings.LastIndex(body, "```"); end >= 0 {
		body = body[:end]
	}
	return strings.TrimSpace(body)
}

// scanObjectFrom returns the first balanced top-level object at or after offset.
//
// Pre-conditions:
//   - s is the fence-free model payload and 0 <= offset <= len(s).
//
// Post-conditions:
//   - The scan tracks inString state and backslash escapes, so braces inside
//     JSON strings never affect the depth counter.
//   - Stray closing braces seen before any object are skipped.
//   - ok is true only when a complete object closed at depth zero; then data is
//     exactly that object's bytes and end is the offset just past it.
//   - When ok is false, data is nil and end is len(s), so callers terminate.
func scanObjectFrom(s string, offset int) (data []byte, end int, ok bool) {
	if offset < 0 {
		offset = 0
	}
	depth := 0
	inString := false
	escaped := false
	start := -1
	for i := offset; i < len(s); i++ {
		c := s[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			if depth > 0 {
				inString = true
			}
		case '{':
			if depth == 0 {
				start = i
			}
			depth++
		case '}':
			if depth == 0 {
				start = -1
				continue
			}
			depth--
			if depth == 0 && start >= 0 {
				return []byte(s[start : i+1]), i + 1, true
			}
		}
	}
	return nil, len(s), false
}

// generatorOptions is the resolved, pre-validation option set.
//
// Pre-conditions:
//   - Only mutated by Option closures inside NewGenerator.
//
// Post-conditions:
//   - After NewGenerator every field satisfies the documented bounds.
type generatorOptions struct {
	httpClient        *http.Client
	apiKey            string
	maxRepairAttempts int
	temperature       float64
	maxTokens         int
	maxResponseBytes  int64
	enableThinking    bool
}

// Option customises a Generator at construction time.
//
// Pre-conditions:
//   - Options are applied in the order supplied to NewGenerator; later options
//     win for scalar fields.
//
// Post-conditions:
//   - An Option never panics and never blocks.
//   - Values that violate the documented bounds are rejected by NewGenerator,
//     not by the Option itself.
type Option func(*generatorOptions)

// WithHTTPClient overrides the HTTP client used to reach vLLM.
//
// Pre-conditions:
//   - hc may be nil, in which case the option is a no-op and the default
//     hardened client is kept.
//
// Post-conditions:
//   - When hc is non-nil the generator uses it verbatim for every request.
func WithHTTPClient(hc *http.Client) Option {
	return func(o *generatorOptions) {
		if hc != nil {
			o.httpClient = hc
		}
	}
}

// WithAPIKey sets the bearer token sent as Authorization on each request.
//
// Pre-conditions:
//   - key may be empty, which omits the Authorization header entirely.
//
// Post-conditions:
//   - The value is stored privately and is never surfaced in an error message,
//     log line, formatted string or UpstreamError body snippet.
func WithAPIKey(key string) Option {
	return func(o *generatorOptions) {
		o.apiKey = key
	}
}

// WithMaxRepairAttempts sets the number of post-validation repair round-trips.
//
// Pre-conditions:
//   - n is the desired retry count; negative values are stored and rejected by
//     NewGenerator.
//
// Post-conditions:
//   - Up to 1 + n upstream calls may be issued per successful Generate.
func WithMaxRepairAttempts(n int) Option {
	return func(o *generatorOptions) {
		o.maxRepairAttempts = n
	}
}

// WithTemperature sets the sampling temperature.
//
// Pre-conditions:
//   - t must land inside [0.0, 2.0]; NewGenerator rejects out-of-range values.
//
// Post-conditions:
//   - The value is forwarded unchanged in every request payload.
func WithTemperature(t float64) Option {
	return func(o *generatorOptions) {
		o.temperature = t
	}
}

// WithMaxTokens sets the completion token budget.
//
// Pre-conditions:
//   - n must be greater than zero; NewGenerator rejects other values.
//
// Post-conditions:
//   - The value is forwarded unchanged as max_tokens.
func WithMaxTokens(n int) Option {
	return func(o *generatorOptions) {
		o.maxTokens = n
	}
}

// WithMaxResponseBytes sets the response read ceiling.
//
// Pre-conditions:
//   - n must be greater than zero; NewGenerator rejects other values.
//
// Post-conditions:
//   - At most n+1 bytes are read from any single response; larger responses
//     fail fast without a repair retry.
func WithMaxResponseBytes(n int64) Option {
	return func(o *generatorOptions) {
		o.maxResponseBytes = n
	}
}

// WithEnableThinking overrides the Qwen3 reasoning toggle sent in chat_template_kwargs.
//
// Pre-conditions:
//   - None: both true and false are valid values.
//
// Post-conditions:
//   - Sets enableThinking to enabled for all requests issued by the constructed Generator.
func WithEnableThinking(enabled bool) Option {
	return func(o *generatorOptions) {
		o.enableThinking = enabled
	}
}

// Generator calls the vLLM OpenAI-compatible chat completions endpoint and
// turns Qwen3.8 output into a validated ShortScript.
//
// Pre-conditions:
//   - Built only through NewGenerator, which validates the endpoint, model and
//     every option.
//
// Post-conditions:
//   - The receiver is immutable after construction, so concurrent Generate
//     calls from multiple goroutines are safe without external
//     synchronisation.
//   - No field ever holds data that is mutated after NewGenerator returns.
type Generator struct {
	endpoint          string
	model             string
	httpClient        *http.Client
	apiKey            string
	maxRepairAttempts int
	temperature       float64
	maxTokens         int
	maxResponseBytes  int64
	enableThinking    bool
}

// NewGenerator builds a validated Generator for the given vLLM configuration.
//
// Pre-conditions:
//   - cfg.URL must parse as an absolute http or https URL with a non-empty
//     host; cfg.Model must be non-empty after trimming.
//   - Every Option must yield temperature in [0.0, 2.0], maxTokens > 0,
//     maxRepairAttempts >= 0 and maxResponseBytes > 0.
//
// Post-conditions:
//   - On success err is nil and Endpoint() and Model() return the resolved
//     values; Endpoint() ends with ChatCompletionsPath.
//   - On failure the returned Generator is nil and err wraps ErrInvalidInput.
//   - enableThinking defaults to DefaultEnableThinking unless overridden by
//     WithEnableThinking.
//   - When no HTTP client was supplied, a hardened default client is used with
//     dial 2s, TLS handshake 5s, response header 600s, idle connection 90s and
//     overall timeout 630s.
func NewGenerator(cfg config.VLLMConfig, opts ...Option) (*Generator, error) {
	endpoint, err := resolveEndpoint(cfg.URL)
	if err != nil {
		return nil, err
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return nil, fmt.Errorf("%w: model must not be empty", ErrInvalidInput)
	}

	o := &generatorOptions{
		httpClient:        nil,
		apiKey:            "",
		maxRepairAttempts: DefaultMaxRepairAttempts,
		temperature:       DefaultTemperature,
		maxTokens:         DefaultMaxTokens,
		maxResponseBytes:  DefaultMaxResponseBytes,
		enableThinking:    DefaultEnableThinking,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(o)
	}

	if o.temperature < temperatureMin || o.temperature > temperatureMax {
		return nil, fmt.Errorf("%w: temperature %v outside [%v, %v]",
			ErrInvalidInput, o.temperature, temperatureMin, temperatureMax)
	}
	if o.maxTokens <= 0 {
		return nil, fmt.Errorf("%w: maxTokens must be > 0, got %d", ErrInvalidInput, o.maxTokens)
	}
	if o.maxRepairAttempts < 0 {
		return nil, fmt.Errorf("%w: maxRepairAttempts must be >= 0, got %d",
			ErrInvalidInput, o.maxRepairAttempts)
	}
	if o.maxResponseBytes <= 0 {
		return nil, fmt.Errorf("%w: maxResponseBytes must be > 0, got %d",
			ErrInvalidInput, o.maxResponseBytes)
	}
	if o.httpClient == nil {
		o.httpClient = defaultHTTPClient()
	}

	return &Generator{
		endpoint:          endpoint,
		model:             model,
		httpClient:        o.httpClient,
		apiKey:            o.apiKey,
		maxRepairAttempts: o.maxRepairAttempts,
		temperature:       o.temperature,
		maxTokens:         o.maxTokens,
		maxResponseBytes:  o.maxResponseBytes,
		enableThinking:    o.enableThinking,
	}, nil
}

// resolveEndpoint normalises a base URL onto the chat completions endpoint.
//
// Pre-conditions:
//   - rawURL is the operator supplied vLLM URL, possibly with a trailing slash,
//     possibly already carrying /v1 or the full path.
//
// Post-conditions:
//   - On success the returned URL is absolute, uses http or https, has a
//     non-empty host and its path ends with ChatCompletionsPath.
//   - A URL already ending in /v1 gains only the /chat/completions suffix.
//   - On failure err wraps ErrInvalidInput.
func resolveEndpoint(rawURL string) (string, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", fmt.Errorf("%w: url must not be empty", ErrInvalidInput)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: url %q is unparsable", ErrInvalidInput, trimmed)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("%w: url scheme %q must be http or https", ErrInvalidInput, parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%w: url %q must include a host", ErrInvalidInput, trimmed)
	}

	path := strings.TrimRight(parsed.Path, "/")
	switch {
	case strings.HasSuffix(path, ChatCompletionsPath):
		// Already fully qualified.
	case strings.HasSuffix(path, "/v1"):
		path = path + strings.TrimPrefix(ChatCompletionsPath, "/v1")
	case path == "/v1/chat" || strings.HasSuffix(path, "/v1/chat"):
		path = strings.TrimSuffix(path, "/chat") + ChatCompletionsPath
	default:
		path = path + ChatCompletionsPath
	}
	parsed.Path = path
	parsed.RawPath = ""
	parsed.Fragment = ""
	return parsed.String(), nil
}

// defaultHTTPClient returns the hardened client used when none was injected.
//
// Pre-conditions:
//   - None.
//
// Post-conditions:
//   - The returned client has a cloned transport carrying dial 2s, TLS
//     handshake 5s, response header 600s and idle connection 90s timeouts, and
//     an overall client timeout of 630s.
func defaultHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   networkDialTimeout,
		KeepAlive: networkIdleConnTimeout,
	}).DialContext
	transport.TLSHandshakeTimeout = networkTLSHandshakeTimeout
	transport.ResponseHeaderTimeout = networkResponseHeaderTimeout
	transport.IdleConnTimeout = networkIdleConnTimeout
	return &http.Client{
		Transport: transport,
		Timeout:   networkClientTimeout,
	}
}

// Endpoint returns the resolved chat completions URL.
//
// Pre-conditions:
//   - g must not be nil.
//
// Post-conditions:
//   - The value ends with ChatCompletionsPath and never contains credentials.
func (g *Generator) Endpoint() string {
	if g == nil {
		return ""
	}
	return g.endpoint
}

// Model returns the model identifier sent in every request.
//
// Pre-conditions:
//   - g must not be nil.
//
// Post-conditions:
//   - The value is the trimmed config.VLLMConfig.Model supplied to
//     NewGenerator.
func (g *Generator) Model() string {
	if g == nil {
		return ""
	}
	return g.model
}

// EnableThinking reports whether Qwen3 thinking mode is enabled by default for requests.
//
// Pre-conditions:
//   - g may be nil; nil receiver returns DefaultEnableThinking safely.
//
// Post-conditions:
//   - Returns the configured enableThinking boolean (DefaultEnableThinking unless overridden
//     via WithEnableThinking).
func (g *Generator) EnableThinking() bool {
	if g == nil {
		return DefaultEnableThinking
	}
	return g.enableThinking
}

// Generate produces one validated ShortScript from the topic and summary.
//
// Pre-conditions:
//   - ctx must be non-nil.
//   - req.Topic and req.Summary must be non-blank.
//   - req.Niche must resolve through NormalizeNiche.
//
// Post-conditions:
//   - On success the returned script passed Validate, is normalised, and carries
//     Niche, Model and SchemaVersion provenance fields; err is nil.
//   - Caller contract violations return errors wrapping ErrInvalidInput and
//     unknown niches return errors wrapping ErrUnsupportedNiche, with no
//     upstream call issued.
//   - Non-2xx upstream statuses return *UpstreamError (errors.Is matching
//     ErrUpstreamStatus) immediately, without repair retries.
//   - Oversized responses, transport failures, context cancellation and empty
//     completions are returned immediately, without repair retries.
//   - JSON extraction, unmarshal or validation failures are retried up to
//     g.maxRepairAttempts times with a targeted repair instruction appended; on
//     exhaustion the error joins ErrExhaustedRetries with the last cause, so
//     errors.Is matches both.
//   - Neither the API key nor the Authorization header appears in any returned
//     error.
func (g *Generator) Generate(ctx context.Context, req GenerateRequest) (*ShortScript, error) {
	if g == nil {
		return nil, fmt.Errorf("%w: nil generator", ErrInvalidInput)
	}
	if ctx == nil {
		return nil, fmt.Errorf("%w: nil context", ErrInvalidInput)
	}
	if strings.TrimSpace(req.Topic) == "" {
		return nil, fmt.Errorf("%w: topic must not be blank", ErrInvalidInput)
	}
	if strings.TrimSpace(req.Summary) == "" {
		return nil, fmt.Errorf("%w: summary must not be blank", ErrInvalidInput)
	}
	niche, err := NormalizeNiche(req.Niche)
	if err != nil {
		return nil, err
	}

	messages := []chatMessage{
		{Role: "system", Content: SystemPrompt()},
		{Role: "user", Content: BuildUserPrompt(req, niche)},
	}

	var lastErr error
	for attempt := 0; attempt <= g.maxRepairAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, errors.Join(lastErr, err)
			}
			return nil, err
		}

		content, callErr := g.completeOnce(ctx, messages)
		if callErr != nil {
			// HTTP, transport, cancellation and empty-completion failures are
			// terminal: no repair retry can help.
			return nil, callErr
		}

		script, decodeErr := decodeScript(content)
		if decodeErr == nil {
			script.Normalize()
			if validErr := script.Validate(); validErr != nil {
				decodeErr = validErr
			} else {
				script.Niche = string(niche)
				script.Model = g.model
				script.SchemaVersion = CurrentSchemaVersion
				return script, nil
			}
		}

		lastErr = decodeErr
		if attempt < g.maxRepairAttempts {
			messages = append(messages,
				chatMessage{Role: "assistant", Content: truncateBytes(content, maxAssistantEchoBytes)},
				chatMessage{Role: "user", Content: repairPrompt(decodeErr)},
			)
		}
	}
	return nil, fmt.Errorf("%w: %w", ErrExhaustedRetries, lastErr)
}

// completeOnce performs a single chat completions round-trip.
//
// Pre-conditions:
//   - ctx is non-nil and messages holds at least the system and user turns.
//
// Post-conditions:
//   - On success the assistant message content is returned and it is non-empty.
//   - Non-2xx statuses yield *UpstreamError with a truncated body snippet.
//   - Payload, transport, status-read and context failures are returned
//     unwrapped or as sentinels; no repair semantics are applied here.
//   - A missing choices array or blank assistant content yields ErrEmptyResponse.
//   - A body larger than maxResponseBytes is rejected without a retry.
func (g *Generator) completeOnce(ctx context.Context, messages []chatMessage) (string, error) {
	payload := chatRequest{
		Model:    g.model,
		Messages: messages,
		//nolint:misspell // field name is part of the vLLM wire contract.
		ChatTemplateKwargs: map[string]any{"enable_thinking": g.enableThinking},
	}
	payload.Temperature = g.temperature
	payload.MaxTokens = g.maxTokens

	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("%w: encode request: %v", ErrInvalidInput, err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, g.endpoint, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("%w: build request: %v", ErrInvalidInput, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if g.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+g.apiKey)
	}

	resp, err := g.httpClient.Do(httpReq)
	if err != nil {
		return "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
		_ = resp.Body.Close()
	}()

	// Read one byte past the ceiling to distinguish "exactly at the limit"
	// from "larger than the limit".
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, g.maxResponseBytes+1))
	if readErr != nil {
		return "", readErr
	}
	if int64(len(raw)) > g.maxResponseBytes {
		return "", fmt.Errorf("%w: response exceeds %d bytes", ErrEmptyResponse, g.maxResponseBytes)
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", &UpstreamError{
			StatusCode:  resp.StatusCode,
			BodySnippet: truncateBytes(sanitizeSnippet(string(raw)), maxBodySnippetBytes),
		}
	}

	var decoded chatResponse
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return "", fmt.Errorf("%w: decode chat completion: %v", ErrEmptyResponse, err)
	}
	if len(decoded.Choices) == 0 {
		return "", ErrEmptyResponse
	}
	content := strings.TrimSpace(decoded.Choices[0].Message.Content)
	if content == "" {
		return "", ErrEmptyResponse
	}
	return content, nil
}

// decodeScript extracts and unmarshals a ShortScript from assistant text.
//
// Pre-conditions:
//   - content is non-empty assistant output.
//
// Post-conditions:
//   - On success a non-nil script is returned and err is nil.
//   - On failure the returned script is nil and err wraps ErrJSONExtraction or
//     a JSON decode error.
func decodeScript(content string) (*ShortScript, error) {
	data, err := ExtractJSONObject(content)
	if err != nil {
		return nil, err
	}
	var script ShortScript
	if err := json.Unmarshal(data, &script); err != nil {
		return nil, fmt.Errorf("%w: unmarshal script: %v", ErrJSONExtraction, err)
	}
	return &script, nil
}

// repairPrompt renders the follow-up user turn that asks for a corrected object.
//
// Pre-conditions:
//   - cause is the extraction, decode or validation failure from the previous
//     attempt and may be nil.
//
// Post-conditions:
//   - The prompt restates the JSON-only contract.
//   - For a *ValidationError every ValidationIssue is itemised as field, code
//     and message.
//   - For any other cause the error text is quoted verbatim.
//   - The prompt never mentions the API key.
func repairPrompt(cause error) string {
	var b strings.Builder
	b.WriteString("The previous reply was rejected. Return the corrected script as a single raw ")
	b.WriteString("JSON object with no markdown fences, no commentary and no reasoning text.\n")
	b.WriteString("Fix every one of these problems:\n")

	var valErr *ValidationError
	if errors.As(cause, &valErr) && valErr != nil && len(valErr.Issues) > 0 {
		for _, issue := range valErr.Issues {
			fmt.Fprintf(&b, "- field %q [%s]: %s\n", issue.Field, issue.Code, issue.Message)
		}
	} else if cause != nil {
		fmt.Fprintf(&b, "- %v\n", cause)
	}
	fmt.Fprintf(&b, "Remember: %d to %d scenes (target 6-9), duration_sec %d to %d each, total %d to %d seconds, "+
		"at most %d spoken words per scene (target 10-16 words / 4-7 seconds per scene), "+
		"at most %d total spoken words (target 80-125 words across 6-9 scenes), "+
		"hook opens scenes[0].narration verbatim, tags include %s.\n",
		MinScenes, MaxScenes, MinSceneDurationSec, MaxSceneDurationSec,
		MinTotalDurationSec, MaxTotalDurationSec, MaxSceneWords, MaxTotalWords, ShortsTag)
	b.WriteString("Output the JSON object only.")
	return b.String()
}

// truncateBytes clamps s to at most n bytes on a rune boundary.
//
// Pre-conditions:
//   - n must be >= 0; a negative n behaves like n == 0.
//
// Post-conditions:
//   - The result is at most n bytes long and never splits a multi-byte rune.
func truncateBytes(s string, n int) string {
	if n < 0 {
		n = 0
	}
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	for cut > 0 && !utf8.ValidString(s[:cut]) {
		cut--
	}
	return s[:cut]
}

// sanitizeSnippet flattens control characters in an error body before display.
//
// Pre-conditions:
//   - s is an untrusted upstream body prefix.
//
// Post-conditions:
//   - The result is trimmed, has at most one line, and contains no tab or
//     newline characters.
//   - No credential material is added by this function.
func sanitizeSnippet(s string) string {
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	return strings.TrimSpace(s)
}
