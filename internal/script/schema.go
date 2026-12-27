// Package script models, normalizes and validates the YouTube Shorts script
// emitted by the Qwen3.8 generator activity, and (in generator.go) talks to the
// in-cluster vLLM endpoint that produces it.
//
// The contract of this package is deliberately strict: a ShortScript that
// passes Validate is safe to hand to the downstream shotlist, B-Roll and
// render stages, because every invariant those stages rely upon (scene count,
// per-scene and total duration windows, hook length, hook/scene-1 alignment,
// non-empty visual and B-Roll prompts, and the mandatory #Shorts tag) has been
// checked exactly once, here, with aggregated and deterministic diagnostics.
//
// Design by Contract is enforced documentarily: every exported type, constant
// block, sentinel error, function and method states its Pre-conditions (what
// callers must guarantee) and Post-conditions (what this package guarantees in
// return). No exported symbol carries an emoji, and no error message ever
// echoes a secret such as an API key.
package script

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Contract constants for the ShortScript schema. They are the single source of
// truth for every numeric bound enforced by Validate and quoted by the prompt
// templates in generator.go, so the generator and the validator can never
// drift apart.
//
// Pre-conditions:
//   - None: these are compile-time constants and must never be reassigned,
//     shadowed or overridden at runtime by callers or by the model output.
//
// Post-conditions:
//   - Title length is bounded by [MinTitleChars, MaxTitleChars].
//   - Scene count is bounded by [MinScenes, MaxScenes].
//   - Total runtime is bounded by [MinTotalDurationSec, MaxTotalDurationSec].
//   - Per-scene runtime is bounded by [MinSceneDurationSec, MaxSceneDurationSec].
//   - Spoken narration word counts are bounded by MaxSceneWords per scene and
//     MaxTotalWords across all scenes.
//   - A spoken hook is at most MaxHookDurationSec seconds, measured at
//     HookWordsPerSecond words per second, and at most MaxHookChars runes.
//   - Minimum content lengths are MinNarrationChars, MinVisualPromptChars and
//     MinBRollQueryChars; the mandatory discoverability tag is ShortsTag.
const (
	// CurrentSchemaVersion is stamped onto every accepted script so downstream
	// consumers can reject payloads produced by an older generator build.
	CurrentSchemaVersion = 1

	// MinTitleChars and MaxTitleChars bound the inclusive rune length of Title.
	MinTitleChars = 3
	MaxTitleChars = 100

	// MinScenes and MaxScenes bound the inclusive number of scenes.
	MinScenes = 5
	MaxScenes = 10

	// MinTotalDurationSec and MaxTotalDurationSec bound the inclusive summed
	// runtime of all scenes (the YouTube Shorts hard ceiling is 60 seconds).
	MinTotalDurationSec = 30
	MaxTotalDurationSec = 60

	// MinSceneDurationSec and MaxSceneDurationSec bound the inclusive runtime
	// of a single scene.
	MinSceneDurationSec = 3
	MaxSceneDurationSec = 10

	// MaxSceneWords and MaxTotalWords bound the inclusive spoken word counts
	// per scene and across the full script so narration stays within the native
	// Wan2.2 121-frame (7.56s) scene window and 60s Shorts ceiling.
	MaxSceneWords = 18
	MaxTotalWords = 130

	// MaxHookDurationSec is the inclusive maximum spoken length of the hook;
	// HookWordsPerSecond is the assumed narration cadence used to estimate it;
	// MaxHookChars is the inclusive maximum rune length of the hook text.
	MaxHookDurationSec = 3.0
	HookWordsPerSecond = 3.0
	MaxHookChars       = 90

	// MinNarrationChars, MinVisualPromptChars and MinBRollQueryChars are the
	// inclusive minimum trimmed rune lengths of the per-scene text fields.
	MinNarrationChars    = 5
	MinVisualPromptChars = 10
	MinBRollQueryChars   = 2

	// ShortsTag is the mandatory, canonically cased YouTube Shorts tag that
	// every script must carry in Tags.
	ShortsTag = "#Shorts"
)

// hookTrailingPunctuation lists the ASCII punctuation that may be stripped from
// the tail of a normalized hook before it is compared against the opening of
// scene 1's narration. It is intentionally a closed set so the comparison stays
// deterministic and never performs fuzzy matching.
//
// Pre-conditions:
//   - None: compile-time constant, never mutated.
//
// Post-conditions:
//   - Only the characters '.', '!' and '?' are treated as ignorable hook
//     terminators; every other rune must match verbatim.
const hookTrailingPunctuation = ".!?"

// Validation codes reported in ValidationIssue.Code. They are stable, machine
// readable identifiers: tests, dashboards and the repair prompt depend on the
// exact strings, so they are declared once here and never inlined elsewhere.
//
// Pre-conditions:
//   - None: compile-time constants, never mutated at runtime.
//
// Post-conditions:
//   - Every ValidationIssue emitted by Validate carries exactly one of these
//     codes, and no issue carries a code outside this set.
const (
	// CodeMissing marks an absent or whitespace-only required value.
	CodeMissing = "missing"
	// CodeTooShort marks a trimmed rune length below its minimum.
	CodeTooShort = "too_short"
	// CodeTooLong marks a trimmed rune length above its maximum.
	CodeTooLong = "too_long"
	// CodeCountTooSmall marks a collection below its minimum cardinality.
	CodeCountTooSmall = "count_too_small"
	// CodeCountTooLarge marks a collection above its maximum cardinality.
	CodeCountTooLarge = "count_too_large"
	// CodeInvalidRange marks an integer outside its inclusive window.
	CodeInvalidRange = "invalid_range"
	// CodeInvalidSequence marks a scene_number that is not its 1-based index.
	CodeInvalidSequence = "invalid_sequence"
	// CodeHookTooLong marks a hook that exceeds the spoken-time budget.
	CodeHookTooLong = "hook_too_long"
	// CodeHookMismatch marks scene 1 narration that does not open with the hook.
	CodeHookMismatch = "hook_mismatch"
	// CodeMissingShortsTag marks a Tags slice without a #Shorts entry.
	CodeMissingShortsTag = "missing_shorts_tag"
	// CodeSceneNarrationTooLong marks a scene whose spoken word count exceeds MaxSceneWords.
	CodeSceneNarrationTooLong = "scene_narration_too_long"
	// CodeTotalNarrationTooLong marks a script whose summed spoken word count exceeds MaxTotalWords.
	CodeTotalNarrationTooLong = "total_narration_too_long"
)

// Sentinel errors exported by this package. They are the only error identities
// Validate and the schema layer wrap, so callers can branch with errors.Is
// instead of string matching.
//
// Pre-conditions:
//   - Callers must treat these values as read-only comparators and must never
//     wrap, replace or compare them with == against a formatted copy.
//
// Post-conditions:
//   - They carry static, secret-free messages and are never nil.
var (
	// ErrInvalidScript is the unwrappable identity of every schema rejection
	// produced by ShortScript.Validate.
	ErrInvalidScript = errors.New("script: invalid short script")
)

// ValidationIssue is a single, addressable contract violation.
//
// Pre-conditions:
//   - Produced only by ShortScript.Validate; Field is a non-empty dotted or
//     indexed JSON path (for example "scenes[3].narration"), Code is one of the
//     Code* constants, and Message is a human-readable, secret-free sentence.
//
// Post-conditions:
//   - The three fields are value-copyable, JSON round-trippable under the
//     declared tags, and safe to serialize into a repair prompt or log line.
type ValidationIssue struct {
	Field   string `json:"field"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ValidationError aggregates every contract violation found in one Validate
// pass so a caller (or the repair loop) sees the complete failure surface in a
// single round trip instead of playing whack-a-mole.
//
// Pre-conditions:
//   - Constructed by ShortScript.Validate with the full, ordered set of issues
//     found in one pass; Issues may be empty, which represents "no findings"
//     rather than a nil error.
//
// Post-conditions:
//   - Error renders a deterministic summary derived only from the order and
//     content of Issues, and Unwrap always reports ErrInvalidScript, so
//     errors.Is(err, ErrInvalidScript) holds for any *ValidationError value.
type ValidationError struct {
	Issues []ValidationIssue
}

// Error renders a deterministic, secret-free summary of every collected issue.
//
// Pre-conditions:
//   - None on the receiver: a nil *ValidationError and an empty Issues slice
//     are both legal inputs and must not panic.
//
// Post-conditions:
//   - The result starts with the ErrInvalidScript message, names the issue
//     count, and lists every issue in slice order as "field [code]: message".
//   - Only ValidationIssue.Field, .Code and .Message contribute to the output;
//     no credentials, request bodies or environment values are ever included.
func (e *ValidationError) Error() string {
	if e == nil || len(e.Issues) == 0 {
		return ErrInvalidScript.Error()
	}

	var b strings.Builder
	b.WriteString(ErrInvalidScript.Error())
	b.WriteString(": ")
	fmt.Fprintf(&b, "%d issue(s)", len(e.Issues))
	for _, issue := range e.Issues {
		b.WriteString("; ")
		fmt.Fprintf(&b, "%s [%s]: %s", issue.Field, issue.Code, issue.Message)
	}
	return b.String()
}

// Unwrap exposes the schema sentinel so errors.Is can classify any validation
// failure without knowing about ValidationError.
//
// Pre-conditions:
//   - None on the receiver: calling Unwrap on a nil *ValidationError is legal.
//
// Post-conditions:
//   - The returned error is always ErrInvalidScript, so
//     errors.Is(err, ErrInvalidScript) is true for every *ValidationError.
func (e *ValidationError) Unwrap() error {
	return ErrInvalidScript
}

// Scene is one timed narration beat plus the visual and B-Roll briefs needed to
// render it.
//
// Pre-conditions:
//   - Produced by JSON decoding of the model output or handcrafted by tests;
//     no field is guaranteed normalized or valid until ShortScript.Normalize
//     and ShortScript.Validate have been run over the owning script.
//
// Post-conditions:
//   - Once the owning ShortScript passes Validate: SceneNumber equals the
//     scene's 1-based index, Narration, VisualPrompt and BRollSearchQuery are
//     trimmed and at least MinNarrationChars, MinVisualPromptChars and
//     MinBRollQueryChars runes long respectively, and DurationSec lies in
//     [MinSceneDurationSec, MaxSceneDurationSec].
type Scene struct {
	SceneNumber      int    `json:"scene_number"`
	Narration        string `json:"narration"`
	VisualPrompt     string `json:"visual_prompt"`
	BRollSearchQuery string `json:"broll_search_query"`
	DurationSec      int    `json:"duration_sec"`
}

// ShortScript is the complete, renderable blueprint for a single YouTube Short.
//
// Pre-conditions:
//   - Instances are usually obtained by unmarshalling the JSON object extracted
//     from a vLLM completion, or by direct literal construction in tests. No
//     field is validated on construction.
//
// Post-conditions:
//   - After a successful Normalize call, all free-text fields are trimmed,
//     Tags are trimmed, non-empty, case-insensitively deduplicated in
//     first-seen order with #Shorts canonically cased, and SchemaVersion is at
//     least 1.
//   - After a successful Validate call (nil error) every bound in the
//     Contract constants block holds, scene numbering is 1-based and
//     sequential, scene 1's narration opens with the hook, and Tags contains
//     #Shorts.
type ShortScript struct {
	Title           string   `json:"title"`
	Hook            string   `json:"hook"`
	Scenes          []Scene  `json:"scenes"`
	Tags            []string `json:"tags"`
	Description     string   `json:"description"`
	ThumbnailPrompt string   `json:"thumbnail_prompt"`
	Niche           string   `json:"niche,omitempty"`
	Model           string   `json:"model,omitempty"`
	SchemaVersion   int      `json:"schema_version,omitempty"`
}

// EstimateHookDurationSec estimates the spoken length of a hook in seconds.
//
// Pre-conditions:
//   - hook is caller-supplied text and may be empty, whitespace-only or
//     contain arbitrary Unicode; it is never dereferenced as a pointer.
//
// Post-conditions:
//   - The result is float64(wordCount)/HookWordsPerSecond where wordCount is
//     len(strings.Fields(hook)), so an empty or whitespace-only hook yields
//     exactly 0 and a hook of n words yields n/3 seconds.
//   - The function is pure: it allocates nothing observable and mutates no
//     state, making it safe for concurrent use.
func EstimateHookDurationSec(hook string) float64 {
	return float64(len(strings.Fields(hook))) / HookWordsPerSecond
}

// TotalDurationSec sums the declared durations of all scenes.
//
// Pre-conditions:
//   - s may be nil or hold an unsorted, out-of-range or partially populated
//     Scenes slice; no prior Normalize call is required.
//
// Post-conditions:
//   - A nil receiver yields 0; otherwise the result is the arithmetic sum of
//     Scene.DurationSec over s.Scenes in slice order, which may be negative or
//     zero when the input is unvalidated.
//   - The function is pure and safe for concurrent use.
func (s *ShortScript) TotalDurationSec() int {
	if s == nil {
		return 0
	}

	var total int
	for _, scene := range s.Scenes {
		total += scene.DurationSec
	}
	return total
}

// Normalize canonicalizes the script in place before validation or
// serialization, repairing harmless model noise without inventing content.
//
// Pre-conditions:
//   - s may be nil; the method must then be a no-op. Otherwise s must be
//     addressable and free of concurrent mutation for the duration of the call,
//     since fields (including Tags) are rewritten in place.
//
// Post-conditions:
//   - Title, Hook, Description, ThumbnailPrompt, Niche, Model and each scene's
//     Narration, VisualPrompt and BRollSearchQuery are trimmed of surrounding
//     whitespace.
//   - Tags entries are trimmed, emptied entries are dropped, duplicates are
//     removed case-insensitively while preserving first-seen order, and any
//     case-insensitive "#shorts" entry is rewritten to the canonical ShortsTag
//     spelling. A missing #Shorts entry is never invented: Validate still
//     reports its absence.
//   - A nil Tags slice stays nil; a non-nil one stays non-nil.
//   - SchemaVersion equals CurrentSchemaVersion whenever it was <= 0.
//   - No other field (Title wording, scene order, durations) is altered, and
//     no method call is made on unrelated state.
func (s *ShortScript) Normalize() {
	if s == nil {
		return
	}

	s.Title = strings.TrimSpace(s.Title)
	s.Hook = strings.TrimSpace(s.Hook)
	s.Description = strings.TrimSpace(s.Description)
	s.ThumbnailPrompt = strings.TrimSpace(s.ThumbnailPrompt)
	s.Niche = strings.TrimSpace(s.Niche)
	s.Model = strings.TrimSpace(s.Model)

	for i := range s.Scenes {
		s.Scenes[i].Narration = strings.TrimSpace(s.Scenes[i].Narration)
		s.Scenes[i].VisualPrompt = strings.TrimSpace(s.Scenes[i].VisualPrompt)
		s.Scenes[i].BRollSearchQuery = strings.TrimSpace(s.Scenes[i].BRollSearchQuery)
	}

	if s.Tags != nil {
		seen := make(map[string]struct{}, len(s.Tags))
		tags := make([]string, 0, len(s.Tags))
		for _, tag := range s.Tags {
			trimmed := strings.TrimSpace(tag)
			if trimmed == "" {
				continue
			}
			key := strings.ToLower(trimmed)
			if key == strings.ToLower(ShortsTag) {
				trimmed = ShortsTag
			}
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			tags = append(tags, trimmed)
		}
		s.Tags = tags
	}

	if s.SchemaVersion <= 0 {
		s.SchemaVersion = CurrentSchemaVersion
	}
}

// Validate checks every schema contract and reports all violations at once.
//
// Pre-conditions:
//   - s may be nil or hold raw, unnormalized model output; callers are expected
//     to have run Normalize first so harmless whitespace noise is already gone,
//     but Validate re-trims independently and never mutates s.
//
// Post-conditions:
//   - The return value is nil only when every rule holds; otherwise it is a
//     *ValidationError whose Issues list every finding, in rule order then
//     scene order, without short-circuiting on the first failure.
//   - Checked rules, in order: nil script; Title rune length in
//     [MinTitleChars, MaxTitleChars]; Hook non-empty, <= MaxHookChars runes and
//     <= MaxHookDurationSec estimated seconds; scene count in [MinScenes,
//     MaxScenes]; per-scene numbering, text lengths, spoken word count
//     <= MaxSceneWords and duration window; hook/scene-1 prefix alignment; total
//     duration in [MinTotalDurationSec, MaxTotalDurationSec] and total spoken
//     word count <= MaxTotalWords; non-empty Tags with #Shorts; non-empty
//     Description; ThumbnailPrompt rune length >= MinVisualPromptChars.
//   - Every message is derived from the script content alone and never contains
//     credentials or upstream response bodies.
func (s *ShortScript) Validate() error {
	var issues []ValidationIssue

	add := func(field, code, format string, args ...any) {
		issues = append(issues, ValidationIssue{
			Field:   field,
			Code:    code,
			Message: fmt.Sprintf(format, args...),
		})
	}

	if s == nil {
		add("script", CodeMissing, "script is nil")
		return &ValidationError{Issues: issues}
	}

	// Rule 2: title length.
	title := strings.TrimSpace(s.Title)
	if n := utf8.RuneCountInString(title); n < MinTitleChars || n > MaxTitleChars {
		add("title", lengthCode(n, MinTitleChars, MaxTitleChars),
			"title length %d is outside [%d, %d] characters", n, MinTitleChars, MaxTitleChars)
	}

	// Rule 3: hook presence, size and spoken budget.
	hook := strings.TrimSpace(s.Hook)
	if hook == "" {
		add("hook", CodeMissing, "hook is required")
	} else {
		if n := utf8.RuneCountInString(hook); n > MaxHookChars {
			add("hook", CodeTooLong, "hook length %d exceeds %d characters", n, MaxHookChars)
		}
		words := len(strings.Fields(hook))
		if secs := EstimateHookDurationSec(hook); secs > MaxHookDurationSec {
			add("hook", CodeHookTooLong,
				"hook is %.2fs at %d words, exceeding the %.2fs budget (max %d words)",
				secs, words, MaxHookDurationSec, int(MaxHookDurationSec*HookWordsPerSecond))
		}
	}

	// Rule 4: scene count.
	if n := len(s.Scenes); n < MinScenes || n > MaxScenes {
		code := CodeCountTooSmall
		if n > MaxScenes {
			code = CodeCountTooLarge
		}
		add("scenes", code, "scene count %d is outside [%d, %d]", n, MinScenes, MaxScenes)
	}

	// Rule 5: per-scene contract.
	totalWords := 0
	for i := range s.Scenes {
		scene := s.Scenes[i]
		prefix := fmt.Sprintf("scenes[%d]", i)

		if scene.SceneNumber != i+1 {
			add(prefix+".scene_number", CodeInvalidSequence,
				"scene_number %d must be %d", scene.SceneNumber, i+1)
		}

		narration := strings.TrimSpace(scene.Narration)
		if n := utf8.RuneCountInString(narration); n < MinNarrationChars {
			add(prefix+".narration", lengthCode(n, MinNarrationChars, -1),
				"narration length %d is below the %d character minimum", n, MinNarrationChars)
		}
		sceneWords := len(strings.Fields(narration))
		totalWords += sceneWords
		if sceneWords > MaxSceneWords {
			add(prefix+".narration", CodeSceneNarrationTooLong,
				"narration has %d spoken words, exceeding the %d word maximum per scene",
				sceneWords, MaxSceneWords)
		}

		visual := strings.TrimSpace(scene.VisualPrompt)
		if n := utf8.RuneCountInString(visual); n < MinVisualPromptChars {
			add(prefix+".visual_prompt", lengthCode(n, MinVisualPromptChars, -1),
				"visual_prompt length %d is below the %d character minimum", n, MinVisualPromptChars)
		}

		broll := strings.TrimSpace(scene.BRollSearchQuery)
		if n := utf8.RuneCountInString(broll); n < MinBRollQueryChars {
			add(prefix+".broll_search_query", lengthCode(n, MinBRollQueryChars, -1),
				"broll_search_query length %d is below the %d character minimum", n, MinBRollQueryChars)
		}

		if scene.DurationSec < MinSceneDurationSec || scene.DurationSec > MaxSceneDurationSec {
			add(prefix+".duration_sec", CodeInvalidRange,
				"duration_sec %d is outside [%d, %d] seconds",
				scene.DurationSec, MinSceneDurationSec, MaxSceneDurationSec)
		}
	}

	// Rule 6: scene 1 must open with the hook.
	if len(s.Scenes) > 0 && hook != "" {
		narration := strings.TrimSpace(s.Scenes[0].Narration)
		if narration != "" && !hookAlignsWithNarration(hook, narration) {
			add("scenes[0].narration", CodeHookMismatch,
				"scene 1 narration must open with the hook %q", hook)
		}
	}

	// Rule 7: total runtime window and spoken word budget.
	if total := s.TotalDurationSec(); total < MinTotalDurationSec || total > MaxTotalDurationSec {
		add("scenes", CodeInvalidRange,
			"total duration %ds is outside [%d, %d] seconds",
			total, MinTotalDurationSec, MaxTotalDurationSec)
	}
	if totalWords > MaxTotalWords {
		add("scenes", CodeTotalNarrationTooLong,
			"total narration has %d spoken words, exceeding the %d word maximum",
			totalWords, MaxTotalWords)
	}

	// Rule 8: tags, including the mandatory #Shorts entry.
	if len(s.Tags) == 0 {
		add("tags", CodeCountTooSmall, "at least one tag including %s is required", ShortsTag)
	} else {
		hasShorts := false
		for i, tag := range s.Tags {
			trimmed := strings.TrimSpace(tag)
			if trimmed == "" {
				add(fmt.Sprintf("tags[%d]", i), CodeMissing, "tag must not be empty")
				continue
			}
			if strings.EqualFold(trimmed, ShortsTag) {
				hasShorts = true
			}
		}
		if !hasShorts {
			add("tags", CodeMissingShortsTag, "tags must include %s", ShortsTag)
		}
	}

	// Rule 9: description presence.
	if strings.TrimSpace(s.Description) == "" {
		add("description", CodeMissing, "description is required")
	}

	// Rule 10: thumbnail prompt substance.
	thumbnail := strings.TrimSpace(s.ThumbnailPrompt)
	if n := utf8.RuneCountInString(thumbnail); n < MinVisualPromptChars {
		add("thumbnail_prompt", lengthCode(n, MinVisualPromptChars, -1),
			"thumbnail_prompt length %d is below the %d character minimum", n, MinVisualPromptChars)
	}

	if len(issues) == 0 {
		return nil
	}
	return &ValidationError{Issues: issues}
}

// FullNarration renders the continuous spoken text of the script.
//
// Pre-conditions:
//   - s may be nil; no prior Normalize call is required since each narration is
//     trimmed here.
//
// Post-conditions:
//   - A nil receiver yields the empty string; otherwise the result joins the
//     trimmed, non-empty Scene.Narration values of s.Scenes in slice order with
//     a single space and never emits leading, trailing or doubled spaces.
//   - The function is pure and safe for concurrent use.
func (s *ShortScript) FullNarration() string {
	if s == nil {
		return ""
	}

	parts := make([]string, 0, len(s.Scenes))
	for _, scene := range s.Scenes {
		if narration := strings.TrimSpace(scene.Narration); narration != "" {
			parts = append(parts, narration)
		}
	}
	return strings.Join(parts, " ")
}

// hookAlignsWithNarration reports whether scene 1's narration opens with the
// hook, tolerating case, collapsed internal whitespace and a hook that carries
// trailing sentence punctuation the narration omitted.
//
// Pre-conditions:
//   - hook and narration are caller-trimmed, non-empty strings; neither is
//     mutated.
//
// Post-conditions:
//   - True is returned when the whitespace-collapsed, lowercased narration
//     starts with the whitespace-collapsed, lowercased hook verbatim, or when
//     it starts with the hook after stripping a trailing run of '.', '!' or '?'
//     and the following rune is end-of-string, whitespace or punctuation.
//   - False is returned otherwise. The comparison is pure and locale
//     independent.
func hookAlignsWithNarration(hook, narration string) bool {
	normalizedHook := normalizePhrase(hook)
	normalizedNarration := normalizePhrase(narration)
	if normalizedHook == "" || normalizedNarration == "" {
		return true
	}
	if strings.HasPrefix(normalizedNarration, normalizedHook) {
		return true
	}

	stripped := strings.TrimRight(normalizedHook, hookTrailingPunctuation)
	if stripped == "" || stripped == normalizedHook {
		return false
	}
	if !strings.HasPrefix(normalizedNarration, stripped) {
		return false
	}

	remainder := normalizedNarration[len(stripped):]
	if remainder == "" {
		return true
	}
	next, _ := utf8.DecodeRuneInString(remainder)
	return unicode.IsSpace(next) || strings.ContainsRune(hookTrailingPunctuation, next)
}

// normalizePhrase lowercases s and collapses every run of whitespace to a
// single space, producing a comparable phrase form.
//
// Pre-conditions:
//   - s is any valid Go string, possibly empty or all whitespace.
//
// Post-conditions:
//   - The result has no leading or trailing whitespace, contains no two
//     adjacent whitespace runes, and is the lowercased concatenation of
//     strings.Fields(s) joined by one space.
func normalizePhrase(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}

// lengthCode selects the code that best describes an out-of-range rune length,
// keeping "missing" reserved for genuinely empty values.
//
// Pre-conditions:
//   - n is the observed trimmed rune length; lowerBound is the inclusive
//     minimum; upperBound is the inclusive maximum, or a negative value when
//     the validated field has no upper bound.
//
// Post-conditions:
//   - The result is CodeMissing when n <= 0, CodeTooLong when n exceeds a
//     non-negative upperBound, and CodeTooShort otherwise.
func lengthCode(n, lowerBound, upperBound int) string {
	switch {
	case n <= 0:
		return CodeMissing
	case upperBound >= 0 && n > upperBound:
		return CodeTooLong
	default:
		return CodeTooShort
	}
}
