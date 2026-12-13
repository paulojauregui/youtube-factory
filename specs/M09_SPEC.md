# Milestone M09 Specification: Qwen3.8 Script Generator & Schema Validator

**Target Worktree:** `/tmp/agy-worktrees/youtube-factory-M09`
**Branch:** current checked-out worktree branch (`agy-wt/M09`)
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/script/schema.go`
- `internal/script/generator.go`
- `internal/script/generator_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/script && go vet ./internal/script/... && go test -v -race ./internal/script/...
```

---

## 1. Module & Dependency Contract

- Module path: `github.com/paulojauregui/youtube-factory` (`go 1.27`).
- Do NOT modify `go.mod` or `go.sum`; zero new external dependencies are required.
- Only import Go standard library packages and `github.com/paulojauregui/youtube-factory/internal/config` (`config.VLLMConfig`, `config.BrandTokens`).
- Zero external test/mock libraries (`testify`, `gomock`, etc. are prohibited); use pure Go `testing` and `net/http/httptest`.

---

## 2. General Engineering Invariants

1. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, constructor, function, and method in `internal/script` MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
2. **Zero Emojis:** No emojis anywhere in source code, comments, prompt templates, error messages, or tests.
3. **Secret Hygiene:** Optional API key passed via `WithAPIKey` MUST never appear in error messages, logs, or formatted strings (`UpstreamError.Error()`, etc.).
4. **Concurrency Safety:** `*Generator` is immutable after construction and safe for concurrent `Generate` calls across goroutines.

---

## 3. Schema & Validation Contract (`internal/script/schema.go`)

### 3.1 Constants
```go
const (
	CurrentSchemaVersion = 1

	MinTitleChars = 3
	MaxTitleChars = 100

	MinScenes = 5
	MaxScenes = 10

	MinTotalDurationSec = 30
	MaxTotalDurationSec = 60

	MinSceneDurationSec = 3
	MaxSceneDurationSec = 10

	MaxHookDurationSec = 3.0
	HookWordsPerSecond = 3.0
	MaxHookChars       = 90

	MinNarrationChars    = 5
	MinVisualPromptChars = 10
	MinBRollQueryChars   = 2

	ShortsTag = "#Shorts"
)
```

### 3.2 Sentinel Error & Validation Types
```go
var ErrInvalidScript = errors.New("script: invalid short script")
```
- `ValidationIssue`:
  ```go
  type ValidationIssue struct {
  	Field   string `json:"field"`
  	Code    string `json:"code"`
  	Message string `json:"message"`
  }
  ```
- `ValidationError`:
  ```go
  type ValidationError struct {
  	Issues []ValidationIssue
  }
  ```
  - `(e *ValidationError) Error() string`: deterministic summary listing all issues (`field [code]: message`) without leaking any secret data. Handles nil receiver or empty issues cleanly.
  - `(e *ValidationError) Unwrap() error`: returns `ErrInvalidScript` so `errors.Is(err, ErrInvalidScript)` is always `true`.

### 3.3 Core Data Types
- `Scene`:
  ```go
  type Scene struct {
  	SceneNumber      int    `json:"scene_number"`
  	Narration        string `json:"narration"`
  	VisualPrompt     string `json:"visual_prompt"`
  	BRollSearchQuery string `json:"broll_search_query"`
  	DurationSec      int    `json:"duration_sec"`
  }
  ```
- `ShortScript`:
  ```go
  type ShortScript struct {
  	Title           string  `json:"title"`
  	Hook            string  `json:"hook"`
  	Scenes          []Scene `json:"scenes"`
  	Tags            []string `json:"tags"`
  	Description     string  `json:"description"`
  	ThumbnailPrompt string  `json:"thumbnail_prompt"`
  	Niche           string  `json:"niche,omitempty"`
  	Model           string  `json:"model,omitempty"`
  	SchemaVersion   int     `json:"schema_version,omitempty"`
  }
  ```

### 3.4 Functions & Methods on `schema.go`
- `EstimateHookDurationSec(hook string) float64`:
  - Returns `float64(len(strings.Fields(hook))) / HookWordsPerSecond` (returns `0` for empty/whitespace-only strings).
- `(s *ShortScript) TotalDurationSec() int`:
  - Returns `0` when `s == nil`; otherwise returns the sum of `scene.DurationSec` across `s.Scenes`.
- `(s *ShortScript) Normalize()`:
  - Nil-safe (`if s == nil { return }`).
  - Trims surrounding whitespace on `Title`, `Hook`, `Description`, `ThumbnailPrompt`, `Niche`, `Model`, and each scene's `Narration`, `VisualPrompt`, and `BRollSearchQuery`.
  - Trims whitespace on every entry in `Tags`, drops empty entries, deduplicates tags case-insensitively preserving first-seen order, and canonicalizes any case-insensitive `#shorts` match to `ShortsTag` (`"#Shorts"`). MUST NOT invent a missing `#Shorts` tag (validation must still catch its absence).
  - Sets `SchemaVersion = CurrentSchemaVersion` when `s.SchemaVersion <= 0`.
- `(s *ShortScript) Validate() error`:
  - Collects ALL `ValidationIssue`s rather than failing on the first error, and returns `nil` when valid or `&ValidationError{Issues: issues}` otherwise.
  - Validation rules:
    1. `s == nil`: append issue on field `"script"` and return immediately.
    2. `Title`: trimmed rune length (`utf8.RuneCountInString`) must be in `[MinTitleChars, MaxTitleChars]` (`[3, 100]`).
    3. `Hook`: trimmed string must be non-empty, rune length `<= MaxHookChars` (`90`), and `EstimateHookDurationSec(trimmedHook) <= MaxHookDurationSec` (`3.0`, i.e. `<= 9` words).
    4. `Scenes`: `len(s.Scenes)` must be in `[MinScenes, MaxScenes]` (`[5, 10]`).
    5. Per-scene checks (`i` from `0` to `len(s.Scenes)-1`, field prefix `fmt.Sprintf("scenes[%d]", i)`):
       - `SceneNumber == i + 1` (1-indexed sequential).
       - `Narration`: trimmed rune length `>= MinNarrationChars` (`5`).
       - `VisualPrompt`: trimmed rune length `>= MinVisualPromptChars` (`10`) and non-empty.
       - `BRollSearchQuery`: trimmed rune length `>= MinBRollQueryChars` (`2`) and non-empty.
       - `DurationSec`: in `[MinSceneDurationSec, MaxSceneDurationSec]` (`[3, 10]`).
    6. Scene 1 hook alignment: when `len(s.Scenes) > 0` and both trimmed `Hook` and trimmed `Scenes[0].Narration` are non-empty, normalize both by collapsing internal whitespace runs to single spaces and lowercasing; strip optional trailing punctuation (`.`, `!`, `?`) from the normalized hook only if needed at the prefix boundary so a minor trailing punctuation difference does not false-fail, and require Scene 1's normalized narration to start with the normalized hook (when trailing punctuation is stripped from hook, verify next rune in narration is end-of-string, whitespace, or punctuation).
    7. Total duration: `s.TotalDurationSec()` must be in `[MinTotalDurationSec, MaxTotalDurationSec]` (`[30, 60]`).
    8. `Tags`: must be non-empty, every tag must be non-empty after trim, and at least one trimmed tag must match `ShortsTag` (`"#Shorts"`) case-insensitively.
    9. `Description`: trimmed string must be non-empty.
    10. `ThumbnailPrompt`: trimmed rune length `>= MinVisualPromptChars` (`10`).
- `(s *ShortScript) FullNarration() string`:
  - Returns `""` when `s == nil`. Joins trimmed non-empty `Scene.Narration` values with a single space `" "`.

---

## 4. Script Generator & Prompts Contract (`internal/script/generator.go`)

### 4.1 Constants & Sentinel Errors
```go
const (
	DefaultVLLMURL            = "http://vllm-dgx.ai-infra.svc.cluster.local:8000"
	DefaultVLLMModel          = "nvidia/Qwen3.8-Flash-Next-FP4-Local"
	DefaultTemperature        = 0.35
	DefaultMaxTokens          = 1400
	DefaultMaxRepairAttempts  = 2
	DefaultMaxResponseBytes   = int64(1 << 20)
	ChatCompletionsPath       = "/v1/chat/completions"
)
```
Sentinel errors:
```go
var (
	ErrInvalidInput     = errors.New("script: invalid generator input")
	ErrUnsupportedNiche = errors.New("script: unsupported niche")
	ErrJSONExtraction   = errors.New("script: failed to extract JSON object")
	ErrUpstreamStatus   = errors.New("script: upstream vLLM returned non-2xx status")
	ErrEmptyResponse    = errors.New("script: upstream vLLM returned empty response")
	ErrExhaustedRetries = errors.New("script: exhausted JSON/schema repair retries")
)
```
`UpstreamError`:
```go
type UpstreamError struct {
	StatusCode  int
	BodySnippet string
}
```
- `(e *UpstreamError) Error() string`: formats status code and truncated `BodySnippet` (never contains secrets/API keys).
- `(e *UpstreamError) Unwrap() error`: returns `ErrUpstreamStatus`.

### 4.2 Niches & Prompt Templates
Canonical `Niche` constants aligned 1:1 with `config/channels.yaml`:
```go
type Niche string

const (
	NicheHistory      Niche = "history"
	NicheTechNews     Niche = "tech-news"
	NicheStockMarket  Niche = "stock-market"
	NicheCelebrity    Niche = "celebrity"
	NichePoliticsLaws Niche = "politics-laws"
	NicheScience      Niche = "science"
	NicheTrueCrime    Niche = "true-crime"
)
```
- `SupportedNiches() []Niche`: returns a fresh slice of all 7 canonical `Niche` values in deterministic order.
- `NormalizeNiche(raw string) (Niche, error)`:
  - Trims, lowercases, and maps canonical values plus Task 7 aliases:
    - `"history"` -> `NicheHistory`
    - `"tech-news"`, `"tech_news"` -> `NicheTechNews`
    - `"stock-market"`, `"stock_market"`, `"finance"` -> `NicheStockMarket`
    - `"celebrity"`, `"celebrity_gossip"`, `"celebrity-gossip"` -> `NicheCelebrity`
    - `"politics-laws"`, `"politics_laws"` -> `NichePoliticsLaws`
    - `"science"` -> `NicheScience`
    - `"true-crime"`, `"true_crime"` -> `NicheTrueCrime`
  - Returns `ErrUnsupportedNiche` for any other value.
- `NicheDirective(niche Niche) (string, error)`:
  - Resolves via `NormalizeNiche(string(niche))` and returns the niche-specific directive (matching `RESEARCH_REPORT.md` Task 7, zero emojis).
- `SystemPrompt() string`:
  - Instructs Qwen3.8 to output ONLY valid RFC 8259 JSON (no markdown fences, no commentary) matching `ShortScript` (`title`, `hook`, `scenes`, `tags`, `description`, `thumbnail_prompt`).
  - Explicitly states:
    - 5 to 10 scenes (`3..10s` each), total duration 30 to 60 seconds (targeting 35 to 50 seconds).
    - `hook` must be <= 3 seconds (<= 9 spoken words) and must open `scenes[0].narration` verbatim.
    - Non-empty `visual_prompt` and `broll_search_query` on every scene, with visual variety across scenes.
    - `tags` must include `#Shorts`.
    - 9:16 `1080x1920` YouTube Shorts safe-zone composition for `visual_prompt` and `thumbnail_prompt`: keep focal subjects and text out of the top chrome (`y: 0..220px`), bottom chrome (`y: 1500..1920px`), right engagement rail (`x: 900..1080px, y: 860..1500px`), and left overscan (`x: 0..72px`).
    - End the final scene narration with a rhetorical loop back to the opening hook.
- `BuildUserPrompt(req GenerateRequest, niche Niche) string`:
  - Includes niche, `NicheDirective(niche)`, `req.Topic`, `req.Summary`, and when `req.BrandTokens != nil`, injects non-empty `FluxStyleAnchor`, `WanMotionProfile`, and `SeriesBadgeLabel` so visual/thumbnail prompts match channel branding.

### 4.3 JSON Extraction (`ExtractJSONObject`)
- `ExtractJSONObject(raw string) ([]byte, error)`:
  - Strips any ``"<" + "think>"`...`"</" + "think>"`` blocks (case-insensitive tag match) as defense-in-depth.
  - Trims whitespace and unwraps markdown code fences (` ```json ... ``` ` or ` ``` ... ``` `) if present.
  - Scans for a balanced top-level `{ ... }` JSON object using a JSON-string-aware state machine (tracks `inString` and backslash escapes `\"`, `\\` so braces inside JSON string values do not corrupt depth counting).
  - Validates the candidate slice with `json.Valid(candidate)`.
  - Returns the valid JSON bytes or an error wrapping `ErrJSONExtraction`.

### 4.4 Generator Configuration, Options & Execution
- `GenerateRequest`:
  ```go
  type GenerateRequest struct {
  	Topic       string
  	Summary     string
  	Niche       string
  	BrandTokens *config.BrandTokens
  }
  ```
- `Option`:
  ```go
  type Option func(*generatorOptions)
  ```
  - `WithHTTPClient(hc *http.Client) Option` (ignores `nil`)
  - `WithAPIKey(key string) Option`
  - `WithMaxRepairAttempts(n int) Option` (stores `n`; validated in `NewGenerator` to reject `< 0`)
  - `WithTemperature(t float64) Option` (validated in `NewGenerator` to `[0.0, 2.0]`)
  - `WithMaxTokens(n int) Option` (validated in `NewGenerator` to `> 0`)
  - `WithMaxResponseBytes(n int64) Option` (validated in `NewGenerator` to `> 0`)
- `NewGenerator(cfg config.VLLMConfig, opts ...Option) (*Generator, error)`:
  - Validates `cfg.URL` (`http` or `https` URL with non-empty host) and `cfg.Model` (non-empty after trim).
  - Resolves endpoint URL cleanly: if path does not end with `/v1/chat/completions`, appends `/v1/chat/completions` cleanly (handling trailing slashes and preserving `/v1` if URL already ends in `/v1`).
  - Validates options (`temperature` in `[0.0, 2.0]`, `maxTokens > 0`, `maxRepairAttempts >= 0`, `maxResponseBytes > 0`).
  - Default `*http.Client`: cloned/configured `*http.Transport` with `DialContext` timeout `2s`, `TLSHandshakeTimeout: 5s`, `ResponseHeaderTimeout: 60s`, `IdleConnTimeout: 90s`, and `Timeout: 75s`.
- `(g *Generator) Endpoint() string`
- `(g *Generator) Model() string`
- `(g *Generator) Generate(ctx context.Context, req GenerateRequest) (*ShortScript, error)`:
  - Rejects `ctx == nil` (`ErrInvalidInput`), blank `req.Topic` or blank `req.Summary` (`ErrInvalidInput`), and unknown `req.Niche` (`ErrUnsupportedNiche`).
  - Builds initial conversation `[system, user]` using `SystemPrompt()` and `BuildUserPrompt(req, niche)`.
  - Sends OpenAI-compatible POST JSON payload:
    ```json
    {
      "model": "<g.model>",
      "messages": [...],
      "temperature": 0.35,
      "max_tokens": 1400,
      "chat_template_kwargs": {"enable_thinking": false}
    }
    ```
  - Sets `Content-Type: application/json`, `Accept: application/json`, and when `apiKey != ""` sets `Authorization: Bearer <apiKey>`.
  - Reads response body up to `g.maxResponseBytes + 1` bytes; if exceeded, returns error without retrying.
  - Non-2xx status returns `*UpstreamError` immediately (no repair retry on HTTP errors).
  - Context cancellation or transport error returns immediately.
  - Empty `choices` or empty assistant `content` returns `ErrEmptyResponse` immediately.
  - Extracts JSON via `ExtractJSONObject`, unmarshals into `ShortScript`, calls `script.Normalize()` and `script.Validate()`.
  - If extraction, JSON unmarshal, or `Validate()` fails:
    - If `attempt < g.maxRepairAttempts`, appends assistant message (truncated to `<= 4096` bytes if oversized) + targeted repair user prompt listing exact JSON parse error or every `ValidationIssue`, and retries.
    - When attempts are exhausted, returns `fmt.Errorf("%w: %w", ErrExhaustedRetries, lastErr)` (Wait: use `errors.Join(ErrExhaustedRetries, lastErr)` or `%w`? Go 1.20+ supports multiple `%w` in `fmt.Errorf("%w: %w", ErrExhaustedRetries, lastErr)` so `errors.Is(err, ErrExhaustedRetries)` AND `errors.Is(err, ErrInvalidScript)` / `errors.Is(err, ErrJSONExtraction)` both work!).
  - On success, sets `script.Niche = string(niche)`, `script.Model = g.model`, `script.SchemaVersion = CurrentSchemaVersion`, and returns `&script, nil`.

---

## 5. Test Coverage Contract (`internal/script/generator_test.go`)

Pure Go `testing` + `net/http/httptest` covering:
1. `ShortScript.Validate` boundary tests:
   - Valid scripts at `30s` (5 scenes x 6s) and `60s` (10 scenes x 6s).
   - Reject `< 30s` (e.g. 29s) and `> 60s` (e.g. 61s).
   - Reject `< 5` scenes (4 scenes) and `> 10` scenes (11 scenes).
   - Hook `<= 3s` (9 words) valid vs `> 3s` (10 words) rejected; hook `> 90` chars rejected; empty hook rejected.
   - Scene 1 hook prefix mismatch rejected; whitespace/case-insensitive match accepted.
   - Non-sequential `scene_number` rejected.
   - Per-scene duration `< 3` or `> 10` rejected.
   - Empty or too-short `visual_prompt`, `broll_search_query`, `narration`, `title`, `description`, `thumbnail_prompt` rejected.
   - Missing `#Shorts` tag rejected; lowercase `#shorts` normalized to `#Shorts` by `Normalize()` and accepted.
   - Multi-issue aggregation in `ValidationError` and `errors.Is(err, ErrInvalidScript)`.
   - Nil receiver safety on `Validate()`, `Normalize()`, `TotalDurationSec()`, `FullNarration()`.
2. Niche & prompt tests:
   - `SupportedNiches()` returns 7 niches; `NormalizeNiche` maps all 7 canonical names and aliases (`tech_news`, `finance`, `celebrity_gossip`, `politics_laws`, `true_crime`); invalid niche returns `ErrUnsupportedNiche`.
   - `BuildUserPrompt` injects `BrandTokens` (`FluxStyleAnchor`, `WanMotionProfile`, `SeriesBadgeLabel`).
   - `SystemPrompt()` documents safe-zone, JSON schema, and `#Shorts` rules.
3. `ExtractJSONObject` tests:
   - Raw JSON, markdown ```json fences, ``"<" + "think>"`...`"</" + "think>"`` prefix, leading/trailing prose, braces inside quoted strings, and invalid/missing JSON returning `ErrJSONExtraction`.
4. `Generator.Generate` tests via `httptest.NewServer`:
   - Verifies request path `/v1/chat/completions`, `model`, `"chat_template_kwargs": {"enable_thinking": false}`, `Authorization: Bearer ...` header, and endpoint normalization (`/v1` vs root URL vs full path).
   - Malformed JSON on attempt 1 -> repair prompt sent -> valid JSON on attempt 2 succeeds.
   - Schema violation (e.g., 25s total duration or missing `#Shorts`) on attempt 1 -> repair prompt includes validation issues -> valid script on attempt 2 succeeds.
   - Retry exhaustion returns error matching both `ErrExhaustedRetries` and underlying error (`ErrInvalidScript` / `ErrJSONExtraction`).
   - Non-2xx (500 / 429) fails immediately with `*UpstreamError` (`errors.Is(err, ErrUpstreamStatus)`) and never leaks API key in error text.
   - Empty choices/content fails with `ErrEmptyResponse`.
   - Context cancellation fails promptly.
   - Constructor validation errors (`NewGenerator`).
   - Concurrent `Generate` calls under `-race`.
