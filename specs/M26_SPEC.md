# Milestone M26 Specification: Pre-Video Gate, Scene Regen Drawer & Word-Sync ASS Tape

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M26`
**Branch:** `agy-wt/M26`
**Primary Owner:** `@spark-coder` + `@ux-architect`
**Target Files:**
- Slice 1: `internal/web/ass_tape.go`, `internal/web/ass_tape_test.go`
- Slice 2: `internal/web/signal_types.go`
- Slice 3: `internal/web/templates/inspector_panels.html`, `internal/web/handlers_signals.go`, `internal/web/handlers_signals_test.go`

**Exit-Criteria Verification Command:**
```bash
test -z "$(gofmt -l internal/web)" && go test -v -race -run "TestASSTape|TestSignalHandlers" ./internal/web/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package web` under `internal/web/`.
2. **Module & Dependencies:** `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`.
3. **Strictly Untouched Files:** Do NOT modify `go.mod`, `go.sum`, `internal/web/assets.go`, `internal/web/assets_test.go`, `internal/web/templates/base.html`, `internal/web/templates_base_test.go`, `internal/web/templates/detail.html`, `internal/web/detail_viewmodel.go`, `internal/web/detail_viewmodel_test.go`, `internal/web/handlers_detail.go`, `internal/web/handlers_detail_test.go`, `internal/web/range_proxy.go`, `internal/web/range_proxy_test.go`, `internal/web/handlers_queue.go`, `internal/web/queue_clock.go`, `internal/web/queue_filters.go`, `internal/web/templates/queue.html`, `internal/web/handlers_queue_test.go`, `internal/web/static/css/tokens.css`, or `internal/web/static/css/components.css`.
4. **Responsibility-Based Modularity (LOC Budgets):**
   - Source Go files (`ass_tape.go`, `signal_types.go`, `handlers_signals.go`): `150-350` LOC target, `450` LOC hard ceiling.
   - Test Go files (`ass_tape_test.go`, `handlers_signals_test.go`): `<= 400` LOC target.
5. **Reused Upstream Package Primitives (Zero Redeclaration):**
   - `internal/web/assets.go`: `TemplatesFS() (fs.FS, error)`, `StrictCSPHeader`.
   - `internal/web/range_proxy.go`: `SessionAuthenticator` (`IsAuthenticated(r *http.Request) bool`).
   - `internal/web/detail_viewmodel.go`: `DetailSceneView`, `ReasonCodeOption`, `DefaultReasonCodeOptions() []ReasonCodeOption`.
   - `internal/composite/safezone.go` & `internal/composite/safezone_ass.go`: `FrameWidth` (`1080`), `FrameHeight` (`1920`), `RequiredASSAlignment` (`2`), `MinASSMarginL` (`180`), `MinASSMarginR` (`180`), `MinASSMarginV` (`480`), `MaxASSLinesPerEvent` (`2`), `SoftMaxASSLineChars` (`16`), `HardMaxASSLineChars` (`18`), `ErrSafeZoneViolation`, `ValidateASS(content string) (*ASSReport, error)`.
   - `internal/db/store.go`: `Run`, `RunState` (`RunStateAwaitingScriptGate`, `RunStateReadyForVideoWindow`, `RunStateAwaitingFinalReview`, `RunStateQuotaDeferred`, `RunStatePublishedManual`, `RunStateRejected`), `ReasonCode` (`ReasonHallucination`, `ReasonVisualArtifact`, `ReasonSubtitleDesync`, `ReasonAudioIssue`, `ReasonPolicyRisk`, `ReasonLowHook`, `ReasonOther`, `(ReasonCode).Valid() bool`), `ReviewDecision`, `ErrNotFound`.
   - `internal/notify/telegram.go`: `Gate` (`GateScript = "script"`, `GateFinal = "final"`), `DecisionApproved = "APPROVED"`, `DecisionRejected = "REJECTED"`.
   - `internal/workflows/activities.go`:
     - Signal names: `SignalApproveScript`, `SignalApprovePublish`, `SignalRejectShort`, `SignalRegenerateScene`, `SignalReburnSubtitles`, `SignalMarkManuallyUploaded`.
     - `RegenScope`: `RegenScopeKeyframeOnly = "keyframe_only"`, `RegenScopeSwapStock = "swap_stock"`, `RegenScopeClipOnly = "clip_only"`, `RegenScopeKeyframeAndClip = "keyframe_and_clip"`, `(RegenScope).Valid() bool`.
     - Payloads: `ApproveScriptSignalPayload`, `ApprovePublishSignalPayload`, `RejectShortSignalPayload`, `RegenerateSceneSignalPayload`, `ReburnSubtitlesSignalPayload`, `MarkManuallyUploadedSignalPayload`.
6. **Design by Contract (DbC):** Every exported and unexported type, const/var block, function, and method in all Go files MUST include structured Go doc comments containing `Pre-conditions:` and `Post-conditions:`. `internal/web/templates/inspector_panels.html` MUST carry a `{{/* ... */}}` header comment documenting `Pre-conditions:` and `Post-conditions:`.
7. **Zero Emojis:** Prohibited everywhere in specs, HTML, Go comments, error messages, and tests.
8. **Strict CSP & Token Enforcement (`TestTokenEnforcement`):**
   - Zero raw hex color literals matching `#[0-9a-fA-F]{3,8}\b` in `inspector_panels.html` (avoid `#` followed by 3-8 hex chars anywhere, including fragment hrefs or IDs).
   - Zero functional colors (`rgb(`, `rgba(`, `hsl(`, `hsla(`, `oklch(`, `oklab(`, `lab(`, `lch(`, `color(`).
   - Zero inline `style="..."` attributes, zero inline `<script>` tags, zero `http://` or `https://` URLs, and zero `xmlns="http://www.w3.org/2000/svg"` attributes.

---

## 2. Slice 1: Pure Word-Sync `.ass` / `word_timings.json` Cue Parser, Validation & Tape Presenter (`internal/web/ass_tape.go` + `internal/web/ass_tape_test.go`)

### 2.1 Constants & Sentinel Errors

```go
const (
	MaxASSTapeWords      = 2000
	MaxASSChunkWords     = 4
	DefaultASSFontFamily = "Outfit"
	DefaultASSFontSize   = 64
)

var (
	ErrASSTapeInvalid  = errors.New("web: invalid ass tape payload")
	ErrASSTapeSafeZone = errors.New("web: ass subtitle safe-zone violation")
)
```

### 2.2 Domain Types

- `WordTiming`: mirrors `ml/aligner/src/yt_aligner/ass_writer.py` `WordTiming`:
  - `Index int` (`json:"index"`)
  - `SceneNumber int` (`json:"scene_number"`)
  - `Word string` (`json:"word"`)
  - `Start float64` (`json:"start"`)
  - `End float64` (`json:"end"`)
  - `Score float64` (`json:"score"`)
  - `Interpolated bool` (`json:"interpolated"`)
- `WordTimingsDocument`:
  - `SchemaVersion int` (`json:"schema_version"`)
  - `Language string` (`json:"language"`)
  - `AudioDurationSec float64` (`json:"audio_duration_sec"`)
  - `Model string` (`json:"model"`)
  - `Words []WordTiming` (`json:"words"`)
- `WordLexicalEdit`:
  - `Index int` (`json:"index"`)
  - `Word string` (`json:"word"`)
- `ASSBrandStyle`:
  - `FontFamily string`
  - `FontSize int`
- `ASSTapeWord`:
  - `Index int`
  - `SceneNumber int`
  - `Word string`
  - `StartSec float64`
  - `EndSec float64`
  - `StartAttr string`
  - `EndAttr string`
  - `StartFormatted string`
  - `Active bool`
  - `Interpolated bool`
- `ASSTapeCue`:
  - `CueNumber int`
  - `SceneNumber int`
  - `StartSec float64`
  - `EndSec float64`
  - `StartFormatted string`
  - `EndFormatted string`
  - `Text string`
  - `Words []ASSTapeWord`
- `ASSTapeView`:
  - `Available bool`
  - `Editable bool`
  - `DegradedMessage string`
  - `WordCount int`
  - `DurationFormatted string`
  - `Cues []ASSTapeCue`
  - `ActiveWordIndex int`

### 2.3 Functions & Invariants

1. `ParseWordTimingsJSON(raw []byte) (WordTimingsDocument, error)`:
   - Rejects empty/invalid JSON with `ErrASSTapeInvalid`.
   - Rejects `len(doc.Words) == 0` or `len(doc.Words) > MaxASSTapeWords`.
   - Rejects NaN/Inf/negative `AudioDurationSec`.
   - Validates each word: trimmed `Word` non-empty, contains no ASS control tokens (`{`, `}`, `\N`, `\n`, `\r`, `\t`, `\r` byte, `\n` byte, `\t` byte), `Start`/`End` finite and `>= 0`, `End >= Start`, and non-decreasing `Start` across consecutive words (`w[i].Start >= w[i-1].Start`).
   - Normalizes `SchemaVersion <= 0` to `1`.
2. `ParseASSCues(assText string) ([]ASSTapeCue, error)`:
   - Runs `composite.ValidateASS(assText)`. Wraps any `composite.ErrSafeZoneViolation` with `ErrASSTapeSafeZone` (`fmt.Errorf("%w: %w", ErrASSTapeSafeZone, err)`), other errors with `ErrASSTapeInvalid`.
   - Parses `[Events]` `Format:` (falling back to canonical ASS event columns) and `Dialogue:` lines.
   - Parses `Start` and `End` via `ParseASSTimestamp`, strips `{...}` override blocks, replaces `\N`/`\n` with spaces and collapses whitespace, returns ordered `[]ASSTapeCue` with 1-based `CueNumber`, `StartFormatted`, `EndFormatted`, `Text`.
3. `BuildASSTapeView(doc *WordTimingsDocument, activeAtSec float64, readOnly bool) ASSTapeView`:
   - For `doc == nil` or `len(doc.Words) == 0`: returns `ASSTapeView{Available: false, Editable: false, DegradedMessage: "Alignment metadata unavailable -- full script shown", ActiveWordIndex: -1}`.
   - Otherwise groups words into cues of up to `MaxASSChunkWords` words sharing the same `SceneNumber` and respecting line wrap `<= composite.SoftMaxASSLineChars` (`16` chars/line, max `composite.MaxASSLinesPerEvent` lines).
   - Formats `StartAttr` / `EndAttr` as decimal seconds (`strconv.FormatFloat(sec, 'f', 3, 64)`), `StartFormatted` / `EndFormatted` as `.tnum` `MM:SS.cc`, highlights `Active: idx == activeIdx` via `FindActiveWordIndex`, sets `Editable: !readOnly`, `WordCount: len(doc.Words)`, and `DurationFormatted`.
4. `FindActiveWordIndex(words []WordTiming, atSec float64) int`:
   - Returns `-1` when `len(words) == 0`, `math.IsNaN(atSec)`, `math.IsInf(atSec, 0)`, or `atSec < 0`.
   - Returns the matching word index where `w.Start <= atSec && atSec < w.End`.
   - For boundary equality on the final word (`atSec == words[last].End` with `words[last].End >= words[last].Start`), returns `last`; returns `-1` in inter-word gaps or past end.
5. `ApplyWordEdits(doc WordTimingsDocument, edits []WordLexicalEdit) (WordTimingsDocument, error)`:
   - Deep-copies `doc.Words` so input `doc.Words` is never mutated.
   - Maps each edit by `Index` (checking `0 <= edit.Index < len(out.Words)` or matching `WordTiming.Index`), validates trimmed `edit.Word` is non-empty and free of ASS control sequences (`{`, `}`, `\N`, `\n`, `\r`, `\t`, raw `\r`/`\n`/`\t`), else returns `ErrASSTapeInvalid`.
6. `RenderSafeZoneASS(doc WordTimingsDocument, style ASSBrandStyle) (string, error)`:
   - Rejects empty `doc.Words` or invalid word text/timings with `ErrASSTapeInvalid`.
   - Defaults empty `style.FontFamily` to `DefaultASSFontFamily` (`"Outfit"`) and `style.FontSize <= 0` to `DefaultASSFontSize` (`64`).
   - Emits `[Script Info]` (`PlayResX: 1080`, `PlayResY: 1920`, `WrapStyle: 2`), `[V4+ Styles]` (`Alignment=2`, `MarginL=180`, `MarginR=180`, `MarginV=480`, `Fontsize` bounded so 2 lines stay inside safe zone), and `[Events]` `Dialogue:` lines chunked to `<= 2` lines (`<= 16` chars/line soft wrap, hard cap `<= 18` chars/line).
   - Self-validates generated output via `composite.ValidateASS` before returning.
7. `FormatASSTimestamp(sec float64) string`:
   - Clamps `< 0` or NaN/Inf to `0:00:00.00`.
   - Rounds total centiseconds (`math.Round(sec * 100)`) before decomposing into hours, minutes, seconds, centiseconds so `59.995` rolls over cleanly to `0:01:00.00`.
8. `ParseASSTimestamp(raw string) (float64, error)`:
   - Parses `H:MM:SS.cc` (accepting 1-2 digit hours, 2-digit minutes `0..59`, 2-digit seconds `0..59`, and 2-3 fractional digits), rejecting negative or malformed inputs with `ErrASSTapeInvalid`.

---

## 3. Slice 2: Signal Payload Parsing & Validation Contracts (`internal/web/signal_types.go`)

### 3.1 Constants & Sentinel Errors

```go
const (
	SignalRouteApproveScript         = "/api/runs/{wf_id}/approve-script"
	SignalRouteApprovePublish        = "/api/runs/{wf_id}/approve-publish"
	SignalRouteReject                = "/api/runs/{wf_id}/reject"
	SignalRouteRegenScene            = "/api/runs/{wf_id}/regen-scene"
	SignalRouteRegenSceneAlias       = "/api/runs/{wf_id}/regenerate"
	SignalRouteReburnSubtitles       = "/api/runs/{wf_id}/reburn-subtitles"
	SignalRouteMarkManualUpload      = "/api/runs/{wf_id}/mark-manual-upload"
	SignalRouteMarkManualUploadAlias = "/api/runs/{wf_id}/manual-upload"

	DefaultUndoWindowSec    = 5
	MaxUndoWindowSec        = 30
	DefaultSignalReviewer   = "operator"
	DefaultSignalSource     = "dashboard"
	MaxSignalBodyBytes      = 1 << 20
	MaxSignalNotesRunes     = 1000
	MaxPromptOverrideRunes  = 1000
	MinStockCandidateIndex  = 1
	MaxStockCandidateIndex  = 3
	YouTubeVideoIDLen       = 11
)

var (
	ErrSignalInvalidInput = errors.New("web: invalid signal input")
	ErrSignalInvalidState = errors.New("web: run state does not accept signal")
	ErrSignalStaleGate    = errors.New("web: stale gate version")
	ErrSignalRunNotFound  = errors.New("web: signal target run not found")
	ErrSignalUnavailable  = errors.New("web: signal backend unavailable")
	ErrSignalInvalidConfig = errors.New("web: invalid signal handler config")
)
```

### 3.2 Request, Response & Panel DTOs

- All 6 Request structs support decoding both `application/json` and `application/x-www-form-urlencoded` (or `multipart/form-data`) form bodies:
  - `ApproveScriptRequest`: `Reviewer string`, `GateVersion int`, `Source string`, `DeferUndo bool`, `UndoWindowSec int`
  - `ApprovePublishRequest`: `Reviewer string`, `GateVersion int`, `Source string`, `DeferUndo bool`, `UndoWindowSec int`
  - `RejectShortRequest`: `Reviewer string`, `GateVersion int`, `Source string`, `ReasonCode db.ReasonCode`, `Notes string`, `DeferUndo bool`, `UndoWindowSec int`
  - `RegenerateSceneRequest`: `SceneNumber int`, `Scope workflows.RegenScope`, `PromptOverride string`, `StockCandidateIndex int`, `Reviewer string`, `GateVersion int`, `Notes string`
  - `ReburnSubtitlesRequest`: `WordTimingsJSON json.RawMessage`, `SubtitlesASS string`, `Edits []WordLexicalEdit`, `FontFamily string`, `FontSize int`, `Reviewer string`, `GateVersion int`, `Notes string`
  - `MarkManuallyUploadedRequest`: `VideoID string`, `Reviewer string`, `GateVersion int`, `Notes string`
- `SignalActionResult`:
  - `WorkflowID string` (`json:"workflow_id"`)
  - `SignalName string` (`json:"signal_name"`)
  - `Status string` (`json:"status"` — `"dispatched"` or `"undo_pending"`)
  - `NextState db.RunState` (`json:"next_state,omitempty"`)
  - `GateVersion int` (`json:"gate_version"`)
  - `UndoPending bool` (`json:"undo_pending"`)
  - `UndoWindowSec int` (`json:"undo_window_sec,omitempty"`)
  - `Message string` (`json:"message"`)
  - `Detail string` (`json:"detail,omitempty"`)
  - `VideoID string` (`json:"video_id,omitempty"`)
  - `SceneNumber int` (`json:"scene_number,omitempty"`)
  - `Scope workflows.RegenScope` (`json:"scope,omitempty"`)
- `RegenScopeOption`:
  - `Scope workflows.RegenScope`
  - `Label string`
  - `LatencyHint string`
  - `ComputeHint string`
  - `Allowed bool`
- `InspectorPanelsData`:
  - `WorkflowID string`
  - `ChannelSlug string`
  - `RunState db.RunState`
  - `GateStage string`
  - `GateVersion int`
  - `IsReadOnly bool`
  - `UndoWindowSec int`
  - `SelectedScene int`
  - `SceneCount int`
  - `Scenes []DetailSceneView`
  - `StockCandidateCount int`
  - `RegenScopes []RegenScopeOption`
  - `ReasonCodes []ReasonCodeOption`
  - `ASSTape ASSTapeView`
  - `WordTimingsJSON string`
  - `ApproveScriptEndpoint string`
  - `ApprovePublishEndpoint string`
  - `RejectEndpoint string`
  - `RegenSceneEndpoint string`
  - `ReburnSubtitlesEndpoint string`
  - `MarkManualUploadEndpoint string`
  - `Feedback *SignalActionResult`
  - `ErrorCode string`
  - `ErrorMessage string`

### 3.3 Parsing & Validation Functions

1. `ParseApproveScriptRequest(r *http.Request) (ApproveScriptRequest, error)`
2. `ParseApprovePublishRequest(r *http.Request) (ApprovePublishRequest, error)`
3. `ParseRejectShortRequest(r *http.Request) (RejectShortRequest, error)`
4. `ParseRegenerateSceneRequest(r *http.Request) (RegenerateSceneRequest, error)` — accepts `scene_number` or `scene` form/JSON keys.
5. `ParseReburnSubtitlesRequest(r *http.Request) (ReburnSubtitlesRequest, error)` — accepts JSON or form fields (`word_timings_json`, `subtitles_ass`, `edits`, `font_family`, `font_size`, `reviewer`, `gate_version`, `notes`).
6. `ParseMarkManuallyUploadedRequest(r *http.Request) (MarkManuallyUploadedRequest, error)` — accepts `video_id` or `video_url` form/JSON keys.
7. `ValidateApproveScript(req ApproveScriptRequest, run db.Run) (workflows.ApproveScriptSignalPayload, error)`:
   - Requires `run.State == db.RunStateAwaitingScriptGate` (else `ErrSignalInvalidState`).
   - Checks `req.GateVersion > 0 && req.GateVersion != run.GateVersion` -> `ErrSignalStaleGate`.
   - Checks `req.UndoWindowSec < 0 || req.UndoWindowSec > MaxUndoWindowSec` -> `ErrSignalInvalidInput`.
   - Defaults blank `Reviewer` to `DefaultSignalReviewer`, blank `Source` to `DefaultSignalSource`, `GateVersion <= 0` to `run.GateVersion`, `Gate` to `notify.GateScript`.
8. `ValidateApprovePublish(req ApprovePublishRequest, run db.Run) (workflows.ApprovePublishSignalPayload, error)`:
   - Requires `run.State == db.RunStateAwaitingFinalReview` (else `ErrSignalInvalidState`).
   - Checks `GateVersion` (`ErrSignalStaleGate`) and `UndoWindowSec` (`ErrSignalInvalidInput`), sets `Gate` to `notify.GateFinal`.
9. `ValidateRejectShort(req RejectShortRequest, run db.Run) (workflows.RejectShortSignalPayload, notify.Gate, error)`:
   - Requires `run.State == db.RunStateAwaitingScriptGate || run.State == db.RunStateAwaitingFinalReview` (else `ErrSignalInvalidState`).
   - Checks `GateVersion` (`ErrSignalStaleGate`), `UndoWindowSec` (`ErrSignalInvalidInput`), `req.ReasonCode.Valid()` (`ErrSignalInvalidInput`).
   - When `req.ReasonCode == db.ReasonOther`, requires non-empty trimmed `req.Notes`.
   - Enforces `utf8.RuneCountInString(notes) <= MaxSignalNotesRunes`.
10. `ValidateRegenerateScene(req RegenerateSceneRequest, run db.Run) (workflows.RegenerateSceneSignalPayload, error)`:
    - Requires `req.SceneNumber >= 1` and `req.Scope.Valid()` (`ErrSignalInvalidInput`), `GateVersion` match (`ErrSignalStaleGate`).
    - State gate: `RunStateAwaitingScriptGate` allows ONLY `RegenScopeKeyframeOnly` (other valid scopes return `ErrSignalInvalidState`); `RunStateAwaitingFinalReview` allows all 4 scopes; any other state returns `ErrSignalInvalidState`.
    - When `req.Scope == workflows.RegenScopeSwapStock`, requires `MinStockCandidateIndex <= req.StockCandidateIndex <= MaxStockCandidateIndex` (else `ErrSignalInvalidInput`).
    - Enforces `utf8.RuneCountInString(promptOverride) <= MaxPromptOverrideRunes` and `utf8.RuneCountInString(notes) <= MaxSignalNotesRunes`.
11. `ValidateReburnSubtitles(req ReburnSubtitlesRequest, run db.Run) (workflows.ReburnSubtitlesSignalPayload, error)`:
    - Requires `run.State == db.RunStateAwaitingFinalReview` (else `ErrSignalInvalidState`), `GateVersion` match (`ErrSignalStaleGate`).
    - Requires at least one of trimmed `req.WordTimingsJSON` or trimmed `req.SubtitlesASS` (`ErrSignalInvalidInput`).
    - When `WordTimingsJSON` is present: parses via `ParseWordTimingsJSON`, applies `req.Edits` via `ApplyWordEdits` if `len(req.Edits) > 0`, re-encodes normalized `UpdatedWordTimingsJSON`, and if `SubtitlesASS` is blank, renders safe-zone ASS via `RenderSafeZoneASS`.
    - When `SubtitlesASS` is present: validates via `composite.ValidateASS` (wrapping `ErrSafeZoneViolation` with `ErrASSTapeSafeZone`).
12. `ParseYouTubeVideoID(raw string) (string, error)`:
    - Extracts canonical 11-char `[A-Za-z0-9_-]{11}` from raw ID or `youtube.com/shorts/<id>`, `youtu.be/<id>`, `youtube.com/watch?v=<id>`, `youtube.com/embed/<id>` (accepting `www.` / `m.` prefixes); rejects non-YouTube hosts or malformed IDs with `ErrSignalInvalidInput`.
13. `ValidateMarkManuallyUploaded(req MarkManuallyUploadedRequest, run db.Run) (workflows.MarkManuallyUploadedSignalPayload, error)`:
    - Requires `run.State == db.RunStateAwaitingFinalReview || run.State == db.RunStateQuotaDeferred` (else `ErrSignalInvalidState`), checks `GateVersion` (`ErrSignalStaleGate`), parses `VideoID` via `ParseYouTubeVideoID`, enforces `MaxSignalNotesRunes`.
14. `BuildRegenScopeOptions(state db.RunState) []RegenScopeOption`:
    - Returns all 4 scopes (`swap_stock`, `keyframe_only`, `clip_only`, `keyframe_and_clip`) in display order with `Allowed` set (`keyframe_only` only in `AWAITING_SCRIPT_GATE`, all 4 in `AWAITING_FINAL_REVIEW`, none otherwise).

---

## 4. Slice 3: Declarative Inspector Panels & Signal Dispatch Handlers (`internal/web/templates/inspector_panels.html`, `internal/web/handlers_signals.go`, `internal/web/handlers_signals_test.go`)

### 4.1 `internal/web/templates/inspector_panels.html`

- Defines named templates: `"inspector_panels"`, `"pre_video_gate_panel"`, `"scene_regen_drawer"`, `"word_sync_ass_tape"`, `"signal_feedback_toast"`.
- Uses only existing `components.css` classes and semantic HTML5 (`<section>`, `<aside>`, `<form>`, `<fieldset>`, `<button>`, `<kbd>`).
- Zero raw hex colors (`#[0-9a-fA-F]{3,8}\b`), zero functional colors, zero `style=`, zero `<script>`, zero `http://`/`https://`, zero `xmlns=`, zero emojis.

### 4.2 `internal/web/handlers_signals.go`

- Interfaces:
  - `SignalRunStore`: `GetRun(ctx context.Context, workflowID string) (db.Run, error)` and `RecordReviewDecision(ctx context.Context, decision db.ReviewDecision) (db.ReviewDecision, error)`.
  - `WorkflowSignaler`: `SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, arg any) error`.
- Config & Constructor:
  - `SignalHandlerConfig`: `Store SignalRunStore`, `Signaler WorkflowSignaler`, `Auth SessionAuthenticator`, `Clock func() time.Time`.
  - `NewSignalHandler(cfg SignalHandlerConfig) (*SignalHandler, error)`: requires non-nil `Store` and `Signaler` (else `ErrSignalInvalidConfig`), parses `base.html` and `inspector_panels.html` from `TemplatesFS()`.
- `RegisterRoutes(mux *http.ServeMux)`:
  - Registers all 6 canonical routes (`SignalRouteApproveScript`, `SignalRouteApprovePublish`, `SignalRouteReject`, `SignalRouteRegenScene`, `SignalRouteReburnSubtitles`, `SignalRouteMarkManualUpload`) plus the 2 M25 alias routes (`SignalRouteRegenSceneAlias`, `SignalRouteMarkManualUploadAlias`).
- Handlers (`HandleApproveScript`, `HandleApprovePublish`, `HandleRejectShort`, `HandleRegenScene`, `HandleReburnSubtitles`, `HandleMarkManualUpload`):
  1. Write security headers (`StrictCSPHeader`, `nosniff`, `DENY`, `no-referrer`, `Cache-Control: no-store`).
  2. Enforce `POST` (`405 Method Not Allowed`, `Allow: POST`).
  3. Enforce `Auth.IsAuthenticated(r)` when `Auth != nil` (`401 Unauthorized`).
  4. Extract and validate `wf_id` (`400 Bad Request` on traversal, dots, percent escapes, control chars, or missing).
  5. Limit request body with `http.MaxBytesReader(w, r.Body, MaxSignalBodyBytes)` and parse payload (`400 Bad Request` on malformed input).
  6. Load run via `Store.GetRun` (`db.ErrNotFound`/`ErrSignalRunNotFound` -> `404`, `context.Canceled`/`DeadlineExceeded` -> `504`, other -> `503`).
  7. Run domain validation (`ErrSignalStaleGate` / `ErrSignalInvalidState` -> `409 Conflict`; `ErrSignalInvalidInput` / `ErrASSTapeInvalid` / `ErrASSTapeSafeZone` -> `400 Bad Request`).
  8. When `DeferUndo` is true on approve/reject, return `202 Accepted` with `Status: "undo_pending"`, `UndoPending: true`, `UndoWindowSec`, and DO NOT invoke `SignalWorkflow` or `RecordReviewDecision`.
  9. Otherwise call `Signaler.SignalWorkflow(ctx, wfID, "", signalName, payload)` (`context.Canceled`/`DeadlineExceeded` -> `504`, other -> `502 Bad Gateway`; never record decision on signaler error).
  10. For approve/reject signals, call `Store.RecordReviewDecision` (map failures to `503`/`504`).
  11. Return `200 OK` (or `202 Accepted` for undo): JSON for standard callers, or rendered `"signal_feedback_toast"` HTML fragment with `HX-Trigger: signalDispatched` (or `undoQueued`) when `HX-Request: true`.
