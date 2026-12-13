# Milestone M24 Specification: Review Queue Rail, PT Quota Strip & 5-State Partials

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M24`
**Branch:** `agy-wt/M24`
**Primary Owner:** `@spark-coder` + `@ux-architect`
**Target Files:**
- `internal/web/templates/queue.html`
- `internal/web/handlers_queue.go`
- `internal/web/handlers_queue_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/web && go test -v -race -run TestQueueHandler ./internal/web/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package web` under `internal/web/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`.
3. **Strictly Untouched Files:** Do NOT modify `go.mod`, `go.sum`, `internal/web/assets.go`, `internal/web/assets_test.go`, `internal/web/templates/base.html`, `internal/web/templates_base_test.go`, `internal/web/static/css/tokens.css`, or `internal/web/static/css/components.css`.
4. **Allowed Imports:** Go standard library (`bytes`, `context`, `encoding/json`, `errors`, `fmt`, `html/template`, `io`, `net/http`, `net/url`, `sort`, `strconv`, `strings`, `time`, `_ "time/tzdata"`) plus internal packages:
   - `github.com/paulojauregui/youtube-factory/internal/config`
   - `github.com/paulojauregui/youtube-factory/internal/db`
   - `github.com/paulojauregui/youtube-factory/internal/youtube`
5. **Reused Package Primitives:**
   - From `internal/web/assets.go`: `TemplatesFS()`, `SecurityHeadersMiddleware`, `StrictCSPHeader`.
   - From `internal/db/store.go`: `Run`, `RunState`, `RunStateAwaitingScriptGate`, `RunStateReadyForVideoWindow`, `RunStateAwaitingFinalReview`, `RunStateQuotaDeferred`, `RunStateUploading`, `RunStatePublished`, `RunStatePublishedManual`, `QuotaLedger`, `DRRCandidate`, `RankDRRCandidates`, `OAuthStatus`, `OAuthStatusExpired`, `DefaultDailyQuotaLimit`, `DefaultUploadQuotaCost`, `PacificTimezone`.
   - From `internal/config/config.go`: `TimeoutAction`, `TimeoutActionExpireAndArchive`, `TimeoutActionAutoAdvance`.
   - From `internal/youtube/quota.go`: `NextMidnightPT`, `NextDispatcherWindowPT`, `TimeUntilResetPT`, `DispatcherWindowOffset`.
6. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, `sync`, `strings`, `encoding/json`, and in-package test doubles implementing `QueueDataProvider` and `QueuePriorityUpdater`.
7. **Design by Contract (DbC):** Every exported and unexported type, constant block, sentinel error block, function, and method in `handlers_queue.go` and `handlers_queue_test.go` MUST include structured Go doc comments containing explicit `Pre-conditions:` and `Post-conditions:` sections. `internal/web/templates/queue.html` MUST carry a `{{/* ... */}}` header comment documenting `Pre-conditions:` and `Post-conditions:`.
8. **Zero Emojis:** Prohibited everywhere in specs, HTML, Go comments, error messages, tests, and commit messages.
9. **Strict CSP & Token Enforcement (`TestTokenEnforcement`):**
   - Zero raw hex color literals matching `#[0-9a-fA-F]{3,8}\b` in `queue.html` (avoid `#` followed by 3-8 hex digits anywhere in templates, including text such as `#001`, `#abc`, `#123`; write `Slot 1`..`Slot 6` and `Tomorrow Slot 1`..`Tomorrow Slot 6`).
   - Zero functional colors (`rgb(`, `rgba(`, `hsl(`, `hsla(`, `oklch(`, `oklab(`, `lab(`, `lch(`, `color(`).
   - Zero inline `style="..."` attributes and zero inline `<script>` tags.
   - Zero `http://` or `https://` URLs and zero `xmlns="http://www.w3.org/2000/svg"` on inline `<svg>` elements.

---

## 2. Constants, Sentinel Errors & State Enum (`internal/web/handlers_queue.go`)

### 2.1 Exported Constants

```go
const (
	DailyUploadSlotLimit       = 6
	BackpressureQueueThreshold = 18
	ExpiringWarningWindow      = 4 * time.Hour
	DefaultGPUWindowStartHour  = 0
	DefaultGPUWindowStartMin   = 30
	DefaultGPUWindowEndHour    = 5
	DefaultGPUWindowEndMin     = 45
	DefaultPriorityDelta       = 10
	MaxPriorityDeltaAbs        = 1000
	QueueRoute                 = "/review"
	QueueFragmentRoute         = "/review/fragment"
	RunPriorityRoutePattern    = "/api/runs/{wf_id}/priority"
)
```

### 2.2 Exported Sentinel Errors

```go
var (
	ErrQueueDBUnavailable       = errors.New("web: queue database unavailable")
	ErrQueueTemporalUnreachable = errors.New("web: queue temporal frontend unreachable")
	ErrQueueOAuthExpired        = errors.New("web: youtube channel oauth expired")
	ErrQueueRunNotFound         = errors.New("web: queue run not found")
	ErrQueueRunNotDeferred      = errors.New("web: run is not in QUOTA_DEFERRED state")
	ErrQueueInvalidInput        = errors.New("web: invalid queue request input")
)
```

### 2.3 Exported `QueueViewState` Enum

```go
type QueueViewState string

const (
	QueueStateEmpty    QueueViewState = "empty"
	QueueStateLoading  QueueViewState = "loading"
	QueueStateNominal  QueueViewState = "nominal"
	QueueStateDegraded QueueViewState = "degraded"
	QueueStateError    QueueViewState = "error"
)
```

---

## 3. Consumer Interfaces & Domain Types (`internal/web/handlers_queue.go`)

### 3.1 Request Filter & Data Provider Contracts

- `QueueFilter`:
  - `Channel string` (normalized lowercase slug; `""` or `"all"` means all channels)
  - `Gate string` (`""`, `"all"`, `"script"` / `"AWAITING_SCRIPT_GATE"`, `"final"` / `"AWAITING_FINAL_REVIEW"`)
  - `Provenance string` (`""`, `"all"`, `"pending"`, `"wan22_a14b"`, `"wan22_ti2v_5b"`, `"stock_fallback"`, `"mixed_degraded"`)
  - `Query string` (trimmed substring query matched case-insensitively against topic title, channel slug, workflow ID)
  - `ForceLoading bool` (true when `?state=loading` is present)

- `QueueRunRecord`:
  - `Run db.Run`
  - `TopicTitle string`
  - `ChannelSlug string`
  - `ChannelFontFamily string`
  - `ChannelTimeoutAction config.TimeoutAction`
  - `ChannelReservedSlots int`
  - `ChannelPriorityWeight int`
  - `ChannelPublishCadenceHours int`
  - `ChannelMaxDailyUploads int`
  - `UploadsToday int`
  - `Recent7DUploads int`
  - `ScheduledDispatchPT *time.Time`
  - `DescriptionPreview string`

- `ChannelBacklogEntry`:
  - `Slug string`
  - `Niche string`
  - `OAuthStatus db.OAuthStatus`
  - `QueuedCount int`
  - `SchedulePaused bool`
  - `ReservedDailySlots int`
  - `PriorityWeight int`
  - `PublishCadenceHours int`
  - `MaxDailyUploads int`

- `GPUWindowTelemetry`:
  - `Active bool`
  - `OverrideSet bool`
  - `FallbackActive bool`
  - `FallbackDetail string`
  - `RefreshDelayed bool`

- `QueueSnapshot`:
  - `Channels []ChannelBacklogEntry`
  - `Runs []QueueRunRecord`
  - `Quota db.QuotaLedger`
  - `DailyQuotaLimit int` (defaults to `db.DefaultDailyQuotaLimit` when `<= 0`)
  - `UploadQuotaCost int` (defaults to `db.DefaultUploadQuotaCost` when `<= 0`)
  - `GPU GPUWindowTelemetry`
  - `NextDiscoveryPT *time.Time`

- `PriorityUpdateRequest`:
  - `WorkflowID string`
  - `Delta *int`
  - `PriorityRank *int`

- `PriorityUpdateResult`:
  - `WorkflowID string`
  - `PriorityRank int`

- `QueueDataProvider` interface:
  ```go
  type QueueDataProvider interface {
      LoadQueueSnapshot(ctx context.Context) (QueueSnapshot, error)
  }
  ```

- `QueuePriorityUpdater` interface:
  ```go
  type QueuePriorityUpdater interface {
      UpdateRunPriority(ctx context.Context, req PriorityUpdateRequest) (PriorityUpdateResult, error)
  }
  ```

- `QueueHandlerConfig`:
  ```go
  type QueueHandlerConfig struct {
      Provider        QueueDataProvider
      PriorityUpdater QueuePriorityUpdater
      Clock           func() time.Time
  }
  ```

### 3.2 `QueueHandler` Constructor, Routes & Methods

- `NewQueueHandler(cfg QueueHandlerConfig) (*QueueHandler, error)`:
  - Validates `cfg.Provider != nil` (returns `ErrQueueInvalidInput` wrapped otherwise).
  - Defaults `cfg.Clock` to `time.Now` when nil.
  - Loads `America/Los_Angeles` via `time.LoadLocation(db.PacificTimezone)` (falls back to `time.UTC` only on unexpected failure).
  - Parses `"base.html"` and `"queue.html"` from `TemplatesFS()` once at construction time into an immutable `*template.Template`.

- `RegisterRoutes(mux *http.ServeMux)`:
  - Validates `h != nil && mux != nil`.
  - Registers:
    - `"GET /{$}"`: redirects `302 Found` to `/review` (wrapped in `SecurityHeadersMiddleware`).
    - `"GET /review"` (and `"/review"`): `HandleReview`.
    - `"GET /review/fragment"` (and `"/review/fragment"`): `HandleReviewFragment`.
    - `"POST /api/runs/{wf_id}/priority"` (and `"/api/runs/{wf_id}/priority"`): `HandleUpdatePriority`.
  - Note: Registering path patterns without method prefix on `ServeMux` (or handling non-matching methods inside `HandleReview`, `HandleReviewFragment`, `HandleUpdatePriority`) ensures HTTP `405 Method Not Allowed` with explicit `Allow` header and `SecurityHeadersMiddleware` headers even when called directly or routed through `mux`. Specifically, register `"/review"`, `"/review/fragment"`, `"/api/runs/{wf_id}/priority"`, and `"/{$}"` on `mux` so method validation inside each handler returns `405` cleanly with `Allow: GET, HEAD` (or `Allow: POST`) and `StrictCSPHeader`.

- `HandleReview(w http.ResponseWriter, r *http.Request)`:
  - Sets security headers (`Content-Security-Policy`, `X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`).
  - Only permits `GET` and `HEAD`; other methods receive `405` with `Allow: GET, HEAD`.
  - Parses `QueueFilter` from `r.URL.Query()`: `channel`, `gate`, `provenance`, `q`, `state`.
  - If `filter.ForceLoading` is true, builds `QueueStateLoading` data without needing a failed snapshot (or uses clock only).
  - Otherwise calls `h.provider.LoadQueueSnapshot(r.Context())`.
  - Builds `QueuePageData`. Sets `IsFragment = strings.EqualFold(r.Header.Get("HX-Request"), "true")`.
  - Executes `"queue_workspace"` when `IsFragment` is true, else executes `"base"`.
  - Writes HTTP `503 Service Unavailable` when `State == QueueStateError`, else `200 OK`, with `Content-Type: text/html; charset=utf-8`. For `HEAD`, writes headers and status without body.

- `HandleReviewFragment(w http.ResponseWriter, r *http.Request)`:
  - Sets security headers and `Cache-Control: no-store`.
  - Only permits `GET` and `HEAD`; other methods receive `405` with `Allow: GET, HEAD`.
  - Parses `QueueFilter`, loads snapshot (unless `ForceLoading`), sets `IsFragment: true`, executes `"queue_workspace"` partial (which also emits `#quota-strip` with `hx-swap-oob="outerHTML"` when `IsFragment` is true so 15s polling refreshes PT countdown and quota counts without resetting input focus).
  - Writes `503` on error state, `200 OK` otherwise.

- `HandleUpdatePriority(w http.ResponseWriter, r *http.Request)`:
  - Sets security headers.
  - Only permits `POST`; other methods receive `405` with `Allow: POST`.
  - If `h.updater == nil`, writes `503 Service Unavailable`.
  - Extracts `wf_id` via `r.PathValue("wf_id")`, falling back to parsing `/api/runs/<wf_id>/priority` when called directly in unit tests without `ServeMux`. Rejects empty `wf_id` or path traversal characters with `400 Bad Request`.
  - Decodes request payload:
    - If `Content-Type` starts with `application/json`, decodes JSON `{ "delta": int?, "priority_rank": int? }` (unknown fields or malformed JSON -> `400`).
    - Otherwise parses form values (`delta`, `priority_rank`).
    - Validates: at least one of `Delta` or `PriorityRank` is provided, not both ambiguous; if `Delta != nil`, `*Delta != 0` and `abs(*Delta) <= MaxPriorityDeltaAbs`; if `PriorityRank != nil`, `*PriorityRank >= 0`. Otherwise `400 Bad Request`.
  - Calls `h.updater.UpdateRunPriority(r.Context(), req)`.
  - Error mapping: `ErrQueueRunNotFound` -> `404 Not Found`; `ErrQueueRunNotDeferred` -> `409 Conflict`; `ErrQueueInvalidInput` -> `400 Bad Request`; any other error -> `503 Service Unavailable`.
  - Success:
    - If `HX-Request: true`: sets `HX-Trigger: priorityUpdated`, reloads snapshot via `h.provider.LoadQueueSnapshot(r.Context())` (preserving any `channel`/`gate`/`provenance`/`q` query parameters), and renders `"queue_workspace"` fragment (`200 OK`, `text/html; charset=utf-8`).
    - Else: returns `200 OK`, `Content-Type: application/json; charset=utf-8` with `PriorityUpdateResult` JSON.

---

## 4. Exact Business Rules & View-Model Contracts (`QueuePageData`)

### 4.1 `base.html` Topbar Integration
`QueuePageData` MUST expose top-level fields expected by `base.html`:
- `ActiveNav string`: always `"review"`.
- `QuotaUsed string`: formatted integer string (e.g. `"0"`, `"4"`), NEVER empty string so `base.html` renders `"0 / 6 SLOTS"` instead of `"-- / 6 SLOTS"`.
- `QuotaLimit string`: `"6"`.
- `GPUWindowLabel string`: `"GPU WINDOW: ACTIVE (vLLM PAUSED)"` when GPU window is active (either `snapshot.GPU.OverrideSet && snapshot.GPU.Active`, or `!snapshot.GPU.OverrideSet` and PT wall clock is in `[00:30, 05:45)`), else `"GPU WINDOW: IDLE (NEXT 00:30 PT)"`.

### 4.2 PT Quota & Window Strip (`QuotaStripView`)
- `UploadsUsed`: clamped `>= 0` from `snapshot.Quota.UploadsCount`.
- `UploadsLimit`: `DailyUploadSlotLimit` (`6`).
- `SlotsOpen`: `max(0, DailyUploadSlotLimit - UploadsUsed)`.
- `UnitsConsumed`: clamped `>= 0` from `snapshot.Quota.UnitsConsumed`.
- `UnitsLimit`: `snapshot.DailyQuotaLimit` (default `10000`).
- `UploadCost`: `snapshot.UploadQuotaCost` (default `1650`).
- Comma-formatted strings with `.tnum`: `UnitsConsumedFormatted` (e.g. `"6,600"`), `UnitsLimitFormatted` (`"10,000"`), `UploadCostFormatted` (`"1,650"`).
- `ResetCountdown`: formatted `HH:MM:SS` computed from `youtube.TimeUntilResetPT(now)` (DST-safe: 23h on spring-forward, 25h on fall-back, truncated to whole seconds).
- `ResetLabel`: `fmt.Sprintf("Resets in %s (00:00 PT)", countdown)`.
- `NextDispatchLabel`: `"00:05 PT"`.
- `SlotSegments`: slice of length 6 (`Index: 1..6`), where `Index <= UploadsUsed` has `Used: true` (`Status: "USED"`) and others have `Used: false` (`Status: "OPEN"`).

### 4.3 Generation Backpressure Banner (`BackpressureView`)
- Computed over ALL runs in `snapshot.Runs` BEFORE applying user search/channel/gate/provenance filters.
- `TotalQueued`: count of runs where `r.Run.State` is in:
  - `db.RunStateAwaitingScriptGate`
  - `db.RunStateReadyForVideoWindow`
  - `db.RunStateAwaitingFinalReview`
  - `db.RunStateQuotaDeferred`
- `Cap`: `BackpressureQueueThreshold` (`18`).
- `Active`: strictly `TotalQueued > BackpressureQueueThreshold` (so `TotalQueued == 18` -> `false`; `TotalQueued == 19` -> `true`).
- `Channels`: channel backlog entries sorted by `QueuedCount DESC, Slug ASC`, with precomputed HTMX action URLs (`/api/channels/{slug}/schedule-pause` or `/api/channels/{slug}/schedule-resume`).

### 4.4 5-State Resolution Precedence (`QueueViewState`)
1. **Loading (`QueueStateLoading`, HTTP `200`):** When `filter.ForceLoading` is true (`?state=loading`). Renders `.skeleton-quota-strip`, 5x `.skeleton-queue-card`, and 6x `.skeleton-slot-card` with `aria-busy="true"`.
2. **Error (`QueueStateError`, HTTP `503`):** When `LoadQueueSnapshot` fails. Classifies error code:
   - `errors.Is(err, ErrQueueDBUnavailable)` -> `"DB_UNAVAILABLE"`
   - `errors.Is(err, ErrQueueTemporalUnreachable)` -> `"TEMPORAL_UNREACHABLE"`
   - `errors.Is(err, ErrQueueOAuthExpired)` -> `"YT_OAUTH_EXPIRED"`, `ShowOAuthRepairCTA = true`
   - fallback -> `"QUEUE_BACKEND_ERROR"`
   Renders `role="alert"` / `aria-live="assertive"` panel with `[Retry Connection]` (`hx-get="/review/fragment"`) and conditional `[Repair OAuth in /channels]`.
3. **OAuth Alert Banner (Non-Fatal or Partial Block):** When `snapshot.Channels` includes one or more channels with `OAuthStatus == db.OAuthStatusExpired`, populates `OAuthAlert` (`Code: "YT_OAUTH_EXPIRED"`, channel slugs list, `ShowOAuthRepairCTA: true`) inside `#alert-region` (`role="alert"` / `aria-live="assertive"`).
4. **Degraded (`QueueStateDegraded`, HTTP `200`):** Triggered when `snapshot.GPU.FallbackActive || snapshot.GPU.RefreshDelayed || any active run has degraded render_provenance` (`"wan22_ti2v_5b"`, `"stock_fallback"`, `"mixed_degraded"`). Renders persistent top amber `.state-banner--degraded` banner (`DGX Spark (happy) GPU Fallback Active -- New renders using stock_fallback / Kokoro-82M CPU pipeline` and/or `Live queue refresh delayed -- retrying in 15s`) while still displaying the full workspace rows.
5. **Empty (`QueueStateEmpty`, HTTP `200`):** When NOT `Loading`, NOT `Error`, NOT `Degraded`, AND `len(allTriageRuns) == 0 && len(allDeferredRuns) == 0 && occupiedSlotCount == 0 && quota.UploadsCount == 0`. Renders `.state-empty` (`Triage Queue Clear -- 0 Shorts awaiting review`), next `schedule-sync` PT timestamp, and links to `/channels` and `/analytics`.
6. **Nominal (`QueueStateNominal`, HTTP `200`):** Otherwise renders full Two-Tier workspace.

### 4.5 Tier 1: `Needs Triage` (`TriageItems`)
- Source states: `db.RunStateAwaitingScriptGate` and `db.RunStateAwaitingFinalReview`.
- Filters (`QueueFilter`):
  - `Channel`: matches `strings.EqualFold(rec.ChannelSlug, filter.Channel)` when set and not `"all"`.
  - `Gate`: `"script"` or `"AWAITING_SCRIPT_GATE"` matches `AWAITING_SCRIPT_GATE`; `"final"` or `"AWAITING_FINAL_REVIEW"` matches `AWAITING_FINAL_REVIEW`.
  - `Provenance`: matches `strings.EqualFold(rec.Run.RenderProvenance, filter.Provenance)` when set and not `"all"`.
  - `Query`: case-insensitive substring match against `rec.TopicTitle`, `rec.ChannelSlug`, `rec.Run.WorkflowID`.
- Deterministic Sort Order:
  1. Non-nil `ExpiresAt` before nil `ExpiresAt`; if both non-nil, earlier `ExpiresAt` first.
  2. `PriorityRank` ascending.
  3. `StartedAt` ascending.
  4. `WorkflowID` ascending.
- Row Fields:
  - `GateLabel`: `"SCRIPT GATE"` (`GateParam: "script"`) for `AWAITING_SCRIPT_GATE`; `"FINAL GATE"` (`GateParam: "final"`) for `AWAITING_FINAL_REVIEW`.
  - `IsDegradedProvenance`: true for `"wan22_ti2v_5b"`, `"stock_fallback"`, `"mixed_degraded"`.
  - `DegradedReason`: from `rec.Run.DegradedReason` (exposed as `title` attribute and descriptive subtitle).
  - `IsExpiringSoon`: true iff `ExpiresAt != nil && ExpiresAt.Sub(now) <= 4*time.Hour`.
  - `ExpiringBadgeLabel`: `"T-HH:MM EXPIRING"` (clamped at `00:00` if already past `ExpiresAt`).
  - `TimeoutActionHint`: formatted in `America/Los_Angeles` PT:
    - `config.TimeoutActionAutoAdvance`: `"Auto-advances to READY_FOR_VIDEO_WINDOW at 15:04 PT"`
    - default / `config.TimeoutActionExpireAndArchive`: `"Auto-expires to EXPIRED_UNREVIEWED at 15:04 PT"`

### 4.6 Tier 2A: `Today's 6 Slots` (`TodaySlots`)
- Always 6 entries (`Index: 1..6`).
- Populated sequentially from today's `PUBLISHED` / `PUBLISHED_MANUAL` (`Status: "PUBLISHED"`, `BadgeKey: "approved"`), `UPLOADING` (`Status: "UPLOADING"`, `BadgeKey: "generating"`), and any scheduled today runs up to `6`, with remaining entries marked `Status: "OPEN"`, `BadgeKey: "quota"`, `WorkflowID: ""`.
- Computes `SlotsUsedCount` (from `max(snapshot.Quota.UploadsCount, publishedOrUploadingCount)` clamped to `[0, 6]`), `SlotsOpenCount = 6 - SlotsUsedCount`, and `CapacitySummary`:
  - `fmt.Sprintf("%d / %d slots used (%s / %s units) -- %d slots open", used, 6, unitsConsumedFmt, unitsLimitFmt, open)`
- Each assigned slot formats `DispatchTimePT` respecting channel `PublishCadenceHours` (e.g. `00:05 PT` + cadence offset or `ScheduledDispatchPT`) and `DRRSummary` (`Res: <reserved> | Wt: <weight> | Max: <max>/d | Cadence: <cadence>h`).

### 4.7 Tier 2B: `QUOTA_DEFERRED Backlog` (`DeferredItems`)
- Source state: `db.RunStateQuotaDeferred` (filtered by `Channel` and `Query` if set).
- **Mandatory Timer-Freeze Invariant:**
  - Every `QUOTA_DEFERRED` row MUST set `ExpiryFrozen = true` and `ExpiryStatusLabel = "EXPIRY FROZEN"`, regardless of whether `Run.ExpiresAt` happens to be populated or imminent.
  - NEVER render an expiry countdown or `T-HH:MM EXPIRING` warning on `QUOTA_DEFERRED` rows.
  - `NextEligiblePT`: if `Run.QuotaDeferredUntil != nil`, format in `America/Los_Angeles` (`"15:04 PT"` or `"Jan 02 15:04 PT"`), else `"00:05 PT"`.
- **Projected `TomorrowSlot` (`1..6`) via `db.RankDRRCandidates`:**
  - Group ALL `QUOTA_DEFERRED` runs by `ChannelID`, sort each channel's runs by `PriorityRank ASC, StartedAt ASC, WorkflowID ASC`, assign `SlotWave = 1, 2, ...` (`UploadsToday = 0` for tomorrow's reset window), build `[]db.DRRCandidate`, and call `db.RankDRRCandidates(candidates, DailyUploadSlotLimit)`.
  - Map the top 6 ranked `WorkflowID`s to `ProjectedTomorrowSlot = 1..6` and `ProjectedSlotLabel = "Tomorrow Slot 1"`..`"Tomorrow Slot 6"`.
- **Priority Reordering & Manual Studio Export:**
  - Each row renders `PriorityRank` in `.tnum`, `Move Up` form (`delta=-10`, `Shift+K` hint) and `Move Down` form (`delta=10`, `Shift+J` hint) posting to `/api/runs/{wf_id}/priority`.
  - Each row renders a `Manual Studio Export` button (`data-dialog-target="manual-export-<wf_id>"`) and `<dialog id="manual-export-<wf_id>" class="modal-dialog">` containing:
    1. Download Final MP4 link: `/api/runs/{wf_id}/media/final_v1.mp4?download=1` + formatted `.tnum` file size (`FinalSizeFormatted`).
    2. Copy-ready YouTube metadata: `CopyTitle` (`<= 100` runes), `CopyDescription` (including `#Shorts`), and Thumbnail download link `/api/runs/{wf_id}/media/thumbnail_v1.png?download=1`.
    3. Manual upload confirmation form: `<form method="post" action="/api/runs/{wf_id}/mark-manual-upload">` with `video_id` input and `Mark Manually Uploaded` submit button.

---

## 5. `internal/web/templates/queue.html` Template Contract

- Overrides `base.html` blocks: `"title"`, `"quota_strip"`, `"alerts"`, `"content"`.
- Defines named partials:
  - `"queue_quota_strip"`
  - `"queue_workspace"`
  - `"queue_loading"`
  - `"queue_empty"`
  - `"queue_error"`
  - `"queue_degraded_banner"`
  - `"queue_backpressure_banner"`
  - `"queue_triage_tier"`
  - `"queue_slots_tier"`
  - `"queue_deferred_tier"`
- Semantic landmarks & accessibility:
  - `<section id="quota-strip" class="quota-strip" aria-label="Pacific Time Quota and GPU Window">`
  - `<section aria-label="Needs Triage">`
  - `<section aria-label="Today's 6 Slots">`
  - `<section aria-label="QUOTA_DEFERRED Backlog">`
  - `<dialog>` elements include `aria-labelledby`, heading with matching `id`, and `<form method="dialog">` close control.
  - All numeric counts, units, countdowns, durations, sizes, and priority ranks carry `.tnum` or `.mono-tnum`.
  - Uses ONLY CSS classes declared in `components.css` (`quota-strip`, `workspace-grid`, `panel`, `panel__header`, `panel__title`, `card`, `slot-card`, `grid-slots`, `queue-card`, `queue-card__thumb`, `queue-card__body`, `queue-card__title`, `queue-card__meta`, `telemetry-pill`, `status-badge`, `btn`, `btn--primary`, `btn--secondary`, `btn--ghost`, `input`, `select`, `textarea`, `kbd`, `state-empty`, `state-banner`, `state-banner--degraded`, `state-banner--error`, `skeleton`, `skeleton-quota-strip`, `skeleton-queue-card`, `skeleton-queue-thumb`, `skeleton-line`, `skeleton-line--title`, `skeleton-line--meta`, `skeleton-slot-card`, `modal-dialog`, `modal-dialog__header`, `modal-dialog__title`, `modal-dialog__body`, `modal-dialog__footer`, `tnum`, `mono-tnum`, `truncate-2`, `sr-only`, `htmx-indicator`, `min-w-0`).
