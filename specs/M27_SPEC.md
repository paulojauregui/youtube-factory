# Milestone M27 Specification: Channel/OAuth Manager, GPU Health SSE & Analytics Views

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M27`
**Branch:** `agy-wt/M27`
**Primary Owner:** `@spark-coder` + `@ux-architect`
**Target Files:**
- Unit 0 (Declarative Template): `internal/web/templates/ops.html`
- Slice 1 (Channels & OAuth2): `internal/web/handlers_channels.go`, `internal/web/handlers_channels_test.go`
- Slice 2 (GPU Health SSE & Urgent Render): `internal/web/handlers_gpu_sse.go`, `internal/web/handlers_gpu_sse_test.go`
- Slice 3 (Analytics & Ops Cross-Cutting): `internal/web/handlers_analytics.go`, `internal/web/handlers_analytics_test.go`

**Exit-Criteria Verification Command:**
```bash
test -z "$(gofmt -l internal/web)" && go test -v -race -run "TestChannelHandlers|TestGPUSSEHandlers|TestAnalyticsHandlers|TestOpsHandlers" ./internal/web/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package web` under `internal/web/`.
2. **Module & Dependencies:** `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`.
3. **Strictly Untouched Files:** Do NOT modify `go.mod`, `go.sum`, `internal/web/assets.go`, `internal/web/assets_test.go`, `internal/web/templates/base.html`, `internal/web/templates_base_test.go`, `internal/web/templates/queue.html`, `internal/web/templates/detail.html`, `internal/web/templates/inspector_panels.html`, `internal/web/static/css/tokens.css`, `internal/web/static/css/components.css`, `internal/web/handlers_queue.go`, `internal/web/handlers_queue_test.go`, `internal/web/handlers_detail.go`, `internal/web/handlers_detail_test.go`, `internal/web/handlers_signals.go`, `internal/web/handlers_signals_test.go`, `internal/web/queue_clock.go`, `internal/web/queue_filters.go`, `internal/web/detail_viewmodel.go`, `internal/web/range_proxy.go`, `internal/web/signal_types.go`, or `internal/web/ass_tape.go`.
4. **Responsibility-Based Modularity (LOC Budgets):**
   - Source Go files (`handlers_channels.go`, `handlers_gpu_sse.go`, `handlers_analytics.go`): `150-350` LOC target, `450` LOC hard ceiling each.
   - Test Go files (`handlers_channels_test.go`, `handlers_gpu_sse_test.go`, `handlers_analytics_test.go`): `<= 400` LOC each.
5. **Reused Upstream Package Primitives (Zero Redeclaration in `package web`):**
   - `internal/web/assets.go`: `TemplatesFS() (fs.FS, error)`, `StrictCSPHeader`
   - `internal/web/handlers_queue.go`: `writeQueueSecurityHeaders(w http.ResponseWriter)`, `GPUWindowTelemetry`
   - `internal/web/queue_clock.go`: `loadPacificLocation() *time.Location`, `isGPUWindowActive(now time.Time, loc *time.Location, gpu GPUWindowTelemetry) bool`, `formatGPUWindowLabel(now time.Time, loc *time.Location, gpu GPUWindowTelemetry) string`, `formatCommaInt(n int64) string`
   - `internal/web/queue_filters.go`: `isDegradedProvenance(p string) bool`, `normalizeProvenance(raw string) string`
   - `internal/web/detail_viewmodel.go`: `DetailBadge{State, Key, Label string}`
   - `internal/web/range_proxy.go`: `SessionAuthenticator` (`IsAuthenticated(r *http.Request) bool`)
   - `internal/web/handlers_signals.go`: `WorkflowSignaler` (`SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error`)
   - `internal/db/store.go`: `Channel`, `OAuthStatus` (`OAuthStatusUnconfigured`, `OAuthStatusActive`, `OAuthStatusExpired`, `OAuthStatusError`), `RunState`, `ReasonCode` (`ReasonHallucination`, `ReasonVisualArtifact`, `ReasonSubtitleDesync`, `ReasonAudioIssue`, `ReasonPolicyRisk`, `ReasonLowHook`, `ReasonOther`, `.Valid() bool`), `VideoMetric`, `ErrNotFound`
   - `internal/youtube/uploader.go` & `oauth.go`: `ChannelVerification{ChannelID int64, YTChannelID, Title string, VerifiedAt time.Time}`, `OAuthToken`, `DecodeOAuthToken(raw []byte) (OAuthToken, error)`, `EncodeOAuthToken(tok OAuthToken) ([]byte, error)`, `ErrOAuthInvalidGrant`, `ErrOAuthNotConfigured`, `ErrQuotaExceeded`, `ErrInvalidInput`
   - `internal/gpuexec/runner.go`: `PauseMode` (`PauseModeSleepL2`, `PauseModeSystemdStop`, `PauseModeK8sScaleZero`, `PauseModeAlreadyPaused`, `.Valid() bool`), `ProgressEvent{Type, Stage string, Scene, Step, TotalSteps int, MemGiB, ElapsedSec float64, Message string}`
   - `internal/workflows/activities.go` & `batch_types.go` & `batch_window.go`: `SignalOAuthRestored`, `TaskQueueCPU`, `TaskQueueGPU`, `GPUWindowSchedule`, `DefaultGPUWindowSchedule() GPUWindowSchedule`, `GPUWindowBatchInput{Schedule, UrgentOverride, TargetWorkflows, PollInterval, RunWaitTimeout}`, `BatchWindowStatusSnapshot`
6. **Design by Contract (DbC):** Every exported and unexported type, const/var block, function, and method in all Go files MUST include structured Go doc comments containing `Pre-conditions:` and `Post-conditions:`. `internal/web/templates/ops.html` MUST carry a `{{/* ... */}}` header comment documenting `Pre-conditions:` and `Post-conditions:`.
7. **Zero Emojis:** Prohibited everywhere in specs, templates, Go comments, error messages, and tests.
8. **Strict CSP & Token Enforcement (`TestTokenEnforcement`):**
   - Zero raw hex color literals matching `#[0-9a-fA-F]{3,8}\b` in `ops.html` (every `hx-target="#..."` or fragment href MUST contain non-hex characters, e.g., `#ops-channels-workspace`, `#ops-channel-feedback`, `#ops-health-workspace`, `#ops-health-feedback`, `#ops-analytics-workspace`, `#urgent-render-dialog`).
   - Zero functional colors (`rgb(`, `rgba(`, `hsl(`, `hsla(`, `oklch(`, `oklab(`, `lab(`, `lch(`, `color(`).
   - Zero inline `style="..."` attributes, zero inline `<script>` tags, zero `http://` or `https://` URLs, and zero `xmlns="http://www.w3.org/2000/svg"` attributes.

---

## 2. Unit 0: Declarative Operations Templates (`internal/web/templates/ops.html`)

### 2.1 Template Integration & Block Overrides
- Parsed alongside `base.html` using stock Go `html/template` (zero custom `FuncMap`).
- Overrides:
  - `{{define "title"}}{{if .PageTitle}}{{.PageTitle}} -- {{end}}Shorts Factory Console{{end}}`
  - `{{define "alerts"}}`: renders assertive `state-banner state-banner--error` (`role="alert" aria-live="assertive" aria-atomic="true"`) whenever `.AlertCode` is non-empty, displaying `.AlertCode`, `.AlertMessage`, and optional CTA anchor (`href="{{.AlertActionHref}}"`, text `{{.AlertActionLabel}}`).
  - `{{define "content"}}`: dispatches on `.ActiveNav`:
    - `"channels"` -> `{{template "ops_channels_workspace" .}}`
    - `"health"` -> `{{template "ops_health_workspace" .}}`
    - `"analytics"` -> `{{template "ops_analytics_workspace" .}}`

### 2.2 Named Sub-Templates
1. `ops_channels_workspace`:
   - Root `#ops-channels-workspace` (`class="workspace-grid"`, `data-state="{{.State}}"`).
   - **Loading (`State == "loading"`):** `<section class="panel" aria-busy="true" aria-live="polite" aria-label="Loading Channels">` with 7 `.skeleton.skeleton-table-row` rows (`CLS = 0`).
   - **Empty (`State == "empty"`):** `.state-empty` explaining `config/channels.yaml` + `cmd/schedule-sync` job status, with `[Refresh]` link/button to `/channels`.
   - **Error (`State == "error"` when `.ErrorCode != ""` and `len(.Rows) == 0`):** assertive `.state-banner.state-banner--error` displaying `.ErrorCode`, `.ErrorMessage`, and `[Retry]` HTMX trigger.
   - **Nominal / Degraded / OAuth-Expired Error (`len(.Rows) > 0`):**
     - Assertive OAuth alert recovery banner (repeated inside workspace for HTMX fragments when `.AlertCode != ""`) with `[Verify All]` / per-row `[Re-Authorize Brand Account]` and `[Verify (1-unit Probe)]` actions.
     - `#ops-channel-feedback` target container for HTMX action responses (`ops_channel_action_feedback`).
     - `<section class="panel" aria-label="7-Channel and OAuth2 Brand Account Manager">` containing `<table class="data-table">` with columns: Channel (`Slug`, `Niche`), `gate_policy` / `timeout_action`, DRR & Cadence (`ReservedDailySlots`, `PriorityWeight`, `PublishCadenceHours`, `MaxDailyUploads` with `.tnum`), Brand Tokens (`FontFamily`, `LUTName`, `PrimaryColor` metadata text), OAuth Status (`{{template "status_badge" .OAuthBadge}}`, `TokenExpiryFormatted` `.tnum`, `LastVerifiedFormatted` `.tnum`, `LastError`), Schedule (`{{template "status_badge" .ScheduleBadge}}`), and Actions:
       - Pause/Resume Schedule form (`hx-post="{{.PauseEndpoint}}"` or `{{.ResumeEndpoint}}"` targeting `#ops-channel-feedback`).
       - OAuth Re-Auth form (`hx-post="{{.ReauthEndpoint}}"` with `<textarea name="token_json" class="textarea">` and submit `[Re-Authorize Brand Account]`).
       - OAuth Verify Probe form (`hx-post="{{.VerifyEndpoint}}"` with `[Verify (1-unit Probe)]`).
2. `ops_channel_action_feedback`:
   - `#ops-channel-feedback` partial rendered on channel POST endpoints; displays status badge (`approved`/`failed`/`pending`), channel slug, message, and optional `SignaledRuns` count (`.tnum`).
3. `ops_health_workspace`:
   - Root `#ops-health-workspace` (`class="workspace-grid"`, `data-state="{{.State}}"`).
   - **Loading (`State == "loading"`):** `.kpi-grid` with 4 `.skeleton.skeleton-kpi-card` placeholders + `.skeleton.skeleton-table-row` (`CLS = 0`).
   - **Error (`State == "error"`):** assertive `.state-banner.state-banner--error` (`VLLM_RESTORE_FAILED` or `HEALTH_PROVIDER_UNAVAILABLE`) naming `happy:8000`, `PauseMode`, `LockPath`, diagnostic hint, and `[Re-Probe vLLM (:8000)]` (`hx-post="/api/health/reprobe"`) + `[Retry RestoreLLM]` (`hx-post="/api/health/retry-restore"`) buttons.
   - **Degraded (`State == "degraded"`):** `.state-banner.state-banner--degraded` for daytime CPU fallback (`Kokoro-82M / faster-whisper small.en`) or SSE disconnect notice with `[Force Poll Now]` link.
   - **Nominal / Empty:**
     - `#ops-health-feedback` target container (`ops_health_action_feedback`).
     - `.kpi-grid` with cards for: `vLLM Daytime Service (happy:8000)` (`{{template "status_badge" .VLLMBadge}}`, `PauseMode`, `MemAvailableFormatted` `.tnum`), `GPU Window Batch Status` (`{{template "status_badge" .WindowBadge}}`, `QueuedReadyCount` `.tnum`, `00:30-05:45 PT`), `Active Stage Progress` (when `.HasActiveStage`: `Stage`, `RunID`, `Scene`, `Step/TotalSteps`, `MemGiBFormatted`, `ElapsedFormatted` `.tnum`; else idle summary), and Worker Queues (`yt-cpu-queue`, `yt-gpu-queue` online/depth `.tnum`).
     - Batch History section: if `len(.History) == 0`, renders `.state-empty` (`No Overnight Batch History Yet` showing next `00:30 PT` / `05:30 PT` cutoff / `05:45 PT` hard end); else `<table class="data-table">`.
     - Trigger Urgent Render control (`data-dialog-target="urgent-render-dialog"`) + native `<dialog id="urgent-render-dialog" class="modal-dialog" aria-labelledby="urgent-render-dialog-title">` containing the explicit daytime vLLM interference warning (`PauseLLM on happy:8000` impacts `@spark-coder`, `langfuse`, `mealie` for `5-45 minutes`), target workflow input (`target_workflows`), required checkbox `name="confirm_daytime_pause" value="true"` (`I understand daytime vllm-qwen38 on happy:8000 will pause`), `Confirm Urgent Render` submit (`hx-post="/api/health/urgent-render"`), and `form[method="dialog"]` Cancel button.
4. `ops_health_action_feedback`:
   - `#ops-health-feedback` partial rendered by `/api/health/{urgent-render,reprobe,retry-restore}`.
5. `ops_analytics_workspace`:
   - Root `#ops-analytics-workspace` (`class="workspace-grid"`, `data-state="{{.State}}"`).
   - Filter bar (`GET /analytics`): `<select name="range">` (`7d`, `30d`, `90d`), `<select name="channel">`, `<select name="sort">` (`views`, `engaged_views`, `avg_view_duration_sec`, `vvsa_pct`, `estimated_rpm_micros`), `<select name="dir">` (`desc`, `asc`), Apply button.
   - **Loading (`State == "loading"`):** `.kpi-grid` with 4 `.skeleton.skeleton-kpi-card` + 7 `.skeleton.skeleton-table-row`.
   - **Error (`State == "error"`):** assertive `.state-banner.state-banner--error` displaying `.ErrorCode` (`ANALYTICS_QUERY_FAILED`), `.ErrorMessage`, and `[Reset Filters & Retry]` link to `/analytics`.
   - **Empty (`State == "empty"`):** `.state-empty` (`No Published YouTube Analytics Yet`) explaining daily sync cadence and `PUBLISHED` vs `PUBLISHED_MANUAL` eligibility, with `[Back to /review]` link.
   - **Degraded banner (when `.IsDegraded`):** `.state-banner.state-banner--degraded` showing stale sync hours or OAuth-excluded channel slugs with `[Go to /channels]` link.
   - **Nominal / Degraded data:**
     - `.kpi-grid`: `Total Views`, `Engaged Views`, `Avg View Duration` + `VVSA %`, `Estimated RPM` — all carrying `.tnum`.
     - Channel Breakdown `<table class="data-table">` and Per-Video Metrics `<table class="data-table">` with `.tnum` columns (`Views`, `Engaged Views`, `AVD (sec)`, `Avg View %`, `VVSA %`, `Estimated RPM`, `Render Provenance`).
     - Rejection Taxonomy Rollup list/table showing `ReasonCode` and `.tnum` count + share `%`.

### 2.3 Allowed CSS Classes
Use exclusively existing classes from `internal/web/static/css/components.css`:
`workspace-grid`, `panel`, `panel__header`, `panel__title`, `card`, `card__header`, `card__title`, `kpi-grid`, `data-table`, `state-banner`, `state-banner--error`, `state-banner--degraded`, `state-banner--approved`, `state-banner--pending`, `state-empty`, `telemetry-pill`, `tnum`, `mono-tnum`, `btn`, `btn--primary`, `btn--secondary`, `btn--danger`, `btn--ghost`, `input`, `select`, `textarea`, `modal-dialog`, `modal-dialog__header`, `modal-dialog__body`, `modal-dialog__footer`, `skeleton`, `skeleton-kpi-card`, `skeleton-table-row`, `min-w-0`, `sr-only`.

---

## 3. Slice 1: Channel & OAuth2 Brand Account Manager (`internal/web/handlers_channels.go` + `handlers_channels_test.go`)

### 3.1 Constants & Sentinel Errors
```go
const (
	ChannelsRoute                   = "/channels"
	ChannelSchedulePauseRoutePattern  = "/api/channels/{slug}/schedule-pause"
	ChannelScheduleResumeRoutePattern = "/api/channels/{slug}/schedule-resume"
	ChannelOAuthReauthRoutePattern    = "/api/channels/{slug}/oauth-reauth"
	ChannelOAuthVerifyRoutePattern    = "/api/channels/{slug}/oauth-verify"

	OAuthExpiringSoonThreshold = 24 * time.Hour
	MaxChannelActionBodyBytes  = int64(1 << 20)
)

var (
	ErrChannelInvalidConfig    = errors.New("web: invalid channel handler config")
	ErrChannelInvalidInput     = errors.New("web: invalid channel request input")
	ErrChannelNotFound         = errors.New("web: channel not found")
	ErrChannelStoreUnavailable = errors.New("web: channel store unavailable")
)
```

### 3.2 Interfaces
- `ChannelOpsStore`:
  - `ListChannelsWithOAuth(ctx context.Context) ([]ChannelOpsRecord, error)`
  - `GetChannelBySlug(ctx context.Context, slug string) (db.Channel, error)`
  - `UpsertChannelOAuthToken(ctx context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error`
  - `UpdateChannelOAuthStatus(ctx context.Context, channelID int64, status db.OAuthStatus) error`
  - `RecordChannelOAuthError(ctx context.Context, channelID int64, status db.OAuthStatus, errMsg string) error`
  - `ListOAuthBlockedWorkflows(ctx context.Context, channelID int64) ([]string, error)`
- `ChannelScheduleController`:
  - `PauseChannelSchedule(ctx context.Context, slug string) error`
  - `ResumeChannelSchedule(ctx context.Context, slug string) error`
- `ChannelOAuthVerifier`:
  - `VerifyChannel(ctx context.Context, channelID int64) (*youtube.ChannelVerification, error)`

### 3.3 Domain & View-Model Types
- `ChannelOpsRecord`: `Channel db.Channel`, `TokenExpiry *time.Time`, `LastVerifiedAt *time.Time`, `LastError string`, `SchedulePaused bool`
- `ChannelRowView`: `Slug`, `Niche`, `YTChannelID`, `GatePolicy`, `TimeoutAction`, `ReservedDailySlots`, `PriorityWeight`, `PublishCadenceHours`, `MaxDailyUploads`, `FontFamily`, `LUTName`, `PrimaryColor`, `OAuthStatus`, `OAuthBadge DetailBadge`, `TokenExpiryFormatted`, `LastVerifiedFormatted`, `LastError`, `SchedulePaused bool`, `ScheduleBadge DetailBadge`, `PauseEndpoint`, `ResumeEndpoint`, `ReauthEndpoint`, `VerifyEndpoint`, `ExpiringSoon bool`
- `ChannelsPageData`:
  - `ActiveNav`, `PageTitle`, `QuotaUsed`, `QuotaLimit`, `GPUWindowLabel`
  - `AlertCode`, `AlertMessage`, `AlertActionHref`, `AlertActionLabel`
  - `IsFragment bool`, `State string`, `ErrorCode`, `ErrorMessage`
  - `Rows []ChannelRowView`, `ExpiredSlugs []string`, `PausedCount int`
- `ChannelActionResult`: `OK bool`, `Slug`, `Action`, `BadgeKey`, `Status`, `Message`, `ErrorCode`, `SignaledRuns int`
- `ChannelsHandlerConfig`: `Store ChannelOpsStore`, `Schedules ChannelScheduleController`, `Verifier ChannelOAuthVerifier`, `Signaler WorkflowSignaler`, `Auth SessionAuthenticator`, `Clock func() time.Time`
- `ChannelsHandler`

### 3.4 Constructors, Routes & Behavioral Contracts
1. `NewChannelsHandler(cfg ChannelsHandlerConfig) (*ChannelsHandler, error)`: validates `cfg.Store`, `cfg.Schedules`, `cfg.Verifier`, `cfg.Signaler`, `cfg.Auth` are non-nil (returning `ErrChannelInvalidConfig` otherwise); parses `base.html` + `ops.html` from `TemplatesFS()`; defaults `Clock` to `time.Now`.
2. `RegisterRoutes(mux *http.ServeMux)`: binds `ChannelsRoute`, `ChannelSchedulePauseRoutePattern`, `ChannelScheduleResumeRoutePattern`, `ChannelOAuthReauthRoutePattern`, `ChannelOAuthVerifyRoutePattern`.
3. `HandleChannels(w http.ResponseWriter, r *http.Request)`:
   - Rejects non-`GET`/`HEAD` with `405` (`Allow: GET, HEAD`).
   - Enforces `Auth.IsAuthenticated(r)` -> `401` when false.
   - Always emits `writeQueueSecurityHeaders(w)`.
   - `?loading=1` returns `200` with `State: "loading"` without calling `Store`.
   - `Store.ListChannelsWithOAuth` error returns `503` with `State: "error"`, `ErrorCode: "CHANNEL_STORE_UNAVAILABLE"`.
   - `len == 0` returns `200` with `State: "empty"`.
   - Any channel with `OAuthStatus == db.OAuthStatusExpired || OAuthStatus == db.OAuthStatusError` sets `AlertCode: "YT_OAUTH_EXPIRED"`, `State: "error"`, per-row `OAuthBadge{State: "failed", Key: "failed", Label: "YT_OAUTH_EXPIRED"}`.
   - Else any channel with `SchedulePaused` or `TokenExpiry` within `OAuthExpiringSoonThreshold` (`< 24h`, strictly `<`) sets `State: "degraded"`, `OAuthBadge` `"pending"` (`"EXPIRING_SOON"`) when expiring soon, `ScheduleBadge` `"pending"` (`"PAUSED"`).
   - Else `State: "nominal"`, `OAuthBadge` `"approved"` (`"VALID"`), `ScheduleBadge` `"approved"` (`"ACTIVE"`).
   - Supports `HX-Request: true` -> renders `ops_channels_workspace` with `Cache-Control: no-store`.
4. `HandleSchedulePause` / `HandleScheduleResume`:
   - `POST` only (`405`), `Auth` check (`401`), slug regex `^[a-z0-9][a-z0-9_-]{0,63}$` (`400`), `Store.GetChannelBySlug` (`404` on `db.ErrNotFound`), calls `Schedules.PauseChannelSchedule`/`ResumeChannelSchedule`, returns HTMX `ops_channel_action_feedback` or JSON `ChannelActionResult`.
5. `HandleOAuthReauth`:
   - `POST` only (`405`), `Auth` (`401`), slug validated (`400`), bounded body (`MaxChannelActionBodyBytes`), extracts `token_json` (JSON `{"token_json": ...}` or direct OAuth token JSON or form `token_json`), validates via `youtube.DecodeOAuthToken`, re-encodes via `youtube.EncodeOAuthToken`, calls `Store.UpsertChannelOAuthToken` + `Store.UpdateChannelOAuthStatus(ctx, ch.ID, db.OAuthStatusActive)`. NEVER includes raw access/refresh token values in response or errors.
6. `HandleOAuthVerify`:
   - `POST` only (`405`), `Auth` (`401`), slug validated (`400`), loads channel (`404` on missing), calls `Verifier.VerifyChannel(ctx, ch.ID)`.
   - If `errors.Is(err, youtube.ErrOAuthInvalidGrant)` or `errors.Is(err, youtube.ErrOAuthNotConfigured)`: calls `Store.RecordChannelOAuthError(ctx, ch.ID, db.OAuthStatusExpired, ...)` and responds HTTP `422` with `ErrorCode: "YT_OAUTH_EXPIRED"`.
   - If `errors.Is(err, youtube.ErrQuotaExceeded)`: responds HTTP `429` with `ErrorCode: "QUOTA_EXCEEDED"`.
   - On success: calls `Store.UpdateChannelOAuthStatus(ctx, ch.ID, db.OAuthStatusActive)`, loads blocked workflows via `Store.ListOAuthBlockedWorkflows(ctx, ch.ID)`, dispatches `workflows.SignalOAuthRestored` via `Signaler.SignalWorkflow` to each workflow ID, and returns `200` with `SignaledRuns`.

---

## 4. Slice 2: GPU Health SSE & Urgent Render Override (`internal/web/handlers_gpu_sse.go` + `handlers_gpu_sse_test.go`)

### 4.1 Constants & Sentinel Errors
```go
const (
	HealthRoute             = "/health"
	HealthStreamRoute       = "/api/health/stream"
	HealthUrgentRenderRoute = "/api/health/urgent-render"
	HealthReprobeVLLMRoute  = "/api/health/reprobe"
	HealthRetryRestoreRoute = "/api/health/retry-restore"

	DefaultSSEHeartbeatInterval = 15 * time.Second
	SSEEventHealthSnapshot      = "health_snapshot"
	SSEEventStageProgress       = "stage_progress"
	MaxUrgentTargetWorkflows    = 6
	MaxHealthActionBodyBytes    = int64(1 << 20)
)

var (
	ErrHealthInvalidConfig       = errors.New("web: invalid gpu health handler config")
	ErrHealthInvalidInput        = errors.New("web: invalid gpu health input")
	ErrHealthProviderUnavailable = errors.New("web: gpu health provider unavailable")
	ErrHealthRestoreFailed       = errors.New("web: vllm restore failed")
)
```

### 4.2 Interfaces & Types
- `GPUHealthProvider`:
  - `LoadHealthSnapshot(ctx context.Context) (GPUHealthSnapshot, error)`
  - `ProbeVLLM(ctx context.Context) (VLLMStatusSnapshot, error)`
  - `RetryRestoreLLM(ctx context.Context, mode gpuexec.PauseMode) error`
- `UrgentRenderStarter`:
  - `StartUrgentBatch(ctx context.Context, input workflows.GPUWindowBatchInput) (string, error)`
- `VLLMStatusSnapshot`: `Online bool`, `PausedForWindow bool`, `PauseMode gpuexec.PauseMode`, `RestoreFailed bool`, `RestoreError string`, `MemAvailableGiB float64`, `LockPath string`, `Endpoint string`
- `WorkerQueueStatus`: `QueueName string`, `Online bool`, `ActivePollers int`, `PendingTasks int`, `LastHeartbeat *time.Time`
- `BatchHistoryEntry`: `BatchWorkflowID`, `Phase`, `StoppedReason`, `DispatchedCount`, `CompletedCount`, `StartedAt time.Time`, `UrgentOverride bool`
- `GPUHealthSnapshot`: `VLLM VLLMStatusSnapshot`, `WindowActive bool`, `QueuedReadyCount int`, `Workers []WorkerQueueStatus`, `ActiveStage *gpuexec.ProgressEvent`, `ActiveRunID string`, `History []BatchHistoryEntry`, `UpdatedAt time.Time`
- `UrgentRenderRequest`: `ConfirmDaytimePause bool`, `TargetWorkflows []string`
- `GPUHealthActionResult`: `OK bool`, `Action`, `BadgeKey`, `BatchWorkflowID`, `Message`, `ErrorCode`
- `StageProgressView`, `WorkerQueueView`, `BatchHistoryRowView`, `GPUHealthPageData`, `GPUSSEHandlerConfig` (`Provider`, `UrgentStarter`, `Auth`, `Clock`, `SSEInterval time.Duration`, `MaxSSEEvents int`), `GPUSSEHandler`.

### 4.3 Behavioral Contracts
1. `NewGPUSSEHandler(cfg GPUSSEHandlerConfig) (*GPUSSEHandler, error)`: validates `Provider`, `UrgentStarter`, `Auth` non-nil (`ErrHealthInvalidConfig`); parses `base.html` + `ops.html`; defaults `SSEInterval <= 0` to `DefaultSSEHeartbeatInterval`; `MaxSSEEvents == 0` streams until client disconnect.
2. `HandleHealth(w, r)`: `GET`/`HEAD` only (`405`), `Auth` (`401`), `writeQueueSecurityHeaders(w)`.
   - `?loading=1` -> `200` `State: "loading"`.
   - `Provider.LoadHealthSnapshot` error -> `503` `State: "error"`, `ErrorCode: "HEALTH_PROVIDER_UNAVAILABLE"`.
   - `snap.VLLM.RestoreFailed == true` -> `200` `State: "error"`, `AlertCode: "VLLM_RESTORE_FAILED"` (with lock path and recovery controls).
   - `!snap.VLLM.Online && !snap.VLLM.PausedForWindow` -> `200` `State: "degraded"` (daytime CPU fallback active).
   - `len(snap.History) == 0` -> `200` `State: "empty"` (live telemetry cards + `No Overnight Batch History Yet` panel).
   - Else `200` `State: "nominal"`. Supports `HX-Request: true` -> `ops_health_workspace`.
3. `HandleHealthStream(w, r)`: `GET` only (`405`), `Auth` (`401`), `writeQueueSecurityHeaders(w)`, sets `Content-Type: text/event-stream; charset=utf-8`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`. Emits `SSEEventHealthSnapshot` JSON (and `SSEEventStageProgress` JSON if `ActiveStage != nil`) immediately and on each `time.NewTicker(h.sseInterval)` tick, flushing via `http.Flusher` if supported. Stops cleanly on `r.Context().Done()` or `MaxSSEEvents` limit, always stopping ticker via `defer`.
4. `HandleUrgentRender(w, r)`: `POST` only (`405`), `Auth` (`401`), requires `ConfirmDaytimePause == true` (JSON or form `confirm_daytime_pause=true|1|on`; else `400` `ErrHealthInvalidInput`). Validates/dedups `TargetWorkflows` (`<= MaxUrgentTargetWorkflows`, rejecting whitespace/control chars/`..`/`/`). Calls `UrgentStarter.StartUrgentBatch(ctx, workflows.GPUWindowBatchInput{Schedule: workflows.DefaultGPUWindowSchedule(), UrgentOverride: true, TargetWorkflows: cleaned})` -> `202 Accepted`.
5. `HandleReprobeVLLM` / `HandleRetryRestoreLLM`: `POST` only (`405`), `Auth` (`401`), delegates to `Provider.ProbeVLLM` / `Provider.RetryRestoreLLM`, validates optional `pause_mode` via `gpuexec.PauseMode.Valid()`, renders `ops_health_action_feedback` or JSON.

---

## 5. Slice 3: Analytics Views & Cross-Cutting Ops Tests (`internal/web/handlers_analytics.go` + `handlers_analytics_test.go`)

### 5.1 Constants, Sentinel Errors & Pure Helpers
```go
const (
	AnalyticsRoute            = "/analytics"
	AnalyticsRange7D          = "7d"
	AnalyticsRange30D         = "30d"
	AnalyticsRange90D         = "90d"
	DefaultAnalyticsRange     = AnalyticsRange30D
	AnalyticsSortViews        = "views"
	AnalyticsSortEngagedViews = "engaged_views"
	AnalyticsSortAVD          = "avg_view_duration_sec"
	AnalyticsSortVVSA         = "vvsa_pct"
	AnalyticsSortRPM          = "estimated_rpm_micros"
	AnalyticsStaleThreshold   = 48 * time.Hour
)

var (
	ErrAnalyticsInvalidConfig = errors.New("web: invalid analytics handler config")
	ErrAnalyticsInvalidInput  = errors.New("web: invalid analytics query")
	ErrAnalyticsQueryFailed   = errors.New("web: analytics query failed")
)
```
- `ParseAnalyticsQuery(q url.Values) (AnalyticsQuery, error)`: defaults empty `range` to `"30d"`, empty `sort` to `"views"`, empty `dir` to `"desc"`, empty `channel` to `"all"`. Rejects unknown `range` (not `7d`/`30d`/`90d`), unknown `sort`, unknown `dir` (not `asc`/`desc`), or malformed `channel` slug with `ErrAnalyticsInvalidInput`. Recognizes `loading=1`.
- `FormatRPMMicros(micros int64) string`: pure integer math converting micros (`1_000_000 = $1.00`) to `"$X.XX"` (rounding half-up to nearest cent, preserving `"-"` for negative values, e.g. `0 -> "$0.00"`, `1250000 -> "$1.25"`, `5000 -> "$0.01"`, `4999 -> "$0.00"`).
- `BuildAnalyticsPageData(snap AnalyticsSnapshot, query AnalyticsQuery, now time.Time, loc *time.Location) AnalyticsPageData`:
  - Aggregates totals (`Views`, `EngagedViews`, view-weighted `AVD`, view-weighted `VVSA %`, view-weighted or average `EstimatedRPMMicros`), per-channel summary rows, sorted per-video rows (deterministic tie-break by `WorkflowID` ascending), and rejection taxonomy rollup (`ReasonCode` counts and `%`).
  - State precedence: `Empty` (`len(snap.Videos) == 0 && len(snap.Rejections) == 0`) -> `Degraded` (`len(snap.OAuthExcludedSlugs) > 0` OR latest `SyncedAt` satisfies `now.Sub(latest) > AnalyticsStaleThreshold`, strictly `>`) -> `Nominal`.

### 5.2 Handler Contract
- `AnalyticsDataProvider`: `LoadAnalyticsSnapshot(ctx context.Context, query AnalyticsQuery) (AnalyticsSnapshot, error)`
- `NewAnalyticsHandler(cfg AnalyticsHandlerConfig) (*AnalyticsHandler, error)`: validates `Provider` and `Auth` non-nil; parses `base.html` + `ops.html`.
- `RegisterRoutes(mux *http.ServeMux)`: binds `AnalyticsRoute`.
- `HandleAnalytics(w, r)`: `GET`/`HEAD` only (`405`), `Auth` (`401`), `writeQueueSecurityHeaders(w)`. Invalid query -> `400` rendering `State: "error"`, `ErrorCode: "ANALYTICS_QUERY_FAILED"`. `?loading=1` -> `200` `State: "loading"`. Provider error -> `503` rendering `State: "error"`, `ErrorCode: "ANALYTICS_QUERY_FAILED"`. Supports `HX-Request: true` -> `ops_analytics_workspace`.

---

## 6. Test Suites & Verification Matrix
- `internal/web/handlers_channels_test.go` (`TestChannelHandlers`, `<= 400` LOC): invalid inputs (`405`/`401`/`400`/`404`), token expiry `< 24h` vs `>= 24h`, `YT_OAUTH_EXPIRED` assertive banner + recovery CTAs, 1-unit probe signaling `OAuthRestoredSignal`, zero token secret leakage, concurrency & context cancellation under `-race`.
- `internal/web/handlers_gpu_sse_test.go` (`TestGPUSSEHandlers`, `<= 400` LOC): invalid inputs (`405`/`401`/`400` without `confirm_daytime_pause`), SSE `text/event-stream` emitting `health_snapshot` & `stage_progress`, multi-tick stream + clean client cancel under `-race`, `VLLM_RESTORE_FAILED` error state + reprobe/retry-restore, daytime CPU fallback degraded state, empty history state, `TriggerUrgentRender` dispatching `UrgentOverride: true`, `<dialog id="urgent-render-dialog">` warning markup.
- `internal/web/handlers_analytics_test.go` (`TestAnalyticsHandlers` and `TestOpsHandlers`, `<= 400` LOC): `ParseAnalyticsQuery` validation, `FormatRPMMicros` exact boundaries, `== 48h` vs `> 48h` staleness boundary, OAuth-excluded degraded banner with `/channels` link, empty analytics state with `/review` link, deterministic sorting across all 5 sort keys, rejection `reason_code` rollup, concurrency & context cancellation under `-race`, plus `TestOpsHandlers` validating `base.html` + `ops.html` WCAG 2.2 AA landmarks, `aria-current="page"`, `.tnum` columns, and strict CSP headers across `/channels`, `/health`, and `/analytics`.
