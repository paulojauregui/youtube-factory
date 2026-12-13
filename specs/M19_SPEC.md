# Milestone M19 Specification: Overnight GPUWindowBatchWorkflow, PT UploadDispatcher & schedule-sync

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M19`
**Branch:** `agy-wt/M19`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/workflows/batch_types.go` (`150-350` LOC target, `<= 450` hard ceiling)
- `internal/workflows/batch_window.go` (`150-350` LOC target, `<= 450` hard ceiling)
- `internal/workflows/batch_window_test.go` (`<= 400` LOC strict)
- `internal/workflows/upload_dispatcher.go` (`150-350` LOC target, `<= 450` hard ceiling)
- `internal/workflows/upload_dispatcher_test.go` (`<= 400` LOC strict)
- `cmd/schedule-sync/main.go` (`150-350` LOC target, `<= 450` hard ceiling)

**Exit-Criteria Verification Command:**
```bash
test -z "$(gofmt -l internal/workflows cmd/schedule-sync)" && go vet ./internal/workflows/... ./cmd/schedule-sync/... && go test -v -race -run "TestBatchWindow|TestUploadDispatcher" ./internal/workflows/...
```

---

## 1. Module & General Engineering Invariants

1. **Packages:**
   - `package workflows` under `internal/workflows/`
   - `package main` under `cmd/schedule-sync/`
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Do NOT modify `go.mod` or `go.sum`, and do NOT modify existing files in `internal/workflows/` (`activities.go`, `activities_cpu.go`, `activities_gpu.go`, `produce_short*.go`).
3. **Allowed Imports:**
   - Standard library + `_ "time/tzdata"`
   - `go.temporal.io/sdk/client` (in `cmd/schedule-sync/main.go`), `go.temporal.io/sdk/temporal`, `go.temporal.io/sdk/workflow`, `go.temporal.io/sdk/testsuite` (in tests)
   - `github.com/stretchr/testify/mock`, `github.com/stretchr/testify/require` (in tests)
   - Existing internal packages: `internal/config`, `internal/db`, `internal/gpuexec`, `internal/youtube`
   - Do NOT import `go.temporal.io/api/...` directly in `cmd/schedule-sync/main.go` (not a direct dependency in `go.mod`); leave `ScheduleOptions.Overlap` at its zero value so Temporal server defaults to `SCHEDULE_OVERLAP_POLICY_SKIP`.
4. **Design by Contract (DbC):** Every exported type, constant block, sentinel error `var` block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
5. **Zero Emojis:** Prohibited everywhere in source code, comments, logs, error messages, and tests.
6. **Secret Hygiene:** Never embed, log, or echo DSNs, OAuth keys, S3 keys, or tokens in workflow inputs, outputs, logs, or error strings.
7. **Temporal Determinism:** Inside `GPUWindowBatchWorkflow` and `UploadDispatcherWorkflow`, NEVER call `time.Now()`, `time.Sleep()`, or iterate maps in an order affecting execution/output. Use `workflow.Now(ctx)`, `workflow.NewTimer(ctx, d)`, `workflow.NewDisconnectedContext(ctx)`, `workflow.SignalExternalWorkflow`, and `workflow.SetQueryHandler`.

---

## 2. Inlined Upstream Contracts

### 2.1 Existing `internal/workflows/activities.go` Symbols (Do NOT Redeclare)

```go
const (
	TaskQueueCPU              = "yt-cpu-queue"
	TaskQueueGPU              = "yt-gpu-queue"
	SignalReadyForVideoWindow = "ReadyForVideoWindowSignal"
	SignalDispatchQuotaSlot   = "DispatchQuotaSlotSignal"
	ErrTypeInvalidInput       = "INVALID_INPUT"
)

var (
	ErrInvalidInput  = errors.New("workflows: invalid input")
	ErrInvalidConfig = errors.New("workflows: invalid activity configuration")
)

type ReadyForVideoWindowSignalPayload struct {
	BatchWorkflowID string    `json:"batch_workflow_id,omitempty"`
	DispatchedAt    time.Time `json:"dispatched_at"`
	UrgentOverride  bool      `json:"urgent_override,omitempty"`
	WindowCutoffPT  time.Time `json:"window_cutoff_pt,omitempty"`
}

type DispatchQuotaSlotSignalPayload struct {
	DispatcherWorkflowID string     `json:"dispatcher_workflow_id,omitempty"`
	DispatchedAt         time.Time  `json:"dispatched_at"`
	ScheduledPublishAt   *time.Time `json:"scheduled_publish_at,omitempty"`
}

type QuotaChecker interface {
	CanUpload(ctx context.Context, withThumbnail bool) (bool, youtube.QuotaStatus, error)
	ReserveUpload(ctx context.Context, withThumbnail bool) (youtube.QuotaStatus, error)
	RecordExternalQuotaExhaustion(ctx context.Context) (youtube.QuotaStatus, error)
	Status(ctx context.Context) (youtube.QuotaStatus, error)
}
```
Existing unexported helper in `internal/workflows/activities_cpu.go`:
`func requireDependency(dep any, name string) error` (validates non-nil and non-typed-nil, wraps `ErrInvalidConfig`).

### 2.2 `internal/config` Symbols

```go
type GPUWindowConfig struct {
	Timezone          string
	StartPT           string
	CutoffPT          string
	HardEndPT         string
	MaxShortsPerNight int
}
type YouTubeConfig struct { ... }
func (y YouTubeConfig) MaxDailyUploads() int
type Config struct {
	Temporal  TemporalConfig // Host, Namespace, CPUQueue, GPUQueue
	Database  DatabaseConfig // DSN
	Security  SecurityConfig // OAuthTokenKey
	GPUWindow GPUWindowConfig
	YouTube   YouTubeConfig
	Channels  []ChannelConfig
}
func Load() (*Config, error)
```

### 2.3 `internal/db` Symbols

```go
const PacificTimezone = "America/Los_Angeles"
const (
	RunStateReadyForVideoWindow RunState = "READY_FOR_VIDEO_WINDOW"
	RunStateRenderingVideo      RunState = "RENDERING_VIDEO"
	RunStateCompositing         RunState = "COMPOSITING"
	RunStateQuotaDeferred       RunState = "QUOTA_DEFERRED"
)
type Run struct { WorkflowID string; ChannelID int64; State RunState; PriorityRank int; StartedAt time.Time }
type Channel struct {
	ID int64; Slug string; Niche string; YTChannelID string; VoicePreset string; MusicGenre string
	GatePolicy config.GatePolicy; ScriptGateTimeoutHours int; FinalGateTimeoutHours int
	TimeoutAction config.TimeoutAction; ReservedDailySlots int; PriorityWeight int
	PublishCadenceHours int; MaxDailyUploads int; BrandTokens config.BrandTokens
	OAuthStatus OAuthStatus; Enabled bool
}
type DRRCandidate struct {
	WorkflowID string; ChannelID int64; ChannelSlug string
	PriorityWeight int; ReservedDailySlots int; MaxDailyUploads int
	PublishCadenceHours int; UploadsToday int; Recent7DUploads int
	SlotWave int; PriorityRank int; StartedAt time.Time
}
func RankDRRCandidates(candidates []DRRCandidate, limit int) []DRRCandidate
```
`*db.Store` implements:
- `Migrate(ctx context.Context) ([]string, error)`
- `UpsertChannel(ctx context.Context, ch config.ChannelConfig) (Channel, error)`
- `ListRunsByState(ctx context.Context, state RunState, limit int) ([]Run, error)`
- `GetRun(ctx context.Context, workflowID string) (Run, error)`
- `SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]DRRCandidate, error)`

### 2.4 `internal/gpuexec` and `internal/youtube` Symbols

```go
type PauseMode string
type Runner interface {
	ReconcileOrphans(ctx context.Context) error
	PauseLLM(ctx context.Context) (PauseMode, error)
	RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)
	RestoreLLM(ctx context.Context, mode PauseMode) error
}
type QuotaStatus struct {
	UsageDatePT            time.Time
	UsageDateString        string
	DailyLimit             int
	UploadCost             int
	UnitsConsumed          int
	UnitsRemaining         int
	UploadsCount           int
	RemainingUploadSlots   int
	NextResetPT            time.Time
	NextDispatcherWindowPT time.Time
	TimeUntilReset         time.Duration
}
```

---

## 3. Slice 1: `internal/workflows/batch_types.go`

### 3.1 Constants & Sentinel Errors

```go
const (
	DefaultBatchTimezone             = db.PacificTimezone
	DefaultBatchStartHourPT          = 0
	DefaultBatchStartMinutePT        = 30
	DefaultBatchCutoffHourPT         = 5
	DefaultBatchCutoffMinutePT       = 30
	DefaultBatchHardEndHourPT        = 5
	DefaultBatchHardEndMinutePT      = 45
	DefaultBatchMaxShorts            = 6
	DefaultBatchPollInterval         = 30 * time.Second
	DefaultBatchRunWaitTimeout       = 60 * time.Minute
	RestoreLLMScheduleToCloseTimeout = 10 * time.Minute
	RestoreLLMStartToCloseTimeout    = 3 * time.Minute
	RestoreLLMMaxAttempts            = 10
	PauseLLMStartToCloseTimeout      = 2 * time.Minute
	PauseLLMMaxAttempts              = 3

	DefaultDispatcherHourPT        = 0
	DefaultDispatcherMinutePT      = 5
	DefaultDispatcherMaxDispatches = 6
	DefaultDispatcherCandidateCap  = 50
	DefaultPublishCadenceHours     = 6

	ScheduleIDGPUWindowBatch   = "gpu-window-batch-nightly"
	ScheduleIDUploadDispatcher = "upload-dispatcher-daily"
	ScheduleIDChannelPrefix    = "produce-short-"

	QueryBatchWindowStatus      = "batch_window_status"
	QueryUploadDispatcherStatus = "upload_dispatcher_status"

	ErrTypeOutsideGPUWindow = "OUTSIDE_GPU_WINDOW"
	ErrTypePauseLLMFailed   = "PAUSE_LLM_FAILED"
	ErrTypeRestoreLLMFailed = "RESTORE_LLM_FAILED"
)

var (
	ErrOutsideGPUWindow = errors.New("workflows: outside overnight gpu window")
	ErrRestoreLLMFailed = errors.New("workflows: failed to restore vllm")
)
```

### 3.2 `GPUWindowSchedule` & Methods

- Fields (with JSON tags): `Timezone string`, `StartHour int`, `StartMinute int`, `CutoffHour int`, `CutoffMinute int`, `HardEndHour int`, `HardEndMinute int`, `MaxShorts int`.
- `DefaultGPUWindowSchedule() GPUWindowSchedule`: returns `America/Los_Angeles`, `00:30` start, `05:30` cutoff, `05:45` hard end, `MaxShorts: 6`.
- `GPUWindowScheduleFromConfig(cfg config.GPUWindowConfig) (GPUWindowSchedule, error)`: starts from `DefaultGPUWindowSchedule()`, overrides non-empty `Timezone`, `StartPT`, `CutoffPT`, `HardEndPT` (parsed strictly as `HH:MM`), and `MaxShortsPerNight > 0`. Calls `Validate()`.
- `(s GPUWindowSchedule) Validate() error`: validates non-empty loadable IANA `Timezone`, hours in `[0,23]`, minutes in `[0,59]`, `startMin < cutoffMin <= hardEndMin`, and `MaxShorts` in `[1,24]`. Returns wrapped `ErrInvalidInput` on failure.
- `(s GPUWindowSchedule) CutoffTime(now time.Time) (time.Time, error)`: returns `time.Date(y, m, d, s.CutoffHour, s.CutoffMinute, 0, 0, loc)` in `s.Timezone` (DST-safe).
- `(s GPUWindowSchedule) HardEndTime(now time.Time) (time.Time, error)`: returns `time.Date(y, m, d, s.HardEndHour, s.HardEndMinute, 0, 0, loc)` in `s.Timezone` (DST-safe).
- `(s GPUWindowSchedule) CanDispatchNext(now time.Time, dispatchedCount int, urgentOverride bool) (bool, string, error)`:
  - Validates `s` and rejects `dispatchedCount < 0` with `ErrInvalidInput`.
  - If `dispatchedCount >= s.MaxShorts`: returns `(false, "max_shorts_reached", nil)`.
  - If `urgentOverride`: returns `(true, "", nil)`.
  - Evaluates `curMin := now.In(loc).Hour()*60 + now.In(loc).Minute()`:
    - `curMin < startMin`: returns `(false, "before_window_start", nil)`.
    - `curMin >= cutoffMin`: returns `(false, "cutoff_reached", nil)`.
    - otherwise: returns `(true, "", nil)`.
- `(s GPUWindowSchedule) RemainingUntilHardEnd(now time.Time) (time.Duration, error)`: returns `max(0, hardEnd.Sub(now))`.

### 3.3 `DispatchPlanEntry` & `PlanDRRDispatches`

- `DispatchPlanEntry`: `WorkflowID string`, `ChannelID int64`, `ChannelSlug string`, `SlotWave int`, `PriorityRank int`, `ScheduledPublishAt *time.Time` (all with JSON tags).
- `PlanDRRDispatches(candidates []db.DRRCandidate, now time.Time, maxDispatches int) ([]DispatchPlanEntry, error)`:
  - Rejects `maxDispatches < 0` or `now.IsZero()` with `ErrInvalidInput`.
  - If `maxDispatches == 0 || len(candidates) == 0`, returns `(nil, nil)`.
  - Filters out blank `WorkflowID` or `SlotWave <= 0`, delegates ordering and `SlotWave <= MaxDailyUploads` capping to `db.RankDRRCandidates(valid, maxDispatches)`.
  - Tracks `seenPerChannel[c.ChannelID]`: first dispatch for a channel (`k == 0`) sets `ScheduledPublishAt = nil`; subsequent dispatches (`k >= 1`) set `pubAt := now.UTC().Add(time.Duration(k*cadenceHours)*time.Hour)` where `cadenceHours = c.PublishCadenceHours` (or `DefaultPublishCadenceHours` if `<= 0`). Never mutates input slice.

### 3.4 `ScheduleDefinition` Builders

- `ScheduleDefinition`: `ID, WorkflowName, TaskQueue string; Hour, Minute int; Interval time.Duration; Timezone string; OverlapSkip, Paused bool; Note string; Args []any`.
- `BuildCoreScheduleDefinitions(cfg *config.Config) ([]ScheduleDefinition, error)`:
  - Rejects `cfg == nil` with `ErrInvalidInput`.
  - Returns 2 definitions:
    1. `ScheduleIDGPUWindowBatch` (`"gpu-window-batch-nightly"`): `WorkflowName: "GPUWindowBatchWorkflow"`, `TaskQueue: cpuQueue`, `Hour/Minute/Timezone` from `GPUWindowScheduleFromConfig(cfg.GPUWindow)`, `OverlapSkip: true`, `Args: []any{GPUWindowBatchInput{Schedule: sched}}`.
    2. `ScheduleIDUploadDispatcher` (`"upload-dispatcher-daily"`): `WorkflowName: "UploadDispatcherWorkflow"`, `TaskQueue: cpuQueue`, `Hour: 0`, `Minute: 5`, `Timezone: quotaTZ` (default `America/Los_Angeles`, validated via `time.LoadLocation`), `OverlapSkip: true`, `Args: []any{UploadDispatcherInput{MaxDispatches: maxUploads}}` (`cfg.YouTube.MaxDailyUploads()`, default `6` if `<= 0`).
- `BuildChannelScheduleDefinitions(channels []db.Channel, taskQueue string) []ScheduleDefinition`:
  - Copies and sorts channels by `Slug` ascending.
  - Emits one `ScheduleDefinition` per channel with non-empty trimmed `Slug`: `ID: ScheduleIDChannelPrefix + ch.Slug`, `WorkflowName: "ProduceShortWorkflow"`, `TaskQueue: taskQueue` (default `TaskQueueCPU`), `Interval: time.Duration(cadence)*time.Hour` (default `6h`), `Timezone: DefaultBatchTimezone`, `OverlapSkip: true`, `Paused: !ch.Enabled`, `Args: []any{ProduceShortInput{Channel: ..., ChannelID: ch.ID}}`.

---

## 4. Slice 2: `internal/workflows/batch_window.go` & `batch_window_test.go`

### 4.1 Consumer Interface & Activities

- `type BatchRunStore interface { ListRunsByState(ctx context.Context, state db.RunState, limit int) ([]db.Run, error); GetRun(ctx context.Context, workflowID string) (db.Run, error) }` with `var _ BatchRunStore = (*db.Store)(nil)`.
- `var ( batchCPUActs *BatchCPUActivities; batchGPUActs *BatchGPUActivities )`.
- `BatchCPUActivities`: `NewBatchCPUActivities(store BatchRunStore) (*BatchCPUActivities, error)` (via `requireDependency`):
  - `ListReadyForVideoRunsActivity(ctx, ListReadyForVideoRunsInput{Limit int}) (ListReadyForVideoRunsOutput{WorkflowIDs []string}, error)`: rejects `Limit <= 0` with non-retryable `ErrTypeInvalidInput`; queries `store.ListRunsByState(ctx, db.RunStateReadyForVideoWindow, in.Limit)`.
  - `GetRunStateActivity(ctx, GetRunStateInput{WorkflowID string}) (GetRunStateOutput{WorkflowID string; State db.RunState}, error)`: rejects blank `WorkflowID` with non-retryable `ErrTypeInvalidInput`; queries `store.GetRun(ctx, wfID)`.
- `BatchGPUActivities`: `NewBatchGPUActivities(runner gpuexec.Runner) (*BatchGPUActivities, error)` (via `requireDependency`):
  - `PauseLLMActivity(ctx) (PauseLLMOutput{Mode gpuexec.PauseMode}, error)`: calls `runner.PauseLLM(ctx)`.
  - `RestoreLLMActivity(ctx, RestoreLLMInput{Mode gpuexec.PauseMode}) error`: calls `runner.RestoreLLM(ctx, in.Mode)`.

### 4.2 `GPUWindowBatchWorkflow` Contract

- `GPUWindowBatchInput`: `Schedule GPUWindowSchedule; UrgentOverride bool; TargetWorkflows []string; PollInterval time.Duration; RunWaitTimeout time.Duration`.
- `GPUWindowBatchOutput`: `BatchWorkflowID string; PauseMode gpuexec.PauseMode; DispatchedRuns, CompletedRuns, TimedOutRuns, FailedSignals []string; StoppedReason string; LLMRestored, UrgentOverride bool`.
- `BatchWindowStatusSnapshot`: `BatchWorkflowID, Phase, CurrentRunID, StoppedReason string; PauseMode gpuexec.PauseMode; DispatchedCount int; DispatchedRuns, CompletedRuns []string; LLMRestored, UrgentOverride bool`.
- Workflow flow:
  1. Default zero-value `in.Schedule` to `DefaultGPUWindowSchedule()` (if `Timezone == ""` and all time/cap fields are zero); validate `sched.Validate()` -> non-retryable `ErrTypeInvalidInput` on error. Reject negative `PollInterval` or `RunWaitTimeout` with non-retryable `ErrTypeInvalidInput`; default zero values to `DefaultBatchPollInterval` (`30s`) and `DefaultBatchRunWaitTimeout` (`60m`).
  2. Register `QueryBatchWindowStatus` returning a deep copy of the live status snapshot.
  3. Check initial `sched.CanDispatchNext(workflow.Now(ctx), 0, in.UrgentOverride)`: if `!ok`, return cleanly with `StoppedReason: reason` and `LLMRestored: false` without invoking `PauseLLMActivity`.
  4. Resolve candidate workflow IDs: if `len(in.TargetWorkflows) > 0`, deduplicate trimmed non-empty IDs capped to `sched.MaxShorts`; else execute `batchCPUActs.ListReadyForVideoRunsActivity` on `TaskQueueCPU` (`StartToClose: 30s`, `MaxAttempts: 3`, non-retryable `ErrTypeInvalidInput`). If zero candidates, return cleanly with `StoppedReason: "no_queued_runs"` without invoking `PauseLLMActivity`.
  5. Execute `batchGPUActs.PauseLLMActivity` ONCE on `TaskQueueGPU` (`StartToClose: PauseLLMStartToCloseTimeout`, `MaxAttempts: PauseLLMMaxAttempts`, non-retryable `ErrTypeInvalidInput`).
  6. Register `defer` using `disconnCtx, cancel := workflow.NewDisconnectedContext(ctx)` executing `batchGPUActs.RestoreLLMActivity` on `TaskQueueGPU` with `ScheduleToCloseTimeout: 10m`, `StartToCloseTimeout: 3m`, `RetryPolicy: {InitialInterval: 5s, BackoffCoefficient: 2.0, MaximumInterval: 1m, MaximumAttempts: 10}`. Sets `out.LLMRestored = (err == nil)`. If `err != nil`, preserves/returns error in `retErr`.
  7. Iterate candidates sequentially:
     - Check `sched.CanDispatchNext(workflow.Now(ctx), len(out.DispatchedRuns), in.UrgentOverride)`; if `!ok`, set `out.StoppedReason = reason` and `break`.
     - Signal external workflow `SignalReadyForVideoWindow` with `ReadyForVideoWindowSignalPayload{BatchWorkflowID, DispatchedAt, UrgentOverride, WindowCutoffPT}`. On error, append to `out.FailedSignals` and continue.
     - Append `wfID` to `out.DispatchedRuns`.
     - Await GPU release via `awaitRunGPURelease(ctx, wfID, pollInterval, deadline)` polling `GetRunStateActivity` until `state != RunStateReadyForVideoWindow && state != RunStateRenderingVideo`. On completion, append to `out.CompletedRuns`. On cancellation (`ctx.Err() != nil`), return `(out, ctx.Err())` so disconnected `RestoreLLM` still runs. On deadline expiry, append to `out.TimedOutRuns`, set `StoppedReason: "hard_end_reached"`, and `break`.
  8. If `StoppedReason == ""`, set `StoppedReason = "completed"`. Return `(out, nil)`.

### 4.3 `batch_window_test.go` Requirements (`<= 400` LOC)

- All tests named `TestBatchWindow*`.
- Distinct unexported fakes (`fakeBatchRunStore`, `fakeBatchGPURunner`) with mutex/atomic synchronization for Temporal goroutine callbacks.
- 4-category boundary tests:
  - (a) Invalid inputs/config (`nil` store/runner, negative `Limit`, empty `WorkflowID`, invalid schedule, negative timeouts).
  - (b) PT `00:30-05:30/05:45` boundaries, spring-forward (23h) & fall-back (25h) DST transitions, max `6` Shorts cap, mid-batch `05:30` cutoff halt, `UrgentOverride` bypass, outside-window & empty-queue early exit without `PauseLLM`.
  - (c) Mid-batch `CancelWorkflow()` triggering `NewDisconnectedContext` `RestoreLLMActivity`, plus `-race` concurrent pure helper checks.
  - (d) Strict sequential dispatch ordering (run 2 signaled only after run 1 exits GPU states), signal failure resilience, `RestoreLLM` failure propagation, `QueryBatchWindowStatus` deep copy, and `BuildCoreScheduleDefinitions` / `BuildChannelScheduleDefinitions`.

---

## 5. Slice 3: `internal/workflows/upload_dispatcher.go`, `upload_dispatcher_test.go` & `cmd/schedule-sync/main.go`

### 5.1 `internal/workflows/upload_dispatcher.go`

- `type QuotaDispatchStore interface { SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]db.DRRCandidate, error) }` with `var _ QuotaDispatchStore = (*db.Store)(nil)`.
- `var dispatcherActs *DispatcherActivities`.
- `DispatcherActivities` (`NewDispatcherActivities(store QuotaDispatchStore, quota QuotaChecker) (*DispatcherActivities, error)`):
  - `SelectQuotaDeferredActivity(ctx, SelectQuotaDeferredInput{Now time.Time; Limit int}) (SelectQuotaDeferredOutput{Candidates []db.DRRCandidate; QuotaStatus youtube.QuotaStatus}, error)`: rejects `Limit < 0` with non-retryable `ErrTypeInvalidInput`; defaults `Limit == 0` -> `50`, `Now.IsZero()` -> `time.Now()`.
- `UploadDispatcherInput`: `MaxDispatches int; CandidateCap int`.
- `UploadDispatcherOutput`: `DispatcherWorkflowID, UsageDatePT, SkippedReason string; RemainingQuotaSlots int; Dispatched []DispatchPlanEntry; FailedSignals []string`.
- `UploadDispatcherWorkflow(ctx workflow.Context, in UploadDispatcherInput) (UploadDispatcherOutput, error)`:
  1. Reject `in.MaxDispatches < 0 || in.CandidateCap < 0` with non-retryable `ErrTypeInvalidInput`. Default `MaxDispatches` -> `6`, `CandidateCap` -> `50`.
  2. Register `QueryUploadDispatcherStatus` returning a deep copy of current `UploadDispatcherOutput`.
  3. Call `dispatcherActs.SelectQuotaDeferredActivity` on `TaskQueueCPU` (`StartToClose: 30s`, `MaxAttempts: 3`, non-retryable `ErrTypeInvalidInput`).
  4. Set `UsageDatePT` and `RemainingQuotaSlots`. Compute `effectiveLimit := min(maxDispatches, QuotaStatus.RemainingUploadSlots)`. If `<= 0`, return `SkippedReason: "quota_exhausted"`. If `len(Candidates) == 0`, return `SkippedReason: "no_deferred_runs"`.
  5. Call `PlanDRRDispatches(Candidates, now, effectiveLimit)`. If empty, return `SkippedReason: "all_candidates_capped"`.
  6. Signal each planned run via `workflow.SignalExternalWorkflow(ctx, entry.WorkflowID, "", SignalDispatchQuotaSlot, DispatchQuotaSlotSignalPayload{DispatcherWorkflowID, DispatchedAt, ScheduledPublishAt}).Get(ctx, nil)`. Append failures to `FailedSignals`, successes to `Dispatched`. Return `(out, nil)`.

### 5.2 `upload_dispatcher_test.go` Requirements (`<= 400` LOC)

- All tests named `TestUploadDispatcher*`.
- Distinct unexported fakes (`fakeQuotaDispatchStore`, `fakeDispatchQuotaChecker`) with mutex/atomic synchronization.
- 4-category boundary tests:
  - (a) Invalid inputs/config (`nil` deps, negative `MaxDispatches`/`CandidateCap`/`Limit`, zero `now` in `PlanDRRDispatches`, non-mutation of input slice).
  - (b) Reserved daily slots priority over DRR ratio, DRR fairness ratio (`PriorityWeight / (Recent7DUploads + SlotWave)`), tie-breakers, `MaxDailyUploads` filtering, per-channel `PublishCadenceHours` spacing (1st `nil`, 2nd `+cadence`, 3rd `+2*cadence`, default `6h`), `RemainingUploadSlots` cap (e.g. `2`, `0` -> `quota_exhausted`), and max `6` dispatches cap.
  - (c) Concurrent `PlanDRRDispatches` and `SelectQuotaDeferredActivity` execution under `-race`.
  - (d) Partial `SignalExternalWorkflow` failure resilience, `QueryUploadDispatcherStatus` deep copy, and exact `DispatchQuotaSlotSignalPayload` inspection.

### 5.3 `cmd/schedule-sync/main.go`

- `package main`, structured JSON `slog` logging (zero secrets), no direct `go.temporal.io/api` imports.
- Consumer interfaces:
  - `channelSyncStore`: `Migrate(ctx context.Context) ([]string, error)`, `UpsertChannel(ctx context.Context, ch config.ChannelConfig) (db.Channel, error)`.
  - `temporalScheduleClient`: `Create(ctx context.Context, options client.ScheduleOptions) (client.ScheduleHandle, error)`, `GetHandle(ctx context.Context, scheduleID string) client.ScheduleHandle`.
- `main()`: loads `config.Load()`, connects `db.New(ctx, cfg.Database.DSN, cfg.Security.OAuthTokenKey)` (defer `Close()`), dials `client.Dial(client.Options{HostPort: cfg.Temporal.Host, Namespace: cfg.Temporal.Namespace})` (defer `Close()`), executes `syncAll(ctx, cfg, store, tc.Schedule())`.
- `syncAll`: runs `store.Migrate`, upserts all `cfg.Channels`, builds core + channel `workflows.ScheduleDefinition` lists, and calls `reconcileSchedule(ctx, sc, def)`.
- `reconcileSchedule`: converts `workflows.ScheduleDefinition` to `client.ScheduleOptions` (`Intervals` when `Interval > 0`, else `Calendars` + `TimeZoneName`), attempts `sc.Create`, and on `errors.Is(err, temporal.ErrScheduleAlreadyRunning)` calls `sc.GetHandle(ctx, def.ID).Update(...)` updating `Spec`, `Action`, `State.Paused`, and `State.Note` idempotently.
