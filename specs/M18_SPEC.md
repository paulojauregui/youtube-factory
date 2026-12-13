# Milestone M18 Specification: Temporal ProduceShortWorkflow, Signals & Activities

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M18`
**Branch:** `agy-wt/M18`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/workflows/activities.go` (constants, enums, errors, `BuildWorkflowID`, signal/query payloads, consumer interfaces)
- `internal/workflows/activities_cpu.go` (`CPUActivitiesConfig`, `CPUActivities`, `NewCPUActivities`, 9 CPU activities)
- `internal/workflows/activities_gpu.go` (`GPUActivitiesConfig`, `GPUActivities`, `NewGPUActivities`, 4 GPU activities, `classifyGPUStageError`)
- `internal/workflows/produce_short.go` (`ProduceShortInput`, `ProduceShortOutput`, `ProduceShortWorkflow`, deterministic helpers)
- `internal/workflows/produce_short_test.go` (test harness fakes + core workflow/policy/OOM/activity unit tests)
- `internal/workflows/produce_short_gates_test.go` (script gate, final review, 7d timer stop + quota deferral, OAuth recovery tests)

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/workflows && go vet ./internal/workflows/... && go test -v -race -run TestProduceShort ./internal/workflows/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package workflows` under `internal/workflows/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Use `go.temporal.io/sdk/{activity,temporal,testsuite,workflow}`, `github.com/stretchr/testify/require` (in tests if desired) or standard `testing`, Go standard library packages (`bytes`, `context`, `encoding/json`, `errors`, `fmt`, `io`, `os`, `path/filepath`, `sort`, `strconv`, `strings`, `time`, `_ "time/tzdata"`), and existing internal packages (`config`, `db`, `s3store`, `discovery`, `script`, `broll`, `composite`, `gpuexec`, `notify`, `youtube`).
3. **Do NOT modify files outside `internal/workflows/`** (except `go.mod`/`go.sum` already prepared for `go.temporal.io/sdk` and `github.com/stretchr/testify`).
4. **Design by Contract (DbC):** Every exported type, constant block, sentinel error `var` block, interface, constructor, function, and method MUST carry a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
5. **Zero Emojis:** Prohibited in all source code, comments, error messages, tests, and specifications.
6. **Secret Hygiene:** Never embed S3 credentials, API keys, or OAuth tokens in any ML `StageSpec` JSON written to S3, workflow inputs/outputs, query snapshots, or error strings.
7. **Temporal Determinism:** Inside `ProduceShortWorkflow` and its workflow-level helpers in `produce_short.go`, NEVER call `time.Now()`, `time.Sleep()`, `math/rand`, or iterate Go maps in an order that affects activity execution or state transitions. Use `workflow.Now(ctx)`, `workflow.NewTimer(ctx, d)`, `workflow.WithCancel(ctx)`, `workflow.NewSelector(ctx)`, `workflow.Go`, and explicit sorted scene indices (`1..N`).
8. **Split Worker Queues:** Activities are cleanly split across `CPUActivities` (`yt-cpu-queue`) and `GPUActivities` (`yt-gpu-queue`) so `cmd/cpu-worker` and `cmd/gpu-worker` register only their respective queue's activities.

---

## 2. `internal/workflows/activities.go` Specification

### 2.1 Constants & Enums

```go
const (
	// TaskQueueCPU serves discovery, script generation, B-roll, FFmpeg compositing,
	// notifications, quota checks, DB state persistence, and YouTube upload.
	TaskQueueCPU = "yt-cpu-queue"
	// TaskQueueGPU serves single-concurrency GB10 ML stages (TTS, Aligner, Image, Video).
	TaskQueueGPU = "yt-gpu-queue"

	// Temporal signal names matching internal/notify and Dashboard handlers.
	SignalApproveScript        = notify.SignalApproveScript        // "ApproveScriptSignal"
	SignalApprovePublish       = notify.SignalApprovePublish       // "ApprovePublishSignal"
	SignalRejectShort          = notify.SignalRejectShort          // "RejectShortSignal"
	SignalRegenerateScene      = "RegenerateSceneSignal"
	SignalReburnSubtitles      = "ReburnSubtitlesSignal"
	SignalMarkManuallyUploaded = "MarkManuallyUploadedSignal"
	SignalReadyForVideoWindow  = "ReadyForVideoWindowSignal"
	SignalDispatchQuotaSlot    = "DispatchQuotaSlotSignal"
	SignalOAuthRestored        = "OAuthRestoredSignal"

	// Temporal query name exposing live workflow status snapshots.
	QueryWorkflowStatus = "workflow_status"

	// ApplicationError types for deterministic non-retryable classification.
	ErrTypeInvalidInput      = "INVALID_INPUT"
	ErrTypeStageDataErr      = "STAGE_DATA_ERR"
	ErrTypeGPUOOM            = "GPU_OOM"
	ErrTypeQuotaExceeded     = "QUOTA_EXCEEDED"
	ErrTypeOAuthExpired      = "YT_OAUTH_EXPIRED"
	ErrTypeSafeZoneViolation = "SAFE_ZONE_VIOLATION"

	// Gate & stage timing defaults.
	DefaultScriptGateTimeout     = 24 * time.Hour
	DefaultFinalGateTimeout      = 168 * time.Hour // 7 days
	DefaultGateWarningLead       = 4 * time.Hour
	DefaultStockCandidatesPerScene = 3
	DefaultDiscoveryLimit        = 20

	// Default ML container image references.
	DefaultImageTTS     = "ghcr.io/paulojauregui/youtube-factory-ml-tts:latest"
	DefaultImageAligner = "ghcr.io/paulojauregui/youtube-factory-ml-aligner:latest"
	DefaultImageImage   = "ghcr.io/paulojauregui/youtube-factory-ml-image:latest"
	DefaultImageVideo   = "ghcr.io/paulojauregui/youtube-factory-ml-video:latest"

	// Default ML stage execution timeouts (seconds).
	DefaultTTSTimeoutSec     = 180
	DefaultAlignerTimeoutSec = 120
	DefaultImageTimeoutSec   = 300
	DefaultVideoTimeoutSec   = 900
)
```

- `type VideoModelTier string`:
  - `VideoModelTierA14B VideoModelTier = "wan2.2-a14b"`
  - `VideoModelTier5B VideoModelTier = "wan2.2-ti2v-5b"`
  - `VideoModelTierStock VideoModelTier = "stock_fallback"`
  - `(t VideoModelTier) Valid() bool`
- `type RegenScope string`:
  - `RegenScopeKeyframeOnly RegenScope = "keyframe_only"`
  - `RegenScopeSwapStock RegenScope = "swap_stock"`
  - `RegenScopeClipOnly RegenScope = "clip_only"`
  - `RegenScopeKeyframeAndClip RegenScope = "keyframe_and_clip"`
  - `(s RegenScope) Valid() bool`

### 2.2 Sentinel Errors & Helpers

```go
var (
	ErrInvalidInput = errors.New("workflows: invalid input")
	ErrInvalidConfig = errors.New("workflows: invalid activity configuration")
)
```

- `BuildWorkflowID(channelSlug string, now time.Time, sourceURLHash string) (string, error)`:
  - Pre-conditions: `channelSlug` trimmed non-empty, `sourceURLHash` trimmed length >= 12.
  - Post-conditions: returns `fmt.Sprintf("short-%s-%s-%s", slug, now.UTC().Format("20060102"), strings.ToLower(hash[:12]))` (or wrapped `ErrInvalidInput`).

### 2.3 Signal & Query Payload Types

- `ApproveScriptSignalPayload`: `Reviewer string`, `Gate notify.Gate`, `GateVersion int`, `Source string` (JSON tags matching `notify.ApproveSignalPayload`).
- `ApprovePublishSignalPayload`: `Reviewer string`, `Gate notify.Gate`, `GateVersion int`, `Source string`.
- `RejectShortSignalPayload`: `Reviewer string`, `Gate notify.Gate`, `GateVersion int`, `ReasonCode db.ReasonCode`, `Notes string`, `Source string` (JSON tags matching `notify.RejectSignalPayload`).
- `RegenerateSceneSignalPayload`: `SceneNumber int`, `Scope RegenScope`, `PromptOverride string`, `StockCandidateIndex int`, `Reviewer string`, `GateVersion int`, `Notes string`.
- `ReburnSubtitlesSignalPayload`: `WordTimingsS3Key string`, `SubtitlesS3Key string`, `UpdatedWordTimingsJSON []byte`, `UpdatedSubtitlesASS string`, `Reviewer string`, `GateVersion int`, `Notes string`.
- `MarkManuallyUploadedSignalPayload`: `VideoID string`, `Reviewer string`, `GateVersion int`, `Notes string`.
- `ReadyForVideoWindowSignalPayload`: `BatchWorkflowID string`, `DispatchedAt time.Time`, `UrgentOverride bool`, `WindowCutoffPT time.Time`.
- `DispatchQuotaSlotSignalPayload`: `DispatcherWorkflowID string`, `DispatchedAt time.Time`, `ScheduledPublishAt *time.Time`.
- `OAuthRestoredSignalPayload`: `ChannelID int64`, `RestoredBy string`, `RestoredAt time.Time`.
- `SceneArtifactState`: `SceneNumber int`, `KeyframeVersion int`, `KeyframeS3Key string`, `ClipVersion int`, `ClipS3Key string`, `SourceTier VideoModelTier`, `StockCandidateKeys []string`, `SHA256 string`.
- `WorkflowStatusSnapshot`: `WorkflowID string`, `ChannelSlug string`, `TopicID int64`, `State db.RunState`, `GateVersion int`, `ScriptS3Key string`, `NarrationS3Key string`, `WordTimingsS3Key string`, `SubtitlesS3Key string`, `ThumbnailS3Key string`, `ContactSheetS3Key string`, `FinalS3Key string`, `FinalVersion int`, `YTVideoID string`, `RenderProvenance string`, `DegradedReason string`, `ExpiresAt *time.Time`, `QuotaDeferredUntil *time.Time`, `ActiveSceneVersions map[int]SceneArtifactState`, `PendingGPUScenes []int`.

### 2.4 Consumer Interfaces (Natively Implemented by `internal/*`)

Declare consumer interfaces and compile-time `var _ ...` assertions:
- `RunRepository`:
  - `CreateRun(ctx context.Context, run db.Run) error`
  - `GetRun(ctx context.Context, workflowID string) (db.Run, error)`
  - `UpdateRunState(ctx context.Context, workflowID string, state db.RunState, errMsg *string) error`
  - `RecordReviewDecision(ctx context.Context, decision db.ReviewDecision) (db.ReviewDecision, error)`
  - `GetChannelByID(ctx context.Context, id int64) (db.Channel, error)`
  - `GetChannelBySlug(ctx context.Context, slug string) (db.Channel, error)`
  - `RecordChannelOAuthError(ctx context.Context, channelID int64, status db.OAuthStatus, errMsg string) error`
  - `var _ RunRepository = (*db.Store)(nil)`
- `ObjectStore`:
  - `PutJSON(ctx context.Context, key string, v any) (*s3store.PutResult, error)`
  - `GetJSON(ctx context.Context, key string, dst any) (s3store.ObjectMeta, error)`
  - `PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*s3store.PutResult, error)`
  - `GetObject(ctx context.Context, key string) (io.ReadCloser, s3store.ObjectMeta, error)`
  - `GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, s3store.ObjectMeta, error)`
  - `HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error)`
  - `var _ ObjectStore = (*s3store.Client)(nil)`
- `TopicDiscoverer`:
  - `SelectTopTopic(ctx context.Context, channelID int64, niche discovery.Niche, limit int) (db.Topic, error)`
  - `var _ TopicDiscoverer = (*discovery.Service)(nil)`
- `ScriptGenerator`:
  - `Generate(ctx context.Context, req script.GenerateRequest) (*script.ShortScript, error)`
  - `var _ ScriptGenerator = (*script.Generator)(nil)`
- `BRollFetcher`:
  - `FetchSceneCandidates(ctx context.Context, store broll.ObjectStore, req broll.SceneFetchRequest) ([]broll.StoredCandidate, error)`
  - `var _ BRollFetcher = (*broll.Client)(nil)`
- `MusicPicker`:
  - `SelectForChannel(ch config.ChannelConfig, seed string) (broll.MusicSelection, error)`
  - `var _ MusicPicker = (*broll.MusicSelector)(nil)`
- `VideoCompositor`:
  - `Composite(ctx context.Context, req composite.CompositeRequest) (*composite.CompositeResult, error)`
  - `GenerateContactSheet(ctx context.Context, inputs []string, outputPath string) (*composite.ContactSheetResult, error)`
  - `var _ VideoCompositor = (*composite.Compositor)(nil)`
- `ReviewNotifier`:
  - `SendReviewCard(ctx context.Context, card notify.ReviewCard) (notify.SentMessage, error)`
  - `SendReviewCardFromS3(ctx context.Context, store notify.ObjectStore, card notify.ReviewCard, s3Key string) (notify.SentMessage, error)`
  - `var _ ReviewNotifier = (*notify.Client)(nil)`
- `QuotaChecker`:
  - `CanUpload(ctx context.Context, withThumbnail bool) (bool, youtube.QuotaStatus, error)`
  - `ReserveUpload(ctx context.Context, withThumbnail bool) (youtube.QuotaStatus, error)`
  - `RecordExternalQuotaExhaustion(ctx context.Context) (youtube.QuotaStatus, error)`
  - `Status(ctx context.Context) (youtube.QuotaStatus, error)`
  - `var _ QuotaChecker = (*youtube.QuotaGuard)(nil)`
- `YouTubeUploader`:
  - `UploadShort(ctx context.Context, req youtube.UploadRequest) (*youtube.UploadResult, error)`
  - `var _ YouTubeUploader = (*youtube.Uploader)(nil)`

### 2.5 `CPUActivities` Struct, Config, Inputs/Outputs, and Methods

`CPUActivitiesConfig`:
- `Repo RunRepository`
- `Store ObjectStore`
- `Discoverer TopicDiscoverer`
- `Generator ScriptGenerator`
- `BRoll BRollFetcher`
- `Music MusicPicker`
- `Compositor VideoCompositor`
- `Notifier ReviewNotifier`
- `Quota QuotaChecker`
- `Uploader YouTubeUploader`
- `LUTDir string`
- `FontsDir string`
- `TempDir string` (defaults to `os.TempDir()` when empty)

`NewCPUActivities(cfg CPUActivitiesConfig) (*CPUActivities, error)` validates non-nil required dependencies or returns wrapped `ErrInvalidConfig`. (Allow optional dependencies only if clearly checked when each activity executes, or require core dependencies `Repo` and `Store` in constructor and validate activity-specific dependencies cleanly; actually requiring `Repo` and `Store` at minimum and validating each activity dependency makes tests lightweight while keeping production construction safe!)

Activities on `*CPUActivities`:
1. `UpdateRunStateActivity(ctx context.Context, in UpdateRunStateInput) error`:
   - `UpdateRunStateInput`: `WorkflowID`, `ChannelID int64`, `TopicID *int64`, `CreateIfMissing bool`, `State db.RunState`, `GateVersion int`, `ScriptS3Key`, `FinalS3Key`, `ThumbnailS3Key`, `ContactSheetS3Key`, `WordTimingsS3Key`, `ActiveSceneVersions json.RawMessage`, `RenderProvenance`, `DegradedReason`, `ExpiresAt *time.Time`, `QuotaDeferredUntil *time.Time`, `YTVideoID`, `ErrorMessage *string`, `Decision *db.ReviewDecision`.
   - If `in.CreateIfMissing`, calls `Repo.CreateRun(ctx, ...)` (if already exists or on subsequent updates, calls `Repo.UpdateRunState(ctx, in.WorkflowID, in.State, in.ErrorMessage)`). If `in.Decision != nil`, calls `Repo.RecordReviewDecision(ctx, *in.Decision)`.
2. `DiscoverTopicActivity(ctx context.Context, in DiscoverTopicInput) (DiscoverTopicOutput, error)`:
   - `DiscoverTopicInput`: `ChannelID int64`, `Niche string`, `Limit int`.
   - `DiscoverTopicOutput`: `Topic db.Topic`.
   - Validates input, calls `Discoverer.SelectTopTopic(ctx, in.ChannelID, discovery.Niche(in.Niche), limit)`.
3. `GenerateScriptActivity(ctx context.Context, in GenerateScriptInput) (GenerateScriptOutput, error)`:
   - `GenerateScriptInput`: `WorkflowID string`, `TopicTitle string`, `TopicSummary string`, `Niche string`, `BrandTokens *config.BrandTokens`, `Version int`.
   - `GenerateScriptOutput`: `Script script.ShortScript`, `ScriptS3Key string`, `SHA256 string`.
   - Calls `Generator.Generate`, validates script, computes key via `s3store.ScriptKey(in.WorkflowID, version)`, uploads via `Store.PutJSON`.
4. `FetchFallbackBRollActivity(ctx context.Context, in FetchFallbackBRollInput) (FetchFallbackBRollOutput, error)`:
   - `FetchFallbackBRollInput`: `WorkflowID string`, `Channel config.ChannelConfig`, `Script script.ShortScript`, `CandidatesPerScene int`.
   - `FetchFallbackBRollOutput`: `SceneStockKeys map[int][]string`, `BGMTrack *broll.MusicTrack`, `BGMS3Key string`.
   - For each scene in `in.Script.Scenes`, calls `BRoll.FetchSceneCandidates` (`Orientation: "portrait"`, `Count: candidatesPerScene`, `MinDuration: scene.DurationSec`, `SkipExisting: true`) and collects S3 keys. Optionally calls `Music.SelectForChannel` if `Music != nil` (non-fatal fallback or returns error only if configured).
5. `CompositeVideoActivity(ctx context.Context, in CompositeVideoInput) (CompositeVideoOutput, error)`:
   - `CompositeVideoInput`: `WorkflowID string`, `Channel config.ChannelConfig`, `SceneClipS3Keys []string`, `KeyframeS3Keys []string`, `NarrationS3Key string`, `SubtitlesS3Key string`, `BGMS3Key string`, `FinalVersion int`.
   - `CompositeVideoOutput`: `FinalS3Key string`, `ContactSheetS3Key string`, `AudioEnvelopeS3Key string`, `FinalSizeBytes int64`, `ASSDialogueCount int`, `ASSWarnings []string`.
   - Downloads clips, narration, subtitles, optional BGM, and keyframes (for contact sheet) into a temporary directory (`defer os.RemoveAll`), resolves LUT via `composite.ResolveLUTPath(a.lutDir, in.Channel.BrandTokens)`, invokes `Compositor.Composite`, uploads `final_vN.mp4`, `contact_sheet_vN.png` (if produced), and `audio_envelope.json` (if produced) to S3.
   - Maps `composite.ErrSafeZoneViolation` to `temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeSafeZoneViolation, err)`.
6. `ReburnSubtitlesActivity(ctx context.Context, in ReburnSubtitlesInput) (ReburnSubtitlesOutput, error)`:
   - `ReburnSubtitlesInput`: `WorkflowID string`, `NewVersion int`, `WordTimingsJSON []byte`, `SubtitlesASS string`.
   - `ReburnSubtitlesOutput`: `WordTimingsS3Key string`, `SubtitlesS3Key string`, `DialogueCount int`.
   - Validates `in.SubtitlesASS` with `composite.ValidateASS(in.SubtitlesASS)` (maps `composite.ErrSafeZoneViolation` to non-retryable `ErrTypeSafeZoneViolation`). Uploads `word_timings.json` (if non-empty) and `subtitles_vN.ass`.
7. `NotifyReviewActivity(ctx context.Context, in NotifyReviewInput) (NotifyReviewOutput, error)`:
   - `NotifyReviewInput`: `WorkflowID string`, `ChannelSlug string`, `Title string`, `Gate notify.Gate`, `GateVersion int`, `RenderProvenance string`, `DegradedReason string`, `ExpiresAt time.Time`, `IsExpiryWarning bool`, `ContactSheetS3Key string`.
   - `NotifyReviewOutput`: `MessageID int64`, `ChatID string`, `DeepLink string`.
   - Uses `Notifier.SendReviewCardFromS3` when `ContactSheetS3Key != ""`, else `Notifier.SendReviewCard`.
8. `CheckQuotaActivity(ctx context.Context, in CheckQuotaInput) (CheckQuotaOutput, error)`:
   - `CheckQuotaInput`: `WithThumbnail bool`.
   - `CheckQuotaOutput`: `Allowed bool`, `Status youtube.QuotaStatus`.
   - Calls `Quota.CanUpload(ctx, in.WithThumbnail)`.
9. `UploadYouTubeActivity(ctx context.Context, in UploadYouTubeInput) (UploadYouTubeOutput, error)`:
   - `UploadYouTubeInput`: `WorkflowID string`, `ChannelID int64`, `Title string`, `Description string`, `Tags []string`, `FinalS3Key string`, `ThumbnailS3Key string`, `PrivacyStatus string`, `PublishAt *time.Time`, `ContainsSyntheticMedia bool`.
   - `UploadYouTubeOutput`: `Result youtube.UploadResult`.
   - Downloads final video to temp file (so `os.File` satisfies `io.ReadSeeker` with `VideoSize`), optionally downloads thumbnail bytes, calls `Uploader.UploadShort` with `OnProgress` forwarding `activity.RecordHeartbeat(ctx, ...)` (safely ignoring panic/no-op if outside Temporal test/worker context? Wait: `activity.RecordHeartbeat` is safe in Temporal activity context, and in unit tests we can guard or use `testsuite.NewTestActivityEnvironment()`).
   - Error classification:
     - `errors.Is(err, youtube.ErrQuotaExceeded)` or `errors.Is(err, db.ErrQuotaExceeded)` -> `temporal.NewNonRetryableApplicationError(..., ErrTypeQuotaExceeded, err)` (after calling `Quota.RecordExternalQuotaExhaustion` if `Quota != nil`).
     - `errors.Is(err, youtube.ErrOAuthInvalidGrant)` or `errors.Is(err, youtube.ErrOAuthNotConfigured)` -> records `db.OAuthStatusExpired` via `Repo.RecordChannelOAuthError` (if `Repo != nil`) and returns `temporal.NewNonRetryableApplicationError(..., ErrTypeOAuthExpired, err)`.
     - Transient errors remain retryable.

### 2.6 `GPUActivities` Struct, Config, Inputs/Outputs, and Methods

`GPUActivitiesConfig`:
- `Runner gpuexec.Runner`
- `Store ObjectStore`
- `TTSImage string` (defaults to `DefaultImageTTS`)
- `AlignerImage string` (defaults to `DefaultImageAligner`)
- `ImageImage string` (defaults to `DefaultImageImage`)
- `VideoImage string` (defaults to `DefaultImageVideo`)

`NewGPUActivities(cfg GPUActivitiesConfig) (*GPUActivities, error)`.

Activities on `*GPUActivities`:
1. `SynthesizeNarrationActivity(ctx context.Context, in SynthesizeNarrationInput) (SynthesizeNarrationOutput, error)`:
   - `SynthesizeNarrationInput`: `WorkflowID string`, `Attempt int`, `Version int`, `ScriptS3Key string`, `VoicePreset string`, `ModelTier string`, `BrandTokens config.BrandTokens`, `Seed int64`.
   - `SynthesizeNarrationOutput`: `NarrationS3Key string`, `SentenceTimingsS3Key string`, `ModelUsed string`, `DurationSeconds float64`.
   - Builds `ml/tts` stage spec JSON (with `run_id`, `stage: "tts"`, `attempt`, `inputs: {script_s3_key}`, `outputs: {narration_wav_s3_key, sentence_timings_s3_key}`, `model_tier`, `voice_preset`, `seed`, `brand_tokens`; NO credentials!), uploads spec to `s3store.StageSpecKey(in.WorkflowID, "tts", attempt)`, calls `Runner.RunStage` forwarding heartbeats.
2. `AlignSubtitlesActivity(ctx context.Context, in AlignSubtitlesInput) (AlignSubtitlesOutput, error)`:
   - `AlignSubtitlesInput`: `WorkflowID string`, `Attempt int`, `Version int`, `AudioS3Key string`, `ScriptS3Key string`, `SentenceTimingsS3Key string`, `ModelTier string`, `BrandTokens config.BrandTokens`.
   - `AlignSubtitlesOutput`: `WordTimingsS3Key string`, `WERReportS3Key string`, `SubtitlesS3Key string`, `ModelUsed string`.
   - Uploads `ml/aligner` stage spec JSON (`inputs: {audio_s3_key, script_s3_key, sentence_timings_s3_key}`, `outputs: {word_timings_s3_key, wer_report_s3_key, subtitles_ass_s3_key}`, `brand_tokens`), calls `Runner.RunStage`.
3. `GenerateKeyframesActivity(ctx context.Context, in GenerateKeyframesInput) (GenerateKeyframesOutput, error)`:
   - `GenerateKeyframesInput`: `WorkflowID string`, `Attempt int`, `ScriptS3Key string`, `SceneVersions map[int]int`, `SceneNumbers []int`, `ThumbnailVersion int`, `RenderThumbnail bool`, `BrandTokens config.BrandTokens`, `Seed int64`.
   - `GenerateKeyframesOutput`: `KeyframeS3Keys map[int]string`, `ThumbnailS3Key string`, `ModelUsed string`.
   - Builds deterministic `keyframe_s3_keys` map for requested scenes via `s3store.KeyframeKey`, uploads `ml/image` stage spec JSON, calls `Runner.RunStage`.
4. `RenderSceneVideoActivity(ctx context.Context, in RenderSceneVideoInput) (RenderSceneVideoOutput, error)`:
   - `RenderSceneVideoInput`: `WorkflowID string`, `Attempt int`, `SceneNumber int`, `ClipVersion int`, `KeyframeS3Key string`, `Prompt string`, `ModelTier VideoModelTier`, `DurationSec int`, `ForceRegenerate bool`, `BrandTokens config.BrandTokens`, `Seed int64`.
   - `RenderSceneVideoOutput`: `SceneNumber int`, `ClipVersion int`, `ClipS3Key string`, `SHA256 string`, `ModelTier VideoModelTier`, `ModelUsed string`, `ReusedCheckpoint bool`, `DurationSeconds float64`.
   - Computes target `clipKey := s3store.ClipKey(in.WorkflowID, in.SceneNumber, in.ClipVersion)`.
   - **Idempotent S3 checkpointing:** When `!in.ForceRegenerate`, calls `Store.HeadObject(ctx, clipKey)`. If `err == nil` and `meta.SHA256 != ""`, returns immediately with `ReusedCheckpoint: true`, `SHA256: meta.SHA256`, `ClipS3Key: clipKey`, `ModelTier: in.ModelTier` without invoking `Runner.RunStage`.
   - Otherwise writes `ml/video` stage spec JSON (`run_id`, `stage: "video"`, `attempt`, `scene_number`, `model_tier`, `prompt`, `force_regenerate`, `inputs: {keyframe_s3_key}`, `outputs: {clip_s3_key}`, `brand_tokens`), invokes `Runner.RunStage` forwarding heartbeats.
   - Error mapping helper `classifyGPUStageError(err error) error`:
     - `errors.Is(err, gpuexec.ErrStageOOM)` -> `temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeGPUOOM, err)`
     - `errors.Is(err, gpuexec.ErrStageNonRetryable)` -> `temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeStageDataErr, err)`
     - `errors.Is(err, gpuexec.ErrInvalidSpec)` -> `temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalidInput, err)`
     - All other errors (`gpuexec.ErrStageRetryable`, transient S3) returned raw so Temporal retries up to `MaximumAttempts`.

---

## 3. `internal/workflows/produce_short.go` Specification

### 3.1 Workflow Input & Output

- `ProduceShortInput`:
  - `WorkflowID string` (optional; defaults to `workflow.GetInfo(ctx).WorkflowExecution.ID`)
  - `Channel config.ChannelConfig`
  - `ChannelID int64` (DB primary key for `runs.channel_id` and `topics`)
  - `Topic *db.Topic` (optional pre-selected topic; if nil, runs `DiscoverTopicActivity`)
  - `PriorityRank int` (defaults to `100` when <= 0)
  - `DryRunUpload bool`
  - `PrivacyStatus string` (defaults to `youtube.PrivacyPublic` or `youtube.PrivacyPrivate` if configured; default `youtube.PrivacyPublic`)
- `ProduceShortOutput`:
  - `WorkflowID string`
  - `ChannelSlug string`
  - `FinalState db.RunState`
  - `TopicID int64`
  - `ScriptS3Key string`
  - `FinalS3Key string`
  - `ThumbnailS3Key string`
  - `ContactSheetS3Key string`
  - `WordTimingsS3Key string`
  - `YTVideoID string`
  - `RenderProvenance string`
  - `DegradedReason string`
  - `GateVersion int`

### 3.2 `ProduceShortWorkflow(ctx workflow.Context, in ProduceShortInput) (ProduceShortOutput, error)`

Pre-conditions:
- `ctx` is a valid Temporal `workflow.Context`.
- `in.Channel.Slug` and `in.Channel.Niche` are non-empty; `in.ChannelID > 0`.

Post-conditions:
- Registers `QueryWorkflowStatus` handler returning a deterministic deep copy of `WorkflowStatusSnapshot`.
- Executes the exact Section 3.3 state machine:
  1. **Step 1 — DiscoverTopic:** If `in.Topic == nil`, state `DISCOVERING`, run `DiscoverTopicActivity` (`TaskQueueCPU`, STC `60s`, MaxAttempts `3`). Persist initial `runs` row (`CreateIfMissing: true`).
  2. **Step 2 — GenerateScript:** State `SCRIPTING`, run `GenerateScriptActivity` (`TaskQueueCPU`, STC `90s`, MaxAttempts `3`).
  3. **Step 3 — FetchFallbackBRoll:** Run `FetchFallbackBRollActivity` (`TaskQueueCPU`, STC `180s`, MaxAttempts `3`), populating per-scene `StockCandidateKeys` and `BGMS3Key`.
  4. **Step 4A — PreProd:** State `PREPROD`:
     - `SynthesizeNarrationActivity` (`TaskQueueGPU`, STC `180s`, Heartbeat `30s`, MaxAttempts `2`)
     - `AlignSubtitlesActivity` (`TaskQueueGPU`, STC `120s`, MaxAttempts `2`)
     - `GenerateKeyframesActivity` (`TaskQueueGPU`, STC `300s`, Heartbeat `30s`, MaxAttempts `2`) for all scenes `1..len(scenes)` + thumbnail.
     - Generate initial contact sheet (`CompositeVideoActivity` is after Stage 4B, or contact sheet S3 key is carried if keyframes/preprod produces it; `NotifyReviewActivity` handles empty `ContactSheetS3Key` by calling `SendReviewCard`).
  5. **Step 5 — Conditional Pre-Video Gate (`gatePolicy != config.GatePolicyAutoRender`):**
     - State = `db.RunStateAwaitingScriptGate`.
     - Compute TTL (`script_gate_timeout_hours`, default 24h) and `ExpiresAt`.
     - Send `NotifyReviewActivity(gate=notify.GateScript)`.
     - Loop `workflow.NewSelector` with cancelable expiry timer + optional T-4h warning timer (`ttl > 4h`):
       - `ApproveScriptSignal`: cancel timers, clear `ExpiresAt`, record `APPROVED` decision, break to Step 6.
       - `RegenerateSceneSignal`: if `Scope == RegenScopeKeyframeOnly` and scene in `1..len(scenes)`, cancel timers, bump scene `KeyframeVersion`, run `GenerateKeyframesActivity` for `[scene]` only (`RenderThumbnail: false`), bump `GateVersion`, re-notify, restart gate loop with fresh TTL.
       - `RejectShortSignal`: cancel timers, clear `ExpiresAt`, record `REJECTED` decision, update state `db.RunStateRejected`, return `ProduceShortOutput` cleanly (`0` GPU video scenes rendered).
       - Warning timer: call `NotifyReviewActivity(gate=notify.GateScript, IsExpiryWarning=true)`, continue loop.
       - Expiry timer: clear `ExpiresAt`; if `TimeoutAction == config.TimeoutActionAutoAdvance`, break to Step 6; else update state `db.RunStateExpiredUnreviewed` and return cleanly.
  6. **Step 6 — Stage 4B Video Window:**
     - State = `db.RunStateReadyForVideoWindow`.
     - Await `ReadyForVideoWindowSignal` (or `RejectShortSignal` -> `db.RunStateRejected`, return cleanly).
     - State = `db.RunStateRenderingVideo`.
     - For `sceneNum := 1; sceneNum <= len(scenes); sceneNum++`:
       - Execute `renderSceneWithOOMFallback(ctx, ...)`:
         - Try `VideoModelTierA14B` (`TaskQueueGPU`, STC `15m`, Heartbeat `90s`, MaxAttempts `2`, non-retryable `[ErrTypeGPUOOM, ErrTypeStageDataErr, ErrTypeInvalidInput]`).
         - On `ApplicationError` with `Type() == ErrTypeGPUOOM`: append reason (`scene N a14b oom -> downgraded to 5b`), try `VideoModelTier5B`.
         - On `ApplicationError` with `Type() == ErrTypeGPUOOM`: append reason (`scene N 5b oom -> downgraded to stock_fallback`), select first pre-fetched `StockCandidateKeys[0]` (`VideoModelTierStock`) if available (otherwise return error).
       - Record `SceneArtifactState` (`ClipS3Key`, `SourceTier`, `SHA256`).
     - Compute `RenderProvenance` (`wan2.2-a14b`, `wan2.2-ti2v-5b`, `stock_fallback`, or `mixed`).
  7. **Step 7 — CompositeVideo:**
     - State = `db.RunStateCompositing`.
     - Build ordered slice of scene `ClipS3Key` and `KeyframeS3Key` for `1..len(scenes)`.
     - Increment `FinalVersion`.
     - Run `CompositeVideoActivity` (`TaskQueueCPU`, STC `300s`, MaxAttempts `2`, non-retryable `[ErrTypeSafeZoneViolation, ErrTypeInvalidInput]`).
  8. **Step 8 — Conditional Final Review Gate (`gatePolicy == config.GatePolicyGateScriptAndFinal`):**
     - State = `db.RunStateAwaitingFinalReview`.
     - Loop:
       - Compute TTL (`final_gate_timeout_hours`, default 168h / 7 days) and `ExpiresAt`.
       - Send `NotifyReviewActivity(gate=notify.GateFinal)`.
       - `workflow.NewSelector` with cancelable expiry timer + optional T-4h warning timer:
         - `ApprovePublishSignal`: **cancel both expiry & warning timers immediately**, clear `ExpiresAt`, record `APPROVED` decision, break to Step 9.
         - `RegenerateSceneSignal`: cancel timers, clear `ExpiresAt`:
           - `swap_stock`: pick stock candidate `(StockCandidateIndex - 1)` clamped/validated against `StockCandidateKeys`, bump `ClipVersion`, set `ClipS3Key` to stock key, `SourceTier = VideoModelTierStock`, recompute `RenderProvenance` and `DegradedReason`, re-run `CompositeVideoActivity` only (zero GPU!), bump `GateVersion`, continue Final Review loop.
           - `clip_only`: set `PendingGPUScenes = [scene]`, state `db.RunStateReadyForVideoWindow`, await `ReadyForVideoWindowSignal` (or `RejectShortSignal`), state `db.RunStateRenderingVideo`, bump `ClipVersion`, run `renderSceneWithOOMFallback` (`ForceRegenerate: true`), clear `PendingGPUScenes`, recompute `RenderProvenance`, re-run `CompositeVideoActivity`, bump `GateVersion`, continue Final Review loop.
           - `keyframe_and_clip`: set `PendingGPUScenes = [scene]`, state `db.RunStateReadyForVideoWindow`, await `ReadyForVideoWindowSignal` (or `RejectShortSignal`), state `db.RunStateRenderingVideo`, bump `KeyframeVersion` + `ClipVersion`, run single-scene `GenerateKeyframesActivity` then `renderSceneWithOOMFallback` (`ForceRegenerate: true`), clear `PendingGPUScenes`, recompute `RenderProvenance`, re-run `CompositeVideoActivity`, bump `GateVersion`, continue Final Review loop.
         - `ReburnSubtitlesSignal`: cancel timers, clear `ExpiresAt`, bump subtitle version, run `ReburnSubtitlesActivity` (`TaskQueueCPU`), re-run `CompositeVideoActivity` only (zero GPU!), bump `GateVersion`, continue Final Review loop.
         - `MarkManuallyUploadedSignal`: cancel timers, clear `ExpiresAt`, set `YTVideoID`, record manual upload decision, update state `db.RunStatePublishedManual`, return cleanly.
         - `RejectShortSignal`: cancel timers, clear `ExpiresAt`, record `REJECTED` decision, update state `db.RunStateRejected`, return cleanly.
         - Warning timer: call `NotifyReviewActivity(gate=notify.GateFinal, IsExpiryWarning=true)`, stay in selector without resetting expiry timer.
         - Expiry timer: clear `ExpiresAt`; if `TimeoutAction == config.TimeoutActionAutoAdvance`, break to Step 9; else update state `db.RunStateExpiredUnreviewed`, return cleanly.
  9. **Step 9 — Quota-Aware Upload Dispatch & OAuth Recovery:**
     - Loop:
       - Run `CheckQuotaActivity` (`TaskQueueCPU`, STC `30s`, MaxAttempts `3`).
       - If `!Allowed`:
         - Set `QuotaDeferredUntil = &NextDispatcherWindowPT`, clear `ExpiresAt`, update state `db.RunStateQuotaDeferred`.
         - Await `DispatchQuotaSlotSignal` (NO expiry timer!) or `MarkManuallyUploadedSignal` (-> `PUBLISHED_MANUAL`) or `RejectShortSignal` (-> `REJECTED`).
         - Clear `QuotaDeferredUntil`, continue loop.
       - If `in.DryRunUpload`:
         - Set `YTVideoID = "dry-run-" + workflowID`, update state `db.RunStatePublished`, return cleanly.
       - State `db.RunStateUploading`.
       - Run `UploadYouTubeActivity` (`TaskQueueCPU`, STC `10m`, Heartbeat `30s`, MaxAttempts `3`, non-retryable `[ErrTypeQuotaExceeded, ErrTypeOAuthExpired, ErrTypeInvalidInput]`).
       - If `err == nil`:
         - Set `YTVideoID = result.VideoID`, update state `db.RunStatePublished`, return cleanly.
       - If `ApplicationError` with `Type() == ErrTypeQuotaExceeded`:
         - Compute `QuotaDeferredUntil` using `youtube.NextDispatcherWindowPT(workflow.Now(ctx))`, update state `db.RunStateQuotaDeferred`.
         - Await `DispatchQuotaSlotSignal` (or `MarkManuallyUploadedSignal` / `RejectShortSignal`), continue loop.
       - If `ApplicationError` with `Type() == ErrTypeOAuthExpired`:
         - Set error message `"YT_OAUTH_EXPIRED"`, stay waiting for `OAuthRestoredSignal` (or `MarkManuallyUploadedSignal` / `RejectShortSignal`), continue loop.
       - Otherwise return `err`.

---

## 4. `internal/workflows/produce_short_test.go` Specification

All tests MUST use `go.temporal.io/sdk/testsuite.WorkflowTestSuite` (and `NewTestActivityEnvironment` / direct unit calls for activity tests) and run fast (`< 5s`) with `-race`:
1. `TestProduceShort_HappyPath_GateScriptAndFinal`
2. `TestProduceShort_AutoRenderSkipsBothGates`
3. `TestProduceShort_GateScriptSkipsFinalGate`
4. `TestProduceShort_ScriptGate_RegenKeyframeOnlyAndReject`
5. `TestProduceShort_ScriptGate_WarningAndTimeout` (tests T-4h warning, `expire_and_archive`, and `auto_advance`)
6. `TestProduceShort_OOMDowngrade_A14BTo5BToStock` (mixed scene tiers A14B -> 5B -> stock_fallback)
7. `TestProduceShort_FinalReview_SwapStockAndReburnSubtitles` (CPU-only re-composite, zero GPU video calls)
8. `TestProduceShort_FinalReview_RegenClipOnlyAndKeyframeAndClip` (awaits `ReadyForVideoWindowSignal` before GPU regen)
9. `TestProduceShort_FinalReview_MarkManuallyUploaded` and `TestProduceShort_FinalReview_RejectShort`
10. `TestProduceShort_ApprovePublishStops7DayTimerAndDefersOnQuota` (verifies 10-day sleep does NOT expire after `ApprovePublishSignal`, then dispatches on `DispatchQuotaSlotSignal`)
11. `TestProduceShort_Upload403QuotaExceededDefersAndResumes`
12. `TestProduceShort_UploadOAuthExpiredAwaitsRestore`
13. `TestProduceShort_ActivityUnits` (`BuildWorkflowID`, `RenderSceneVideoActivity` S3 SHA-256 checkpoint hit skips `Runner.RunStage`, OOM -> `ErrTypeGPUOOM`, `UploadYouTubeActivity` 403 quota vs `invalid_grant` classification, `CompositeVideoActivity` safe-zone error classification).


---

## 5. Appendix: Exact External Package Signatures (Zero-Exploration Reference)

All types and functions below already exist in `internal/*`. Do NOT modify any file outside `internal/workflows/`.

### 5.1 `internal/db`
- `db.RunState` constants: `RunStateDiscovering`, `RunStateScripting`, `RunStatePreProd`, `RunStateAwaitingScriptGate`, `RunStateReadyForVideoWindow`, `RunStateRenderingVideo`, `RunStateCompositing`, `RunStateAwaitingFinalReview`, `RunStateQuotaDeferred`, `RunStateUploading`, `RunStatePublished`, `RunStatePublishedManual`, `RunStateRejected`, `RunStateExpiredUnreviewed`, `RunStateFailed`.
- `db.OAuthStatus`: `OAuthStatusUnconfigured`, `OAuthStatusActive`, `OAuthStatusExpired` (`"YT_OAUTH_EXPIRED"`), `OAuthStatusError`.
- `db.ReasonCode`: `ReasonHallucination`, `ReasonVisualArtifact`, `ReasonSubtitleDesync`, `ReasonAudioIssue`, `ReasonPolicyRisk`, `ReasonLowHook`, `ReasonOther`. `(ReasonCode).Valid() bool`.
- `db.ErrNotFound`, `db.ErrQuotaExceeded`, `db.ErrInvalidInput`.
- `db.Topic`: `{ID int64, ChannelID int64, SourceURLHash string, Title string, Summary string, SourceURL string, TrendingScore float64, Status string, DiscoveredAt time.Time}`
- `db.Run`: `{WorkflowID string, TopicID *int64, ChannelID int64, State RunState, GateVersion int, ScriptS3Key *string, FinalS3Key *string, ThumbnailS3Key *string, ContactSheetS3Key *string, WordTimingsS3Key *string, ActiveSceneVersions json.RawMessage, RenderProvenance string, DegradedReason *string, RenderDurationMS *int64, StageTimingsJSON json.RawMessage, FinalSizeBytes *int64, PriorityRank int, QuotaDeferredUntil *time.Time, ExpiresAt *time.Time, YTVideoID *string, ErrorMessage *string, StartedAt time.Time, CompletedAt *time.Time}`
- `db.ReviewDecision`: `{ID int64, WorkflowID string, Gate string, GateVersion int, Reviewer string, Decision string, ReasonCode *ReasonCode, Notes string, DecidedAt time.Time}`
- `(*db.Store)` methods matching `RunRepository`:
  - `CreateRun(ctx context.Context, run Run) error`
  - `GetRun(ctx context.Context, workflowID string) (Run, error)`
  - `UpdateRunState(ctx context.Context, workflowID string, state RunState, errMsg *string) error`
  - `RecordReviewDecision(ctx context.Context, decision ReviewDecision) (ReviewDecision, error)`
  - `GetChannelByID(ctx context.Context, id int64) (Channel, error)`
  - `GetChannelBySlug(ctx context.Context, slug string) (Channel, error)`
  - `RecordChannelOAuthError(ctx context.Context, channelID int64, status OAuthStatus, errMsg string) error`

### 5.2 `internal/config`
- `config.GatePolicy`: `GatePolicyAutoRender`, `GatePolicyGateScript`, `GatePolicyGateScriptAndFinal`.
- `config.TimeoutAction`: `TimeoutActionExpireAndArchive`, `TimeoutActionAutoAdvance`.
- `config.ChannelConfig`: `{Slug, Niche, YTChannelID, VoicePreset, MusicGenre string; GatePolicy GatePolicy; ScriptGateTimeoutHours, FinalGateTimeoutHours int; TimeoutAction TimeoutAction; ReservedDailySlots, PriorityWeight, PublishCadenceHours, MaxDailyUploads int; Enabled bool; BrandTokens BrandTokens}`.
- `config.BrandTokens`: `{FontFamily, FontFile, PrimaryColor, ActiveWordColor, LUTName, FluxStyleAnchor, WanMotionProfile, SeriesBadgeLabel, VoiceFallback string}`.

### 5.3 `internal/s3store`
- Key helpers:
  - `s3store.ScriptKey(workflowID string, version int) (string, error)`
  - `s3store.NarrationKey(workflowID string, version int) (string, error)`
  - `s3store.WordTimingsKey(workflowID string) (string, error)`
  - `s3store.SubtitlesKey(workflowID string, version int) (string, error)`
  - `s3store.KeyframeKey(workflowID string, scene, version int) (string, error)`
  - `s3store.ClipKey(workflowID string, scene, version int) (string, error)`
  - `s3store.ThumbnailKey(workflowID string, version int) (string, error)`
  - `s3store.ContactSheetKey(workflowID string, version int) (string, error)`
  - `s3store.FinalVideoKey(workflowID string, version int) (string, error)`
  - `s3store.AudioEnvelopeKey(workflowID string) (string, error)`
  - `s3store.StageSpecKey(workflowID, stage string, attempt int) (string, error)`
  - `s3store.StageResultKey(workflowID, stage string, attempt int) (string, error)`
  - `s3store.RunKey(workflowID, relPath string) (string, error)`
- `s3store.ObjectMeta`: `{Key string, Size int64, ContentType string, ETag string, SHA256 string, LastModified time.Time, Metadata map[string]string, AcceptRanges string}`
- `s3store.PutResult`: `{Key string, Size int64, SHA256 string, ETag string, ContentType string}`
- `s3store.ContentTypeOctetStream`, `s3store.ContentTypeJSON`, `s3store.ErrNotFound`.
- `(*s3store.Client)` methods matching `ObjectStore`:
  - `PutJSON(ctx context.Context, key string, v any) (*PutResult, error)`
  - `GetJSON(ctx context.Context, key string, dst any) (ObjectMeta, error)`
  - `PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*PutResult, error)`
  - `GetObject(ctx context.Context, key string) (io.ReadCloser, ObjectMeta, error)`
  - `GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, ObjectMeta, error)`
  - `HeadObject(ctx context.Context, key string) (ObjectMeta, error)`

### 5.4 `internal/discovery`
- `type Niche string`
- `(*discovery.Service).SelectTopTopic(ctx context.Context, channelID int64, niche Niche, limit int) (db.Topic, error)`

### 5.5 `internal/script`
- `script.GenerateRequest`: `{Topic string, Summary string, Niche string, BrandTokens *config.BrandTokens}`
- `script.Scene`: `{SceneNumber int, Narration string, VisualPrompt string, BRollSearchQuery string, DurationSec int}`
- `script.ShortScript`: `{Title string, Hook string, Scenes []Scene, Tags []string, Description string, ThumbnailPrompt string, Niche string, Model string, SchemaVersion int}`
- `(*script.ShortScript).Validate() error`
- `(*script.Generator).Generate(ctx context.Context, req GenerateRequest) (*ShortScript, error)`

### 5.6 `internal/broll`
- `broll.SceneFetchRequest`: `{WorkflowID string, SceneNumber int, Query string, Count int, Orientation string, MinDuration int, SkipExisting bool}`
- `broll.StoredCandidate`: `{SceneNumber, CandidateIndex int; S3Key, SHA256 string; SizeBytes int64; Provider Provider; ExternalID string; Width, Height, DurationSec int; Portrait, ReusedExisting bool}`
- `broll.MusicTrack`: `{ID, Title, Genre, Niche string; License MusicLicense; Source, FilePath, S3Key, DownloadURL string; BPM, DurationSec int; ContentIDFree bool}`
- `broll.MusicSelection`: `{Track MusicTrack, Profile GenreProfile}`
- `(*broll.Client).FetchSceneCandidates(ctx context.Context, store ObjectStore, req SceneFetchRequest) ([]StoredCandidate, error)` (note `broll.ObjectStore` requires `PutObject` and `HeadObject`, which `workflows.ObjectStore` satisfies).
- `(*broll.MusicSelector).SelectForChannel(ch config.ChannelConfig, seed string) (MusicSelection, error)`

### 5.7 `internal/composite`
- `composite.ErrSafeZoneViolation`, `composite.ErrInvalidRequest`, `composite.ErrFFmpegFailed`
- `composite.ResolveLUTPath(lutDir string, tokens config.BrandTokens) (string, error)`
- `composite.ValidateASS(content string) (*ASSReport, error)`
- `composite.ASSReport`: `{PlayResX, PlayResY int; Styles map[string]ASSStyle; DialogueCount int; Warnings []string}`
- `composite.CompositeRequest`: `{Clips []string, NarrationPath, BGMPath, SubtitlesPath, LUTPath, FontsDir, OutputVideoPath, ContactSheetPath string; ContactSheetInputs []string; AudioEnvelopePath string; EnvelopeBuckets, CRF int; Preset string; BGMVolume float64}`
- `composite.CompositeResult`: `{OutputVideoPath string, VideoSizeBytes int64, FilterComplex string, FFmpegArgs []string, ASSReport *ASSReport, ContactSheet *ContactSheetResult, AudioEnvelope *AudioEnvelope}`
- `(*composite.Compositor).Composite(ctx context.Context, req CompositeRequest) (*CompositeResult, error)`
- `(*composite.Compositor).GenerateContactSheet(ctx context.Context, inputs []string, outputPath string) (*ContactSheetResult, error)`

### 5.8 `internal/gpuexec`
- `gpuexec.StageKind`: `StageTTS`, `StageImage`, `StageVideo`, `StageAligner`.
- `gpuexec.DefaultShmSizeGiB` (`16`).
- `gpuexec.ErrInvalidSpec`, `gpuexec.ErrStageNonRetryable`, `gpuexec.ErrStageOOM`, `gpuexec.ErrStageRetryable`, `gpuexec.ErrStageFailed`, `gpuexec.ErrStageResultMissing`.
- `gpuexec.StageSpec`: `{RunID string, Stage StageKind, SceneNumber int, Image string, SpecS3Key string, ResultS3Key string, ShmSizeGiB int, TimeoutSeconds int}`.
- `gpuexec.StageResult`: `{ExitCode int, OOMKilled bool, DurationSeconds float64, PeakMemoryGiB float64, ModelUsed string, OutputKeys map[string]string}`.
- `gpuexec.Runner`: `ReconcileOrphans`, `PauseLLM`, `RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)`, `RestoreLLM`.

### 5.9 `internal/notify`
- `notify.SignalApproveScript` (`"ApproveScriptSignal"`), `notify.SignalApprovePublish` (`"ApprovePublishSignal"`), `notify.SignalRejectShort` (`"RejectShortSignal"`).
- `notify.DecisionApproved` (`"APPROVED"`), `notify.DecisionRejected` (`"REJECTED"`).
- `notify.Gate`: `GateScript` (`"script"`), `GateFinal` (`"final"`).
- `notify.ReviewCard`: `{WorkflowID, ChannelSlug, Title string; Gate Gate; GateVersion int; RenderProvenance, DegradedReason string; ExpiresAt time.Time; IsExpiryWarning bool; ContactSheetPNG []byte}`.
- `notify.SentMessage`: `{MessageID int64, ChatID string, DeepLink string}`.
- `(*notify.Client).SendReviewCard(ctx context.Context, card ReviewCard) (SentMessage, error)`
- `(*notify.Client).SendReviewCardFromS3(ctx context.Context, store ObjectStore, card ReviewCard, s3Key string) (SentMessage, error)` (note `notify.ObjectStore` requires `GetObjectBytes`).

### 5.10 `internal/youtube`
- `youtube.PrivacyPublic`, `youtube.PrivacyUnlisted`, `youtube.PrivacyPrivate`, `youtube.DefaultCategoryID`, `youtube.DefaultLanguage`, `youtube.ContentTypeMP4`, `youtube.ContentTypePNG`.
- `youtube.ErrQuotaExceeded`, `youtube.ErrOAuthInvalidGrant`, `youtube.ErrOAuthNotConfigured`, `youtube.ErrForbidden`, `youtube.ErrAPIRequest`.
- `youtube.BoolPtr(v bool) *bool`, `youtube.NextDispatcherWindowPT(t time.Time) time.Time`.
- `youtube.QuotaStatus`: `{UsageDatePT time.Time, UsageDateString string, DailyLimit int, UploadCost int, UnitsConsumed int, UnitsRemaining int, UploadsCount int, RemainingUploadSlots int, NextResetPT time.Time, NextDispatcherWindowPT time.Time, TimeUntilReset time.Duration}`.
- `youtube.UploadRequest`: `{ChannelID int64, Title string, Description string, Tags []string, CategoryID string, DefaultLanguage string, DefaultAudioLanguage string, PrivacyStatus string, PublishAt *time.Time, SelfDeclaredMadeForKids bool, ContainsSyntheticMedia *bool, Video io.ReadSeeker, VideoSize int64, VideoContentType string, Thumbnail io.Reader, ThumbnailContentType string, OnProgress func(uploadedBytes, totalBytes int64)}`.
- `youtube.UploadResult`: `{VideoID string, ChannelID int64, Title string, Description string, Tags []string, PrivacyStatus string, PublishAt *time.Time, ContainsSyntheticMedia bool, SelfDeclaredMadeForKids bool, ThumbnailApplied bool, BytesUploaded int64, QuotaUnitsReserved int}`.
- `(*youtube.QuotaGuard)` methods: `CanUpload(ctx context.Context, withThumbnail bool) (bool, QuotaStatus, error)`, `ReserveUpload(ctx context.Context, withThumbnail bool) (QuotaStatus, error)`, `RecordExternalQuotaExhaustion(ctx context.Context) (QuotaStatus, error)`, `Status(ctx context.Context) (QuotaStatus, error)`.
- `(*youtube.Uploader).UploadShort(ctx context.Context, req UploadRequest) (*UploadResult, error)`.
