// Package workflows contains the Temporal activity implementations used by the
// YouTube Shorts factory pipeline. Activities are split across two task queues:
// CPUActivities run on the CPU worker queue (discovery, scripting, B-roll,
// FFmpeg compositing, notifications, quota checks, state persistence and the
// YouTube upload) while GPUActivities run on the single-concurrency GPU worker
// queue and delegate container work to an internal/gpuexec.Runner.
//
// Pre-conditions: every activity is constructed through NewCPUActivities or
// NewGPUActivities so required dependencies are validated once at worker
// startup, and every activity is invoked only through a Temporal worker or a
// Temporal test activity environment.
// Post-conditions: activities never mutate shared state outside their declared
// dependencies, never embed credentials in object keys, stage specifications or
// error strings, and classify permanent failures as non-retryable Temporal
// application errors so the workflow can branch deterministically.
package workflows

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/broll"
	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/discovery"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/script"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// Queue, signal, query and error-type identifiers shared by workers, the
// dashboard and the workflow layer.
//
// Pre-conditions: none; these are compile-time literals and must be treated as
// read-only by every caller.
// Post-conditions: the signal names are byte-identical to the constants exposed
// by internal/notify for the three reviewer signals, the two task queue names
// match the queues the cpu and gpu workers register, and every ErrType* value is
// the errType carried by the corresponding non-retryable application error so
// workflows can branch on temporal.ApplicationError.Type().
const (
	// TaskQueueCPU serves discovery, script generation, B-roll, FFmpeg compositing,
	// notifications, quota checks, DB state persistence, and YouTube upload.
	TaskQueueCPU = "yt-cpu-queue"
	// TaskQueueGPU serves single-concurrency GB10 ML stages (TTS, Aligner, Image, Video).
	TaskQueueGPU = "yt-gpu-queue"

	// Temporal signal names matching internal/notify and Dashboard handlers.
	SignalApproveScript        = notify.SignalApproveScript
	SignalApprovePublish       = notify.SignalApprovePublish
	SignalRejectShort          = notify.SignalRejectShort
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
	ErrTypeStageUnavailable  = "STAGE_UNAVAILABLE"
	ErrTypeGPUOOM            = "GPU_OOM"
	ErrTypeQuotaExceeded     = "QUOTA_EXCEEDED"
	ErrTypeOAuthExpired      = "YT_OAUTH_EXPIRED"
	ErrTypeSafeZoneViolation = "SAFE_ZONE_VIOLATION"

	// Gate & stage timing defaults.
	DefaultScriptGateTimeout       = 24 * time.Hour
	DefaultFinalGateTimeout        = 168 * time.Hour
	DefaultGateWarningLead         = 4 * time.Hour
	DefaultStockCandidatesPerScene = 3
	DefaultDiscoveryLimit          = 20

	// Default ML container image references.
	DefaultImageTTS     = "ghcr.io/paulojauregui/youtube-factory-ml-tts:latest"
	DefaultImageAligner = "ghcr.io/paulojauregui/youtube-factory-ml-aligner:latest"
	DefaultImageImage   = "ghcr.io/paulojauregui/youtube-factory-ml-image:latest"
	DefaultImageVideo   = "ghcr.io/paulojauregui/youtube-factory-ml-video:latest"

	// Default ML stage execution timeouts (seconds).
	DefaultTTSTimeoutSec     = 600
	DefaultAlignerTimeoutSec = 300
	DefaultImageTimeoutSec   = 600
	DefaultVideoTimeoutSec   = 1800
)

// VideoModelTier selects the video generation model family used for a scene.
//
// Pre-conditions: values must originate from the declared constants; any other
// string is rejected by Valid and must be reported as invalid input.
// Post-conditions: the wire values are stable lowercase ASCII, safe to embed in
// stage specifications, object keys and run history, and the set is closed so
// callers can validate user supplied tiers without touching the filesystem.
type VideoModelTier string

// Supported video model tiers.
//
// Pre-conditions: none; these are compile-time literals.
// Post-conditions: VideoModelTierStock is the only tier that never reaches the
// GPU queue because it is satisfied by downloaded stock footage.
const (
	// VideoModelTierA14B is the high quality Wan 2.2 A14B text/image-to-video tier.
	VideoModelTierA14B VideoModelTier = "wan2.2-a14b"
	// VideoModelTier5B is the faster Wan 2.2 TI2V 5B tier.
	VideoModelTier5B VideoModelTier = "wan2.2-ti2v-5b"
	// VideoModelTierStock is the stock footage fallback tier.
	VideoModelTierStock VideoModelTier = "stock_fallback"
)

// Valid reports whether t is one of the supported video model tiers.
//
// Pre-conditions: none; t may be any string including the empty string.
// Post-conditions: returns true if and only if t equals VideoModelTierA14B,
// VideoModelTier5B or VideoModelTierStock. The call has no side effects.
func (t VideoModelTier) Valid() bool {
	switch t {
	case VideoModelTierA14B, VideoModelTier5B, VideoModelTierStock:
		return true
	default:
		return false
	}
}

// RegenScope enumerates the partial regeneration scopes a reviewer may request
// for a single scene.
//
// Pre-conditions: values must originate from the declared constants; any other
// string is rejected by Valid and must be reported as invalid input.
// Post-conditions: the wire values are stable lowercase ASCII and are the only
// scopes the workflow layer is allowed to honour, which keeps regeneration cost
// bounded because no scope ever re-renders the whole short.
type RegenScope string

// Supported per-scene regeneration scopes.
//
// Pre-conditions: none; these are compile-time literals.
// Post-conditions: every scope names exactly one artefact class that is
// invalidated; clip scopes reuse the keyframe and keyframe scopes reuse the clip.
const (
	// RegenScopeKeyframeOnly regenerates only the scene keyframe still.
	RegenScopeKeyframeOnly RegenScope = "keyframe_only"
	// RegenScopeSwapStock replaces the scene clip with a different stock candidate.
	RegenScopeSwapStock RegenScope = "swap_stock"
	// RegenScopeClipOnly regenerates only the scene clip from the active keyframe.
	RegenScopeClipOnly RegenScope = "clip_only"
	// RegenScopeKeyframeAndClip regenerates the keyframe and then the clip.
	RegenScopeKeyframeAndClip RegenScope = "keyframe_and_clip"
)

// Valid reports whether s is one of the supported regeneration scopes.
//
// Pre-conditions: none; s may be any string including the empty string.
// Post-conditions: returns true if and only if s equals one of the four RegenScope
// constants. The call has no side effects.
func (s RegenScope) Valid() bool {
	switch s {
	case RegenScopeKeyframeOnly, RegenScopeSwapStock, RegenScopeClipOnly, RegenScopeKeyframeAndClip:
		return true
	default:
		return false
	}
}

// Sentinel errors reported by this package.
//
// Pre-conditions: callers must classify these with errors.Is rather than string
// comparison and must never mutate the values.
// Post-conditions: every input validation failure raised by an activity wraps
// ErrInvalidInput, and every construction failure raised by a constructor wraps
// ErrInvalidConfig; neither sentinel ever carries credential material.
var (
	// ErrInvalidInput is returned when an activity receives unusable input.
	ErrInvalidInput = errors.New("workflows: invalid input")
	// ErrInvalidConfig is returned when an activity struct was built without a
	// dependency that the requested activity needs.
	ErrInvalidConfig = errors.New("workflows: invalid activity configuration")
)

// BuildWorkflowID derives the deterministic Temporal workflow id for a short.
//
// Pre-conditions: channelSlug must be non-empty after trimming surrounding
// whitespace; sourceURLHash must be at least 12 characters after trimming so the
// suffix stays collision resistant; now is any instant and is only read in UTC.
// Post-conditions: on success returns
// "short-<slug>-<YYYYMMDD>-<first 12 chars of hash, lowercased>" where the date is
// now rendered in UTC; on failure returns an empty string and an error wrapping
// ErrInvalidInput. The function is pure, never touches the network or disk, and
// produces identical output for identical inputs.
func BuildWorkflowID(channelSlug string, now time.Time, sourceURLHash string) (string, error) {
	slug := strings.TrimSpace(channelSlug)
	if slug == "" {
		return "", fmt.Errorf("%w: channel slug is blank", ErrInvalidInput)
	}
	hash := strings.TrimSpace(sourceURLHash)
	if len(hash) < 12 {
		return "", fmt.Errorf("%w: source url hash %q shorter than 12 characters", ErrInvalidInput, hash)
	}
	return fmt.Sprintf("short-%s-%s-%s", slug, now.UTC().Format("20060102"), strings.ToLower(hash[:12])), nil
}

// ApproveScriptSignalPayload is the payload carried by SignalApproveScript.
//
// Pre-conditions: populating the struct is the caller's job; the workflow checks
// Gate and GateVersion against the gate it is currently awaiting.
// Post-conditions: the JSON tags mirror notify.ApproveSignalPayload so a payload
// produced by the Telegram bot or the dashboard decodes unchanged here.
type ApproveScriptSignalPayload struct {
	Reviewer    string      `json:"reviewer"`
	Gate        notify.Gate `json:"gate"`
	GateVersion int         `json:"gate_version"`
	Source      string      `json:"source"`
}

// ApprovePublishSignalPayload is the payload carried by SignalApprovePublish.
//
// Pre-conditions: the workflow validates Gate and GateVersion before consuming it.
// Post-conditions: the JSON tags mirror notify.ApproveSignalPayload so reviewer
// approvals are interchangeable between Telegram and the dashboard.
type ApprovePublishSignalPayload struct {
	Reviewer    string      `json:"reviewer"`
	Gate        notify.Gate `json:"gate"`
	GateVersion int         `json:"gate_version"`
	Source      string      `json:"source"`
}

// RejectShortSignalPayload is the payload carried by SignalRejectShort.
//
// Pre-conditions: the workflow validates Gate, GateVersion and ReasonCode before
// persisting the decision.
// Post-conditions: the JSON tags mirror notify.RejectSignalPayload so a rejection
// emitted by the bot decodes identically in the workflow layer.
type RejectShortSignalPayload struct {
	Reviewer    string        `json:"reviewer"`
	Gate        notify.Gate   `json:"gate"`
	GateVersion int           `json:"gate_version"`
	ReasonCode  db.ReasonCode `json:"reason_code"`
	Notes       string        `json:"notes"`
	Source      string        `json:"source"`
}

// RegenerateSceneSignalPayload is the payload carried by SignalRegenerateScene.
//
// Pre-conditions: SceneNumber must be >= 1 and Scope must satisfy RegenScope.Valid
// before the workflow dispatches any regeneration activity.
// Post-conditions: PromptOverride and StockCandidateIndex are only honoured for the
// scopes that need them; the payload never carries credentials.
type RegenerateSceneSignalPayload struct {
	SceneNumber         int        `json:"scene_number"`
	Scope               RegenScope `json:"scope"`
	PromptOverride      string     `json:"prompt_override,omitempty"`
	StockCandidateIndex int        `json:"stock_candidate_index,omitempty"`
	Reviewer            string     `json:"reviewer,omitempty"`
	GateVersion         int        `json:"gate_version,omitempty"`
	Notes               string     `json:"notes,omitempty"`
}

// ReburnSubtitlesSignalPayload is the payload carried by SignalReburnSubtitles.
//
// Pre-conditions: the workflow validates that at least one of UpdatedSubtitlesASS
// or UpdatedWordTimingsJSON is populated and that the ASS body passes
// composite.ValidateASS before reburning.
// Post-conditions: the reburned artefacts are stored under new versions; the
// payload itself is ephemeral and is never persisted verbatim.
type ReburnSubtitlesSignalPayload struct {
	WordTimingsS3Key       string `json:"word_timings_s3_key,omitempty"`
	SubtitlesS3Key         string `json:"subtitles_s3_key,omitempty"`
	UpdatedWordTimingsJSON []byte `json:"updated_word_timings_json,omitempty"`
	UpdatedSubtitlesASS    string `json:"updated_subtitles_ass,omitempty"`
	Reviewer               string `json:"reviewer,omitempty"`
	GateVersion            int    `json:"gate_version,omitempty"`
	Notes                  string `json:"notes,omitempty"`
}

// MarkManuallyUploadedSignalPayload is the payload carried by
// SignalMarkManuallyUploaded.
//
// Pre-conditions: VideoID must be a non-empty YouTube video id supplied by a
// reviewer who uploaded the short by hand.
// Post-conditions: the workflow records the id as the published artefact instead of
// running the upload activity.
type MarkManuallyUploadedSignalPayload struct {
	VideoID     string `json:"video_id"`
	Reviewer    string `json:"reviewer,omitempty"`
	GateVersion int    `json:"gate_version,omitempty"`
	Notes       string `json:"notes,omitempty"`
}

// ReadyForVideoWindowSignalPayload is the payload carried by
// SignalReadyForVideoWindow.
//
// Pre-conditions: the dispatcher is responsible for only signalling runs whose GPU
// window is open; WindowCutoffPT is expressed in the America/Los_Angeles based
// scheduling calendar used by the dispatcher.
// Post-conditions: UrgentOverride lets operators bypass the window for one run; the
// workflow still respects the single-concurrency GPU queue.
type ReadyForVideoWindowSignalPayload struct {
	BatchWorkflowID string    `json:"batch_workflow_id,omitempty"`
	DispatchedAt    time.Time `json:"dispatched_at"`
	UrgentOverride  bool      `json:"urgent_override,omitempty"`
	WindowCutoffPT  time.Time `json:"window_cutoff_pt,omitempty"`
}

// DispatchQuotaSlotSignalPayload is the payload carried by
// SignalDispatchQuotaSlot.
//
// Pre-conditions: ScheduledPublishAt, when set, must be in the future and respect
// the YouTube scheduling minimum.
// Post-conditions: the workflow uses the payload only to release a previously
// quota-deferred run; the quota ledger remains authoritative.
type DispatchQuotaSlotSignalPayload struct {
	DispatcherWorkflowID string     `json:"dispatcher_workflow_id,omitempty"`
	DispatchedAt         time.Time  `json:"dispatched_at"`
	ScheduledPublishAt   *time.Time `json:"scheduled_publish_at,omitempty"`
}

// OAuthRestoredSignalPayload is the payload carried by SignalOAuthRestored.
//
// Pre-conditions: ChannelID must identify the channel whose OAuth credentials were
// re-authorized; RestoredBy names the operator.
// Post-conditions: the workflow releases runs parked on ErrTypeOAuthExpired for that
// channel; no token material is ever carried by this payload.
type OAuthRestoredSignalPayload struct {
	ChannelID  int64     `json:"channel_id"`
	RestoredBy string    `json:"restored_by,omitempty"`
	RestoredAt time.Time `json:"restored_at"`
}

// SceneArtifactState is the per-scene artefact view exposed through queries.
//
// Pre-conditions: versions are 1-based; a zero version means the artefact class has
// not been produced yet for that scene.
// Post-conditions: the struct is a read-only snapshot, carries object keys rather
// than bytes, and never carries credentials.
type SceneArtifactState struct {
	SceneNumber        int            `json:"scene_number"`
	KeyframeVersion    int            `json:"keyframe_version"`
	KeyframeS3Key      string         `json:"keyframe_s3_key,omitempty"`
	ClipVersion        int            `json:"clip_version"`
	ClipS3Key          string         `json:"clip_s3_key,omitempty"`
	SourceTier         VideoModelTier `json:"source_tier,omitempty"`
	StockCandidateKeys []string       `json:"stock_candidate_keys,omitempty"`
	SHA256             string         `json:"sha256,omitempty"`
}

// WorkflowStatusSnapshot is the value returned by the QueryWorkflowStatus query.
//
// Pre-conditions: the workflow builds the snapshot only from values already present
// in its deterministic local state; no I/O is permitted while answering a query.
// Post-conditions: the snapshot is safe to serialize, carries object keys and
// identifiers only, and gives the dashboard everything needed to render a review
// card without touching the database.
type WorkflowStatusSnapshot struct {
	WorkflowID          string                     `json:"workflow_id"`
	ChannelSlug         string                     `json:"channel_slug,omitempty"`
	TopicID             int64                      `json:"topic_id,omitempty"`
	State               db.RunState                `json:"state"`
	GateVersion         int                        `json:"gate_version"`
	ScriptS3Key         string                     `json:"script_s3_key,omitempty"`
	NarrationS3Key      string                     `json:"narration_s3_key,omitempty"`
	WordTimingsS3Key    string                     `json:"word_timings_s3_key,omitempty"`
	SubtitlesS3Key      string                     `json:"subtitles_s3_key,omitempty"`
	ThumbnailS3Key      string                     `json:"thumbnail_s3_key,omitempty"`
	ContactSheetS3Key   string                     `json:"contact_sheet_s3_key,omitempty"`
	FinalS3Key          string                     `json:"final_s3_key,omitempty"`
	FinalVersion        int                        `json:"final_version,omitempty"`
	YTVideoID           string                     `json:"yt_video_id,omitempty"`
	RenderProvenance    string                     `json:"render_provenance,omitempty"`
	DegradedReason      string                     `json:"degraded_reason,omitempty"`
	ExpiresAt           *time.Time                 `json:"expires_at,omitempty"`
	QuotaDeferredUntil  *time.Time                 `json:"quota_deferred_until,omitempty"`
	ActiveSceneVersions map[int]SceneArtifactState `json:"active_scene_versions,omitempty"`
	PendingGPUScenes    []int                      `json:"pending_gpu_scenes,omitempty"`
}

// RunRepository is the consumer interface the activities use for run, channel and
// review-decision persistence. It is natively implemented by *db.Store.
//
// Pre-conditions: every call receives a non-nil context with a deadline or
// cancellation supplied by the Temporal activity context; workflowID arguments
// must already satisfy BuildWorkflowID, channel identifiers must refer to rows
// already present in the channel table, and callers must treat db.ErrNotFound as
// the sole signal for a missing row.
// Post-conditions: implementations are the single source of truth for run state
// transitions, never return a partially populated Run, record review decisions
// idempotently per (WorkflowID, Gate, GateVersion) triple, and never leak
// credential material through returned errors.
type RunRepository interface {
	// CreateRun inserts a new run row keyed by Run.WorkflowID.
	CreateRun(ctx context.Context, run db.Run) error
	// GetRun returns the run identified by workflowID or wraps db.ErrNotFound.
	GetRun(ctx context.Context, workflowID string) (db.Run, error)
	// UpdateRunState persists a state transition with an optional error message.
	UpdateRunState(ctx context.Context, workflowID string, state db.RunState, errMsg *string) error
	// UpdateRun persists a state transition together with run artifacts and metadata.
	UpdateRun(ctx context.Context, run db.Run) error
	// RecordReviewDecision persists a reviewer decision and returns the stored row.
	RecordReviewDecision(ctx context.Context, decision db.ReviewDecision) (db.ReviewDecision, error)
	// GetChannelByID returns the channel with the given primary key.
	GetChannelByID(ctx context.Context, id int64) (db.Channel, error)
	// GetChannelBySlug returns the channel identified by its unique slug.
	GetChannelBySlug(ctx context.Context, slug string) (db.Channel, error)
	// RecordChannelOAuthError stores the channel OAuth status and operator message.
	RecordChannelOAuthError(ctx context.Context, channelID int64, status db.OAuthStatus, errMsg string) error
}

// ObjectStore is the consumer interface for artefact storage. It is natively
// implemented by *s3store.Client and is structurally compatible with
// broll.ObjectStore and notify.ObjectStore, so one client satisfies all three
// layers.
//
// Pre-conditions: keys must already be produced by the s3store key helpers so they
// are free of traversal sequences and never embed credentials; body readers are
// owned by the caller and are read but never closed here; dst in GetJSON must be a
// non-nil pointer.
// Post-conditions: every put returns the authoritative PutResult including SHA256,
// every get reports the stored ObjectMeta, a missing key wraps s3store.ErrNotFound,
// and checksum verification failures are reported as errors rather than silently
// returning corrupt bytes.
type ObjectStore interface {
	// PutJSON serialises v as JSON under key and returns the stored metadata.
	PutJSON(ctx context.Context, key string, v any) (*s3store.PutResult, error)
	// GetJSON decodes the JSON object at key into dst.
	GetJSON(ctx context.Context, key string, dst any) (s3store.ObjectMeta, error)
	// PutObject streams body under key with the given content type and metadata.
	PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*s3store.PutResult, error)
	// GetObject opens the object at key; the caller owns the returned ReadCloser.
	GetObject(ctx context.Context, key string) (io.ReadCloser, s3store.ObjectMeta, error)
	// GetObjectBytes returns the full object, optionally verifying its checksum.
	GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, s3store.ObjectMeta, error)
	// HeadObject returns metadata for key without downloading the body.
	HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error)
}

// TopicDiscoverer selects the next topic to produce for a channel. It is natively
// implemented by *discovery.Service.
//
// Pre-conditions: channelID must identify an enabled channel, niche must be a
// declared discovery.Niche value, and limit must be positive so the selection
// window stays bounded.
// Post-conditions: returns a db.Topic whose Status marks it as claimed by this run
// so a concurrent run never selects the same topic, or wraps db.ErrNotFound when no
// candidate is available.
type TopicDiscoverer interface {
	// SelectTopTopic returns the highest scoring available topic for a channel.
	SelectTopTopic(ctx context.Context, channelID int64, niche discovery.Niche, limit int) (db.Topic, error)
}

// ScriptGenerator produces the narrated script for a topic. It is natively
// implemented by *script.Generator.
//
// Pre-conditions: req must carry a non-empty Topic and Niche and, when brand
// consistency is required, a non-nil BrandTokens whose FontFamily and FluxStyleAnchor
// are populated.
// Post-conditions: the returned script satisfies (*script.ShortScript).Validate(),
// carries one entry per scene with a stable 1-based SceneNumber, and never contains
// API keys or upstream provider payloads in its error strings.
type ScriptGenerator interface {
	// Generate returns the validated short script for the requested topic.
	Generate(ctx context.Context, req script.GenerateRequest) (*script.ShortScript, error)
}

// BRollFetcher downloads and stores per-scene stock footage candidates. It is
// natively implemented by *broll.Client.
//
// Pre-conditions: store must satisfy broll.ObjectStore, which workflows.ObjectStore
// does; req.WorkflowID must be the active run id, req.Query must be non-empty, and
// req.Count must be positive so provider quotas stay bounded.
// Post-conditions: every returned candidate references an object already present in
// store with a verified SHA256, candidate indices are unique per scene, and provider
// rate limits surface as retryable errors while unusable media surfaces as permanent
// ones.
type BRollFetcher interface {
	// FetchSceneCandidates returns stored stock candidates for one scene.
	FetchSceneCandidates(ctx context.Context, store broll.ObjectStore, req broll.SceneFetchRequest) ([]broll.StoredCandidate, error)
}

// MusicPicker chooses the background music track for a channel. It is natively
// implemented by *broll.MusicSelector.
//
// Pre-conditions: ch must be a fully resolved config.ChannelConfig for an enabled
// channel and seed must be a stable run-scoped value (typically the workflow id) so
// repeated calls for the same run are deterministic.
// Post-conditions: the returned selection always carries a licence-safe track whose
// genre matches the channel profile, the choice is a pure function of (ch, seed), and
// no track is returned unless its audio artefact is resolvable.
type MusicPicker interface {
	// SelectForChannel returns the music track and genre profile for a channel.
	SelectForChannel(ch config.ChannelConfig, seed string) (broll.MusicSelection, error)
}

// VideoCompositor runs the FFmpeg assembly and contact-sheet stages. It is natively
// implemented by *composite.Compositor.
//
// Pre-conditions: all paths in composite.CompositeRequest must already exist on the
// local render workspace, OutputVideoPath must be inside that workspace, and
// SubtitlesPath must pass composite.ValidateASS before Composite is called.
// Post-conditions: a successful Composite writes OutputVideoPath and reports its
// size, FilterComplex and FFmpegArgs for provenance, safe-zone breaches wrap
// composite.ErrSafeZoneViolation, and FFmpeg breakdowns wrap
// composite.ErrFFmpegFailed so the workflow can classify them.
type VideoCompositor interface {
	// Composite assembles clips, narration, music and subtitles into the final video.
	Composite(ctx context.Context, req composite.CompositeRequest) (*composite.CompositeResult, error)
	// GenerateContactSheet renders a review contact sheet from the given inputs.
	GenerateContactSheet(ctx context.Context, inputs []string, outputPath string) (*composite.ContactSheetResult, error)
}

// ReviewNotifier delivers review cards to reviewers. It is natively implemented by
// *notify.Client.
//
// Pre-conditions: card.Gate must be a declared notify.Gate value, card.WorkflowID
// must be the awaiting run id, and for the S3 variant store must satisfy
// notify.ObjectStore while s3Key must reference an existing contact-sheet object.
// Post-conditions: a successful call returns the delivered MessageID, ChatID and
// reviewer DeepLink, the card is delivered at most once per gate version, and
// transport failures are returned as retryable errors that never echo bot tokens.
type ReviewNotifier interface {
	// SendReviewCard delivers a review card whose assets are already inlined.
	SendReviewCard(ctx context.Context, card notify.ReviewCard) (notify.SentMessage, error)
	// SendReviewCardFromS3 delivers a review card, pulling assets from store.
	SendReviewCardFromS3(ctx context.Context, store notify.ObjectStore, card notify.ReviewCard, s3Key string) (notify.SentMessage, error)
}

// QuotaChecker guards the YouTube daily upload budget. It is natively implemented by
// *youtube.QuotaGuard.
//
// Pre-conditions: the ledger table must be reachable and the channel credentials must
// be configured; withThumbnail must reflect whether the pending upload also posts a
// thumbnail so the reserved cost matches reality.
// Post-conditions: ReserveUpload either atomically reserves the units and returns the
// post-reservation QuotaStatus, or wraps db.ErrQuotaExceeded without mutating the
// ledger; RecordExternalQuotaExhaustion reconciles an upstream 403 into the ledger,
// and every returned QuotaStatus reports a NextResetPT consistent with its
// UsageDateString.
type QuotaChecker interface {
	// CanUpload reports whether an upload fits in the remaining daily budget.
	CanUpload(ctx context.Context, withThumbnail bool) (bool, youtube.QuotaStatus, error)
	// ReserveUpload atomically reserves the units for one upload.
	ReserveUpload(ctx context.Context, withThumbnail bool) (youtube.QuotaStatus, error)
	// RecordExternalQuotaExhaustion reconciles an upstream quota rejection.
	RecordExternalQuotaExhaustion(ctx context.Context) (youtube.QuotaStatus, error)
	// Status returns the current ledger snapshot without mutating it.
	Status(ctx context.Context) (youtube.QuotaStatus, error)
}

// YouTubeUploader publishes the finished short. It is natively implemented by
// *youtube.Uploader.
//
// Pre-conditions: req.Video must be a non-nil rewindable reader whose VideoSize
// matches its length, PrivacyStatus must be one of the declared youtube.Privacy*
// values, and the channel OAuth token must still be active when the call starts.
// Post-conditions: a success returns a UploadResult carrying the published VideoID and
// the quota units actually consumed; an expired token wraps
// youtube.ErrOAuthInvalidGrant, a quota rejection wraps youtube.ErrQuotaExceeded, and
// neither outcome ever exposes the OAuth token or client secret in the returned error.
type YouTubeUploader interface {
	// UploadShort publishes one short and returns the published video metadata.
	UploadShort(ctx context.Context, req youtube.UploadRequest) (*youtube.UploadResult, error)
}

// Compile-time proof that each consumer interface is satisfied by the native
// internal/* implementation named in specs/M18_SPEC.md Section 2.4.
//
// Pre-conditions: none; these declarations are evaluated by the compiler only and
// allocate nothing at runtime.
// Post-conditions: any signature drift in internal/* breaks the build of this package
// instead of surfacing at worker registration time, and no assertion introduces a
// runtime dependency on the referenced constructor.
var (
	_ RunRepository   = (*db.Store)(nil)
	_ ObjectStore     = (*s3store.Client)(nil)
	_ TopicDiscoverer = (*discovery.Service)(nil)
	_ ScriptGenerator = (*script.Generator)(nil)
	_ BRollFetcher    = (*broll.Client)(nil)
	_ MusicPicker     = (*broll.MusicSelector)(nil)
	_ VideoCompositor = (*composite.Compositor)(nil)
	_ ReviewNotifier  = (*notify.Client)(nil)
	_ QuotaChecker    = (*youtube.QuotaGuard)(nil)
	_ YouTubeUploader = (*youtube.Uploader)(nil)
)
