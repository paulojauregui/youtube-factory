// CPU-side Temporal activities for the YouTube Shorts factory pipeline. Every
// activity in this file is registered on TaskQueueCPU by cmd/cpu-worker and
// performs the non-ML work of a run: state persistence, topic discovery, script
// generation, stock B-roll and music selection, FFmpeg compositing, subtitle
// reburns, reviewer notifications, quota checks and the YouTube upload.
//
// Pre-conditions: each activity struct must be built with NewCPUActivities so the
// mandatory dependencies are validated once at worker startup; every activity
// receives the context supplied by the Temporal worker (or by a
// testsuite.TestActivityEnvironment) and inputs produced by
// internal/workflows/produce_short.go.
// Post-conditions: activities never embed credentials in object keys, request
// bodies or error strings; permanent input or policy failures are returned as
// non-retryable temporal.ApplicationError values carrying an ErrType* constant so
// the workflow can branch deterministically; transient infrastructure failures are
// returned raw so Temporal retries them up to the activity's MaximumAttempts.
package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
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
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// Defaults applied by the CPU activities when the caller leaves the corresponding
// field unset.
//
// Pre-conditions: none; these are compile-time literals and must stay read-only.
// Post-conditions: the FFmpeg tuning values keep the filter graph deterministic so
// identical inputs always produce an identical render, the background music stays
// below the narration, and the stock candidate count matches the reviewer workflow
// that offers a bounded candidate list per scene.
const (
	// defaultCompositeCRF is the x264 constant rate factor for the final render.
	defaultCompositeCRF = 20
	// defaultCompositePreset is the x264 encoding preset for the final render.
	defaultCompositePreset = "medium"
	// defaultEnvelopeBuckets is the number of loudness buckets reported in the
	// audio envelope written next to the final video.
	defaultEnvelopeBuckets = 60
	// defaultBGMVolume keeps the background music under the narration.
	defaultBGMVolume = 0.18
	// cpuDefaultVersion is the version assumed when a caller omits one.
	cpuDefaultVersion = 1
	// stockOrientation is the only orientation the Shorts pipeline accepts.
	stockOrientation = "portrait"
	// cpuTempDirPattern is the os.MkdirTemp pattern for per-activity workspaces.
	cpuTempDirPattern = "yt-cpu-*"
	// oauthExpiredMessage is the operator-facing reason stored when OAuth dies.
	oauthExpiredMessage = "YT_OAUTH_EXPIRED"
)

// isNilDependency reports whether dep is unusable because it is nil, including the
// case where a nil pointer was stored inside a non-nil interface value.
//
// Pre-conditions: dep may be any value, including an untyped nil.
// Post-conditions: returns true if and only if dep is an untyped nil or a nil
// pointer, map, slice, channel, func or interface value; the call never panics and
// has no side effects.
func isNilDependency(dep any) bool {
	if dep == nil {
		return true
	}
	switch v := reflect.ValueOf(dep); v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// requireDependency returns an ErrInvalidConfig-wrapping error when dep was never wired
// into the activity struct, so misconfigured workers fail fast with a readable
// message instead of a nil pointer dereference deep inside a dependency.
//
// Pre-conditions: name must be the exported configuration field or dependency the
// activity needs; dep may be any value including an untyped nil.
// Post-conditions: returns nil when dep holds a usable non-nil value, otherwise an
// error that errors.Is matches against ErrInvalidConfig. No I/O is performed.
func requireDependency(dep any, name string) error {
	if isNilDependency(dep) {
		return fmt.Errorf("%w: %s is required", ErrInvalidConfig, name)
	}
	return nil
}

// optionalRunString maps the empty string to a nil pointer so nullable database
// columns stay NULL instead of persisting a misleading empty string.
//
// Pre-conditions: none; v may be any string.
// Post-conditions: returns nil for the empty string and a pointer to a copy of v
// otherwise. The call has no side effects.
func optionalRunString(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

// safeRecordHeartbeat reports progress to the Temporal server without ever
// breaking the caller.
//
// Pre-conditions: ctx must be the activity context when heartbeats are meaningful;
// any other context (including nil) is tolerated. details must never contain
// credentials or user-supplied secrets because the server persists them.
// Post-conditions: when invoked inside a real activity context the details are
// recorded against the running activity; when invoked outside one (plain unit
// tests, background goroutines) the call is a silent no-op because the panic
// raised by the SDK is recovered, so direct activity calls never crash a test
// binary.
func safeRecordHeartbeat(ctx context.Context, details ...any) {
	if ctx == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	activity.RecordHeartbeat(ctx, details...)
}

// CPUActivitiesConfig carries every collaborator the CPU worker needs.
//
// Pre-conditions: Repo and Store are mandatory and must hold non-nil values (a nil
// pointer stored in the interface also counts as missing); the remaining
// dependencies are optional at construction time so unit tests can wire only the
// collaborators an individual activity exercises, and each activity validates the
// ones it needs before doing any work. LUTDir and FontsDir must point at readable
// asset directories when compositing is used.
// Post-conditions: the struct is a value-only configuration record, carries no
// credentials, and TempDir defaults to os.TempDir() when left blank.
type CPUActivitiesConfig struct {
	// Repo persists run state, review decisions and channel OAuth status.
	Repo RunRepository
	// Store holds every run artefact (scripts, media, reports).
	Store ObjectStore
	// Discoverer selects the next topic for a channel.
	Discoverer TopicDiscoverer
	// Generator writes the narrated script.
	Generator ScriptGenerator
	// BRoll fetches per-scene stock footage candidates.
	BRoll BRollFetcher
	// Music chooses the background music track.
	Music MusicPicker
	// Compositor runs the FFmpeg assembly and contact-sheet stages.
	Compositor VideoCompositor
	// Notifier delivers reviewer cards.
	Notifier ReviewNotifier
	// Quota guards the YouTube daily upload budget.
	Quota QuotaChecker
	// Uploader publishes the finished short.
	Uploader YouTubeUploader
	// LUTDir is the directory holding the colour LUTs referenced by brand tokens.
	LUTDir string
	// FontsDir is the directory holding the subtitle fonts.
	FontsDir string
	// TempDir is the parent directory for per-activity scratch workspaces; empty
	// selects os.TempDir().
	TempDir string
}

// CPUActivities implements the activities registered on TaskQueueCPU.
//
// Pre-conditions: instances must be created by NewCPUActivities; the struct is
// read-only after construction and therefore safe for concurrent use by every
// worker slot.
// Post-conditions: the struct holds only collaborator references and asset
// directory paths, never credentials, and every method returns errors that are
// safe to surface in the Temporal UI.
type CPUActivities struct {
	repo       RunRepository
	store      ObjectStore
	discoverer TopicDiscoverer
	generator  ScriptGenerator
	broll      BRollFetcher
	music      MusicPicker
	compositor VideoCompositor
	notifier   ReviewNotifier
	quota      QuotaChecker
	uploader   YouTubeUploader
	lutDir     string
	fontsDir   string
	tempDir    string
}

// NewCPUActivities validates cfg and returns a ready-to-register CPU activity set.
//
// Pre-conditions: cfg.Repo and cfg.Store must be present (typed nil pointers are
// rejected); cfg.TempDir may be empty.
// Post-conditions: on success the returned struct never exposes a nil Repo or
// Store, cfg.TempDir is normalised to a non-empty directory path, and the default
// scratch directory is created lazily by each activity rather than here. On
// failure it returns a nil receiver and an error wrapping ErrInvalidConfig, and no
// dependency has been contacted.
func NewCPUActivities(cfg CPUActivitiesConfig) (*CPUActivities, error) {
	if err := requireDependency(cfg.Repo, "CPUActivitiesConfig.Repo"); err != nil {
		return nil, err
	}
	if err := requireDependency(cfg.Store, "CPUActivitiesConfig.Store"); err != nil {
		return nil, err
	}
	tempDir := strings.TrimSpace(cfg.TempDir)
	if tempDir == "" {
		tempDir = os.TempDir()
	}
	return &CPUActivities{
		repo:       cfg.Repo,
		store:      cfg.Store,
		discoverer: cfg.Discoverer,
		generator:  cfg.Generator,
		broll:      cfg.BRoll,
		music:      cfg.Music,
		compositor: cfg.Compositor,
		notifier:   cfg.Notifier,
		quota:      cfg.Quota,
		uploader:   cfg.Uploader,
		lutDir:     strings.TrimSpace(cfg.LUTDir),
		fontsDir:   strings.TrimSpace(cfg.FontsDir),
		tempDir:    tempDir,
	}, nil
}

// newWorkDir creates the per-invocation scratch workspace used by the compositing
// and upload activities.
//
// Pre-conditions: a.tempDir must be an existing writable directory, which
// NewCPUActivities guarantees by defaulting to os.TempDir().
// Post-conditions: returns the absolute path of a freshly created directory that
// the caller must remove (typically with defer os.RemoveAll); on failure returns an
// empty string and a wrapped error.
func (a *CPUActivities) newWorkDir(label string) (string, error) {
	dir, err := os.MkdirTemp(a.tempDir, cpuTempDirPattern)
	if err != nil {
		return "", fmt.Errorf("workflows: create %s temp dir: %w", label, err)
	}
	return dir, nil
}

// downloadToFile streams the object at key into destPath.
//
// Pre-conditions: a.store must be non-nil, key must be a key produced by an
// s3store helper, and destPath must be an absolute path inside a directory the
// process owns.
// Post-conditions: on success destPath exists, holds exactly the stored bytes, and
// its size is returned; the object body is always closed; on failure a wrapped
// error is returned and the caller is expected to discard the scratch directory.
func (a *CPUActivities) downloadToFile(ctx context.Context, key, destPath string) (int64, error) {
	body, _, err := a.store.GetObject(ctx, key)
	if err != nil {
		return 0, fmt.Errorf("workflows: get object %q: %w", key, err)
	}
	defer func() {
		_ = body.Close()
	}()
	f, err := os.Create(destPath)
	if err != nil {
		return 0, fmt.Errorf("workflows: create temp file %q: %w", destPath, err)
	}
	defer func() {
		_ = f.Close()
	}()
	n, err := io.Copy(f, body)
	if err != nil {
		return 0, fmt.Errorf("workflows: download %q: %w", key, err)
	}
	return n, nil
}

// uploadFile stores path under key using a streaming PUT.
//
// Pre-conditions: a.store must be non-nil, path must exist on the local
// filesystem, key must be a key produced by an s3store helper, and contentType
// must be a media type literal.
// Post-conditions: on success returns the authoritative s3store.PutResult (whose
// Size and SHA256 describe the stored object) and the local file is untouched and
// always closed; on failure returns a wrapped error and stores nothing further.
func (a *CPUActivities) uploadFile(ctx context.Context, path, key, contentType string) (*s3store.PutResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("workflows: open artefact %q: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()
	res, err := a.store.PutObject(ctx, key, f, contentType, nil)
	if err != nil {
		return nil, fmt.Errorf("workflows: put object %q: %w", key, err)
	}
	return res, nil
}

// cpuFileExists reports whether path is a regular file.
//
// Pre-conditions: none; path may be empty.
// Post-conditions: returns true only for an existing non-directory path; the call
// never panics and any stat error is treated as absence.
func cpuFileExists(path string) bool {
	if path == "" {
		return false
	}
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return !info.IsDir()
}

// UpdateRunStateInput describes one persisted run state transition.
//
// Pre-conditions: WorkflowID must be the id of the executing workflow and State
// must be a declared db.RunState value; when CreateIfMissing is true the caller
// must also supply ChannelID and State so the inserted row is complete; Decision,
// when non-nil, must already carry WorkflowID, Gate, GateVersion and Decision.
// Post-conditions: the struct only carries keys, identifiers and small JSON
// payloads, never artefact bytes and never credentials, so it is safe to expose in
// the Temporal UI history.
type UpdateRunStateInput struct {
	WorkflowID          string             `json:"workflow_id"`
	ChannelID           int64              `json:"channel_id"`
	TopicID             *int64             `json:"topic_id,omitempty"`
	CreateIfMissing     bool               `json:"create_if_missing,omitempty"`
	State               db.RunState        `json:"state"`
	GateVersion         int                `json:"gate_version"`
	ScriptS3Key         string             `json:"script_s3_key,omitempty"`
	FinalS3Key          string             `json:"final_s3_key,omitempty"`
	FinalSizeBytes      *int64             `json:"final_size_bytes,omitempty"`
	ThumbnailS3Key      string             `json:"thumbnail_s3_key,omitempty"`
	ContactSheetS3Key   string             `json:"contact_sheet_s3_key,omitempty"`
	WordTimingsS3Key    string             `json:"word_timings_s3_key,omitempty"`
	ActiveSceneVersions json.RawMessage    `json:"active_scene_versions,omitempty"`
	RenderProvenance    string             `json:"render_provenance,omitempty"`
	DegradedReason      string             `json:"degraded_reason,omitempty"`
	ExpiresAt           *time.Time         `json:"expires_at,omitempty"`
	QuotaDeferredUntil  *time.Time         `json:"quota_deferred_until,omitempty"`
	YTVideoID           string             `json:"yt_video_id,omitempty"`
	ErrorMessage        *string            `json:"error_message,omitempty"`
	Decision            *db.ReviewDecision `json:"decision,omitempty"`
}

// newRunFromStateInput maps an UpdateRunStateInput onto a fresh db.Run row.
//
// Pre-conditions: in must already have passed the UpdateRunStateActivity input
// validation.
// Post-conditions: returns a db.Run whose nullable string columns are nil whenever
// the matching input field is empty, whose StartedAt is the current UTC instant,
// and which never carries artefact bytes or credentials.
func newRunFromStateInput(in UpdateRunStateInput) db.Run {
	return db.Run{
		WorkflowID:          in.WorkflowID,
		TopicID:             in.TopicID,
		ChannelID:           in.ChannelID,
		State:               in.State,
		GateVersion:         in.GateVersion,
		ScriptS3Key:         optionalRunString(in.ScriptS3Key),
		FinalS3Key:          optionalRunString(in.FinalS3Key),
		FinalSizeBytes:      in.FinalSizeBytes,
		ThumbnailS3Key:      optionalRunString(in.ThumbnailS3Key),
		ContactSheetS3Key:   optionalRunString(in.ContactSheetS3Key),
		WordTimingsS3Key:    optionalRunString(in.WordTimingsS3Key),
		ActiveSceneVersions: in.ActiveSceneVersions,
		RenderProvenance:    in.RenderProvenance,
		DegradedReason:      optionalRunString(in.DegradedReason),
		ExpiresAt:           in.ExpiresAt,
		QuotaDeferredUntil:  in.QuotaDeferredUntil,
		YTVideoID:           optionalRunString(in.YTVideoID),
		ErrorMessage:        in.ErrorMessage,
		StartedAt:           time.Now().UTC(),
	}
}

// UpdateRunStateActivity persists a run state transition and, optionally, creates
// the run row or records a reviewer decision.
//
// Pre-conditions: a.repo must be configured; in.WorkflowID and in.State must be
// non-empty; when in.CreateIfMissing is true in.ChannelID must be positive;
// in.ActiveSceneVersions must be valid JSON when present.
// Post-conditions: with in.CreateIfMissing the activity inserts a complete run row
// through Repo.CreateRun, otherwise it updates state, error message and populated
// artifacts through Repo.UpdateRun, and when in.Decision is non-nil it records exactly one
// Repo.RecordReviewDecision afterwards; it returns a wrapped error for any
// repository failure (retryable) and ErrInvalidConfig or ErrInvalidInput for
// unusable input; it never writes to S3 and never logs artefact contents.
func (a *CPUActivities) UpdateRunStateActivity(ctx context.Context, in UpdateRunStateInput) error {
	if err := requireDependency(a.repo, "CPUActivitiesConfig.Repo"); err != nil {
		return err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return fmt.Errorf("%w: UpdateRunStateInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(string(in.State)) == "" {
		return fmt.Errorf("%w: UpdateRunStateInput.State is required", ErrInvalidInput)
	}
	if in.CreateIfMissing {
		if in.ChannelID <= 0 {
			return fmt.Errorf("%w: UpdateRunStateInput.ChannelID is required to create a run", ErrInvalidInput)
		}
		if err := a.repo.CreateRun(ctx, newRunFromStateInput(in)); err != nil {
			return fmt.Errorf("workflows: create run %q: %w", in.WorkflowID, err)
		}
	} else if err := a.repo.UpdateRun(ctx, newRunFromStateInput(in)); err != nil {
		return fmt.Errorf("workflows: update run %q state: %w", in.WorkflowID, err)
	}
	if in.Decision != nil {
		if _, err := a.repo.RecordReviewDecision(ctx, *in.Decision); err != nil {
			return fmt.Errorf("workflows: record review decision for %q: %w", in.WorkflowID, err)
		}
	}
	return nil
}

// DiscoverTopicInput selects the next topic to produce for a channel.
//
// Pre-conditions: ChannelID must be a positive primary key, Niche must name a
// declared discovery niche, and Limit may be zero to request the default window.
// Post-conditions: the struct carries no credentials and is safe to display in the
// Temporal UI.
type DiscoverTopicInput struct {
	ChannelID int64  `json:"channel_id"`
	Niche     string `json:"niche"`
	Limit     int    `json:"limit,omitempty"`
}

// DiscoverTopicOutput carries the claimed topic.
//
// Pre-conditions: the activity only returns this value after a successful
// discovery call, so Topic.ID and Topic.SourceURLHash are populated.
// Post-conditions: the payload holds metadata only (no page content) and never
// carries credentials.
type DiscoverTopicOutput struct {
	Topic db.Topic `json:"topic"`
}

// DiscoverTopicActivity claims the highest scoring available topic for a channel.
//
// Pre-conditions: a.discoverer must be configured; in.ChannelID must be positive
// and in.Niche must be non-empty; in.Limit <= 0 selects DefaultDiscoveryLimit.
// Post-conditions: returns the topic claimed by this run so a concurrent run never
// receives the same row, or a wrapped error: ErrInvalidInput for unusable input,
// ErrInvalidConfig for a missing dependency, and any discovery failure verbatim so
// Temporal retries it.
func (a *CPUActivities) DiscoverTopicActivity(ctx context.Context, in DiscoverTopicInput) (DiscoverTopicOutput, error) {
	if err := requireDependency(a.discoverer, "CPUActivitiesConfig.Discoverer"); err != nil {
		return DiscoverTopicOutput{}, err
	}
	if in.ChannelID <= 0 {
		return DiscoverTopicOutput{}, fmt.Errorf("%w: DiscoverTopicInput.ChannelID must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Niche) == "" {
		return DiscoverTopicOutput{}, fmt.Errorf("%w: DiscoverTopicInput.Niche is required", ErrInvalidInput)
	}
	limit := in.Limit
	if limit <= 0 {
		limit = DefaultDiscoveryLimit
	}
	topic, err := a.discoverer.SelectTopTopic(ctx, in.ChannelID, discovery.Niche(in.Niche), limit)
	if err != nil {
		return DiscoverTopicOutput{}, fmt.Errorf("workflows: discover topic for channel %d: %w", in.ChannelID, err)
	}
	return DiscoverTopicOutput{Topic: topic}, nil
}

// GenerateScriptInput is the script generation request for one topic.
//
// Pre-conditions: WorkflowID must be the executing workflow id, TopicTitle must be
// non-empty, and Version may be zero to select version 1; BrandTokens may be nil
// when the channel has no brand constraints.
// Post-conditions: the struct carries topic text and brand styling only, never
// provider API keys, so it is safe to persist in the workflow history.
type GenerateScriptInput struct {
	WorkflowID   string              `json:"workflow_id"`
	TopicTitle   string              `json:"topic_title"`
	TopicSummary string              `json:"topic_summary,omitempty"`
	Niche        string              `json:"niche"`
	BrandTokens  *config.BrandTokens `json:"brand_tokens,omitempty"`
	Version      int                 `json:"version,omitempty"`
}

// GenerateScriptOutput carries the generated script plus its stored location.
//
// Pre-conditions: the activity only returns this value for a script that passed
// (*script.ShortScript).Validate().
// Post-conditions: ScriptS3Key is the authoritative s3store key of the stored JSON
// document and SHA256 is the checksum reported by the object store, so downstream
// stages can verify integrity without re-reading the script.
type GenerateScriptOutput struct {
	Script      script.ShortScript `json:"script"`
	ScriptS3Key string             `json:"script_s3_key"`
	SHA256      string             `json:"sha256,omitempty"`
}

// GenerateScriptActivity generates, validates and stores the narrated script.
//
// Pre-conditions: a.generator and a.store must be configured; in.WorkflowID,
// in.TopicTitle and in.Niche must be non-empty; in.Version <= 0 selects version 1.
// Post-conditions: the returned script satisfies (*script.ShortScript).Validate()
// and is stored as JSON under s3store.ScriptKey(in.WorkflowID, version); the
// returned SHA256 is the checksum reported by the store (empty when the store does
// not compute one); failures are returned as ErrInvalidInput, ErrInvalidConfig or a
// wrapped retryable error, and no partially validated script is ever stored.
func (a *CPUActivities) GenerateScriptActivity(ctx context.Context, in GenerateScriptInput) (GenerateScriptOutput, error) {
	if err := requireDependency(a.generator, "CPUActivitiesConfig.Generator"); err != nil {
		return GenerateScriptOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return GenerateScriptOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return GenerateScriptOutput{}, fmt.Errorf("%w: GenerateScriptInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.TopicTitle) == "" {
		return GenerateScriptOutput{}, fmt.Errorf("%w: GenerateScriptInput.TopicTitle is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Niche) == "" {
		return GenerateScriptOutput{}, fmt.Errorf("%w: GenerateScriptInput.Niche is required", ErrInvalidInput)
	}
	version := in.Version
	if version <= 0 {
		version = cpuDefaultVersion
	}
	gen, err := a.generator.Generate(ctx, script.GenerateRequest{
		Topic:       in.TopicTitle,
		Summary:     in.TopicSummary,
		Niche:       in.Niche,
		BrandTokens: in.BrandTokens,
	})
	if err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("workflows: generate script for %q: %w", in.WorkflowID, err)
	}
	if gen == nil {
		return GenerateScriptOutput{}, fmt.Errorf("workflows: generate script for %q: generator returned no script", in.WorkflowID)
	}
	if err := gen.Validate(); err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("%w: validate script for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	key, err := s3store.ScriptKey(in.WorkflowID, version)
	if err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("%w: script key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	put, err := a.store.PutJSON(ctx, key, gen)
	if err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("workflows: store script %q: %w", key, err)
	}
	out := GenerateScriptOutput{Script: *gen, ScriptS3Key: key}
	if put != nil {
		out.SHA256 = put.SHA256
	}
	safeRecordHeartbeat(ctx, "script_stored", key)
	return out, nil
}

// FetchFallbackBRollInput requests stock footage and background music.
//
// Pre-conditions: WorkflowID must be the executing workflow id, Script must carry
// at least one scene with a positive SceneNumber, and CandidatesPerScene may be
// zero to request DefaultStockCandidatesPerScene.
// Post-conditions: the struct carries configuration and the script only, never
// provider credentials, so it is safe to expose in the workflow history.
type FetchFallbackBRollInput struct {
	WorkflowID         string               `json:"workflow_id"`
	Channel            config.ChannelConfig `json:"channel"`
	Script             script.ShortScript   `json:"script"`
	CandidatesPerScene int                  `json:"candidates_per_scene,omitempty"`
}

// FetchFallbackBRollOutput carries the per-scene stock candidate keys and the
// selected background music.
//
// Pre-conditions: the activity only returns this value after every requested scene
// has been fetched; a scene without usable footage yields an empty slice rather
// than a missing map entry.
// Post-conditions: keys reference objects already stored and checksum verified,
// BGMTrack is nil when no picker is configured or the selected track is unusable,
// and no bytes are inlined in the payload.
type FetchFallbackBRollOutput struct {
	SceneStockKeys map[int][]string  `json:"scene_stock_keys,omitempty"`
	BGMTrack       *broll.MusicTrack `json:"bgm_track,omitempty"`
	BGMS3Key       string            `json:"bgm_s3_key,omitempty"`
}

// FetchFallbackBRollActivity prefetches stock footage candidates per scene and the
// background music track for the run.
//
// Pre-conditions: a.broll and a.store must be configured; in.WorkflowID must be
// non-empty; in.Script must contain at least one scene with a positive SceneNumber
// and a non-empty BRollSearchQuery; in.CandidatesPerScene <= 0 selects
// DefaultStockCandidatesPerScene.
// Post-conditions: every scene in script order receives an entry in
// SceneStockKeys holding deduplicated keys of stored, checksum verified portrait
// clips (reusing existing objects rather than re-downloading them); when a music
// picker is configured the output carries the selected track and its S3 key;
// failures are returned as ErrInvalidInput, ErrInvalidConfig or a wrapped retryable
// error, and scenes with no usable footage yield an empty slice so the workflow can
// decide to downgrade the scene.
func (a *CPUActivities) FetchFallbackBRollActivity(ctx context.Context, in FetchFallbackBRollInput) (FetchFallbackBRollOutput, error) {
	if err := requireDependency(a.broll, "CPUActivitiesConfig.BRoll"); err != nil {
		return FetchFallbackBRollOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return FetchFallbackBRollOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return FetchFallbackBRollOutput{}, fmt.Errorf("%w: FetchFallbackBRollInput.WorkflowID is required", ErrInvalidInput)
	}
	if len(in.Script.Scenes) == 0 {
		return FetchFallbackBRollOutput{}, fmt.Errorf("%w: FetchFallbackBRollInput.Script must contain scenes", ErrInvalidInput)
	}
	perScene := in.CandidatesPerScene
	if perScene <= 0 {
		perScene = DefaultStockCandidatesPerScene
	}
	out := FetchFallbackBRollOutput{SceneStockKeys: make(map[int][]string, len(in.Script.Scenes))}
	for _, scene := range in.Script.Scenes {
		if scene.SceneNumber <= 0 {
			return FetchFallbackBRollOutput{}, fmt.Errorf("%w: scene number %d is invalid", ErrInvalidInput, scene.SceneNumber)
		}
		query := strings.TrimSpace(scene.BRollSearchQuery)
		if query == "" {
			// No usable search terms: hand the scene back to the workflow with an
			// empty candidate list so it can be downgraded or rejected.
			out.SceneStockKeys[scene.SceneNumber] = nil
			continue
		}
		candidates, err := a.broll.FetchSceneCandidates(ctx, a.store, broll.SceneFetchRequest{
			WorkflowID:   in.WorkflowID,
			SceneNumber:  scene.SceneNumber,
			Query:        query,
			Count:        perScene,
			Orientation:  stockOrientation,
			MinDuration:  scene.DurationSec,
			SkipExisting: true,
		})
		if err != nil {
			return FetchFallbackBRollOutput{}, fmt.Errorf("workflows: fetch b-roll scene %d: %w", scene.SceneNumber, err)
		}
		keys := make([]string, 0, len(candidates))
		seen := make(map[string]struct{}, len(candidates))
		for _, c := range candidates {
			if c.S3Key == "" {
				continue
			}
			if _, dup := seen[c.S3Key]; dup {
				continue
			}
			seen[c.S3Key] = struct{}{}
			keys = append(keys, c.S3Key)
		}
		out.SceneStockKeys[scene.SceneNumber] = keys
		safeRecordHeartbeat(ctx, "broll_scene_fetched", scene.SceneNumber, len(keys))
	}
	if !isNilDependency(a.music) {
		sel, err := a.music.SelectForChannel(in.Channel, in.WorkflowID)
		if err != nil {
			if !errors.Is(err, broll.ErrNoMusicTracks) {
				return FetchFallbackBRollOutput{}, fmt.Errorf("workflows: select background music for %q: %w", in.WorkflowID, err)
			}
		} else {
			track := sel.Track
			if track.S3Key != "" || track.FilePath != "" {
				out.BGMTrack = &track
				out.BGMS3Key = track.S3Key
			}
		}
	}
	return out, nil
}

// CompositeVideoInput is the FFmpeg assembly request for one final version.
//
// Pre-conditions: WorkflowID, NarrationS3Key and SubtitlesS3Key must be non-empty,
// SceneClipS3Keys must be non-empty and ordered by ascending scene number,
// KeyframeS3Keys may be empty or shorter than SceneClipS3Keys, BGMS3Key may be
// empty for a music-free render, and FinalVersion <= 0 selects version 1.
// Post-conditions: the payload references stored objects only, never local paths
// and never credentials, so the same input replayed on another worker produces the
// same artefacts.
type CompositeVideoInput struct {
	WorkflowID      string               `json:"workflow_id"`
	Channel         config.ChannelConfig `json:"channel"`
	SceneClipS3Keys []string             `json:"scene_clip_s3_keys"`
	KeyframeS3Keys  []string             `json:"keyframe_s3_keys,omitempty"`
	NarrationS3Key  string               `json:"narration_s3_key"`
	SubtitlesS3Key  string               `json:"subtitles_s3_key"`
	BGMS3Key        string               `json:"bgm_s3_key,omitempty"`
	FinalVersion    int                  `json:"final_version,omitempty"`
}

// CompositeVideoOutput carries the stored final render and its review artefacts.
//
// Pre-conditions: the activity only returns this value after the final video has
// been uploaded successfully; the optional keys stay empty when the compositor did
// not produce the matching artefact.
// Post-conditions: every key is authoritative, FinalSizeBytes is the byte size of
// the stored final video, and ASSDialogueCount/ASSWarnings mirror the subtitle
// report so the reviewer workflow can react without re-parsing the ASS document.
type CompositeVideoOutput struct {
	FinalS3Key         string   `json:"final_s3_key"`
	ContactSheetS3Key  string   `json:"contact_sheet_s3_key,omitempty"`
	AudioEnvelopeS3Key string   `json:"audio_envelope_s3_key,omitempty"`
	FinalSizeBytes     int64    `json:"final_size_bytes"`
	ASSDialogueCount   int      `json:"ass_dialogue_count,omitempty"`
	ASSWarnings        []string `json:"ass_warnings,omitempty"`
}

// CompositeVideoActivity downloads every input artefact, renders the final short
// with FFmpeg and uploads the final video, contact sheet and audio envelope.
//
// Pre-conditions: a.compositor and a.store must be configured; in.WorkflowID,
// in.NarrationS3Key and in.SubtitlesS3Key must be non-empty; in.SceneClipS3Keys
// must be non-empty; a.lutDir and a.fontsDir must resolve the assets named by
// in.Channel.BrandTokens; FinalVersion <= 0 selects version 1.
// Post-conditions: a scratch directory is created under a.tempDir and always
// removed before returning; on success the final video is stored under
// s3store.FinalVideoKey, the contact sheet under s3store.ContactSheetKey and the
// audio envelope under s3store.AudioEnvelopeKey whenever the compositor produced
// them, and the reported sizes and subtitle report match the render; a
// composite.ErrSafeZoneViolation breach is reported as a non-retryable
// temporal.ApplicationError carrying ErrTypeSafeZoneViolation, unusable input as
// ErrInvalidInput, missing collaborators as ErrInvalidConfig, and anything else as
// a retryable wrapped error; keyframe download failures only degrade the contact
// sheet, they never fail the render.
func (a *CPUActivities) CompositeVideoActivity(ctx context.Context, in CompositeVideoInput) (CompositeVideoOutput, error) {
	if err := requireDependency(a.compositor, "CPUActivitiesConfig.Compositor"); err != nil {
		return CompositeVideoOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return CompositeVideoOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.WorkflowID is required", ErrInvalidInput)
	}
	if len(in.SceneClipS3Keys) == 0 {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.SceneClipS3Keys is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.NarrationS3Key) == "" {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.NarrationS3Key is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.SubtitlesS3Key) == "" {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.SubtitlesS3Key is required", ErrInvalidInput)
	}
	version := in.FinalVersion
	if version <= 0 {
		version = cpuDefaultVersion
	}
	dir, err := a.newWorkDir("composite")
	if err != nil {
		return CompositeVideoOutput{}, err
	}
	defer func() {
		_ = os.RemoveAll(dir)
	}()

	clips := make([]string, 0, len(in.SceneClipS3Keys))
	for i, key := range in.SceneClipS3Keys {
		if strings.TrimSpace(key) == "" {
			return CompositeVideoOutput{}, fmt.Errorf("%w: scene clip %d has an empty s3 key", ErrInvalidInput, i+1)
		}
		path := filepath.Join(dir, fmt.Sprintf("clip_%03d.mp4", i+1))
		if _, err := a.downloadToFile(ctx, key, path); err != nil {
			return CompositeVideoOutput{}, err
		}
		clips = append(clips, path)
	}
	narrationPath := filepath.Join(dir, "narration.wav")
	if _, err := a.downloadToFile(ctx, in.NarrationS3Key, narrationPath); err != nil {
		return CompositeVideoOutput{}, err
	}
	subtitlesPath := filepath.Join(dir, "subtitles.ass")
	if _, err := a.downloadToFile(ctx, in.SubtitlesS3Key, subtitlesPath); err != nil {
		return CompositeVideoOutput{}, err
	}
	bgmPath := ""
	if strings.TrimSpace(in.BGMS3Key) != "" {
		bgmPath = filepath.Join(dir, "bgm.audio")
		if _, err := a.downloadToFile(ctx, in.BGMS3Key, bgmPath); err != nil {
			return CompositeVideoOutput{}, err
		}
	}
	contactSheetInputs := make([]string, 0, len(in.KeyframeS3Keys))
	for i, key := range in.KeyframeS3Keys {
		if strings.TrimSpace(key) == "" {
			continue
		}
		path := filepath.Join(dir, fmt.Sprintf("keyframe_%03d.png", i+1))
		if _, err := a.downloadToFile(ctx, key, path); err != nil {
			// The contact sheet is a reviewer convenience; a missing keyframe still
			// yields a valid final render, so degrade instead of failing the run.
			safeRecordHeartbeat(ctx, "keyframe_contact_sheet_skipped", i+1, err.Error())
			continue
		}
		contactSheetInputs = append(contactSheetInputs, path)
	}
	lutPath, err := composite.ResolveLUTPath(a.lutDir, in.Channel.BrandTokens)
	if err != nil {
		return CompositeVideoOutput{}, fmt.Errorf("%w: resolve lut for %q: %s", ErrInvalidInput, in.Channel.Slug, err)
	}

	req := composite.CompositeRequest{
		Clips:              clips,
		NarrationPath:      narrationPath,
		BGMPath:            bgmPath,
		SubtitlesPath:      subtitlesPath,
		LUTPath:            lutPath,
		FontsDir:           a.fontsDir,
		OutputVideoPath:    filepath.Join(dir, fmt.Sprintf("final_v%d.mp4", version)),
		ContactSheetPath:   filepath.Join(dir, fmt.Sprintf("contact_sheet_v%d.png", version)),
		ContactSheetInputs: contactSheetInputs,
		AudioEnvelopePath:  filepath.Join(dir, "audio_envelope.json"),
		EnvelopeBuckets:    defaultEnvelopeBuckets,
		CRF:                defaultCompositeCRF,
		Preset:             defaultCompositePreset,
		BGMVolume:          defaultBGMVolume,
	}
	safeRecordHeartbeat(ctx, "composite_started", version, len(clips))
	res, err := a.compositor.Composite(ctx, req)
	if err != nil {
		if errors.Is(err, composite.ErrSafeZoneViolation) {
			return CompositeVideoOutput{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeSafeZoneViolation, err)
		}
		return CompositeVideoOutput{}, fmt.Errorf("workflows: composite video %q v%d: %w", in.WorkflowID, version, err)
	}
	if res == nil {
		return CompositeVideoOutput{}, fmt.Errorf("workflows: composite video %q v%d: compositor returned no result", in.WorkflowID, version)
	}
	if !cpuFileExists(res.OutputVideoPath) {
		return CompositeVideoOutput{}, fmt.Errorf("workflows: composite video %q v%d: compositor produced no output file", in.WorkflowID, version)
	}

	finalKey, err := s3store.FinalVideoKey(in.WorkflowID, version)
	if err != nil {
		return CompositeVideoOutput{}, fmt.Errorf("%w: final video key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	finalPut, err := a.uploadFile(ctx, res.OutputVideoPath, finalKey, youtube.ContentTypeMP4)
	if err != nil {
		return CompositeVideoOutput{}, err
	}
	out := CompositeVideoOutput{FinalS3Key: finalKey, FinalSizeBytes: res.VideoSizeBytes}
	if out.FinalSizeBytes <= 0 && finalPut != nil {
		out.FinalSizeBytes = finalPut.Size
	}
	if out.FinalSizeBytes <= 0 {
		if info, statErr := os.Stat(res.OutputVideoPath); statErr == nil {
			out.FinalSizeBytes = info.Size()
		}
	}
	if res.ASSReport != nil {
		out.ASSDialogueCount = res.ASSReport.DialogueCount
		out.ASSWarnings = res.ASSReport.Warnings
	}
	if cpuFileExists(req.ContactSheetPath) {
		contactKey, keyErr := s3store.ContactSheetKey(in.WorkflowID, version)
		if keyErr != nil {
			return CompositeVideoOutput{}, fmt.Errorf("%w: contact sheet key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
		}
		if _, putErr := a.uploadFile(ctx, req.ContactSheetPath, contactKey, youtube.ContentTypePNG); putErr != nil {
			return CompositeVideoOutput{}, putErr
		}
		out.ContactSheetS3Key = contactKey
	}
	if cpuFileExists(req.AudioEnvelopePath) {
		envelopeKey, keyErr := s3store.AudioEnvelopeKey(in.WorkflowID)
		if keyErr != nil {
			return CompositeVideoOutput{}, fmt.Errorf("%w: audio envelope key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
		}
		if _, putErr := a.uploadFile(ctx, req.AudioEnvelopePath, envelopeKey, s3store.ContentTypeJSON); putErr != nil {
			return CompositeVideoOutput{}, putErr
		}
		out.AudioEnvelopeS3Key = envelopeKey
	}
	safeRecordHeartbeat(ctx, "composite_stored", out.FinalS3Key, out.FinalSizeBytes)
	return out, nil
}

// ReburnSubtitlesInput requests a subtitle-only re-render at a new version.
//
// Pre-conditions: WorkflowID must be the executing workflow id, SubtitlesASS must
// be a complete ASS document that satisfies composite.ValidateASS, NewVersion <= 0
// selects version 1, and WordTimingsJSON may be empty to keep the stored word
// timings untouched.
// Post-conditions: the payload carries text only, never media bytes and never
// credentials, and replays deterministically against the same S3 keys.
type ReburnSubtitlesInput struct {
	WorkflowID      string `json:"workflow_id"`
	NewVersion      int    `json:"new_version,omitempty"`
	WordTimingsJSON []byte `json:"word_timings_json,omitempty"`
	SubtitlesASS    string `json:"subtitles_ass"`
}

// ReburnSubtitlesOutput carries the stored subtitle artefacts of the new version.
//
// Pre-conditions: the activity only returns this value after the ASS document has
// been stored; WordTimingsS3Key stays empty when no replacement timings were
// supplied.
// Post-conditions: DialogueCount is the number of validated ASS dialogue events,
// giving the reviewer workflow a cheap desync sanity check.
type ReburnSubtitlesOutput struct {
	WordTimingsS3Key string `json:"word_timings_s3_key,omitempty"`
	SubtitlesS3Key   string `json:"subtitles_s3_key"`
	DialogueCount    int    `json:"dialogue_count"`
}

// ReburnSubtitlesActivity validates a reviewer-supplied ASS document and stores the
// new subtitle version together with optional replacement word timings.
//
// Pre-conditions: a.store must be configured; in.WorkflowID must be non-empty;
// in.SubtitlesASS must be non-empty and safe-zone compliant; in.NewVersion <= 0
// selects version 1; when present in.WordTimingsJSON must be valid JSON.
// Post-conditions: the ASS document is stored under s3store.SubtitlesKey for the
// requested version and, when replacement timings were supplied, the timings are
// stored as JSON under s3store.WordTimingsKey; a composite.ErrSafeZoneViolation
// breach is reported as a non-retryable temporal.ApplicationError carrying
// ErrTypeSafeZoneViolation, malformed input as ErrInvalidInput, a missing
// dependency as ErrInvalidConfig, and any store failure as a retryable wrapped
// error; no media is re-rendered by this activity.
func (a *CPUActivities) ReburnSubtitlesActivity(ctx context.Context, in ReburnSubtitlesInput) (ReburnSubtitlesOutput, error) {
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return ReburnSubtitlesOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: ReburnSubtitlesInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.SubtitlesASS) == "" {
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: ReburnSubtitlesInput.SubtitlesASS is required", ErrInvalidInput)
	}
	report, err := composite.ValidateASS(in.SubtitlesASS)
	if err != nil {
		if errors.Is(err, composite.ErrSafeZoneViolation) {
			return ReburnSubtitlesOutput{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeSafeZoneViolation, err)
		}
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: validate subtitles for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	version := in.NewVersion
	if version <= 0 {
		version = cpuDefaultVersion
	}
	out := ReburnSubtitlesOutput{}
	if report != nil {
		out.DialogueCount = report.DialogueCount
	}
	if len(in.WordTimingsJSON) > 0 {
		wtKey, keyErr := s3store.WordTimingsKey(in.WorkflowID)
		if keyErr != nil {
			return ReburnSubtitlesOutput{}, fmt.Errorf("%w: word timings key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
		}
		if _, putErr := a.store.PutJSON(ctx, wtKey, json.RawMessage(in.WordTimingsJSON)); putErr != nil {
			return ReburnSubtitlesOutput{}, fmt.Errorf("workflows: store word timings %q: %w", wtKey, putErr)
		}
		out.WordTimingsS3Key = wtKey
	}
	subKey, keyErr := s3store.SubtitlesKey(in.WorkflowID, version)
	if keyErr != nil {
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: subtitles key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
	}
	if _, putErr := a.store.PutObject(ctx, subKey, strings.NewReader(in.SubtitlesASS), s3store.ContentTypeOctetStream, nil); putErr != nil {
		return ReburnSubtitlesOutput{}, fmt.Errorf("workflows: store subtitles %q: %w", subKey, putErr)
	}
	out.SubtitlesS3Key = subKey
	safeRecordHeartbeat(ctx, "subtitles_reburned", subKey, out.DialogueCount)
	return out, nil
}

// NotifyReviewInput is the reviewer card request for one gate.
//
// Pre-conditions: WorkflowID, ChannelSlug and Title must be non-empty, Gate must be
// notify.GateScript or notify.GateFinal, GateVersion must be non-negative, and
// ContactSheetS3Key must reference a stored PNG when non-empty.
// Post-conditions: the payload carries presentation metadata only and never
// credentials such as bot tokens.
type NotifyReviewInput struct {
	WorkflowID        string      `json:"workflow_id"`
	ChannelSlug       string      `json:"channel_slug"`
	Title             string      `json:"title"`
	Gate              notify.Gate `json:"gate"`
	GateVersion       int         `json:"gate_version"`
	RenderProvenance  string      `json:"render_provenance,omitempty"`
	DegradedReason    string      `json:"degraded_reason,omitempty"`
	ExpiresAt         time.Time   `json:"expires_at,omitempty"`
	IsExpiryWarning   bool        `json:"is_expiry_warning,omitempty"`
	ContactSheetS3Key string      `json:"contact_sheet_s3_key,omitempty"`
}

// NotifyReviewOutput carries the delivered reviewer message.
//
// Pre-conditions: the activity only returns this value after the notifier accepted
// the delivery.
// Post-conditions: MessageID, ChatID and DeepLink identify the delivered card so the
// dashboard can link straight back to the awaiting run.
type NotifyReviewOutput struct {
	MessageID int64  `json:"message_id"`
	ChatID    string `json:"chat_id,omitempty"`
	DeepLink  string `json:"deep_link,omitempty"`
}

// NotifyReviewActivity delivers a review card for the awaiting gate, attaching the
// contact sheet from S3 when one exists.
//
// Pre-conditions: a.notifier must be configured, and a.store must be configured
// whenever in.ContactSheetS3Key is non-empty; in.WorkflowID, in.ChannelSlug and
// in.Title must be non-empty; in.Gate must be a declared notify.Gate value and
// in.GateVersion must be non-negative.
// Post-conditions: exactly one card is delivered per call, taken from
// Notifier.SendReviewCardFromS3 when a contact sheet key was supplied and from
// Notifier.SendReviewCard otherwise; the returned identifiers describe the
// delivered message; unusable input yields ErrInvalidInput, a missing collaborator
// yields ErrInvalidConfig, and transport failures are returned raw as retryable
// errors that never echo bot tokens.
func (a *CPUActivities) NotifyReviewActivity(ctx context.Context, in NotifyReviewInput) (NotifyReviewOutput, error) {
	if err := requireDependency(a.notifier, "CPUActivitiesConfig.Notifier"); err != nil {
		return NotifyReviewOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ChannelSlug) == "" {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.ChannelSlug is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Title) == "" {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.Title is required", ErrInvalidInput)
	}
	if in.Gate != notify.GateScript && in.Gate != notify.GateFinal {
		return NotifyReviewOutput{}, fmt.Errorf("%w: notify gate %q is unsupported", ErrInvalidInput, in.Gate)
	}
	if in.GateVersion < 0 {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.GateVersion must not be negative", ErrInvalidInput)
	}
	card := notify.ReviewCard{
		WorkflowID:       in.WorkflowID,
		ChannelSlug:      in.ChannelSlug,
		Title:            in.Title,
		Gate:             in.Gate,
		GateVersion:      in.GateVersion,
		RenderProvenance: in.RenderProvenance,
		DegradedReason:   in.DegradedReason,
		ExpiresAt:        in.ExpiresAt,
		IsExpiryWarning:  in.IsExpiryWarning,
	}
	var (
		sent notify.SentMessage
		err  error
	)
	if strings.TrimSpace(in.ContactSheetS3Key) != "" {
		if err = requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
			return NotifyReviewOutput{}, err
		}
		sent, err = a.notifier.SendReviewCardFromS3(ctx, a.store, card, in.ContactSheetS3Key)
	} else {
		sent, err = a.notifier.SendReviewCard(ctx, card)
	}
	if err != nil {
		return NotifyReviewOutput{}, fmt.Errorf("workflows: notify review card for %q gate %s: %w", in.WorkflowID, in.Gate, err)
	}
	return NotifyReviewOutput{MessageID: sent.MessageID, ChatID: sent.ChatID, DeepLink: sent.DeepLink}, nil
}

// CheckQuotaInput is the pre-upload budget question.
//
// Pre-conditions: WithThumbnail must reflect whether the pending upload also posts a
// thumbnail so the reserved cost matches reality.
// Post-conditions: the payload carries a single flag and never credentials.
type CheckQuotaInput struct {
	WithThumbnail bool `json:"with_thumbnail,omitempty"`
}

// CheckQuotaOutput reports the admission decision and the ledger snapshot.
//
// Pre-conditions: the activity only returns this value after a successful quota
// consultation.
// Post-conditions: Allowed is true only when the pending upload fits the remaining
// daily budget, and Status carries the PT-aligned ledger used by the workflow to
// compute its deferral deadline.
type CheckQuotaOutput struct {
	Allowed bool                `json:"allowed"`
	Status  youtube.QuotaStatus `json:"status"`
}

// CheckQuotaActivity consults the YouTube daily upload budget before dispatch.
//
// Pre-conditions: a.quota must be configured and its ledger table reachable.
// Post-conditions: returns Allowed together with the current youtube.QuotaStatus
// without reserving or consuming any units; ErrInvalidConfig is returned when the
// quota guard is missing and ledger or API failures are returned raw as retryable
// errors.
func (a *CPUActivities) CheckQuotaActivity(ctx context.Context, in CheckQuotaInput) (CheckQuotaOutput, error) {
	if err := requireDependency(a.quota, "CPUActivitiesConfig.Quota"); err != nil {
		return CheckQuotaOutput{}, err
	}
	allowed, status, err := a.quota.CanUpload(ctx, in.WithThumbnail)
	if err != nil {
		return CheckQuotaOutput{}, fmt.Errorf("workflows: check upload quota: %w", err)
	}
	return CheckQuotaOutput{Allowed: allowed, Status: status}, nil
}

// UploadYouTubeInput is the publish request for the finished short.
//
// Pre-conditions: WorkflowID, FinalS3Key and PrivacyStatus must be non-empty;
// PrivacyStatus must be one of the declared youtube.Privacy* values; Title must be
// non-empty; ChannelID must be positive; ThumbnailS3Key may be empty to skip the
// thumbnail; PublishAt may be nil for an immediate publish.
// Post-conditions: the payload carries metadata plus object keys only, never OAuth
// tokens, so the workflow history stays safe to read.
type UploadYouTubeInput struct {
	WorkflowID             string     `json:"workflow_id"`
	ChannelID              int64      `json:"channel_id"`
	Title                  string     `json:"title"`
	Description            string     `json:"description,omitempty"`
	Tags                   []string   `json:"tags,omitempty"`
	FinalS3Key             string     `json:"final_s3_key"`
	ThumbnailS3Key         string     `json:"thumbnail_s3_key,omitempty"`
	PrivacyStatus          string     `json:"privacy_status"`
	PublishAt              *time.Time `json:"publish_at,omitempty"`
	ContainsSyntheticMedia bool       `json:"contains_synthetic_media,omitempty"`
}

// UploadYouTubeOutput carries the published video metadata.
//
// Pre-conditions: the activity only returns this value after the upload completed
// successfully.
// Post-conditions: Result reports the published VideoID, the bytes actually sent and
// the quota units consumed, and never carries credentials.
type UploadYouTubeOutput struct {
	Result youtube.UploadResult `json:"result"`
}

// UploadYouTubeActivity streams the final short (and optionally its thumbnail) to
// YouTube, heartbeating upload progress and classifying permanent failures.
//
// Pre-conditions: a.uploader and a.store must be configured; in.WorkflowID,
// in.ChannelID, in.Title, in.FinalS3Key and a valid in.PrivacyStatus must be
// supplied; in.FinalS3Key must reference a stored MP4 object.
// Post-conditions: the final video is materialised in a scratch file so it satisfies
// io.ReadSeeker together with an exact VideoSize, the scratch directory is always
// removed, and progress is forwarded to activity.RecordHeartbeat (outside an
// activity context those heartbeats are silently dropped); on success the published
// youtube.UploadResult is returned; an upstream quota rejection reconciles the
// ledger through Quota.RecordExternalQuotaExhaustion when available and is reported
// as a non-retryable temporal.ApplicationError carrying ErrTypeQuotaExceeded; an
// OAuth failure marks the channel expired through Repo.RecordChannelOAuthError when
// available and is reported as a non-retryable error carrying ErrTypeOAuthExpired;
// every other failure is returned raw so Temporal retries it.
func (a *CPUActivities) UploadYouTubeActivity(ctx context.Context, in UploadYouTubeInput) (UploadYouTubeOutput, error) {
	if err := requireDependency(a.uploader, "CPUActivitiesConfig.Uploader"); err != nil {
		return UploadYouTubeOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return UploadYouTubeOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.WorkflowID is required", ErrInvalidInput)
	}
	if in.ChannelID <= 0 {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.ChannelID must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Title) == "" {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.Title is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.FinalS3Key) == "" {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.FinalS3Key is required", ErrInvalidInput)
	}
	switch in.PrivacyStatus {
	case youtube.PrivacyPublic, youtube.PrivacyUnlisted, youtube.PrivacyPrivate:
	default:
		return UploadYouTubeOutput{}, fmt.Errorf("%w: unsupported privacy status %q", ErrInvalidInput, in.PrivacyStatus)
	}
	dir, err := a.newWorkDir("upload")
	if err != nil {
		return UploadYouTubeOutput{}, err
	}
	defer func() {
		_ = os.RemoveAll(dir)
	}()

	videoPath := filepath.Join(dir, "final.mp4")
	size, err := a.downloadToFile(ctx, in.FinalS3Key, videoPath)
	if err != nil {
		return UploadYouTubeOutput{}, err
	}
	if size <= 0 {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: final video %q is empty", ErrInvalidInput, in.FinalS3Key)
	}
	videoFile, err := os.Open(videoPath)
	if err != nil {
		return UploadYouTubeOutput{}, fmt.Errorf("workflows: open final video: %w", err)
	}
	defer func() {
		_ = videoFile.Close()
	}()

	var (
		thumbnail        io.Reader
		thumbnailType    string
		thumbnailPresent bool
	)
	if strings.TrimSpace(in.ThumbnailS3Key) != "" {
		data, _, getErr := a.store.GetObjectBytes(ctx, in.ThumbnailS3Key, false)
		if getErr != nil {
			return UploadYouTubeOutput{}, fmt.Errorf("workflows: download thumbnail %q: %w", in.ThumbnailS3Key, getErr)
		}
		thumbnail = bytes.NewReader(data)
		thumbnailType = youtube.ContentTypePNG
		thumbnailPresent = true
	}

	req := youtube.UploadRequest{
		ChannelID:               in.ChannelID,
		Title:                   in.Title,
		Description:             in.Description,
		Tags:                    in.Tags,
		CategoryID:              youtube.DefaultCategoryID,
		DefaultLanguage:         youtube.DefaultLanguage,
		PrivacyStatus:           in.PrivacyStatus,
		PublishAt:               in.PublishAt,
		SelfDeclaredMadeForKids: false,
		ContainsSyntheticMedia:  youtube.BoolPtr(in.ContainsSyntheticMedia),
		Video:                   videoFile,
		VideoSize:               size,
		VideoContentType:        youtube.ContentTypeMP4,
		Thumbnail:               thumbnail,
		ThumbnailContentType:    thumbnailType,
		OnProgress: func(uploadedBytes, totalBytes int64) {
			safeRecordHeartbeat(ctx, "youtube_upload_progress", uploadedBytes, totalBytes)
		},
	}
	safeRecordHeartbeat(ctx, "youtube_upload_started", in.FinalS3Key, size, thumbnailPresent)
	result, err := a.uploader.UploadShort(ctx, req)
	if err != nil {
		return UploadYouTubeOutput{}, a.classifyUploadError(ctx, in.ChannelID, err)
	}
	if result == nil {
		return UploadYouTubeOutput{}, fmt.Errorf("workflows: upload short %q: uploader returned no result", in.WorkflowID)
	}
	safeRecordHeartbeat(ctx, "youtube_upload_completed", result.VideoID)
	return UploadYouTubeOutput{Result: *result}, nil
}

// classifyUploadError maps uploader failures onto Temporal error semantics.
//
// Pre-conditions: err must be the error returned by YouTubeUploader.UploadShort;
// channelID must identify the channel the upload targeted.
// Post-conditions: quota rejections reconcile the local ledger through
// Quota.RecordExternalQuotaExhaustion (best effort, secondary failures ignored) and
// are returned as a non-retryable temporal.ApplicationError carrying
// ErrTypeQuotaExceeded; OAuth failures mark the channel OAuthStatusExpired through
// Repo.RecordChannelOAuthError (best effort, secondary failures ignored) and are
// returned as a non-retryable error carrying ErrTypeOAuthExpired; every other error
// is returned unchanged so the retry policy stays in charge. The returned errors
// never contain OAuth tokens or client secrets.
func (a *CPUActivities) classifyUploadError(ctx context.Context, channelID int64, err error) error {
	if errors.Is(err, youtube.ErrQuotaExceeded) || errors.Is(err, db.ErrQuotaExceeded) {
		if !isNilDependency(a.quota) {
			_, _ = a.quota.RecordExternalQuotaExhaustion(ctx)
		}
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeQuotaExceeded, err)
	}
	if errors.Is(err, youtube.ErrOAuthInvalidGrant) || errors.Is(err, youtube.ErrOAuthNotConfigured) {
		if !isNilDependency(a.repo) {
			_ = a.repo.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, oauthExpiredMessage)
		}
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeOAuthExpired, err)
	}
	return fmt.Errorf("workflows: upload short: %w", err)
}
