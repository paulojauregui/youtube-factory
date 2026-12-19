// CPU-side Temporal activities for the YouTube Shorts factory pipeline. Every
// activity on CPUActivities is registered on TaskQueueCPU by cmd/cpu-worker and
// performs the non-ML work of a run across stage-scoped files: state persistence
// (activities_cpu_state.go), topic discovery, script generation and stock B-roll
// selection (activities_cpu_content.go), FFmpeg compositing and subtitle reburns
// (activities_cpu_composite.go), and reviewer notifications, quota checks and
// YouTube upload (activities_cpu_publish.go).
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
	"context"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"go.temporal.io/sdk/activity"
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
