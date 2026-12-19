// GPU-side Temporal activities for the YouTube Shorts factory pipeline. This file
// holds the machinery shared by every GPU stage: the stage and artefact constants,
// the error classification, the stage run request and the runGPUStage entry point.
// Every activity is registered on TaskQueueGPU by cmd/gpu-worker, which runs with a
// single concurrency slot so exactly one ML container occupies the GB10 at a time.
// The activities never execute ML code themselves: they declare the artefact keys
// for a stage, upload a credential-free stage specification JSON to S3, and delegate
// the container run to an internal/gpuexec.Runner. The individual stage activities
// live in activities_gpu_tts.go, activities_gpu_aligner.go, activities_gpu_image.go
// and activities_gpu_video.go.
//
// Pre-conditions: each activity struct must be built with NewGPUActivities so the
// mandatory dependencies are validated once at worker startup; every activity
// receives the context supplied by the Temporal worker (or by a
// testsuite.TestActivityEnvironment) and inputs produced by
// internal/workflows/produce_short.go.
// Post-conditions: activities never embed S3 credentials, API keys or OAuth
// tokens in the stage specification, object keys or error strings; permanent
// stage failures are returned as non-retryable temporal.ApplicationError values
// carrying an ErrType* constant so the workflow can branch deterministically
// (for example OOM tier downgrade), transient infrastructure failures are
// returned raw so Temporal retries them up to the activity's MaximumAttempts,
// and a scene clip that already exists in the object store is reused instead of
// being regenerated.
package workflows

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"go.temporal.io/sdk/temporal"
)

// Stage names, artefact key names and defaults used by the GPU activities.
//
// Pre-conditions: none; these are compile-time literals and must stay read-only.
// Post-conditions: the stage names are the exact strings accepted by
// s3store.StageSpecKey and s3store.StageResultKey and match the gpuexec.StageKind
// constants, the output key names are the JSON field names the ML containers read
// from the stage specification, and the version/attempt defaults keep callers that
// omit them on the first generation path.
const (
	// gpuStageTTS names the text-to-speech stage.
	gpuStageTTS = "tts"
	// gpuStageAligner names the forced-alignment/subtitle stage.
	gpuStageAligner = "aligner"
	// gpuStageImage names the keyframe and thumbnail generation stage.
	gpuStageImage = "image"
	// gpuStageVideo names the scene clip generation stage.
	gpuStageVideo = "video"

	// gpuOutputNarrationWAV is the stage-result output key for the narration audio.
	gpuOutputNarrationWAV = "narration_wav_s3_key"
	// gpuOutputSentenceTimings is the stage-result output key for sentence timings.
	gpuOutputSentenceTimings = "sentence_timings_s3_key"
	// gpuOutputWordTimings is the stage-result output key for word timings.
	gpuOutputWordTimings = "word_timings_s3_key"
	// gpuOutputWERReport is the stage-result output key for the WER report.
	gpuOutputWERReport = "wer_report_s3_key"
	// gpuOutputSubtitlesASS is the stage-result output key for the ASS subtitles.
	gpuOutputSubtitlesASS = "subtitles_ass_s3_key"
	// gpuOutputThumbnail is the stage-result output key for the thumbnail still.
	gpuOutputThumbnail = "thumbnail_s3_key"
	// gpuOutputClip is the stage-result output key for the scene clip.
	gpuOutputClip = "clip_s3_key"

	// gpuDefaultAttempt is the attempt assumed when a caller omits one.
	gpuDefaultAttempt = 1
	// gpuDefaultVersion is the version assumed when a caller omits one.
	gpuDefaultVersion = 1
)

// classifyGPUStageError maps gpuexec stage failures onto Temporal error types.
//
// Pre-conditions: err may be any error returned by gpuexec.Runner.RunStage or by
// the surrounding S3 calls, including a wrapped chain; err is never mutated.
// Post-conditions: a nil err yields nil; an error chain matching
// gpuexec.ErrStageOOM yields a non-retryable application error of type
// ErrTypeGPUOOM, one matching gpuexec.ErrStageNonRetryable yields
// ErrTypeStageDataErr, one matching gpuexec.ErrInvalidSpec yields
// ErrTypeInvalidInput, and one matching gpuexec.ErrStageRetryable yields a
// retryable ApplicationError of type ErrTypeStageUnavailable so Temporal can
// still retry it while workflows can also distinguish unavailable stages after
// retries exhaust, each preserving the original error as cause; every other
// error (transient S3 or network faults) is returned verbatim. The
// returned messages never contain credentials.
func classifyGPUStageError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, gpuexec.ErrStageOOM):
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeGPUOOM, err)
	case errors.Is(err, gpuexec.ErrStageNonRetryable):
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeStageDataErr, err)
	case errors.Is(err, gpuexec.ErrInvalidSpec):
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalidInput, err)
	case errors.Is(err, gpuexec.ErrStageRetryable):
		return temporal.NewApplicationErrorWithCause(err.Error(), ErrTypeStageUnavailable, err)
	default:
		return err
	}
}

// gpuAttemptOrDefault normalises a caller supplied attempt counter.
//
// Pre-conditions: attempt is the value carried by an activity input; any value is
// accepted.
// Post-conditions: returns attempt when it is positive and gpuDefaultAttempt
// otherwise, so stage specification keys never collide with attempt zero. The call
// is pure.
func gpuAttemptOrDefault(attempt int) int {
	if attempt <= 0 {
		return gpuDefaultAttempt
	}
	return attempt
}

// gpuVersionOrDefault normalises a caller supplied artefact version.
//
// Pre-conditions: version is the value carried by an activity input; any value is
// accepted.
// Post-conditions: returns version when it is positive and gpuDefaultVersion
// otherwise, so object keys are always versioned from 1. The call is pure.
func gpuVersionOrDefault(version int) int {
	if version <= 0 {
		return gpuDefaultVersion
	}
	return version
}

// gpuNormaliseScenes returns the deduplicated ascending scene list together with
// the per-scene keyframe version to use for each scene.
//
// Pre-conditions: requested must contain only scene numbers >= 1; versions may be
// nil or may omit scenes, in which case those scenes default to version 1.
// Post-conditions: on success returns a strictly ascending slice with no
// duplicates and a map holding exactly one positive version per returned scene,
// which makes the generated stage specification byte-identical for the same
// logical input regardless of the caller's map or slice ordering; on failure
// returns nil, nil and an error wrapping ErrInvalidInput (empty request or a
// non-positive scene number). The call is pure and performs no I/O.
func gpuNormaliseScenes(requested []int, versions map[int]int) ([]int, map[int]int, error) {
	if len(requested) == 0 {
		return nil, nil, fmt.Errorf("%w: at least one scene number is required", ErrInvalidInput)
	}
	seen := make(map[int]struct{}, len(requested))
	scenes := make([]int, 0, len(requested))
	for _, scene := range requested {
		if scene <= 0 {
			return nil, nil, fmt.Errorf("%w: scene number %d is invalid", ErrInvalidInput, scene)
		}
		if _, dup := seen[scene]; dup {
			continue
		}
		seen[scene] = struct{}{}
		scenes = append(scenes, scene)
	}
	sort.Ints(scenes)
	normalised := make(map[int]int, len(scenes))
	for _, scene := range scenes {
		normalised[scene] = gpuVersionOrDefault(versions[scene])
	}
	return scenes, normalised, nil
}

// gpuOutputKey resolves the artefact key a stage produced for name.
//
// Pre-conditions: res may be any gpuexec.StageResult, including the zero value;
// name is one of the gpuOutput* constants and fallback is the key this activity
// declared in the stage specification.
// Post-conditions: returns the runner reported key when StageResult.OutputKeys
// carries a non-blank entry for name and the declared fallback otherwise, so the
// declared key is always authoritative and the returned value is never empty when
// fallback is non-empty. The call is pure.
func gpuOutputKey(res gpuexec.StageResult, name, fallback string) string {
	if res.OutputKeys != nil {
		if v := strings.TrimSpace(res.OutputKeys[name]); v != "" {
			return v
		}
	}
	return fallback
}

// gpuStageRunRequest describes one container invocation for runGPUStage.
//
// Pre-conditions: Kind, Stage, Image, SpecKey and ResultKey must be populated;
// Spec must be one of the gpu*StageSpec documents of this package, which by
// construction never carry credentials; TimeoutSec must be positive so a wedged
// container is reclaimed; RunID must be the executing workflow id.
// Post-conditions: the struct is a value-only request record used once per
// activity invocation and is safe to expose in the Temporal UI history.
type gpuStageRunRequest struct {
	// RunID is the workflow id the stage belongs to.
	RunID string
	// Kind is the gpuexec stage discriminator.
	Kind gpuexec.StageKind
	// Stage is the canonical stage name used in object keys.
	Stage string
	// Image is the container image reference to run.
	Image string
	// TimeoutSec bounds the container execution.
	TimeoutSec int
	// SceneNumber is the scene the stage targets, 0 when stage-wide.
	SceneNumber int
	// SpecKey is the S3 key of the stage specification JSON.
	SpecKey string
	// ResultKey is the S3 key the container writes its result JSON to.
	ResultKey string
	// Spec is the credential-free stage specification document.
	Spec any
}

// runGPUStage uploads a stage specification and executes one ML container through
// the injected runner, forwarding container progress as Temporal heartbeats and
// mapping stage failures onto Temporal error types.
//
// Pre-conditions: a.runner and a.store must be configured (checked here so a
// partially wired struct fails cleanly); req must satisfy the
// gpuStageRunRequest pre-conditions and req.Spec must serialize to JSON.
// Post-conditions: on success the specification is stored under req.SpecKey, the
// container has exited successfully, and the returned gpuexec.StageResult carries
// the container's reported model and duration; at least one heartbeat is recorded
// before and during the run. On failure returns the zero StageResult plus either a
// non-retryable application error classified by classifyGPUStageError or a
// wrapped retryable error, and never returns credentials in the message.
func (a *GPUActivities) runGPUStage(ctx context.Context, req gpuStageRunRequest) (gpuexec.StageResult, error) {
	if err := requireDependency(a.runner, "GPUActivitiesConfig.Runner"); err != nil {
		return gpuexec.StageResult{}, err
	}
	if err := requireDependency(a.store, "GPUActivitiesConfig.Store"); err != nil {
		return gpuexec.StageResult{}, err
	}
	if _, err := a.store.PutJSON(ctx, req.SpecKey, req.Spec); err != nil {
		return gpuexec.StageResult{}, fmt.Errorf("workflows: store %s stage spec %q: %w", req.Stage, req.SpecKey, err)
	}
	safeRecordHeartbeat(ctx, "gpu_stage_spec_stored", req.Stage, req.SpecKey)
	spec := gpuexec.StageSpec{
		RunID:          req.RunID,
		Stage:          req.Kind,
		SceneNumber:    req.SceneNumber,
		Image:          req.Image,
		SpecS3Key:      req.SpecKey,
		ResultS3Key:    req.ResultKey,
		ShmSizeGiB:     gpuexec.DefaultShmSizeGiB,
		TimeoutSeconds: req.TimeoutSec,
	}
	res, err := a.runner.RunStage(ctx, spec, func(detail string) {
		safeRecordHeartbeat(ctx, "gpu_stage_progress", req.Stage, req.SceneNumber, detail)
	})
	if err == nil {
		safeRecordHeartbeat(ctx, "gpu_stage_completed", req.Stage, req.SceneNumber, res.ModelUsed)
		return res, nil
	}
	if classified := classifyGPUStageError(err); classified != err {
		return gpuexec.StageResult{}, classified
	}
	return gpuexec.StageResult{}, fmt.Errorf("workflows: run %s stage for run %q: %w", req.Stage, req.RunID, err)
}

// GPUActivitiesConfig carries every collaborator the GPU worker needs.
//
// Pre-conditions: Runner and Store are mandatory and must hold non-nil values (a
// nil pointer stored in the interface also counts as missing); the four image
// references may be left blank to select the DefaultImage* constants.
// Post-conditions: the struct is a value-only configuration record and carries no
// S3 credentials, API keys or OAuth tokens; image references are trimmed of
// surrounding whitespace by NewGPUActivities.
type GPUActivitiesConfig struct {
	// Runner executes the ML containers.
	Runner gpuexec.Runner
	// Store holds every run artefact (scripts, media, stage specs and results).
	Store ObjectStore
	// TTSImage is the container image for the narration stage; blank selects
	// DefaultImageTTS.
	TTSImage string
	// AlignerImage is the container image for the alignment stage; blank selects
	// DefaultImageAligner.
	AlignerImage string
	// ImageImage is the container image for the keyframe and thumbnail stage;
	// blank selects DefaultImageImage.
	ImageImage string
	// VideoImage is the container image for the scene clip stage; blank selects
	// DefaultImageVideo.
	VideoImage string
}

// GPUActivities implements the activities registered on TaskQueueGPU.
//
// Pre-conditions: instances must be created by NewGPUActivities; the struct is
// read-only after construction and therefore safe for concurrent use, although the
// GPU queue itself is configured with a single concurrency slot so only one ML
// stage runs at a time.
// Post-conditions: the struct holds only the runner reference, the object store
// and immutable container image references, never credentials, and every method
// returns errors that are safe to surface in the Temporal UI.
type GPUActivities struct {
	runner       gpuexec.Runner
	store        ObjectStore
	ttsImage     string
	alignerImage string
	imageImage   string
	videoImage   string
}

// gpuImageOrDefault returns the configured container image or its default.
//
// Pre-conditions: configured may be any string, including blank or whitespace
// only; fallback must be a non-empty image reference.
// Post-conditions: returns the trimmed configured reference when it is non-empty
// and fallback otherwise, so a worker never launches a container without an image.
// The call is pure.
func gpuImageOrDefault(configured, fallback string) string {
	if v := strings.TrimSpace(configured); v != "" {
		return v
	}
	return fallback
}

// NewGPUActivities validates cfg and returns a ready-to-register GPU activity set.
//
// Pre-conditions: cfg.Runner and cfg.Store must be present (typed nil pointers
// stored in the interface are rejected); the image reference fields may be empty.
// Post-conditions: on success the returned struct never exposes a nil Runner or
// Store and every image reference is a non-empty container image string, with
// blank fields defaulted to DefaultImageTTS, DefaultImageAligner,
// DefaultImageImage and DefaultImageVideo respectively. On failure it returns a
// nil receiver and an error wrapping ErrInvalidConfig, and no dependency has been
// contacted. No credentials are read, stored or derived here.
func NewGPUActivities(cfg GPUActivitiesConfig) (*GPUActivities, error) {
	if err := requireDependency(cfg.Runner, "GPUActivitiesConfig.Runner"); err != nil {
		return nil, err
	}
	if err := requireDependency(cfg.Store, "GPUActivitiesConfig.Store"); err != nil {
		return nil, err
	}
	return &GPUActivities{
		runner:       cfg.Runner,
		store:        cfg.Store,
		ttsImage:     gpuImageOrDefault(cfg.TTSImage, DefaultImageTTS),
		alignerImage: gpuImageOrDefault(cfg.AlignerImage, DefaultImageAligner),
		imageImage:   gpuImageOrDefault(cfg.ImageImage, DefaultImageImage),
		videoImage:   gpuImageOrDefault(cfg.VideoImage, DefaultImageVideo),
	}, nil
}
