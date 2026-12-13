// GPU-side Temporal activities for the YouTube Shorts factory pipeline. Every
// activity in this file is registered on TaskQueueGPU by cmd/gpu-worker, which
// runs with a single concurrency slot so exactly one ML container occupies the
// GB10 at a time. The activities never execute ML code themselves: they declare
// the artefact keys for a stage, upload a credential-free stage specification
// JSON to S3, and delegate the container run to an internal/gpuexec.Runner.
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

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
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
// ErrTypeStageDataErr, and one matching gpuexec.ErrInvalidSpec yields
// ErrTypeInvalidInput, each preserving the original error as the application
// error cause so errors.Is still matches the gpuexec sentinel; every other error
// (gpuexec.ErrStageRetryable, transient S3 or network faults) is returned
// verbatim so Temporal retries it up to the activity's MaximumAttempts. The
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
// Spec must be one of the gpu*StageSpec documents of this file, which by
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

// gpuTTSStageInputs is the inputs block of the TTS stage specification.
//
// Pre-conditions: ScriptS3Key must reference a stored script JSON document.
// Post-conditions: the block carries object keys only and never credentials.
type gpuTTSStageInputs struct {
	ScriptS3Key string `json:"script_s3_key"`
}

// gpuTTSStageOutputs is the outputs block of the TTS stage specification. It
// declares the exact keys the container must write so the activity can return
// authoritative locations without re-listing the bucket.
//
// Pre-conditions: both keys must be produced by the s3store key helpers.
// Post-conditions: the block carries object keys only and never credentials.
type gpuTTSStageOutputs struct {
	NarrationWAVS3Key    string `json:"narration_wav_s3_key"`
	SentenceTimingsS3Key string `json:"sentence_timings_s3_key"`
}

// gpuTTSStageSpec is the JSON document the TTS container reads from S3.
//
// Pre-conditions: every field is populated by SynthesizeNarrationActivity from
// already validated activity input; RunID and Stage must be non-empty.
// Post-conditions: the document carries identifiers, generation parameters and
// object keys only. BrandTokens holds cosmetic brand settings (fonts, colours,
// LUT names, style anchors) and is never a credential: no S3 access key, secret,
// session token or API key is ever serialized into this document.
type gpuTTSStageSpec struct {
	RunID       string             `json:"run_id"`
	Stage       string             `json:"stage"`
	Attempt     int                `json:"attempt"`
	Version     int                `json:"version"`
	ModelTier   string             `json:"model_tier,omitempty"`
	VoicePreset string             `json:"voice_preset,omitempty"`
	Seed        int64              `json:"seed"`
	BrandTokens config.BrandTokens `json:"brand_tokens"`
	Inputs      gpuTTSStageInputs  `json:"inputs"`
	Outputs     gpuTTSStageOutputs `json:"outputs"`
}

// SynthesizeNarrationInput requests narration audio plus sentence timings for a
// stored script.
//
// Pre-conditions: WorkflowID must be the executing workflow id and ScriptS3Key
// must reference a script already stored by GenerateScriptActivity; Attempt and
// Version may be zero to select 1; VoicePreset and ModelTier may be blank to let
// the container use its own defaults.
// Post-conditions: the struct carries identifiers, generation parameters and
// object keys only, never credentials, so it is safe to expose in the Temporal UI
// history.
type SynthesizeNarrationInput struct {
	WorkflowID  string             `json:"workflow_id"`
	Attempt     int                `json:"attempt,omitempty"`
	Version     int                `json:"version,omitempty"`
	ScriptS3Key string             `json:"script_s3_key"`
	VoicePreset string             `json:"voice_preset,omitempty"`
	ModelTier   string             `json:"model_tier,omitempty"`
	BrandTokens config.BrandTokens `json:"brand_tokens,omitempty"`
	Seed        int64              `json:"seed,omitempty"`
}

// SynthesizeNarrationOutput carries the narration artefacts produced by the TTS
// stage.
//
// Pre-conditions: the activity only returns this value after the container exited
// successfully, so both S3 keys reference stored objects.
// Post-conditions: the keys match the ones declared in the stage specification
// (or the runner-reported overrides when present), ModelUsed is the model
// actually loaded by the container, and DurationSeconds is the measured container
// wall time; no bytes are inlined in the payload.
type SynthesizeNarrationOutput struct {
	NarrationS3Key       string  `json:"narration_s3_key"`
	SentenceTimingsS3Key string  `json:"sentence_timings_s3_key"`
	ModelUsed            string  `json:"model_used,omitempty"`
	DurationSeconds      float64 `json:"duration_seconds,omitempty"`
}

// SynthesizeNarrationActivity renders the narration audio and sentence timings for
// a stored script on the GPU queue.
//
// Pre-conditions: a.runner and a.store must be configured; in.WorkflowID and
// in.ScriptS3Key must be non-empty; in.Attempt <= 0 selects attempt 1 and
// in.Version <= 0 selects version 1.
// Post-conditions: on success the stage specification is stored under
// s3store.StageSpecKey(in.WorkflowID, "tts", attempt), the container has written
// the narration and sentence timings under the declared keys, and the returned
// keys are those declared keys (or runner-reported overrides), together with the
// model used and the measured duration; heartbeats are recorded while the stage
// runs. On failure returns the zero output plus a non-retryable application error
// classified by classifyGPUStageError, or a wrapped retryable error for transient
// infrastructure faults. The stage specification never carries credentials.
func (a *GPUActivities) SynthesizeNarrationActivity(ctx context.Context, in SynthesizeNarrationInput) (SynthesizeNarrationOutput, error) {
	if strings.TrimSpace(in.WorkflowID) == "" {
		return SynthesizeNarrationOutput{}, fmt.Errorf("%w: SynthesizeNarrationInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ScriptS3Key) == "" {
		return SynthesizeNarrationOutput{}, fmt.Errorf("%w: SynthesizeNarrationInput.ScriptS3Key is required", ErrInvalidInput)
	}
	attempt := gpuAttemptOrDefault(in.Attempt)
	version := gpuVersionOrDefault(in.Version)

	narrationKey, err := s3store.NarrationKey(in.WorkflowID, version)
	if err != nil {
		return SynthesizeNarrationOutput{}, fmt.Errorf("%w: narration key for %q v%d: %s", ErrInvalidInput, in.WorkflowID, version, err)
	}
	timingsKey, err := s3store.RunKey(in.WorkflowID, fmt.Sprintf("ml/tts/sentence_timings_v%d.json", version))
	if err != nil {
		return SynthesizeNarrationOutput{}, fmt.Errorf("%w: sentence timings key for %q v%d: %s", ErrInvalidInput, in.WorkflowID, version, err)
	}
	specKey, err := s3store.StageSpecKey(in.WorkflowID, gpuStageTTS, attempt)
	if err != nil {
		return SynthesizeNarrationOutput{}, fmt.Errorf("%w: tts stage spec key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	resultKey, err := s3store.StageResultKey(in.WorkflowID, gpuStageTTS, attempt)
	if err != nil {
		return SynthesizeNarrationOutput{}, fmt.Errorf("%w: tts stage result key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}

	spec := gpuTTSStageSpec{
		RunID:       in.WorkflowID,
		Stage:       gpuStageTTS,
		Attempt:     attempt,
		Version:     version,
		ModelTier:   strings.TrimSpace(in.ModelTier),
		VoicePreset: strings.TrimSpace(in.VoicePreset),
		Seed:        in.Seed,
		BrandTokens: in.BrandTokens,
		Inputs:      gpuTTSStageInputs{ScriptS3Key: in.ScriptS3Key},
		Outputs: gpuTTSStageOutputs{
			NarrationWAVS3Key:    narrationKey,
			SentenceTimingsS3Key: timingsKey,
		},
	}
	res, err := a.runGPUStage(ctx, gpuStageRunRequest{
		RunID:      in.WorkflowID,
		Kind:       gpuexec.StageTTS,
		Stage:      gpuStageTTS,
		Image:      a.ttsImage,
		TimeoutSec: DefaultTTSTimeoutSec,
		SpecKey:    specKey,
		ResultKey:  resultKey,
		Spec:       spec,
	})
	if err != nil {
		return SynthesizeNarrationOutput{}, err
	}
	return SynthesizeNarrationOutput{
		NarrationS3Key:       gpuOutputKey(res, gpuOutputNarrationWAV, narrationKey),
		SentenceTimingsS3Key: gpuOutputKey(res, gpuOutputSentenceTimings, timingsKey),
		ModelUsed:            res.ModelUsed,
		DurationSeconds:      res.DurationSeconds,
	}, nil
}

// gpuAlignerStageInputs is the inputs block of the aligner stage specification.
//
// Pre-conditions: AudioS3Key and ScriptS3Key must reference stored objects;
// SentenceTimingsS3Key should reference the artefact produced by the TTS stage.
// Post-conditions: the block carries object keys only and never credentials.
type gpuAlignerStageInputs struct {
	AudioS3Key           string `json:"audio_s3_key"`
	ScriptS3Key          string `json:"script_s3_key"`
	SentenceTimingsS3Key string `json:"sentence_timings_s3_key,omitempty"`
}

// gpuAlignerStageOutputs is the outputs block of the aligner stage specification.
//
// Pre-conditions: every key must be produced by an s3store key helper.
// Post-conditions: the block carries object keys only and never credentials.
type gpuAlignerStageOutputs struct {
	WordTimingsS3Key  string `json:"word_timings_s3_key"`
	WERReportS3Key    string `json:"wer_report_s3_key"`
	SubtitlesASSS3Key string `json:"subtitles_ass_s3_key"`
}

// gpuAlignerStageSpec is the JSON document the alignment container reads from S3.
//
// Pre-conditions: every field is populated by AlignSubtitlesActivity from already
// validated activity input; RunID and Stage must be non-empty.
// Post-conditions: the document carries identifiers, generation parameters and
// object keys only; BrandTokens holds cosmetic brand settings and no S3 access
// key, secret, session token or API key is ever serialized into this document.
type gpuAlignerStageSpec struct {
	RunID       string                 `json:"run_id"`
	Stage       string                 `json:"stage"`
	Attempt     int                    `json:"attempt"`
	Version     int                    `json:"version"`
	ModelTier   string                 `json:"model_tier,omitempty"`
	BrandTokens config.BrandTokens     `json:"brand_tokens"`
	Inputs      gpuAlignerStageInputs  `json:"inputs"`
	Outputs     gpuAlignerStageOutputs `json:"outputs"`
}

// AlignSubtitlesInput requests word timings, a WER report and burned-in-ready ASS
// subtitles for a narration audio file.
//
// Pre-conditions: WorkflowID must be the executing workflow id, AudioS3Key must
// reference the narration produced by SynthesizeNarrationActivity and
// ScriptS3Key must reference the stored script; SentenceTimingsS3Key should be
// the artefact returned by the TTS stage so the aligner can seed its search.
// Post-conditions: the struct carries identifiers and object keys only, never
// credentials, so it is safe to expose in the Temporal UI history.
type AlignSubtitlesInput struct {
	WorkflowID           string             `json:"workflow_id"`
	Attempt              int                `json:"attempt,omitempty"`
	Version              int                `json:"version,omitempty"`
	AudioS3Key           string             `json:"audio_s3_key"`
	ScriptS3Key          string             `json:"script_s3_key"`
	SentenceTimingsS3Key string             `json:"sentence_timings_s3_key,omitempty"`
	ModelTier            string             `json:"model_tier,omitempty"`
	BrandTokens          config.BrandTokens `json:"brand_tokens,omitempty"`
}

// AlignSubtitlesOutput carries the alignment artefacts produced by the aligner
// stage.
//
// Pre-conditions: the activity only returns this value after the container exited
// successfully, so every key references a stored object.
// Post-conditions: the keys match the ones declared in the stage specification
// (or the runner-reported overrides when present) and ModelUsed reports the
// alignment model actually loaded; no bytes are inlined in the payload.
type AlignSubtitlesOutput struct {
	WordTimingsS3Key string `json:"word_timings_s3_key"`
	WERReportS3Key   string `json:"wer_report_s3_key"`
	SubtitlesS3Key   string `json:"subtitles_s3_key"`
	ModelUsed        string `json:"model_used,omitempty"`
}

// AlignSubtitlesActivity produces word timings, a WER report and ASS subtitles for
// the narration audio on the GPU queue.
//
// Pre-conditions: a.runner and a.store must be configured; in.WorkflowID,
// in.AudioS3Key and in.ScriptS3Key must be non-empty; in.Attempt <= 0 selects
// attempt 1 and in.Version <= 0 selects version 1.
// Post-conditions: on success the stage specification is stored under
// s3store.StageSpecKey(in.WorkflowID, "aligner", attempt), the container has
// written the word timings, WER report and ASS subtitles under the declared keys,
// and the returned keys are those declared keys (or runner-reported overrides)
// together with the model used. On failure returns the zero output plus a
// non-retryable application error classified by classifyGPUStageError, or a
// wrapped retryable error for transient infrastructure faults. The stage
// specification never carries credentials.
func (a *GPUActivities) AlignSubtitlesActivity(ctx context.Context, in AlignSubtitlesInput) (AlignSubtitlesOutput, error) {
	if strings.TrimSpace(in.WorkflowID) == "" {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: AlignSubtitlesInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.AudioS3Key) == "" {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: AlignSubtitlesInput.AudioS3Key is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ScriptS3Key) == "" {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: AlignSubtitlesInput.ScriptS3Key is required", ErrInvalidInput)
	}
	attempt := gpuAttemptOrDefault(in.Attempt)
	version := gpuVersionOrDefault(in.Version)

	wordTimingsKey, err := s3store.WordTimingsKey(in.WorkflowID)
	if err != nil {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: word timings key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	werKey, err := s3store.RunKey(in.WorkflowID, fmt.Sprintf("ml/aligner/wer_report_v%d.json", version))
	if err != nil {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: wer report key for %q v%d: %s", ErrInvalidInput, in.WorkflowID, version, err)
	}
	subtitlesKey, err := s3store.SubtitlesKey(in.WorkflowID, version)
	if err != nil {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: subtitles key for %q v%d: %s", ErrInvalidInput, in.WorkflowID, version, err)
	}
	specKey, err := s3store.StageSpecKey(in.WorkflowID, gpuStageAligner, attempt)
	if err != nil {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: aligner stage spec key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	resultKey, err := s3store.StageResultKey(in.WorkflowID, gpuStageAligner, attempt)
	if err != nil {
		return AlignSubtitlesOutput{}, fmt.Errorf("%w: aligner stage result key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}

	spec := gpuAlignerStageSpec{
		RunID:       in.WorkflowID,
		Stage:       gpuStageAligner,
		Attempt:     attempt,
		Version:     version,
		ModelTier:   strings.TrimSpace(in.ModelTier),
		BrandTokens: in.BrandTokens,
		Inputs: gpuAlignerStageInputs{
			AudioS3Key:           in.AudioS3Key,
			ScriptS3Key:          in.ScriptS3Key,
			SentenceTimingsS3Key: in.SentenceTimingsS3Key,
		},
		Outputs: gpuAlignerStageOutputs{
			WordTimingsS3Key:  wordTimingsKey,
			WERReportS3Key:    werKey,
			SubtitlesASSS3Key: subtitlesKey,
		},
	}
	res, err := a.runGPUStage(ctx, gpuStageRunRequest{
		RunID:      in.WorkflowID,
		Kind:       gpuexec.StageAligner,
		Stage:      gpuStageAligner,
		Image:      a.alignerImage,
		TimeoutSec: DefaultAlignerTimeoutSec,
		SpecKey:    specKey,
		ResultKey:  resultKey,
		Spec:       spec,
	})
	if err != nil {
		return AlignSubtitlesOutput{}, err
	}
	return AlignSubtitlesOutput{
		WordTimingsS3Key: gpuOutputKey(res, gpuOutputWordTimings, wordTimingsKey),
		WERReportS3Key:   gpuOutputKey(res, gpuOutputWERReport, werKey),
		SubtitlesS3Key:   gpuOutputKey(res, gpuOutputSubtitlesASS, subtitlesKey),
		ModelUsed:        res.ModelUsed,
	}, nil
}

// gpuImageStageInputs is the inputs block of the image stage specification.
//
// Pre-conditions: ScriptS3Key must reference a stored script JSON document whose
// scenes cover every requested scene number.
// Post-conditions: the block carries object keys only and never credentials.
type gpuImageStageInputs struct {
	ScriptS3Key string `json:"script_s3_key"`
}

// gpuImageStageOutputs is the outputs block of the image stage specification. It
// declares one keyframe key per requested scene so the container cannot write
// outside the scene set the workflow is tracking.
//
// Pre-conditions: KeyframeS3Keys must hold one positive scene key per requested
// scene; ThumbnailS3Key may be empty when no thumbnail was requested.
// Post-conditions: the block carries object keys only and never credentials, and
// JSON encoding sorts the integer map keys ascending so the document is
// deterministic.
type gpuImageStageOutputs struct {
	KeyframeS3Keys map[int]string `json:"keyframe_s3_keys"`
	ThumbnailS3Key string         `json:"thumbnail_s3_key,omitempty"`
}

// gpuImageStageSpec is the JSON document the image container reads from S3.
//
// Pre-conditions: every field is populated by GenerateKeyframesActivity from
// already validated activity input; RunID and Stage must be non-empty and
// SceneNumbers must be strictly ascending.
// Post-conditions: the document carries identifiers, generation parameters and
// object keys only; BrandTokens holds cosmetic brand settings including the Flux
// style anchor and no S3 access key, secret, session token or API key is ever
// serialized into this document.
type gpuImageStageSpec struct {
	RunID            string               `json:"run_id"`
	Stage            string               `json:"stage"`
	Attempt          int                  `json:"attempt"`
	SceneNumbers     []int                `json:"scene_numbers"`
	SceneVersions    map[int]int          `json:"scene_versions"`
	RenderThumbnail  bool                 `json:"render_thumbnail"`
	ThumbnailVersion int                  `json:"thumbnail_version,omitempty"`
	Seed             int64                `json:"seed"`
	BrandTokens      config.BrandTokens   `json:"brand_tokens"`
	Inputs           gpuImageStageInputs  `json:"inputs"`
	Outputs          gpuImageStageOutputs `json:"outputs"`
}

// GenerateKeyframesInput requests per-scene keyframe stills and optionally the
// thumbnail.
//
// Pre-conditions: WorkflowID must be the executing workflow id and ScriptS3Key
// must reference a stored script; SceneNumbers must contain only scene numbers
// >= 1 and at least one entry; SceneVersions may be nil, in which case every
// scene uses version 1; ThumbnailVersion <= 0 selects version 1 and is only
// meaningful when RenderThumbnail is true.
// Post-conditions: the struct carries identifiers, generation parameters and
// object keys only, never credentials, so it is safe to expose in the Temporal UI
// history.
type GenerateKeyframesInput struct {
	WorkflowID       string             `json:"workflow_id"`
	Attempt          int                `json:"attempt,omitempty"`
	ScriptS3Key      string             `json:"script_s3_key"`
	SceneVersions    map[int]int        `json:"scene_versions,omitempty"`
	SceneNumbers     []int              `json:"scene_numbers"`
	ThumbnailVersion int                `json:"thumbnail_version,omitempty"`
	RenderThumbnail  bool               `json:"render_thumbnail,omitempty"`
	BrandTokens      config.BrandTokens `json:"brand_tokens,omitempty"`
	Seed             int64              `json:"seed,omitempty"`
}

// GenerateKeyframesOutput carries the keyframe stills and thumbnail produced by the
// image stage.
//
// Pre-conditions: the activity only returns this value after the container exited
// successfully, so every map entry references a stored object; ThumbnailS3Key is
// empty when RenderThumbnail was false.
// Post-conditions: KeyframeS3Keys holds exactly one entry per requested scene
// keyed by the scene number, so the workflow can record artefact state without
// listing buckets; no bytes are inlined in the payload.
type GenerateKeyframesOutput struct {
	KeyframeS3Keys map[int]string `json:"keyframe_s3_keys,omitempty"`
	ThumbnailS3Key string         `json:"thumbnail_s3_key,omitempty"`
	ModelUsed      string         `json:"model_used,omitempty"`
}

// GenerateKeyframesActivity renders the requested per-scene keyframe stills and,
// optionally, the cover thumbnail on the GPU queue.
//
// Pre-conditions: a.runner and a.store must be configured; in.WorkflowID and
// in.ScriptS3Key must be non-empty; in.SceneNumbers must be non-empty and contain
// only positive scene numbers; in.Attempt <= 0 selects attempt 1.
// Post-conditions: on success the scenes are processed in ascending order with a
// deterministic keyframe_s3_keys map derived from s3store.KeyframeKey, the stage
// specification is stored under s3store.StageSpecKey(in.WorkflowID, "image",
// attempt), the container has written one keyframe per requested scene (plus the
// thumbnail under s3store.ThumbnailKey when in.RenderThumbnail), and the returned
// map covers every requested scene; duplicate scene numbers are collapsed. On
// failure returns the zero output plus a non-retryable application error
// classified by classifyGPUStageError, ErrInvalidInput for an unusable scene set,
// or a wrapped retryable error for transient infrastructure faults. The stage
// specification never carries credentials.
func (a *GPUActivities) GenerateKeyframesActivity(ctx context.Context, in GenerateKeyframesInput) (GenerateKeyframesOutput, error) {
	if strings.TrimSpace(in.WorkflowID) == "" {
		return GenerateKeyframesOutput{}, fmt.Errorf("%w: GenerateKeyframesInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ScriptS3Key) == "" {
		return GenerateKeyframesOutput{}, fmt.Errorf("%w: GenerateKeyframesInput.ScriptS3Key is required", ErrInvalidInput)
	}
	scenes, versions, err := gpuNormaliseScenes(in.SceneNumbers, in.SceneVersions)
	if err != nil {
		return GenerateKeyframesOutput{}, err
	}
	attempt := gpuAttemptOrDefault(in.Attempt)

	keyframeKeys := make(map[int]string, len(scenes))
	for _, scene := range scenes {
		key, keyErr := s3store.KeyframeKey(in.WorkflowID, scene, versions[scene])
		if keyErr != nil {
			return GenerateKeyframesOutput{}, fmt.Errorf("%w: keyframe key for %q scene %d v%d: %s", ErrInvalidInput, in.WorkflowID, scene, versions[scene], keyErr)
		}
		keyframeKeys[scene] = key
	}
	thumbnailVersion := 0
	thumbnailKey := ""
	if in.RenderThumbnail {
		thumbnailVersion = gpuVersionOrDefault(in.ThumbnailVersion)
		key, keyErr := s3store.ThumbnailKey(in.WorkflowID, thumbnailVersion)
		if keyErr != nil {
			return GenerateKeyframesOutput{}, fmt.Errorf("%w: thumbnail key for %q v%d: %s", ErrInvalidInput, in.WorkflowID, thumbnailVersion, keyErr)
		}
		thumbnailKey = key
	}
	specKey, err := s3store.StageSpecKey(in.WorkflowID, gpuStageImage, attempt)
	if err != nil {
		return GenerateKeyframesOutput{}, fmt.Errorf("%w: image stage spec key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	resultKey, err := s3store.StageResultKey(in.WorkflowID, gpuStageImage, attempt)
	if err != nil {
		return GenerateKeyframesOutput{}, fmt.Errorf("%w: image stage result key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}

	spec := gpuImageStageSpec{
		RunID:            in.WorkflowID,
		Stage:            gpuStageImage,
		Attempt:          attempt,
		SceneNumbers:     scenes,
		SceneVersions:    versions,
		RenderThumbnail:  in.RenderThumbnail,
		ThumbnailVersion: thumbnailVersion,
		Seed:             in.Seed,
		BrandTokens:      in.BrandTokens,
		Inputs:           gpuImageStageInputs{ScriptS3Key: in.ScriptS3Key},
		Outputs: gpuImageStageOutputs{
			KeyframeS3Keys: keyframeKeys,
			ThumbnailS3Key: thumbnailKey,
		},
	}
	res, err := a.runGPUStage(ctx, gpuStageRunRequest{
		RunID:      in.WorkflowID,
		Kind:       gpuexec.StageImage,
		Stage:      gpuStageImage,
		Image:      a.imageImage,
		TimeoutSec: DefaultImageTimeoutSec,
		SpecKey:    specKey,
		ResultKey:  resultKey,
		Spec:       spec,
	})
	if err != nil {
		return GenerateKeyframesOutput{}, err
	}
	out := GenerateKeyframesOutput{
		KeyframeS3Keys: make(map[int]string, len(scenes)),
		ThumbnailS3Key: gpuOutputKey(res, gpuOutputThumbnail, thumbnailKey),
		ModelUsed:      res.ModelUsed,
	}
	for _, scene := range scenes {
		out.KeyframeS3Keys[scene] = gpuOutputKey(res, fmt.Sprintf("keyframe_s3_key:%d", scene), keyframeKeys[scene])
	}
	if !in.RenderThumbnail {
		out.ThumbnailS3Key = ""
	}
	return out, nil
}

// gpuVideoStageInputs is the inputs block of the video stage specification.
//
// Pre-conditions: KeyframeS3Key must reference the stored keyframe still the clip
// is conditioned on.
// Post-conditions: the block carries object keys only and never credentials.
type gpuVideoStageInputs struct {
	KeyframeS3Key string `json:"keyframe_s3_key"`
}

// gpuVideoStageOutputs is the outputs block of the video stage specification.
//
// Pre-conditions: ClipS3Key must be produced by s3store.ClipKey.
// Post-conditions: the block carries object keys only and never credentials.
type gpuVideoStageOutputs struct {
	ClipS3Key string `json:"clip_s3_key"`
}

// gpuVideoStageSpec is the JSON document the video container reads from S3.
//
// Pre-conditions: every field is populated by RenderSceneVideoActivity from
// already validated activity input; RunID, Stage and ModelTier must be non-empty.
// Post-conditions: the document carries identifiers, generation parameters and
// object keys only; BrandTokens holds cosmetic brand settings including the Wan
// motion profile and no S3 access key, secret, session token or API key is ever
// serialized into this document.
type gpuVideoStageSpec struct {
	RunID           string               `json:"run_id"`
	Stage           string               `json:"stage"`
	Attempt         int                  `json:"attempt"`
	SceneNumber     int                  `json:"scene_number"`
	ClipVersion     int                  `json:"clip_version"`
	ModelTier       VideoModelTier       `json:"model_tier"`
	Prompt          string               `json:"prompt"`
	ForceRegenerate bool                 `json:"force_regenerate"`
	DurationSec     int                  `json:"duration_sec,omitempty"`
	Seed            int64                `json:"seed"`
	BrandTokens     config.BrandTokens   `json:"brand_tokens"`
	Inputs          gpuVideoStageInputs  `json:"inputs"`
	Outputs         gpuVideoStageOutputs `json:"outputs"`
}

// RenderSceneVideoInput requests one scene clip from the image-to-video model.
//
// Pre-conditions: WorkflowID must be the executing workflow id, SceneNumber and
// ClipVersion must be positive, KeyframeS3Key must reference the active keyframe
// for that scene, ModelTier must satisfy VideoModelTier.Valid and must not be
// VideoModelTierStock (stock scenes are satisfied by downloaded footage and never
// reach the GPU queue); DurationSec should match the scripted scene duration.
// Post-conditions: the struct carries identifiers, the visual prompt and object
// keys only, never credentials, so it is safe to expose in the Temporal UI
// history.
type RenderSceneVideoInput struct {
	WorkflowID      string             `json:"workflow_id"`
	Attempt         int                `json:"attempt,omitempty"`
	SceneNumber     int                `json:"scene_number"`
	ClipVersion     int                `json:"clip_version"`
	KeyframeS3Key   string             `json:"keyframe_s3_key"`
	Prompt          string             `json:"prompt,omitempty"`
	ModelTier       VideoModelTier     `json:"model_tier"`
	DurationSec     int                `json:"duration_sec,omitempty"`
	ForceRegenerate bool               `json:"force_regenerate,omitempty"`
	BrandTokens     config.BrandTokens `json:"brand_tokens,omitempty"`
	Seed            int64              `json:"seed,omitempty"`
}

// RenderSceneVideoOutput carries the scene clip produced or reused by the video
// stage.
//
// Pre-conditions: the activity only returns this value after the container exited
// successfully or after an existing clip was confirmed in the object store, so
// ClipS3Key always references a stored object.
// Post-conditions: SceneNumber and ClipVersion echo the request, ClipS3Key is the
// key declared in the stage specification, SHA256 is the checksum reported by the
// object store (empty when the store does not expose one), ModelTier is the tier
// that produced the clip, and ReusedCheckpoint is true only when the clip already
// existed and no container was launched.
type RenderSceneVideoOutput struct {
	SceneNumber      int            `json:"scene_number"`
	ClipVersion      int            `json:"clip_version"`
	ClipS3Key        string         `json:"clip_s3_key"`
	SHA256           string         `json:"sha256,omitempty"`
	ModelTier        VideoModelTier `json:"model_tier"`
	ModelUsed        string         `json:"model_used,omitempty"`
	ReusedCheckpoint bool           `json:"reused_checkpoint,omitempty"`
	DurationSeconds  float64        `json:"duration_seconds,omitempty"`
}

// RenderSceneVideoActivity renders one scene clip on the GPU queue, reusing an
// already stored clip so a retried activity never burns GPU time twice.
//
// Pre-conditions: a.runner and a.store must be configured; in.WorkflowID must be
// non-empty; in.SceneNumber must be positive; in.Attempt <= 0 selects attempt 1 and
// in.ClipVersion <= 0 selects version 1. When no reusable checkpoint exists,
// in.KeyframeS3Key must be non-empty and in.ModelTier must be a generated video
// tier (VideoModelTierA14B or VideoModelTier5B).
// Post-conditions: when in.ForceRegenerate is false and HeadObject reports the
// target clip with a non-empty SHA256, the activity returns that checkpoint with
// ReusedCheckpoint true and never invokes Runner.RunStage; otherwise the stage
// specification is stored under s3store.StageSpecKey(in.WorkflowID, "video",
// attempt), the container writes the clip under s3store.ClipKey and the output
// reports the stored checksum when the object store exposes one. On failure
// returns the zero output plus a non-retryable application error classified by
// classifyGPUStageError, ErrInvalidInput for an unusable request, or a wrapped
// retryable error for transient infrastructure faults. The stage specification
// never carries credentials.
func (a *GPUActivities) RenderSceneVideoActivity(ctx context.Context, in RenderSceneVideoInput) (RenderSceneVideoOutput, error) {
	if err := requireDependency(a.runner, "GPUActivitiesConfig.Runner"); err != nil {
		return RenderSceneVideoOutput{}, err
	}
	if err := requireDependency(a.store, "GPUActivitiesConfig.Store"); err != nil {
		return RenderSceneVideoOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: RenderSceneVideoInput.WorkflowID is required", ErrInvalidInput)
	}
	if in.SceneNumber <= 0 {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: RenderSceneVideoInput.SceneNumber must be positive", ErrInvalidInput)
	}
	clipVersion := gpuVersionOrDefault(in.ClipVersion)
	attempt := gpuAttemptOrDefault(in.Attempt)

	clipKey, err := s3store.ClipKey(in.WorkflowID, in.SceneNumber, clipVersion)
	if err != nil {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: clip key for %q scene %d v%d: %s", ErrInvalidInput, in.WorkflowID, in.SceneNumber, clipVersion, err)
	}
	if !in.ForceRegenerate {
		if meta, headErr := a.store.HeadObject(ctx, clipKey); headErr == nil && meta.SHA256 != "" {
			safeRecordHeartbeat(ctx, "gpu_stage_clip_reused", gpuStageVideo, in.SceneNumber, clipKey)
			return RenderSceneVideoOutput{
				SceneNumber:      in.SceneNumber,
				ClipVersion:      clipVersion,
				ClipS3Key:        clipKey,
				SHA256:           meta.SHA256,
				ModelTier:        in.ModelTier,
				ReusedCheckpoint: true,
			}, nil
		}
	}
	// The following inputs are consumed only by the container, so they are
	// validated after the checkpoint short-circuit: a stored clip is a complete
	// result regardless of the prompt or tier that would have produced it.
	if strings.TrimSpace(in.KeyframeS3Key) == "" {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: RenderSceneVideoInput.KeyframeS3Key is required", ErrInvalidInput)
	}
	if !in.ModelTier.Valid() {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: RenderSceneVideoInput.ModelTier %q is unsupported", ErrInvalidInput, string(in.ModelTier))
	}
	if in.ModelTier == VideoModelTierStock {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: RenderSceneVideoInput.ModelTier %q never renders on the GPU queue", ErrInvalidInput, string(in.ModelTier))
	}
	specKey, err := s3store.StageSpecKey(in.WorkflowID, gpuStageVideo, attempt)
	if err != nil {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: video stage spec key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	resultKey, err := s3store.StageResultKey(in.WorkflowID, gpuStageVideo, attempt)
	if err != nil {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: video stage result key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}

	spec := gpuVideoStageSpec{
		RunID:           in.WorkflowID,
		Stage:           gpuStageVideo,
		Attempt:         attempt,
		SceneNumber:     in.SceneNumber,
		ClipVersion:     clipVersion,
		ModelTier:       in.ModelTier,
		Prompt:          in.Prompt,
		ForceRegenerate: in.ForceRegenerate,
		DurationSec:     in.DurationSec,
		Seed:            in.Seed,
		BrandTokens:     in.BrandTokens,
		Inputs:          gpuVideoStageInputs{KeyframeS3Key: in.KeyframeS3Key},
		Outputs:         gpuVideoStageOutputs{ClipS3Key: clipKey},
	}
	res, err := a.runGPUStage(ctx, gpuStageRunRequest{
		RunID:       in.WorkflowID,
		Kind:        gpuexec.StageVideo,
		Stage:       gpuStageVideo,
		Image:       a.videoImage,
		TimeoutSec:  DefaultVideoTimeoutSec,
		SceneNumber: in.SceneNumber,
		SpecKey:     specKey,
		ResultKey:   resultKey,
		Spec:        spec,
	})
	if err != nil {
		return RenderSceneVideoOutput{}, err
	}
	out := RenderSceneVideoOutput{
		SceneNumber:     in.SceneNumber,
		ClipVersion:     clipVersion,
		ClipS3Key:       gpuOutputKey(res, gpuOutputClip, clipKey),
		ModelTier:       in.ModelTier,
		ModelUsed:       res.ModelUsed,
		DurationSeconds: res.DurationSeconds,
	}
	// The container owns the encoded bytes, so the checksum is read back from the
	// object store. A HeadObject failure is non-fatal: the clip is stored and the
	// workflow only loses the optional integrity annotation for this version.
	if meta, headErr := a.store.HeadObject(ctx, out.ClipS3Key); headErr == nil {
		out.SHA256 = meta.SHA256
	}
	return out, nil
}
