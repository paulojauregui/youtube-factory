// GPU-side Temporal activity for the text-to-speech stage of the YouTube Shorts
// factory pipeline. The activity is registered on TaskQueueGPU by cmd/gpu-worker,
// which runs with a single concurrency slot so exactly one ML container occupies
// the GB10 at a time. It never executes ML code itself: it declares the artefact
// keys for the tts stage, uploads a credential-free stage specification JSON to
// S3, and delegates the container run to an internal/gpuexec.Runner.
//
// Pre-conditions: the receiving GPUActivities must be built with
// NewGPUActivities so the runner, object store and TTS image are validated once at
// worker startup; the activity receives the context supplied by the Temporal
// worker (or by a testsuite.TestActivityEnvironment) and inputs produced by
// internal/workflows/produce_short.go.
// Post-conditions: the activity never embeds S3 credentials, API keys or OAuth
// tokens in the stage specification, object keys or error strings; permanent stage
// failures are returned as non-retryable temporal.ApplicationError values carrying
// an ErrType* constant so the workflow can branch deterministically, transient
// infrastructure failures are returned raw so Temporal retries them up to the
// activity's MaximumAttempts, and heartbeats are recorded while the container runs.
package workflows

import (
	"context"
	"fmt"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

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
