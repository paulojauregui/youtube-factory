// GPU-side Temporal activity for the forced-alignment stage of the YouTube Shorts
// factory pipeline. The activity is registered on TaskQueueGPU by cmd/gpu-worker,
// which runs with a single concurrency slot so exactly one ML container occupies
// the GB10 at a time. It never executes ML code itself: it declares the artefact
// keys for the aligner stage, uploads a credential-free stage specification JSON
// to S3, and delegates the container run to an internal/gpuexec.Runner.
//
// Pre-conditions: the receiving GPUActivities must be built with
// NewGPUActivities so the runner, object store and aligner image are validated
// once at worker startup; the activity receives the context supplied by the
// Temporal worker (or by a testsuite.TestActivityEnvironment) and inputs produced
// by internal/workflows/produce_short.go.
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
