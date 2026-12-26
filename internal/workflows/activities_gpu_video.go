// Video stage Temporal activity: the image-to-video scene clip for the YouTube
// Shorts factory pipeline. The activity runs on TaskQueueGPU, declared by
// cmd/gpu-worker, and never executes ML code itself: it derives the
// deterministic artefact keys for the stage, reuses a clip that is already in
// the object store, uploads a credential-free stage specification JSON to S3
// and delegates the container run to the internal/gpuexec.Runner held by
// GPUActivities.
//
// Pre-conditions: the receiver must be built with NewGPUActivities so the
// runner, object store and container images are validated once at worker
// startup; the context comes from the Temporal worker (or a
// testsuite.TestActivityEnvironment) and the input is produced by
// internal/workflows/produce_short.go.
// Post-conditions: the activity never embeds S3 credentials, API keys or OAuth
// tokens in the stage specification, object keys or error strings; permanent
// stage failures are returned as non-retryable temporal.ApplicationError values
// carrying an ErrType* constant so the workflow can branch deterministically,
// transient infrastructure failures are returned raw so Temporal retries them up
// to the activity's MaximumAttempts, and an already stored clip is reused
// instead of burning GPU time a second time.
package workflows

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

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
	DurationSec     float64              `json:"duration_sec,omitempty"`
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
// reach the GPU queue); DurationSec must be non-negative and finite (values <= 0
// are omitted from the stage specification so the video container uses its
// default clip length).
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
	DurationSec     float64            `json:"duration_sec,omitempty"`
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
// non-empty; in.SceneNumber must be positive; in.DurationSec must be non-negative
// and finite; in.Attempt <= 0 selects attempt 1 and in.ClipVersion <= 0 selects
// version 1. When no reusable checkpoint exists, in.KeyframeS3Key must be
// non-empty and in.ModelTier must be a generated video tier (VideoModelTierA14B
// or VideoModelTier5B).
// Post-conditions: when in.ForceRegenerate is false and HeadObject reports the
// target clip with a non-empty SHA256, the activity returns that checkpoint with
// ReusedCheckpoint true and never invokes Runner.RunStage; otherwise the stage
// specification is stored under s3store.StageSpecKey(in.WorkflowID, "video",
// attempt) (omitting duration_sec when in.DurationSec <= 0), the container writes
// the clip under s3store.ClipKey and the output reports the stored checksum when
// the object store exposes one. On failure returns the zero output plus a
// non-retryable application error classified by classifyGPUStageError,
// ErrInvalidInput for an unusable request, or a wrapped retryable error for
// transient infrastructure faults. The stage specification never carries
// credentials.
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
	if math.IsNaN(in.DurationSec) || math.IsInf(in.DurationSec, 0) || in.DurationSec < 0 {
		return RenderSceneVideoOutput{}, fmt.Errorf("%w: RenderSceneVideoInput.DurationSec must be non-negative and finite", ErrInvalidInput)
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

	durationSec := in.DurationSec
	if durationSec <= 0 {
		durationSec = 0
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
		DurationSec:     durationSec,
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
