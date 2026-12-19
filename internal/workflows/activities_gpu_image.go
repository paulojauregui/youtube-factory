// Image stage Temporal activity: per-scene keyframe stills and the cover
// thumbnail for the YouTube Shorts factory pipeline. The activity runs on
// TaskQueueGPU, declared by cmd/gpu-worker, and never executes ML code itself:
// it derives the deterministic artefact keys for the stage, uploads a
// credential-free stage specification JSON to S3 and delegates the container
// run to the internal/gpuexec.Runner held by GPUActivities.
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
// to the activity's MaximumAttempts, and an unusable scene set or object key is
// rejected with ErrInvalidInput before any container is launched.
package workflows

import (
	"context"
	"fmt"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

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
	RunID           string               `json:"run_id"`
	Stage           string               `json:"stage"`
	Attempt         int                  `json:"attempt"`
	SceneNumbers    []int                `json:"scene_numbers"`
	RenderThumbnail bool                 `json:"render_thumbnail"`
	Seed            int64                `json:"seed"`
	BrandTokens     config.BrandTokens   `json:"brand_tokens"`
	Inputs          gpuImageStageInputs  `json:"inputs"`
	Outputs         gpuImageStageOutputs `json:"outputs"`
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
	thumbnailVersion := gpuVersionOrDefault(in.ThumbnailVersion)
	thumbnailKey, keyErr := s3store.ThumbnailKey(in.WorkflowID, thumbnailVersion)
	if keyErr != nil {
		return GenerateKeyframesOutput{}, fmt.Errorf("%w: thumbnail key for %q v%d: %s", ErrInvalidInput, in.WorkflowID, thumbnailVersion, keyErr)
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
		RunID:           in.WorkflowID,
		Stage:           gpuStageImage,
		Attempt:         attempt,
		SceneNumbers:    scenes,
		RenderThumbnail: in.RenderThumbnail,
		Seed:            in.Seed,
		BrandTokens:     in.BrandTokens,
		Inputs:          gpuImageStageInputs{ScriptS3Key: in.ScriptS3Key},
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
