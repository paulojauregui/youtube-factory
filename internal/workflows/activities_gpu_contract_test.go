package workflows

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/stretchr/testify/require"
)

type jsonRecordingStore struct {
	*fakeObjectStore
	recorded map[string][]byte
}

func newJSONRecordingStore() *jsonRecordingStore {
	return &jsonRecordingStore{
		fakeObjectStore: newFakeObjectStore(),
		recorded:        make(map[string][]byte),
	}
}

func (s *jsonRecordingStore) PutJSON(ctx context.Context, key string, value any) (*s3store.PutResult, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	s.recorded[key] = raw
	return s.fakeObjectStore.PutJSON(ctx, key, value)
}

func newContractGPUActivities(t *testing.T) (*GPUActivities, *fakeRunner, *jsonRecordingStore) {
	t.Helper()
	runner := &fakeRunner{}
	store := newJSONRecordingStore()
	acts, err := NewGPUActivities(GPUActivitiesConfig{
		Runner: runner,
		Store:  store,
	})
	require.NoError(t, err)
	return acts, runner, store
}

func decodeRecordedSpec(t *testing.T, store *jsonRecordingStore, key string) map[string]any {
	t.Helper()
	raw, ok := store.recorded[key]
	require.True(t, ok, "expected PutJSON for %q", key)
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	return m
}

func TestGPUStageSpecContracts(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	wfID := "short-spec-contract-test"
	ch := newTestChannel(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive)

	t.Run("TTSStageSpec_StrictFieldsOnly", func(t *testing.T) {
		t.Parallel()
		gpuActs, runner, store := newContractGPUActivities(t)
		runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "orpheus"}

		_, err := gpuActs.SynthesizeNarrationActivity(ctx, SynthesizeNarrationInput{
			WorkflowID:  wfID,
			Attempt:     1,
			Version:     1,
			ScriptS3Key: "runs/" + wfID + "/script_v1.json",
			VoicePreset: ch.VoicePreset,
			BrandTokens: ch.BrandTokens,
		})
		require.NoError(t, err)

		payload := decodeRecordedSpec(t, store, "runs/"+wfID+"/stages/tts_1_spec.json")
		require.NotContains(t, payload, "version")
		require.Equal(t, "tts", payload["stage"])
		require.Equal(t, ch.VoicePreset, payload["voice_preset"])
	})

	t.Run("AlignerStageSpec_CoreFields", func(t *testing.T) {
		t.Parallel()
		gpuActs, runner, store := newContractGPUActivities(t)
		runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "large-v3-turbo+WAV2VEC2"}

		_, err := gpuActs.AlignSubtitlesActivity(ctx, AlignSubtitlesInput{
			WorkflowID:           wfID,
			Attempt:              1,
			Version:              1,
			AudioS3Key:           "runs/" + wfID + "/narration_v1.wav",
			ScriptS3Key:          "runs/" + wfID + "/script_v1.json",
			SentenceTimingsS3Key: "runs/" + wfID + "/ml/tts/sentence_timings_v1.json",
			BrandTokens:          ch.BrandTokens,
		})
		require.NoError(t, err)

		payload := decodeRecordedSpec(t, store, "runs/"+wfID+"/stages/aligner_1_spec.json")
		require.Equal(t, "aligner", payload["stage"])
	})

	t.Run("ImageStageSpec_StrictFieldsAndThumbnailKeyWhenDisabled", func(t *testing.T) {
		t.Parallel()
		for _, renderThumb := range []bool{true, false} {
			gpuActs, runner, store := newContractGPUActivities(t)
			runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "flux2-klein"}

			out, err := gpuActs.GenerateKeyframesActivity(ctx, GenerateKeyframesInput{
				WorkflowID:       wfID,
				Attempt:          1,
				ScriptS3Key:      "runs/" + wfID + "/script_v1.json",
				SceneNumbers:     []int{1, 2},
				SceneVersions:    map[int]int{1: 1, 2: 1},
				ThumbnailVersion: 1,
				RenderThumbnail:  renderThumb,
				BrandTokens:      ch.BrandTokens,
			})
			require.NoError(t, err)
			if renderThumb {
				require.NotEmpty(t, out.ThumbnailS3Key)
			} else {
				require.Empty(t, out.ThumbnailS3Key)
			}

			payload := decodeRecordedSpec(t, store, "runs/"+wfID+"/stages/image_1_spec.json")
			require.NotContains(t, payload, "scene_versions")
			require.NotContains(t, payload, "thumbnail_version")
			outputs, ok := payload["outputs"].(map[string]any)
			require.True(t, ok)
			require.NotEmpty(t, outputs["thumbnail_s3_key"])
		}
	})

	t.Run("VideoStageSpec_CoreFields", func(t *testing.T) {
		t.Parallel()
		gpuActs, runner, store := newContractGPUActivities(t)
		runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "wan2.2-ti2v-5b"}

		_, err := gpuActs.RenderSceneVideoActivity(ctx, RenderSceneVideoInput{
			WorkflowID:      wfID,
			Attempt:         1,
			SceneNumber:     1,
			ClipVersion:     1,
			KeyframeS3Key:   "runs/" + wfID + "/keyframes/scene_01_v1.png",
			Prompt:          "Cinematic zoom",
			ModelTier:       VideoModelTier5B,
			DurationSec:     5,
			ForceRegenerate: true,
			BrandTokens:     ch.BrandTokens,
		})
		require.NoError(t, err)

		payload := decodeRecordedSpec(t, store, "runs/"+wfID+"/stages/video_1_spec.json")
		require.Equal(t, "video", payload["stage"])
		require.Equal(t, string(VideoModelTier5B), payload["model_tier"])
	})
}
