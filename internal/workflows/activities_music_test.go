package workflows

import (
	"context"
	"errors"
	"testing"

	"github.com/paulojauregui/youtube-factory/internal/broll"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/stretchr/testify/require"
)

type stubMusicPicker struct {
	sel broll.MusicSelection
	err error
}

func (s stubMusicPicker) SelectForChannel(_ config.ChannelConfig, _ string) (broll.MusicSelection, error) {
	return s.sel, s.err
}

func TestFetchFallbackBRollActivity_OptionalMusicPool(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := newFakeObjectStore()
	repo := newFakeRunRepository()
	ch := newTestChannel(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive)
	script := newTestScript()
	in := FetchFallbackBRollInput{
		WorkflowID:         "short-music-optional-test",
		Channel:            ch,
		Script:             script,
		CandidatesPerScene: 1,
	}

	t.Run("NilMusicPicker_NarrationOnly", func(t *testing.T) {
		t.Parallel()
		acts, err := NewCPUActivities(CPUActivitiesConfig{
			Repo:  repo,
			Store: store,
			BRoll: broll.NewNoopFetcher(),
			Music: nil,
		})
		require.NoError(t, err)

		out, err := acts.FetchFallbackBRollActivity(ctx, in)
		require.NoError(t, err)
		require.Nil(t, out.BGMTrack)
		require.Empty(t, out.BGMS3Key)
	})

	t.Run("EmptyMusicSelector_FallsBackToNarrationOnly", func(t *testing.T) {
		t.Parallel()
		emptySel, err := broll.NewMusicSelector(nil)
		require.NoError(t, err)

		acts, err := NewCPUActivities(CPUActivitiesConfig{
			Repo:  repo,
			Store: store,
			BRoll: broll.NewNoopFetcher(),
			Music: emptySel,
		})
		require.NoError(t, err)

		out, err := acts.FetchFallbackBRollActivity(ctx, in)
		require.NoError(t, err)
		require.Nil(t, out.BGMTrack)
		require.Empty(t, out.BGMS3Key)
	})

	t.Run("UnknownNiche_FailsClosed", func(t *testing.T) {
		t.Parallel()
		acts, err := NewCPUActivities(CPUActivitiesConfig{
			Repo:  repo,
			Store: store,
			BRoll: broll.NewNoopFetcher(),
			Music: stubMusicPicker{err: broll.ErrUnknownNiche},
		})
		require.NoError(t, err)

		_, err = acts.FetchFallbackBRollActivity(ctx, in)
		require.Error(t, err)
		require.True(t, errors.Is(err, broll.ErrUnknownNiche), "expected ErrUnknownNiche, got %v", err)
	})
}
