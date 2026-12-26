package main

import (
	"context"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"go.temporal.io/sdk/client"
)

type fakeChannelSyncStore struct {
	nextID int64
}

func (s *fakeChannelSyncStore) Migrate(_ context.Context) ([]string, error) {
	return nil, nil
}

func (s *fakeChannelSyncStore) UpsertChannel(_ context.Context, ch config.ChannelConfig) (db.Channel, error) {
	s.nextID++
	return db.Channel{
		ID:                  s.nextID,
		Slug:                ch.Slug,
		Niche:               ch.Niche,
		VoicePreset:         ch.VoicePreset,
		MusicGenre:          ch.MusicGenre,
		GatePolicy:          ch.GatePolicy,
		PublishCadenceHours: ch.PublishCadenceHours,
		Enabled:             ch.Enabled,
		BrandTokens:         ch.BrandTokens,
	}, nil
}

func (s *fakeChannelSyncStore) Close() {}

type fakeTemporalScheduleClient struct {
	created []client.ScheduleOptions
}

func (c *fakeTemporalScheduleClient) Create(_ context.Context, options client.ScheduleOptions) (client.ScheduleHandle, error) {
	c.created = append(c.created, options)
	return nil, nil
}

func (c *fakeTemporalScheduleClient) GetHandle(_ context.Context, _ string) client.ScheduleHandle {
	return nil
}

// TestSyncAllWiresStaggerOffsetsAndVideoDefaultTier verifies that schedule-sync
// propagates staggered interval offsets and GPUWindow.DefaultVideoModelTier
// into per-channel ProduceShortWorkflow schedule actions.
func TestSyncAllWiresStaggerOffsetsAndVideoDefaultTier(t *testing.T) {
	t.Parallel()

	cfg := &config.Config{
		Temporal: config.TemporalConfig{CPUQueue: workflows.TaskQueueCPU},
		GPUWindow: config.GPUWindowConfig{
			Timezone:              db.PacificTimezone,
			StartPT:               "00:30",
			CutoffPT:              "05:30",
			HardEndPT:             "05:45",
			MaxShortsPerNight:     6,
			DefaultVideoModelTier: config.VideoModelTier5B,
		},
		YouTube: config.YouTubeConfig{
			DailyQuotaLimit: 10000,
			UploadQuotaCost: 1650,
			QuotaTimezone:   db.PacificTimezone,
		},
		Channels: []config.ChannelConfig{
			{Slug: "tech-news", Niche: "tech-news", PublishCadenceHours: 6, Enabled: true},
			{Slug: "history", Niche: "history", PublishCadenceHours: 6, Enabled: true},
		},
	}

	sc := &fakeTemporalScheduleClient{}
	summary, err := syncAll(context.Background(), cfg, &fakeChannelSyncStore{}, sc)
	if err != nil {
		t.Fatalf("syncAll: %v", err)
	}
	if summary.ChannelsSynced != 2 || summary.SchedulesCreated != 4 {
		t.Fatalf("summary = %+v, want 2 channels and 4 schedules", summary)
	}

	byID := make(map[string]client.ScheduleOptions, len(sc.created))
	for _, opt := range sc.created {
		byID[opt.ID] = opt
	}

	hist := byID[workflows.ScheduleIDChannelPrefix+"history"]
	tech := byID[workflows.ScheduleIDChannelPrefix+"tech-news"]

	if len(hist.Spec.Intervals) != 1 || hist.Spec.Intervals[0].Offset != 0 {
		t.Fatalf("history intervals = %+v, want offset 0", hist.Spec.Intervals)
	}
	if len(tech.Spec.Intervals) != 1 || tech.Spec.Intervals[0].Offset != 20*time.Minute {
		t.Fatalf("tech-news intervals = %+v, want offset 20m", tech.Spec.Intervals)
	}

	for _, opt := range []client.ScheduleOptions{hist, tech} {
		act, ok := opt.Action.(*client.ScheduleWorkflowAction)
		if !ok || len(act.Args) != 1 {
			t.Fatalf("%s action = %#v, want ScheduleWorkflowAction with 1 arg", opt.ID, opt.Action)
		}
		in, ok := act.Args[0].(workflows.ProduceShortInput)
		if !ok {
			t.Fatalf("%s arg type = %T, want ProduceShortInput", opt.ID, act.Args[0])
		}
		if in.PreferredVideoModelTier != workflows.VideoModelTier5B {
			t.Fatalf("%s PreferredVideoModelTier = %q, want %q", opt.ID, in.PreferredVideoModelTier, workflows.VideoModelTier5B)
		}
	}
}
