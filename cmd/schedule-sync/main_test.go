package main

import (
	"context"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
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

type fakeScheduleHandle struct {
	client.ScheduleHandle
	existing  client.Schedule
	updated   *client.ScheduleUpdate
	updateErr error
}

func (h *fakeScheduleHandle) Update(_ context.Context, opts client.ScheduleUpdateOptions) error {
	if h.updateErr != nil {
		return h.updateErr
	}
	upd, err := opts.DoUpdate(client.ScheduleUpdateInput{
		Description: client.ScheduleDescription{
			Schedule: h.existing,
		},
	})
	if err != nil {
		return err
	}
	h.updated = upd
	return nil
}

type fakeTemporalScheduleClient struct {
	created  []client.ScheduleOptions
	existing map[string]*fakeScheduleHandle
}

func (c *fakeTemporalScheduleClient) Create(_ context.Context, options client.ScheduleOptions) (client.ScheduleHandle, error) {
	if c.existing != nil {
		if _, ok := c.existing[options.ID]; ok {
			return nil, temporal.ErrScheduleAlreadyRunning
		}
	}
	c.created = append(c.created, options)
	return nil, nil
}

func (c *fakeTemporalScheduleClient) GetHandle(_ context.Context, id string) client.ScheduleHandle {
	if c.existing != nil {
		if h, ok := c.existing[id]; ok {
			return h
		}
	}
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
	summary, err := syncAll(context.Background(), cfg, &fakeChannelSyncStore{}, sc, false)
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

// TestParseForceState verifies SCHEDULES_FORCE_STATE environment parsing,
// defaults, and malformed input rejection.
//
// Pre-conditions: none.
// Post-conditions: unset/blank returns false without error; valid booleans
// parse accurately; invalid values or nil lookup return a non-nil error.
func TestParseForceState(t *testing.T) {
	t.Parallel()

	if _, err := parseForceState(nil); err == nil {
		t.Fatalf("parseForceState(nil) = nil, want error")
	}

	cases := []struct {
		name    string
		present bool
		raw     string
		want    bool
		wantErr bool
	}{
		{name: "unset", present: false, want: false},
		{name: "blank", present: true, raw: "   ", want: false},
		{name: "false", present: true, raw: "false", want: false},
		{name: "zero", present: true, raw: "0", want: false},
		{name: "true", present: true, raw: "true", want: true},
		{name: "one_with_spaces", present: true, raw: " 1 ", want: true},
		{name: "invalid", present: true, raw: "yes-please", wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseForceState(func(key string) (string, bool) {
				if key == envSchedulesForceState && tc.present {
					return tc.raw, true
				}
				return "", false
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseForceState(%q) err = nil, want error", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseForceState(%q) unexpected err = %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("parseForceState(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

// TestReconcileScheduleCreateUsesDefinitionState verifies that creating a new
// schedule applies def.Paused and def.Note verbatim.
//
// Pre-conditions: none.
// Post-conditions: created is true and ScheduleOptions carries def.Paused and
// def.Note for both paused and active definitions.
func TestReconcileScheduleCreateUsesDefinitionState(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		paused bool
		note   string
	}{
		{name: "paused_initial", paused: true, note: "initial paused note"},
		{name: "active_initial", paused: false, note: "initial active note"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sc := &fakeTemporalScheduleClient{}
			def := workflows.ScheduleDefinition{
				ID:           "yt-channel-" + tc.name,
				Interval:     6 * time.Hour,
				Timezone:     db.PacificTimezone,
				WorkflowName: "ProduceShortWorkflow",
				TaskQueue:    workflows.TaskQueueCPU,
				Paused:       tc.paused,
				Note:         tc.note,
			}
			created, err := reconcileSchedule(context.Background(), sc, def, false)
			if err != nil {
				t.Fatalf("reconcileSchedule: %v", err)
			}
			if !created {
				t.Fatalf("created = false, want true")
			}
			if len(sc.created) != 1 {
				t.Fatalf("len(created) = %d, want 1", len(sc.created))
			}
			if sc.created[0].Paused != tc.paused {
				t.Fatalf("Paused = %v, want %v", sc.created[0].Paused, tc.paused)
			}
			if sc.created[0].Note != tc.note {
				t.Fatalf("Note = %q, want %q", sc.created[0].Note, tc.note)
			}
		})
	}
}

// TestReconcileScheduleUpdatePreservesManualPauseByDefault verifies that
// updating an existing schedule with forceState=false refreshes Spec and
// Action while preserving live Paused and Note state.
//
// Pre-conditions: none.
// Post-conditions: created is false, Spec and Action reflect def, and live
// Paused=true plus operator Note remain intact.
func TestReconcileScheduleUpdatePreservesManualPauseByDefault(t *testing.T) {
	t.Parallel()

	handle := &fakeScheduleHandle{
		existing: client.Schedule{
			State: &client.ScheduleState{
				Paused: true,
				Note:   "paused manually during quota investigation",
			},
		},
	}
	sc := &fakeTemporalScheduleClient{
		existing: map[string]*fakeScheduleHandle{
			"yt-channel-tech-news": handle,
		},
	}
	def := workflows.ScheduleDefinition{
		ID:           "yt-channel-tech-news",
		Interval:     4 * time.Hour,
		Offset:       20 * time.Minute,
		Timezone:     db.PacificTimezone,
		WorkflowName: "ProduceShortWorkflow",
		TaskQueue:    workflows.TaskQueueCPU,
		Paused:       false,
		Note:         "managed by schedule-sync",
	}

	created, err := reconcileSchedule(context.Background(), sc, def, false)
	if err != nil {
		t.Fatalf("reconcileSchedule: %v", err)
	}
	if created {
		t.Fatalf("created = true, want false")
	}
	if handle.updated == nil || handle.updated.Schedule == nil {
		t.Fatalf("handle.updated = %#v, want non-nil schedule update", handle.updated)
	}

	got := handle.updated.Schedule
	if got.State == nil {
		t.Fatalf("updated State = nil, want preserved state")
	}
	if !got.State.Paused {
		t.Fatalf("updated State.Paused = false, want true (preserved)")
	}
	if got.State.Note != "paused manually during quota investigation" {
		t.Fatalf("updated State.Note = %q, want preserved operator note", got.State.Note)
	}
	if got.Spec == nil || len(got.Spec.Intervals) != 1 || got.Spec.Intervals[0].Every != 4*time.Hour {
		t.Fatalf("updated Spec = %+v, want 4h interval", got.Spec)
	}
	if got.Action == nil {
		t.Fatalf("updated Action = nil, want non-nil action")
	}
}

// TestReconcileScheduleUpdateForceStateOverridesPauseAndNote verifies that
// forceState=true explicitly overwrites existing Paused and Note with def.
//
// Pre-conditions: none.
// Post-conditions: created is false and updated State matches def.Paused and
// def.Note.
func TestReconcileScheduleUpdateForceStateOverridesPauseAndNote(t *testing.T) {
	t.Parallel()

	handle := &fakeScheduleHandle{
		existing: client.Schedule{
			State: &client.ScheduleState{
				Paused: true,
				Note:   "stale manual pause",
			},
		},
	}
	sc := &fakeTemporalScheduleClient{
		existing: map[string]*fakeScheduleHandle{
			"yt-channel-tech-news": handle,
		},
	}
	def := workflows.ScheduleDefinition{
		ID:           "yt-channel-tech-news",
		Interval:     6 * time.Hour,
		Timezone:     db.PacificTimezone,
		WorkflowName: "ProduceShortWorkflow",
		TaskQueue:    workflows.TaskQueueCPU,
		Paused:       false,
		Note:         "force-reset by schedule-sync",
	}

	created, err := reconcileSchedule(context.Background(), sc, def, true)
	if err != nil {
		t.Fatalf("reconcileSchedule: %v", err)
	}
	if created {
		t.Fatalf("created = true, want false")
	}
	if handle.updated == nil || handle.updated.Schedule == nil || handle.updated.Schedule.State == nil {
		t.Fatalf("handle.updated = %#v, want non-nil schedule and state", handle.updated)
	}
	if handle.updated.Schedule.State.Paused != false {
		t.Fatalf("updated State.Paused = %v, want false", handle.updated.Schedule.State.Paused)
	}
	if handle.updated.Schedule.State.Note != "force-reset by schedule-sync" {
		t.Fatalf("updated State.Note = %q, want %q", handle.updated.Schedule.State.Note, "force-reset by schedule-sync")
	}
}

// TestReconcileScheduleUpdateInitializesNilState verifies that an existing
// schedule whose live State is nil receives def.Paused and def.Note even when
// forceState is false.
//
// Pre-conditions: none.
// Post-conditions: updated State is non-nil and equals def.Paused and def.Note.
func TestReconcileScheduleUpdateInitializesNilState(t *testing.T) {
	t.Parallel()

	handle := &fakeScheduleHandle{
		existing: client.Schedule{
			State: nil,
		},
	}
	sc := &fakeTemporalScheduleClient{
		existing: map[string]*fakeScheduleHandle{
			"yt-channel-history": handle,
		},
	}
	def := workflows.ScheduleDefinition{
		ID:           "yt-channel-history",
		Interval:     6 * time.Hour,
		Timezone:     db.PacificTimezone,
		WorkflowName: "ProduceShortWorkflow",
		TaskQueue:    workflows.TaskQueueCPU,
		Paused:       true,
		Note:         "initialized from definition",
	}

	created, err := reconcileSchedule(context.Background(), sc, def, false)
	if err != nil {
		t.Fatalf("reconcileSchedule: %v", err)
	}
	if created {
		t.Fatalf("created = true, want false")
	}
	if handle.updated == nil || handle.updated.Schedule == nil || handle.updated.Schedule.State == nil {
		t.Fatalf("handle.updated = %#v, want initialized state", handle.updated)
	}
	if !handle.updated.Schedule.State.Paused || handle.updated.Schedule.State.Note != "initialized from definition" {
		t.Fatalf("updated State = %+v, want Paused=true Note=%q", handle.updated.Schedule.State, "initialized from definition")
	}
}
