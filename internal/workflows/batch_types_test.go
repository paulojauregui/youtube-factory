package workflows

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/stretchr/testify/require"
)

// fakeBatchRunStore is a mutex-guarded in-memory BatchRunStore double.
//
// Pre-conditions: none; the zero value is ready for use.
// Post-conditions: all reads and writes are serialized by mu; when err is set
// it is returned verbatim from every method.
type fakeBatchRunStore struct {
	mu   sync.Mutex
	runs map[string]db.Run
	list []db.Run
	err  error
}

// ListRunsByState returns the configured run list.
//
// Pre-conditions: state is unused by the double; limit <= 0 means "no cap".
// Post-conditions: returns at most limit entries of s.list in order, or s.err
// when set.
func (s *fakeBatchRunStore) ListRunsByState(_ context.Context, _ db.RunState, limit int) ([]db.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	out := make([]db.Run, len(s.list))
	copy(out, s.list)
	if limit > 0 && limit < len(out) {
		out = out[:limit]
	}
	return out, nil
}

// GetRun returns the run registered under id.
//
// Pre-conditions: id must be non-empty and previously registered.
// Post-conditions: returns the stored run, or s.err when set.
func (s *fakeBatchRunStore) GetRun(_ context.Context, id string) (db.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return db.Run{}, s.err
	}
	run, ok := s.runs[id]
	if !ok {
		return db.Run{}, errors.New("run not found: " + id)
	}
	return run, nil
}

// fakeBatchGPURunner is a mutex-guarded gpuexec.Runner double that records calls.
//
// Pre-conditions: none; the zero value is ready for use.
// Post-conditions: counters and the recorded mode reflect every invocation.
type fakeBatchGPURunner struct {
	mu         sync.Mutex
	pauseCalls int
	restores   int
	pauseMode  gpuexec.PauseMode
	pauseErr   error
	restoreErr error
}

// ReconcileOrphans is a no-op for the double.
//
// Pre-conditions: none.
// Post-conditions: returns nil.
func (r *fakeBatchGPURunner) ReconcileOrphans(_ context.Context) error { return nil }

// PauseLLM records a pause and reports the configured mode, defaulting to L2 sleep.
//
// Pre-conditions: none.
// Post-conditions: pauseCalls incremented; returns pauseMode (default
// gpuexec.PauseModeSleepL2) or pauseErr when set.
func (r *fakeBatchGPURunner) PauseLLM(_ context.Context) (gpuexec.PauseMode, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pauseCalls++
	if r.pauseMode == "" {
		r.pauseMode = gpuexec.PauseModeSleepL2
	}
	if r.pauseErr != nil {
		return "", r.pauseErr
	}
	return r.pauseMode, nil
}

// RunStage is a no-op for the double.
//
// Pre-conditions: spec must be a valid gpuexec.StageSpec; heartbeat may be nil.
// Post-conditions: returns the zero gpuexec.StageResult and nil.
func (r *fakeBatchGPURunner) RunStage(_ context.Context, _ gpuexec.StageSpec, _ func(string)) (gpuexec.StageResult, error) {
	return gpuexec.StageResult{}, nil
}

// RestoreLLM records a restore call.
//
// Pre-conditions: mode is unused by the double.
// Post-conditions: restores incremented; returns restoreErr.
func (r *fakeBatchGPURunner) RestoreLLM(_ context.Context, _ gpuexec.PauseMode) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.restores++
	return r.restoreErr
}

// counts reports the recorded pause and restore call counts.
//
// Pre-conditions: none.
// Post-conditions: the pair is a consistent snapshot taken under the mutex.
func (r *fakeBatchGPURunner) counts() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pauseCalls, r.restores
}

func TestBatchWindow_ScheduleBoundariesAndDST(t *testing.T) {
	t.Parallel()

	def := DefaultGPUWindowSchedule()
	require.Equal(t, DefaultBatchMaxShorts, def.MaxShorts)

	valid := mustSchedule(t, config.GPUWindowConfig{
		Timezone:          db.PacificTimezone,
		StartPT:           "00:30",
		CutoffPT:          "05:30",
		HardEndPT:         "05:45",
		MaxShortsPerNight: 6,
	})

	t.Run("from config invalid", func(t *testing.T) {
		cases := map[string]config.GPUWindowConfig{
			"blank timezone": {
				Timezone: "", StartPT: "00:30", CutoffPT: "05:30", HardEndPT: "05:45", MaxShortsPerNight: 6,
			},
			"blank cutoff": {
				Timezone: db.PacificTimezone, StartPT: "00:30", CutoffPT: "", HardEndPT: "05:45", MaxShortsPerNight: 6,
			},
			"non time hard end": {
				Timezone: db.PacificTimezone, StartPT: "00:30", CutoffPT: "05:30", HardEndPT: "midnight", MaxShortsPerNight: 6,
			},
			"start after cutoff": {
				Timezone: db.PacificTimezone, StartPT: "06:00", CutoffPT: "05:30", HardEndPT: "05:45", MaxShortsPerNight: 6,
			},
		}
		for name, cfg := range cases {
			_, err := GPUWindowScheduleFromConfig(cfg)
			require.ErrorIs(t, err, ErrInvalidInput, name)
		}
	})

	_, _, err := valid.CanDispatchNext(bwPT(t, 2026, 3, 8, 1, 0), -1, false)
	require.ErrorIs(t, err, ErrInvalidInput)

	t.Run("can dispatch next table", func(t *testing.T) {
		cases := []struct {
			name    string
			hour    int
			minute  int
			count   int
			urgent  bool
			allowed bool
			reason  string
		}{
			{name: "before window start", hour: 0, minute: 29, allowed: false, reason: "before_window_start"},
			{name: "window start", hour: 0, minute: 30, allowed: true},
			{name: "just before cutoff", hour: 5, minute: 29, allowed: true},
			{name: "cutoff reached", hour: 5, minute: 30, allowed: false, reason: "cutoff_reached"},
			{name: "max shorts reached", hour: 1, minute: 0, count: 6, allowed: false, reason: "max_shorts_reached"},
			{name: "urgent outside window", hour: 14, minute: 0, urgent: true, allowed: true},
		}
		for _, tc := range cases {
			allowed, reason, err := valid.CanDispatchNext(bwPT(t, 2026, 6, 15, tc.hour, tc.minute), tc.count, tc.urgent)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.allowed, allowed, tc.name)
			require.Equal(t, tc.reason, reason, tc.name)
		}
	})

	t.Run("dst offsets", func(t *testing.T) {
		spring := bwPT(t, 2026, 3, 8, 0, 30)
		cutoff, err := valid.CutoffTime(spring)
		require.NoError(t, err)
		require.Equal(t, 4*time.Hour, cutoff.Sub(spring.Truncate(time.Minute)))
		hardEnd, err := valid.HardEndTime(spring)
		require.NoError(t, err)
		require.Equal(t, 4*time.Hour+15*time.Minute, hardEnd.Sub(spring.Truncate(time.Minute)))

		fall := bwPT(t, 2026, 11, 1, 0, 30)
		cutoff, err = valid.CutoffTime(fall)
		require.NoError(t, err)
		require.Equal(t, 6*time.Hour, cutoff.Sub(fall.Truncate(time.Minute)))
		hardEnd, err = valid.HardEndTime(fall)
		require.NoError(t, err)
		require.Equal(t, 6*time.Hour+15*time.Minute, hardEnd.Sub(fall.Truncate(time.Minute)))

		rem, err := valid.RemainingUntilHardEnd(bwPT(t, 2026, 6, 15, 5, 46))
		require.NoError(t, err)
		require.Zero(t, rem)
	})

	t.Run("core schedule definitions", func(t *testing.T) {
		_, err := BuildCoreScheduleDefinitions(nil)
		require.ErrorIs(t, err, ErrInvalidInput)

		defs, err := BuildCoreScheduleDefinitions(&config.Config{
			Temporal: config.TemporalConfig{CPUQueue: TaskQueueCPU},
			GPUWindow: config.GPUWindowConfig{
				Timezone:          db.PacificTimezone,
				StartPT:           "00:30",
				CutoffPT:          "05:30",
				HardEndPT:         "05:45",
				MaxShortsPerNight: 6,
			},
			YouTube: config.YouTubeConfig{
				DailyQuotaLimit: 10000,
				UploadQuotaCost: 1650,
				QuotaTimezone:   db.PacificTimezone,
			},
		})
		require.NoError(t, err)
		require.Len(t, defs, 2)

		byID := make(map[string]string, len(defs))
		for _, d := range defs {
			byID[d.ID] = d.WorkflowName
		}
		require.Equal(t, "GPUWindowBatchWorkflow", byID[ScheduleIDGPUWindowBatch])
		require.Equal(t, "UploadDispatcherWorkflow", byID[ScheduleIDUploadDispatcher])
	})

	t.Run("channel schedule definitions", func(t *testing.T) {
		chDefs := BuildChannelScheduleDefinitions([]db.Channel{
			{Slug: "zeta", Enabled: true},
			{Slug: "alpha", Enabled: false},
			{Slug: "mike", Enabled: true},
			{Slug: "delta", Enabled: true},
		}, TaskQueueCPU)
		require.Len(t, chDefs, 4)
		require.Equal(t, ScheduleIDChannelPrefix+"alpha", chDefs[0].ID)
		require.True(t, chDefs[0].Paused)
		require.Equal(t, "ProduceShortWorkflow", chDefs[0].WorkflowName)
		require.Equal(t, time.Duration(0), chDefs[0].Offset)
		require.Equal(t, 0, chDefs[0].Hour)
		require.Equal(t, 0, chDefs[0].Minute)

		require.Equal(t, ScheduleIDChannelPrefix+"delta", chDefs[1].ID)
		require.Equal(t, 20*time.Minute, chDefs[1].Offset)
		require.Equal(t, 0, chDefs[1].Hour)
		require.Equal(t, 20, chDefs[1].Minute)

		require.Equal(t, ScheduleIDChannelPrefix+"mike", chDefs[2].ID)
		require.Equal(t, 40*time.Minute, chDefs[2].Offset)
		require.Equal(t, 0, chDefs[2].Hour)
		require.Equal(t, 40, chDefs[2].Minute)

		require.Equal(t, ScheduleIDChannelPrefix+"zeta", chDefs[3].ID)
		require.Equal(t, 60*time.Minute, chDefs[3].Offset)
		require.Equal(t, 1, chDefs[3].Hour)
		require.Equal(t, 0, chDefs[3].Minute)
	})

	t.Run("channel schedule definitions with video default tier", func(t *testing.T) {
		chDefs := BuildChannelScheduleDefinitionsWithTier([]db.Channel{
			{ID: 11, Slug: "history", Enabled: true},
			{ID: 12, Slug: "tech-news", Enabled: true},
		}, TaskQueueCPU, VideoModelTier5B)
		require.Len(t, chDefs, 2)
		require.Equal(t, time.Duration(0), chDefs[0].Offset)
		require.Equal(t, 20*time.Minute, chDefs[1].Offset)
		for _, def := range chDefs {
			require.Len(t, def.Args, 1)
			in, ok := def.Args[0].(ProduceShortInput)
			require.True(t, ok)
			require.Equal(t, VideoModelTier5B, in.PreferredVideoModelTier)
		}
	})
}

func mustSchedule(t *testing.T, cfg config.GPUWindowConfig) GPUWindowSchedule {
	t.Helper()
	sched, err := GPUWindowScheduleFromConfig(cfg)
	require.NoError(t, err)
	return sched
}

func TestBatchWindow_ActivityValidationAndUnits(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	_, err := NewBatchCPUActivities(nil)
	require.ErrorIs(t, err, ErrInvalidConfig)

	_, err = NewBatchGPUActivities(nil)
	require.ErrorIs(t, err, ErrInvalidConfig)

	store := &fakeBatchRunStore{
		runs: map[string]db.Run{"run-1": {WorkflowID: "run-1", State: db.RunStateReadyForVideoWindow}},
		list: []db.Run{{WorkflowID: "run-1", State: db.RunStateReadyForVideoWindow}},
	}
	cpuActs, err := NewBatchCPUActivities(store)
	require.NoError(t, err)

	_, err = cpuActs.ListReadyForVideoRunsActivity(ctx, ListReadyForVideoRunsInput{Limit: 0})
	requireAppErrInvalidInput(t, err)

	ids, err := cpuActs.ListReadyForVideoRunsActivity(ctx, ListReadyForVideoRunsInput{Limit: 5})
	require.NoError(t, err)
	require.Equal(t, []string{"run-1"}, ids.WorkflowIDs)

	_, err = cpuActs.GetRunStateActivity(ctx, GetRunStateInput{WorkflowID: " "})
	requireAppErrInvalidInput(t, err)

	state, err := cpuActs.GetRunStateActivity(ctx, GetRunStateInput{WorkflowID: "run-1"})
	require.NoError(t, err)
	require.Equal(t, db.RunStateReadyForVideoWindow, state.State)

	runner := &fakeBatchGPURunner{}
	gpuActs, err := NewBatchGPUActivities(runner)
	require.NoError(t, err)

	_, err = gpuActs.PauseLLMActivity(ctx)
	require.NoError(t, err)
	err = gpuActs.RestoreLLMActivity(ctx, RestoreLLMInput{Mode: gpuexec.PauseModeSleepL2})
	require.NoError(t, err)

	pauses, restores := runner.counts()
	require.Equal(t, 1, pauses)
	require.Equal(t, 1, restores)
}
