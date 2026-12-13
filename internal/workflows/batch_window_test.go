package workflows

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// bwPT builds a Pacific wall-clock instant so DST offsets are resolved rather than ignored.
// Pre: year/month/day/hour/minute form a valid calendar date.
// Post: the returned time carries the America/Los_Angeles location.
func bwPT(t *testing.T, year int, month time.Month, day, hour, minute int) time.Time {
	t.Helper()
	loc, err := time.LoadLocation(db.PacificTimezone)
	require.NoError(t, err)
	return time.Date(year, month, day, hour, minute, 0, 0, loc)
}

// requireAppErrInvalidInput asserts err is a Temporal application error tagged invalid input.
// Pre: err MUST be non-nil. Post: err is a *temporal.ApplicationError typed ErrTypeInvalidInput.
func requireAppErrInvalidInput(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, ErrTypeInvalidInput, appErr.Type())
}

// bwNewEnv builds a deterministic Temporal environment whose wall clock starts at start.
// Pre: start is a wall-clock instant produced by bwPT.
// Post: the batch workflow and both activity struct receivers are registered.
func bwNewEnv(t *testing.T, start time.Time) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetStartTime(start)
	env.RegisterWorkflow(GPUWindowBatchWorkflow)
	env.RegisterActivity(&BatchCPUActivities{})
	env.RegisterActivity(&BatchGPUActivities{})
	return env
}

// bwMockLLM registers the LLM pause/restore activity mocks shared by every batch run.
// Pre: env has not executed yet; pauses/restores may be nil to skip counting.
// Post: pause yields SleepL2 and bumps pauses; restore returns restoreErr, else nil and bumps restores.
func bwMockLLM(env *testsuite.TestWorkflowEnvironment, pauses, restores *atomic.Int32, restoreErr error) {
	env.OnActivity(batchGPUActs.PauseLLMActivity, mock.Anything).Return(func(_ context.Context) (PauseLLMOutput, error) {
		if pauses != nil {
			pauses.Add(1)
		}
		return PauseLLMOutput{Mode: gpuexec.PauseModeSleepL2}, nil
	})
	env.OnActivity(batchGPUActs.RestoreLLMActivity, mock.Anything, mock.Anything).Return(func(_ context.Context, _ RestoreLLMInput) error {
		if restoreErr != nil {
			return restoreErr
		}
		if restores != nil {
			restores.Add(1)
		}
		return nil
	})
}

// bwMockRunState registers the GetRunStateActivity mock polling a run to completion.
// Pre: polls is a fresh map, shared with the signal mock when dispatch order matters.
// Post: each call bumps polls[id]; the run is rendering while polls[id] <= readyAfter, else compositing.
func bwMockRunState(env *testsuite.TestWorkflowEnvironment, polls map[string]int, mu *sync.Mutex, readyAfter int) {
	env.OnActivity(batchCPUActs.GetRunStateActivity, mock.Anything, mock.Anything).Return(func(_ context.Context, in GetRunStateInput) (GetRunStateOutput, error) {
		if mu != nil {
			mu.Lock()
			defer mu.Unlock()
		}
		polls[in.WorkflowID]++
		if polls[in.WorkflowID] <= readyAfter {
			return GetRunStateOutput{WorkflowID: in.WorkflowID, State: db.RunStateRenderingVideo}, nil
		}
		return GetRunStateOutput{WorkflowID: in.WorkflowID, State: db.RunStateCompositing}, nil
	})
}

// bwRun executes GPUWindowBatchWorkflow on env and harvests its result.
// Pre: the activity and signal mocks are registered.
// Post: the returned output is populated only when the workflow error is nil.
func bwRun(t *testing.T, env *testsuite.TestWorkflowEnvironment, in GPUWindowBatchInput) (GPUWindowBatchOutput, error) {
	t.Helper()
	env.ExecuteWorkflow(GPUWindowBatchWorkflow, in)
	var out GPUWindowBatchOutput
	if err := env.GetWorkflowError(); err != nil {
		return out, err
	}
	require.NoError(t, env.GetWorkflowResult(&out))
	return out, nil
}

// TestBatchWindow_SequentialDispatchCutoffAndCap drives the batch workflow over a mocked
// runtime to pin serial dispatch, the per-window cap, the cutoff stop and the failure paths.
// Pre: the activity and signal mocks below model one poll-to-ready per stage.
// Post: dispatch order, stop reasons, restore counts and the query snapshot are all asserted;
// a restore failure surfaces as a workflow error.
func TestBatchWindow_SequentialDispatchCutoffAndCap(t *testing.T) {
	t.Run("SequentialAndMaxSixCap", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 0, 30))
		var pauseCalls, restoreCalls atomic.Int32
		var mu sync.Mutex
		polls := map[string]int{}
		var sigOrder []string

		bwMockLLM(env, &pauseCalls, &restoreCalls, nil)
		bwMockRunState(env, polls, &mu, 1)
		env.OnActivity(batchCPUActs.ListReadyForVideoRunsActivity, mock.Anything, mock.Anything).Return(func(_ context.Context, _ ListReadyForVideoRunsInput) (ListReadyForVideoRunsOutput, error) {
			ids := make([]string, 0, 8)
			for i := 1; i <= 8; i++ {
				ids = append(ids, fmt.Sprintf("wf-%d", i))
			}
			return ListReadyForVideoRunsOutput{WorkflowIDs: ids}, nil
		})
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalReadyForVideoWindow, mock.Anything).Return(func(_, wfID, _, _ string, _ any) error {
			mu.Lock()
			defer mu.Unlock()
			if len(sigOrder) > 0 {
				require.GreaterOrEqual(t, polls[sigOrder[len(sigOrder)-1]], 2)
			}
			sigOrder = append(sigOrder, wfID)
			return nil
		})

		out, err := bwRun(t, env, GPUWindowBatchInput{Schedule: DefaultGPUWindowSchedule(), PollInterval: time.Second, RunWaitTimeout: time.Minute})
		require.NoError(t, err)
		require.Len(t, out.DispatchedRuns, 6)
		require.Len(t, out.CompletedRuns, 6)
		require.Equal(t, "max_shorts_reached", out.StoppedReason)
		require.True(t, out.LLMRestored)
		require.Equal(t, int32(1), pauseCalls.Load())
		require.Equal(t, int32(1), restoreCalls.Load())

		var snap BatchWindowStatusSnapshot
		encoded, qErr := env.QueryWorkflow(QueryBatchWindowStatus)
		require.NoError(t, qErr)
		require.NoError(t, encoded.Get(&snap))
		require.Equal(t, 6, snap.DispatchedCount)

		snap.DispatchedRuns[0] = "mutated"
		var snap2 BatchWindowStatusSnapshot
		encoded2, q2Err := env.QueryWorkflow(QueryBatchWindowStatus)
		require.NoError(t, q2Err)
		require.NoError(t, encoded2.Get(&snap2))
		require.Equal(t, "wf-1", snap2.DispatchedRuns[0])
	})

	t.Run("MidBatchCutoff", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 5, 25))
		var restoreCalls atomic.Int32
		var mu sync.Mutex
		polls := map[string]int{}

		bwMockLLM(env, nil, &restoreCalls, nil)
		bwMockRunState(env, polls, &mu, 2)
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalReadyForVideoWindow, mock.Anything).Return(nil)

		out, err := bwRun(t, env, GPUWindowBatchInput{
			Schedule: DefaultGPUWindowSchedule(), TargetWorkflows: []string{"wf-1", "wf-2"}, PollInterval: 3 * time.Minute,
		})
		require.NoError(t, err)
		require.Len(t, out.DispatchedRuns, 1)
		require.Equal(t, "cutoff_reached", out.StoppedReason)
		require.Equal(t, int32(1), restoreCalls.Load())
	})

	t.Run("UrgentAndSignalOrRestoreFailures", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 14, 0))
		bwMockLLM(env, nil, nil, nil)
		bwMockRunState(env, map[string]int{}, nil, 0)
		env.OnSignalExternalWorkflow(mock.Anything, "wf-bad", "", SignalReadyForVideoWindow, mock.Anything).Return(errors.New("signal err"))
		env.OnSignalExternalWorkflow(mock.Anything, "wf-ok", "", SignalReadyForVideoWindow, mock.Anything).Return(nil)

		out, err := bwRun(t, env, GPUWindowBatchInput{
			Schedule: DefaultGPUWindowSchedule(), UrgentOverride: true,
			TargetWorkflows: []string{"wf-bad", "wf-ok"}, PollInterval: time.Second,
		})
		require.NoError(t, err)
		require.Equal(t, []string{"wf-bad"}, out.FailedSignals)
		require.Equal(t, []string{"wf-ok"}, out.CompletedRuns)

		boomEnv := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 14, 0))
		bwMockLLM(boomEnv, nil, nil, errors.New("restore boom"))
		bwMockRunState(boomEnv, map[string]int{}, nil, 0)
		boomEnv.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalReadyForVideoWindow, mock.Anything).Return(nil)
		_, boomErr := bwRun(t, boomEnv, GPUWindowBatchInput{
			Schedule: DefaultGPUWindowSchedule(), UrgentOverride: true,
			TargetWorkflows: []string{"wf-ok"}, PollInterval: time.Second,
		})
		require.Error(t, boomErr)
	})
}

// TestBatchWindow_OutsideEmptyCancelAndRace covers the no-op exits (outside the window, empty
// ready queue), the schedule input guard, cancellation cleanup, and schedule concurrency.
// Pre: bwNewEnv/bwMockLLM/bwRun model the activity surface; MaxShorts 99 exceeds the hard cap.
// Post: skips dispatch nothing, the invalid schedule errors, a cancelled run still restores the
// LLM on a context unlinked from the cancelled one, and 16 racing goroutines agree on every answer.
func TestBatchWindow_OutsideEmptyCancelAndRace(t *testing.T) {
	t.Run("OutsideWindowSkipsEverything", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 14, 0))
		var pauses, restores atomic.Int32
		bwMockLLM(env, &pauses, &restores, nil)
		env.OnActivity(batchCPUActs.ListReadyForVideoRunsActivity, mock.Anything, mock.Anything).
			Return(ListReadyForVideoRunsOutput{WorkflowIDs: []string{"wf-1"}}, nil)
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalReadyForVideoWindow, mock.Anything).Return(nil)

		out, err := bwRun(t, env, GPUWindowBatchInput{
			Schedule: DefaultGPUWindowSchedule(), TargetWorkflows: []string{"wf-1", "wf-2"}, PollInterval: time.Second,
		})
		require.NoError(t, err)
		require.Empty(t, out.DispatchedRuns)
		require.Empty(t, out.CompletedRuns)
		require.Zero(t, pauses.Load())
		require.Zero(t, restores.Load())
		require.Contains(t, "before_window_start cutoff_reached", out.StoppedReason)
	})

	t.Run("EmptyQueueSkipsDispatch", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 0, 30))
		var pauses, restores atomic.Int32
		bwMockLLM(env, &pauses, &restores, nil)
		env.OnActivity(batchCPUActs.ListReadyForVideoRunsActivity, mock.Anything, mock.Anything).
			Return(ListReadyForVideoRunsOutput{WorkflowIDs: []string{}}, nil)
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalReadyForVideoWindow, mock.Anything).Return(nil)

		out, err := bwRun(t, env, GPUWindowBatchInput{Schedule: DefaultGPUWindowSchedule(), PollInterval: time.Second})
		require.NoError(t, err)
		require.Equal(t, "no_queued_runs", out.StoppedReason)
		require.Empty(t, out.DispatchedRuns)
		require.Empty(t, out.FailedSignals)
		require.Zero(t, pauses.Load())
		require.Zero(t, restores.Load())
	})

	t.Run("InvalidMaxShortsRejected", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 0, 30))
		bwMockLLM(env, nil, nil, nil)
		bad := DefaultGPUWindowSchedule()
		bad.MaxShorts = 99

		_, err := bwRun(t, env, GPUWindowBatchInput{
			Schedule: bad, TargetWorkflows: []string{"wf-1"}, PollInterval: time.Second,
		})
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrInvalidInput) || strings.Contains(err.Error(), ErrInvalidInput.Error()), "want ErrInvalidInput, got %v", err)
	})

	t.Run("CancelStillRestoresLLM", func(t *testing.T) {
		env := bwNewEnv(t, bwPT(t, 2026, time.March, 10, 0, 30))
		var pauses, restores atomic.Int32
		var cancelOnce sync.Once
		var restoreCanceled atomic.Bool
		env.OnActivity(batchGPUActs.PauseLLMActivity, mock.Anything).Return(func(_ context.Context) (PauseLLMOutput, error) {
			pauses.Add(1)
			return PauseLLMOutput{Mode: gpuexec.PauseModeSleepL2}, nil
		})
		env.OnActivity(batchGPUActs.RestoreLLMActivity, mock.Anything, mock.Anything).Return(func(ctx context.Context, _ RestoreLLMInput) error {
			restoreCanceled.Store(errors.Is(ctx.Err(), context.Canceled))
			restores.Add(1)
			return nil
		})
		env.OnActivity(batchCPUActs.GetRunStateActivity, mock.Anything, mock.Anything).Return(func(_ context.Context, in GetRunStateInput) (GetRunStateOutput, error) {
			cancelOnce.Do(env.CancelWorkflow)
			return GetRunStateOutput{WorkflowID: in.WorkflowID, State: db.RunStateRenderingVideo}, nil
		})
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalReadyForVideoWindow, mock.Anything).Return(nil)

		_, err := bwRun(t, env, GPUWindowBatchInput{
			Schedule: DefaultGPUWindowSchedule(), TargetWorkflows: []string{"wf-1"}, PollInterval: time.Second, RunWaitTimeout: time.Hour,
		})
		require.True(t, err == nil || strings.Contains(strings.ToLower(err.Error()), "cancel"), "unexpected workflow error: %v", err)
		require.Equal(t, int32(1), pauses.Load())
		require.Equal(t, int32(1), restores.Load())
		require.False(t, restoreCanceled.Load())
	})

	t.Run("ConcurrentScheduleChecks", func(t *testing.T) {
		sched := DefaultGPUWindowSchedule()
		start := bwPT(t, 2026, time.March, 10, 0, 30)
		wantCutoff, cErr := sched.CutoffTime(start)
		require.NoError(t, cErr)

		var wg sync.WaitGroup
		var allowed, denied, failed, mismatch, validated atomic.Int32
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				for n := 0; n < 32; n++ {
					ok, _, err := sched.CanDispatchNext(start.Add(time.Duration((i+n)%32)*time.Minute), 0, false)
					if err != nil {
						failed.Add(1)
					} else if ok {
						allowed.Add(1)
					} else {
						denied.Add(1)
					}
					if got, gErr := sched.CutoffTime(start); gErr != nil || !got.Equal(wantCutoff) {
						mismatch.Add(1)
					}
					if vErr := sched.Validate(); vErr == nil {
						validated.Add(1)
					}
				}
			}(i)
		}
		wg.Wait()

		require.Zero(t, failed.Load())
		require.Zero(t, mismatch.Load())
		require.Zero(t, denied.Load())
		require.Equal(t, int32(16*32), allowed.Load())
		require.Equal(t, int32(16*32), validated.Load())
	})
}
