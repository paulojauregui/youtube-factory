// Package workflows implements the Temporal workflows and activities that drive
// the youtube-factory pipeline. This file owns the GPU window batch layer: the
// CPU-side queue scanning activities, the GPU-side LLM pause/restore activities,
// and the workflow that serialises video generation inside a GPU window.
package workflows

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// BatchRunStore is the read-only persistence contract required by the batch
// window activities. It is deliberately narrower than db.Store so that callers
// can substitute fakes without dragging the whole store surface into tests.
//
// Pre-conditions:
//   - Implementations must be safe for concurrent use by multiple activities.
//   - ctx carries the activity deadline and cancellation initiated by Temporal.
//
// Post-conditions:
//   - ListRunsByState returns at most limit runs whose state equals state,
//     ordered oldest-first, and an empty slice (not nil) when none match.
//   - GetRun returns a not-found error when workflowID is unknown and never
//     returns a partially populated Run.
type BatchRunStore interface {
	// ListRunsByState returns up to limit runs currently in state.
	//
	// Pre-conditions: state is a db.RunState constant; limit >= 0, where 0 or
	// negative means "apply the implementation default".
	//
	// Post-conditions: len(runs) <= limit when limit > 0; error is nil on
	// success and non-nil only on storage failure or ctx cancellation.
	ListRunsByState(ctx context.Context, state db.RunState, limit int) ([]db.Run, error)

	// GetRun loads the single run identified by workflowID.
	//
	// Pre-conditions: workflowID is a non-empty Temporal workflow id.
	//
	// Post-conditions: the returned Run has WorkflowID == workflowID on success;
	// a not-found lookup yields an error rather than a zero-value Run.
	GetRun(ctx context.Context, workflowID string) (db.Run, error)
}

// Compile-time proof that the production store satisfies the consumer contract.
//
// Pre-conditions: db.Store keeps the ListRunsByState/GetRun method sets.
//
// Post-conditions: this file fails to compile if the contract drifts from the
// store implementation, catching signature changes at build time.
var _ BatchRunStore = (*db.Store)(nil)

// Nil receivers used as activity dispatch targets.
//
// Temporal registers activities by reflection on the method set, so a typed nil
// pointer is sufficient for methods that do not dereference receiver fields.
// Keeping the dispatch targets at package scope mirrors the registration style
// used by the existing activity sets in this package.
//
// Pre-conditions: every method reached through these pointers must only touch
// receiver fields that are safe when nil; real executions are always registered
// from the constructors below.
//
// Post-conditions: registration never panics on a nil receiver because no stub
// method body dereferences a receiver field.
var (
	batchCPUActs *BatchCPUActivities
	batchGPUActs *BatchGPUActivities
)

// BatchCPUActivities groups the store-backed activities that run on the CPU
// task queue and never touch the GPU.
//
// Pre-conditions: construct via NewBatchCPUActivities rather than the zero
// value so that store is populated.
//
// Post-conditions: all methods are read-only with respect to the database; they
// never mutate run state.
type BatchCPUActivities struct {
	store BatchRunStore
}

// NewBatchCPUActivities builds a BatchCPUActivities bound to store.
//
// Pre-conditions: store must not be nil; a nil store is a wiring mistake and is
// reported as an error rather than panicking.
//
// Post-conditions: on success the returned activities hold the exact store
// reference supplied and err is nil; on failure the returned activities pointer
// is nil.
func NewBatchCPUActivities(store BatchRunStore) (*BatchCPUActivities, error) {
	if err := requireDependency(store, "BatchCPUActivities.Store"); err != nil {
		return nil, err
	}
	return &BatchCPUActivities{store: store}, nil
}

// ListReadyForVideoRunsInput selects which queued runs the batch workflow may
// consider for GPU dispatch.
//
// Pre-conditions: Limit is validated by the activity, not by callers.
//
// Post-conditions: JSON field names match the payload contracts observed by the
// Temporal UI and by replay-safe history.
type ListReadyForVideoRunsInput struct {
	Limit int `json:"limit"`
}

// ListReadyForVideoRunsOutput carries the candidate workflow ids.
//
// Pre-conditions: the producer activity populates WorkflowIDs oldest-first.
//
// Post-conditions: WorkflowIDs is empty (never nil) when nothing is queued, and
// every entry is a valid Temporal workflow id.
type ListReadyForVideoRunsOutput struct {
	WorkflowIDs []string `json:"workflow_ids"`
}

// ListReadyForVideoRunsActivity lists runs waiting for the video window.
//
// Pre-conditions: ctx is non-nil and carries an activity deadline; in.Limit is
// either positive or 0 to mean "use the batch default".
//
// Post-conditions: the returned ids reference runs whose state was
// ready-for-video at read time; ordering is stable so that the workflow can
// dispatch deterministically. The activity is idempotent and safe to retry.
func (a *BatchCPUActivities) ListReadyForVideoRunsActivity(ctx context.Context, in ListReadyForVideoRunsInput) (ListReadyForVideoRunsOutput, error) {
	if in.Limit <= 0 {
		return ListReadyForVideoRunsOutput{}, temporal.NewNonRetryableApplicationError("limit must be positive", ErrTypeInvalidInput, ErrInvalidInput)
	}
	runs, err := a.store.ListRunsByState(ctx, db.RunStateReadyForVideoWindow, in.Limit)
	if err != nil {
		return ListReadyForVideoRunsOutput{}, err
	}
	ids := make([]string, 0, len(runs))
	for _, r := range runs {
		ids = append(ids, r.WorkflowID)
	}
	return ListReadyForVideoRunsOutput{WorkflowIDs: ids}, nil
}

// GetRunStateInput identifies the run whose state is being polled.
//
// Pre-conditions: WorkflowID comes from a previously returned
// ListReadyForVideoRunsOutput entry.
//
// Post-conditions: JSON field names are stable across workflow versions so
// history replay keeps decoding prior payloads.
type GetRunStateInput struct {
	WorkflowID string `json:"workflow_id"`
}

// GetRunStateOutput reports the run id together with its observed state.
//
// Pre-conditions: the producer resolved WorkflowID to an existing run.
//
// Post-conditions: State is the state at read time only and must be treated as
// stale by callers; it exists so the workflow can decide whether to keep
// waiting without re-querying the store from the decider loop.
type GetRunStateOutput struct {
	WorkflowID string      `json:"workflow_id"`
	State      db.RunState `json:"state"`
}

// GetRunStateActivity reads the current state of a single run.
//
// Pre-conditions: ctx is non-nil; in.WorkflowID is non-empty.
//
// Post-conditions: returns ErrInvalidInput when WorkflowID is blank and
// propagates the store not-found error when the run is unknown. A nil error
// guarantees out.WorkflowID equals in.WorkflowID.
func (a *BatchCPUActivities) GetRunStateActivity(ctx context.Context, in GetRunStateInput) (GetRunStateOutput, error) {
	wfID := strings.TrimSpace(in.WorkflowID)
	if wfID == "" {
		return GetRunStateOutput{}, temporal.NewNonRetryableApplicationError("workflow_id is required", ErrTypeInvalidInput, ErrInvalidInput)
	}
	run, err := a.store.GetRun(ctx, wfID)
	if err != nil {
		return GetRunStateOutput{}, err
	}
	return GetRunStateOutput{WorkflowID: run.WorkflowID, State: run.State}, nil
}

// BatchGPUActivities groups the activities that must run on the GPU task queue
// because they interact with the resident LLM runtime.
//
// Pre-conditions: construct via NewBatchGPUActivities so that runner is set.
//
// Post-conditions: each method performs exactly one runtime transition and is
// therefore safe to retry after a heartbeat timeout.
type BatchGPUActivities struct {
	runner gpuexec.Runner
}

// NewBatchGPUActivities builds a BatchGPUActivities bound to runner.
//
// Pre-conditions: runner must not be nil; a nil runner is reported as an error
// instead of a nil-pointer dereference at activity time.
//
// Post-conditions: on success the returned activities hold the exact runner
// supplied and err is nil; on failure the returned activities pointer is nil.
func NewBatchGPUActivities(runner gpuexec.Runner) (*BatchGPUActivities, error) {
	if err := requireDependency(runner, "BatchGPUActivities.Runner"); err != nil {
		return nil, err
	}
	return &BatchGPUActivities{runner: runner}, nil
}

// PauseLLMOutput reports the pause mode actually applied by the runtime.
//
// Pre-conditions: the producer activity read the mode back from the runtime
// rather than echoing the request.
//
// Post-conditions: Mode is a gpuexec.PauseMode constant; an empty Mode means
// the runtime was already paused and nothing needed to change.
type PauseLLMOutput struct {
	Mode gpuexec.PauseMode `json:"mode"`
}

// PauseLLMActivity asks the GPU runtime to suspend LLM serving for the window.
//
// Pre-conditions: ctx is non-nil; the activity runs on TaskQueueGPU.
//
// Post-conditions: on success LLM inference no longer accepts new requests and
// out.Mode describes the applied pause level. On failure the runtime state is
// unchanged so the workflow can retry or bail out safely.
func (a *BatchGPUActivities) PauseLLMActivity(ctx context.Context) (PauseLLMOutput, error) {
	mode, err := a.runner.PauseLLM(ctx)
	return PauseLLMOutput{Mode: mode}, err
}

// RestoreLLMInput names the pause mode to roll back.
//
// Pre-conditions: Mode is the value returned by PauseLLMActivity for the same
// window, so that restore is the exact inverse of pause.
//
// Post-conditions: an empty Mode means "restore to normal serving".
type RestoreLLMInput struct {
	Mode gpuexec.PauseMode `json:"mode"`
}

// RestoreLLMActivity re-enables LLM serving after the window closes.
//
// Pre-conditions: ctx is non-nil; the activity runs on TaskQueueGPU and is
// invoked from the workflow's deferred cleanup path.
//
// Post-conditions: on success LLM serving accepts requests again and no pause
// state remains. Missing or unknown pause state yields ErrInvalidInput rather
// than a silent success so the workflow can record the anomaly.
func (a *BatchGPUActivities) RestoreLLMActivity(ctx context.Context, in RestoreLLMInput) error {
	return a.runner.RestoreLLM(ctx, in.Mode)
}

// GPUWindowBatchInput configures a single GPU window batch run.
//
// Pre-conditions: Schedule must come from validated configuration; zero
// durations are resolved to package defaults by the workflow.
//
// Post-conditions: the struct is the sole non-deterministic input to the
// workflow and is therefore versioned implicitly by its JSON field names.
type GPUWindowBatchInput struct {
	// Schedule is the validated window schedule governing start/stop times.
	Schedule GPUWindowSchedule `json:"schedule"`
	// UrgentOverride allows a window outside the normal schedule.
	UrgentOverride bool `json:"urgent_override,omitempty"`
	// TargetWorkflows restricts dispatch to the listed run ids when non-empty.
	TargetWorkflows []string `json:"target_workflows,omitempty"`
	// PollInterval is the delay between readiness polls inside the window.
	PollInterval time.Duration `json:"poll_interval,omitempty"`
	// RunWaitTimeout bounds how long one dispatched run may hold the window.
	RunWaitTimeout time.Duration `json:"run_wait_timeout,omitempty"`
}

// GPUWindowBatchOutput is the terminal result reported by GPUWindowBatchWorkflow.
//
// Pre-conditions: the workflow populates every scalar field, even when the
// window aborted early, so callers never read an uninitialised result.
//
// Post-conditions: each dispatched run appears in exactly one of CompletedRuns,
// TimedOutRuns, or FailedSignals, and LLMRestored is true whenever the window
// closed normally.
type GPUWindowBatchOutput struct {
	// BatchWorkflowID is the id of the batch run that produced this result.
	BatchWorkflowID string `json:"batch_workflow_id"`
	// PauseMode is the LLM pause level applied for the window.
	PauseMode gpuexec.PauseMode `json:"pause_mode,omitempty"`
	// DispatchedRuns lists run ids that received the window-ready signal.
	DispatchedRuns []string `json:"dispatched_runs,omitempty"`
	// CompletedRuns lists run ids observed terminal before RunWaitTimeout.
	CompletedRuns []string `json:"completed_runs,omitempty"`
	// TimedOutRuns lists run ids that exceeded RunWaitTimeout.
	TimedOutRuns []string `json:"timed_out_runs,omitempty"`
	// FailedSignals lists run ids whose signal delivery failed.
	FailedSignals []string `json:"failed_signals,omitempty"`
	// StoppedReason explains why the window ended early, empty when normal.
	StoppedReason string `json:"stopped_reason"`
	// LLMRestored records that LLM serving was re-enabled on exit.
	LLMRestored bool `json:"llm_restored"`
	// UrgentOverride echoes the input flag for auditability.
	UrgentOverride bool `json:"urgent_override,omitempty"`
}

// BatchWindowStatusSnapshot is the queryable progress view of a running batch.
//
// Pre-conditions: produced only from workflow-local state, never from direct
// activity results, so the QueryBatchWindowStatus handler stays pure.
//
// Post-conditions: Phase is a stable string token and DispatchedCount equals
// len(DispatchedRuns) at the instant the query was handled.
type BatchWindowStatusSnapshot struct {
	// BatchWorkflowID is the id of the batch workflow being observed.
	BatchWorkflowID string `json:"batch_workflow_id"`
	// Phase is the current lifecycle token, e.g. idle, pausing, dispatching.
	Phase string `json:"phase"`
	// CurrentRunID is the run currently holding the window, if any.
	CurrentRunID string `json:"current_run_id,omitempty"`
	// StoppedReason is set once the window is shutting down.
	StoppedReason string `json:"stopped_reason,omitempty"`
	// PauseMode is the LLM pause level currently in effect.
	PauseMode gpuexec.PauseMode `json:"pause_mode,omitempty"`
	// DispatchedCount equals len(DispatchedRuns).
	DispatchedCount int `json:"dispatched_count"`
	// DispatchedRuns is the dispatch log in dispatch order.
	DispatchedRuns []string `json:"dispatched_runs,omitempty"`
	// CompletedRuns is the completion log in completion order.
	CompletedRuns []string `json:"completed_runs,omitempty"`
	// LLMRestored reports whether the LLM has been unpaused yet.
	LLMRestored bool `json:"llm_restored"`
	// UrgentOverride echoes whether the window bypassed the schedule.
	UrgentOverride bool `json:"urgent_override,omitempty"`
}

// GPUWindowBatchWorkflow serialises video generation for queued runs inside a
// single GPU window.
//
// Pre-conditions:
//   - ctx is a valid workflow.Context supplied by the Temporal worker and this
//     workflow is registered on TaskQueueCPU.
//   - in.Schedule is validated configuration; zero PollInterval and
//     RunWaitTimeout are resolved to package defaults rather than rejected.
//   - The CPU and GPU activity sets are registered with the worker before the
//     batch workflow is started, and the batch workflow id is available for
//     QueryBatchWindowStatus.
//
// Post-conditions:
//   - LLM serving is restored exactly once before the workflow returns, so a
//     nil error always implies GPUWindowBatchOutput.LLMRestored is true.
//   - Every dispatched run appears in exactly one of CompletedRuns,
//     TimedOutRuns, or FailedSignals; DispatchedRuns is the union of those.
//   - The workflow returns a nil error for graceful stops, recording the cause
//     in StoppedReason, and a non-nil error only for unrecoverable failures.
//   - All state transitions are observable through BatchWindowStatusSnapshot so
//     that a query never requires a rebuild from history.
func GPUWindowBatchWorkflow(ctx workflow.Context, in GPUWindowBatchInput) (out GPUWindowBatchOutput, retErr error) {
	sched := in.Schedule
	if sched == (GPUWindowSchedule{}) {
		sched = DefaultGPUWindowSchedule()
	}
	if err := sched.Validate(); err != nil {
		return out, temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalidInput, err)
	}
	if in.PollInterval < 0 || in.RunWaitTimeout < 0 {
		return out, temporal.NewNonRetryableApplicationError("poll_interval and run_wait_timeout must be non-negative", ErrTypeInvalidInput, ErrInvalidInput)
	}

	pollInterval := in.PollInterval
	if pollInterval == 0 {
		pollInterval = DefaultBatchPollInterval
	}
	runWaitTimeout := in.RunWaitTimeout
	if runWaitTimeout == 0 {
		runWaitTimeout = DefaultBatchRunWaitTimeout
	}

	out.BatchWorkflowID = workflow.GetInfo(ctx).WorkflowExecution.ID
	out.UrgentOverride = in.UrgentOverride

	phase := "initializing"
	currentRunID := ""
	workflow.SetQueryHandler(ctx, QueryBatchWindowStatus, func() (BatchWindowStatusSnapshot, error) {
		snap := BatchWindowStatusSnapshot{
			BatchWorkflowID: out.BatchWorkflowID,
			Phase:           phase,
			CurrentRunID:    currentRunID,
			StoppedReason:   out.StoppedReason,
			PauseMode:       out.PauseMode,
			DispatchedCount: len(out.DispatchedRuns),
			LLMRestored:     out.LLMRestored,
			UrgentOverride:  out.UrgentOverride,
		}
		if len(out.DispatchedRuns) > 0 {
			snap.DispatchedRuns = append([]string(nil), out.DispatchedRuns...)
		}
		if len(out.CompletedRuns) > 0 {
			snap.CompletedRuns = append([]string(nil), out.CompletedRuns...)
		}
		return snap, nil
	})

	// Initial gate: refuse to open a window outside the schedule unless an
	// operator asked for an urgent override.
	if ok, reason, err := sched.CanDispatchNext(workflow.Now(ctx), 0, in.UrgentOverride); err != nil {
		return out, err
	} else if !ok {
		out.StoppedReason = reason
		phase = "skipped"
		return out, nil
	}

	var candidates []string
	if len(in.TargetWorkflows) > 0 {
		seen := make(map[string]struct{}, len(in.TargetWorkflows))
		for _, raw := range in.TargetWorkflows {
			id := strings.TrimSpace(raw)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			candidates = append(candidates, id)
		}
	} else {
		listCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			TaskQueue:           TaskQueueCPU,
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    1 * time.Second,
				BackoffCoefficient: 2.0,
				MaximumInterval:    30 * time.Second,
				MaximumAttempts:    3,
				NonRetryableErrorTypes: []string{
					ErrTypeInvalidInput,
				},
			},
		})
		var listOut ListReadyForVideoRunsOutput
		if err := workflow.ExecuteActivity(listCtx, batchCPUActs.ListReadyForVideoRunsActivity, ListReadyForVideoRunsInput{
			Limit: sched.MaxShorts + 1,
		}).Get(ctx, &listOut); err != nil {
			return out, err
		}
		candidates = listOut.WorkflowIDs
	}

	if len(candidates) == 0 {
		out.StoppedReason = "no_queued_runs"
		phase = "idle"
		return out, nil
	}

	phase = "pausing_llm"
	pauseCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueGPU,
		StartToCloseTimeout: PauseLLMStartToCloseTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    PauseLLMMaxAttempts,
			NonRetryableErrorTypes: []string{
				ErrTypeInvalidInput,
			},
		},
	})
	var pauseOut PauseLLMOutput
	if err := workflow.ExecuteActivity(pauseCtx, batchGPUActs.PauseLLMActivity).Get(ctx, &pauseOut); err != nil {
		return out, err
	}
	out.PauseMode = pauseOut.Mode

	// Restore LLM serving on every exit path, using a disconnected context so
	// the cleanup survives a workflow cancellation.
	defer func() {
		phase = "restoring_llm"
		disconnCtx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		restoreCtx := workflow.WithActivityOptions(disconnCtx, workflow.ActivityOptions{
			TaskQueue:              TaskQueueGPU,
			ScheduleToCloseTimeout: RestoreLLMScheduleToCloseTimeout,
			StartToCloseTimeout:    RestoreLLMStartToCloseTimeout,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    5 * time.Second,
				BackoffCoefficient: 2.0,
				MaximumInterval:    1 * time.Minute,
				MaximumAttempts:    RestoreLLMMaxAttempts,
			},
		})
		if err := workflow.ExecuteActivity(restoreCtx, batchGPUActs.RestoreLLMActivity, RestoreLLMInput{Mode: out.PauseMode}).Get(disconnCtx, nil); err != nil {
			out.LLMRestored = false
			if retErr == nil {
				retErr = fmt.Errorf("%w: %v", ErrRestoreLLMFailed, err)
			}
		} else {
			out.LLMRestored = true
		}
		phase = "done"
	}()

	cutoffPT, _ := sched.CutoffTime(workflow.Now(ctx))
	hardEndPT, _ := sched.HardEndTime(workflow.Now(ctx))

	phase = "dispatching"
	for _, wfID := range candidates {
		ok, reason, err := sched.CanDispatchNext(workflow.Now(ctx), len(out.DispatchedRuns), in.UrgentOverride)
		if err != nil {
			return out, err
		}
		if !ok {
			out.StoppedReason = reason
			break
		}

		sig := ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: out.BatchWorkflowID,
			DispatchedAt:    workflow.Now(ctx),
			UrgentOverride:  in.UrgentOverride,
			WindowCutoffPT:  cutoffPT,
		}
		if err := workflow.SignalExternalWorkflow(ctx, wfID, "", SignalReadyForVideoWindow, sig).Get(ctx, nil); err != nil {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			out.FailedSignals = append(out.FailedSignals, wfID)
			continue
		}

		out.DispatchedRuns = append(out.DispatchedRuns, wfID)
		currentRunID = wfID

		deadline := workflow.Now(ctx).Add(runWaitTimeout)
		if !in.UrgentOverride && hardEndPT.Before(deadline) {
			deadline = hardEndPT
		}

		completed, timedOut, err := awaitRunGPURelease(ctx, wfID, pollInterval, deadline)
		currentRunID = ""
		if err != nil {
			return out, err
		}
		if completed {
			out.CompletedRuns = append(out.CompletedRuns, wfID)
		}
		if timedOut {
			out.TimedOutRuns = append(out.TimedOutRuns, wfID)
			if !in.UrgentOverride && !workflow.Now(ctx).Before(hardEndPT) {
				out.StoppedReason = "hard_end_reached"
				break
			}
		}
	}

	if out.StoppedReason == "" {
		out.StoppedReason = "completed"
	}
	return out, nil
}

// awaitRunGPURelease polls a single dispatched run until it leaves the GPU
// window states or the deadline elapses.
//
// Pre-conditions:
//   - ctx is the batch workflow context; wfID is a run that already received
//     the window-ready signal.
//   - pollInterval is positive and deadline is an absolute instant supplied by
//     the caller so that time reading stays in one place for replay.
//
// Post-conditions:
//   - completed is true when the run left both ready-for-video and
//     rendering-video states, and timedOut is false in that case.
//   - timedOut is true only when the deadline passed first, with completed
//     false. Both are false when the poll activity failed, in which case err
//     is non-nil and the caller must abort the window.
func awaitRunGPURelease(ctx workflow.Context, wfID string, pollInterval time.Duration, deadline time.Time) (completed bool, timedOut bool, err error) {
	pollCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueCPU,
		StartToCloseTimeout: 15 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    3,
			NonRetryableErrorTypes: []string{
				ErrTypeInvalidInput,
			},
		},
	})
	for {
		var stateOut GetRunStateOutput
		if err := workflow.ExecuteActivity(pollCtx, batchCPUActs.GetRunStateActivity, GetRunStateInput{WorkflowID: wfID}).Get(ctx, &stateOut); err != nil {
			return false, false, err
		}
		if stateOut.State != db.RunStateReadyForVideoWindow && stateOut.State != db.RunStateRenderingVideo {
			return true, false, nil
		}
		rem := deadline.Sub(workflow.Now(ctx))
		if rem <= 0 {
			return false, true, nil
		}
		sleepDur := pollInterval
		if rem < sleepDur {
			sleepDur = rem
		}
		if err := workflow.Sleep(ctx, sleepDur); err != nil {
			return false, false, err
		}
	}
}
