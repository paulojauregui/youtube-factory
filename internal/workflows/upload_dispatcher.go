package workflows

import (
	"context"
	"fmt"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/youtube"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// QuotaDispatchStore is the consumer-side interface describing the persistence
// operations the upload dispatcher needs from the database layer. Declaring it
// here (rather than depending on the concrete *db.Store) keeps the dispatcher
// decoupled from storage details and keeps it unit-testable with fakes.
//
// Pre-conditions:
//   - Implementations must be safe for concurrent use by multiple goroutines.
//   - now must be the current wall-clock time used to decide eligibility.
//   - limit must be a positive integer.
//
// Post-conditions:
//   - SelectQuotaDeferredDRR returns at most limit candidates, ordered by the
//     store's deferral priority, and a nil error on success.
//   - On failure a non-nil error is returned and the returned slice is empty.
//   - No rows are mutated; this is a read-only selection.
type QuotaDispatchStore interface {
	// SelectQuotaDeferredDRR returns deferred demand-reduction requests that
	// became eligible at or before now, capped at limit rows.
	SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]db.DRRCandidate, error)
}

// Compile-time proof that the production store satisfies the consumer contract.
var _ QuotaDispatchStore = (*db.Store)(nil)

// dispatcherActs is the nil-typed receiver used for reflection-based Temporal
// activity registration and dispatch. Registering activities on a nil pointer
// lets the worker resolve method names without constructing the struct, since
// the real instance is supplied by the activity registry at execution time.
var dispatcherActs *DispatcherActivities

// DispatcherActivities groups the activities executed by the upload
// dispatcher workflow. It depends only on the QuotaDispatchStore consumer
// interface and the QuotaChecker abstraction so that both can be substituted in
// tests.
//
// Pre-conditions:
//   - Constructed via NewDispatcherActivities with non-nil dependencies.
//   - Fields are immutable after construction.
//
// Post-conditions:
//   - All exported methods are safe for concurrent invocation.
//   - Methods never mutate shared state; results are returned by value.
type DispatcherActivities struct {
	store QuotaDispatchStore
	quota QuotaChecker
}

// SelectQuotaDeferredInput carries the parameters for the deferred-candidate
// selection activity.
//
// Pre-conditions:
//   - Now is a valid instant in time.
//   - Limit is greater than zero when dispatched candidates are expected.
//
// Post-conditions:
//   - The struct is a plain data transfer object with no behavior.
type SelectQuotaDeferredInput struct {
	Now   time.Time `json:"now"`
	Limit int       `json:"limit"`
}

// SelectQuotaDeferredOutput returns the eligible deferred candidates together
// with the quota snapshot observed while selecting them.
//
// Pre-conditions:
//   - Populated only by DispatcherActivities.SelectQuotaDeferredActivity.
//
// Post-conditions:
//   - Candidates contains at most SelectQuotaDeferredInput.Limit entries.
//   - QuotaStatus reflects the quota state used to authorise dispatch.
type SelectQuotaDeferredOutput struct {
	Candidates  []db.DRRCandidate   `json:"candidates,omitempty"`
	QuotaStatus youtube.QuotaStatus `json:"quota_status"`
}

// NewDispatcherActivities builds a DispatcherActivities from its dependencies.
//
// Pre-conditions:
//   - store must not be nil.
//   - quota must not be nil.
//
// Post-conditions:
//   - On success a non-nil *DispatcherActivities holding the given
//     dependencies is returned with a nil error.
//   - On failure a nil receiver and ErrInvalidConfig are returned.
func NewDispatcherActivities(store QuotaDispatchStore, quota QuotaChecker) (*DispatcherActivities, error) {
	if err := requireDependency(store, "DispatcherActivities.Store"); err != nil {
		return nil, err
	}
	if err := requireDependency(quota, "DispatcherActivities.Quota"); err != nil {
		return nil, err
	}
	return &DispatcherActivities{store: store, quota: quota}, nil
}

// SelectQuotaDeferredActivity selects deferred dispatch candidates and reports
// the accompanying quota status. It is the single activity the dispatcher
// workflow uses to read state; all dispatch decisions happen in the workflow.
//
// Pre-conditions:
//   - ctx is a non-nil Temporal activity context.
//   - in.Limit is a positive cap on the number of returned candidates.
//   - The receiver's store and quota dependencies are non-nil.
//
// Post-conditions:
//   - On success, at most in.Limit candidates are returned along with the
//     current quota status, and the error is nil.
//   - On failure, the zero value output and a non-nil error are returned; no
//     partial results are surfaced.
//   - No dispatch signals are sent by this activity.
func (a *DispatcherActivities) SelectQuotaDeferredActivity(ctx context.Context, in SelectQuotaDeferredInput) (SelectQuotaDeferredOutput, error) {
	if in.Limit < 0 {
		return SelectQuotaDeferredOutput{}, temporal.NewNonRetryableApplicationError("limit must be non-negative", ErrTypeInvalidInput, ErrInvalidInput)
	}
	limit := in.Limit
	if limit == 0 {
		limit = DefaultDispatcherCandidateCap
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	qStatus, err := a.quota.Status(ctx)
	if err != nil {
		return SelectQuotaDeferredOutput{}, fmt.Errorf("workflows: quota status: %w", err)
	}
	candidates, err := a.store.SelectQuotaDeferredDRR(ctx, now, limit)
	if err != nil {
		return SelectQuotaDeferredOutput{}, fmt.Errorf("workflows: select quota deferred: %w", err)
	}
	return SelectQuotaDeferredOutput{Candidates: candidates, QuotaStatus: qStatus}, nil
}

// UploadDispatcherInput configures a single dispatcher workflow run.
//
// Pre-conditions:
//   - MaxDispatches, when non-zero, is a positive upper bound on signals sent.
//   - CandidateCap, when non-zero, is a positive upper bound on rows read.
//
// Post-conditions:
//   - Zero values mean "unbounded default" and are normalised by the workflow.
type UploadDispatcherInput struct {
	MaxDispatches int `json:"max_dispatches,omitempty"`
	CandidateCap  int `json:"candidate_cap,omitempty"`
}

// UploadDispatcherOutput reports the result of a dispatcher workflow run.
//
// Pre-conditions:
//   - Populated only by UploadDispatcherWorkflow.
//
// Post-conditions:
//   - DispatcherWorkflowID identifies the run that produced this result.
//   - Dispatched lists every entry for which a signal was accepted.
//   - FailedSignals lists identifiers whose signal dispatch errored.
//   - When SkippedReason is non-empty no signals were sent.
type UploadDispatcherOutput struct {
	DispatcherWorkflowID string              `json:"dispatcher_workflow_id"`
	UsageDatePT          string              `json:"usage_date_pt,omitempty"`
	RemainingQuotaSlots  int                 `json:"remaining_quota_slots"`
	Dispatched           []DispatchPlanEntry `json:"dispatched,omitempty"`
	FailedSignals        []string            `json:"failed_signals,omitempty"`
	SkippedReason        string              `json:"skipped_reason,omitempty"`
}

// UploadDispatcherWorkflow periodically drains deferred dispatch candidates by
// signalling per-upload child workflows, bounded by remaining daily quota.
//
// Pre-conditions:
//   - ctx is a non-nil Temporal workflow context.
//   - in.MaxDispatches and in.CandidateCap are either zero (default) or
//     positive.
//   - The dispatcher activity and quota checker are registered with the worker.
//
// Post-conditions:
//   - On success the error is nil and every entry in Dispatched corresponds to
//     an accepted DispatchQuotaSlotSignalPayload signal.
//   - RemainingQuotaSlots is never negative and never exceeds the day's quota.
//   - Entries whose signal dispatch failed appear only in FailedSignals.
//   - If no work was possible, SkippedReason explains why and Dispatched is
//     empty.
//   - On failure a non-nil error is returned alongside the zero value output.
func UploadDispatcherWorkflow(ctx workflow.Context, in UploadDispatcherInput) (UploadDispatcherOutput, error) {
	if in.MaxDispatches < 0 || in.CandidateCap < 0 {
		return UploadDispatcherOutput{}, temporal.NewNonRetryableApplicationError("max_dispatches and candidate_cap must be non-negative", ErrTypeInvalidInput, ErrInvalidInput)
	}
	maxDispatches := in.MaxDispatches
	if maxDispatches == 0 {
		maxDispatches = DefaultDispatcherMaxDispatches
	}
	candidateCap := in.CandidateCap
	if candidateCap == 0 {
		candidateCap = DefaultDispatcherCandidateCap
	}

	out := UploadDispatcherOutput{DispatcherWorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID}

	// The query handler must never hand out aliases into the live workflow
	// state: a caller mutating the returned slices (or the *time.Time values
	// behind them) would corrupt the deterministic record of this run.
	if err := workflow.SetQueryHandler(ctx, QueryUploadDispatcherStatus, func() (UploadDispatcherOutput, error) {
		return cloneUploadDispatcherOutput(out), nil
	}); err != nil {
		return out, fmt.Errorf("workflows: register dispatcher query: %w", err)
	}

	ao := workflow.ActivityOptions{
		TaskQueue:           TaskQueueCPU,
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts:        3,
			NonRetryableErrorTypes: []string{ErrTypeInvalidInput},
		},
	}
	actCtx := workflow.WithActivityOptions(ctx, ao)

	var selOut SelectQuotaDeferredOutput
	if err := workflow.ExecuteActivity(actCtx, dispatcherActs.SelectQuotaDeferredActivity, SelectQuotaDeferredInput{
		Now:   workflow.Now(ctx),
		Limit: candidateCap,
	}).Get(ctx, &selOut); err != nil {
		return out, err
	}

	out.UsageDatePT = selOut.QuotaStatus.UsageDateString
	out.RemainingQuotaSlots = selOut.QuotaStatus.RemainingUploadSlots

	effectiveLimit := maxDispatches
	if selOut.QuotaStatus.RemainingUploadSlots < effectiveLimit {
		effectiveLimit = selOut.QuotaStatus.RemainingUploadSlots
	}
	if effectiveLimit <= 0 {
		out.SkippedReason = "quota_exhausted"
		return out, nil
	}
	if len(selOut.Candidates) == 0 {
		out.SkippedReason = "no_deferred_runs"
		return out, nil
	}

	now := workflow.Now(ctx)
	plan, err := PlanDRRDispatches(selOut.Candidates, now, effectiveLimit)
	if err != nil {
		return out, err
	}
	if len(plan) == 0 {
		out.SkippedReason = "all_candidates_capped"
		return out, nil
	}

	for _, entry := range plan {
		sig := DispatchQuotaSlotSignalPayload{
			DispatcherWorkflowID: out.DispatcherWorkflowID,
			DispatchedAt:         now,
			ScheduledPublishAt:   entry.ScheduledPublishAt,
		}
		if err := workflow.SignalExternalWorkflow(ctx, entry.WorkflowID, "", SignalDispatchQuotaSlot, sig).Get(ctx, nil); err != nil {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			out.FailedSignals = append(out.FailedSignals, entry.WorkflowID)
			continue
		}
		out.Dispatched = append(out.Dispatched, entry)
	}
	return out, nil
}

// cloneUploadDispatcherOutput deep copies a dispatcher result so query callers
// cannot observe or mutate later progress of the running workflow.
//
// Pre-conditions: none; src may hold nil slices and nil scheduling pointers.
// Post-conditions: the returned value shares no backing array with src, and
// every non-nil ScheduledPublishAt is a pointer to a fresh copy.
func cloneUploadDispatcherOutput(src UploadDispatcherOutput) UploadDispatcherOutput {
	dst := src
	if src.Dispatched != nil {
		dst.Dispatched = make([]DispatchPlanEntry, len(src.Dispatched))
		for i, entry := range src.Dispatched {
			if entry.ScheduledPublishAt != nil {
				copied := *entry.ScheduledPublishAt
				entry.ScheduledPublishAt = &copied
			}
			dst.Dispatched[i] = entry
		}
	}
	if src.FailedSignals != nil {
		dst.FailedSignals = make([]string, len(src.FailedSignals))
		copy(dst.FailedSignals, src.FailedSignals)
	}
	return dst
}
