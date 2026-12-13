package workflows

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

var _ QuotaDispatchStore = (*fakeQuotaDispatchStore)(nil)
var _ QuotaChecker = (*fakeDispatchQuotaChecker)(nil)

// fakeQuotaDispatchStore replays canned deferred candidates and records the last call.
// Pre-conditions: candidates and err are populated before use. Post-conditions: calls and
// lastLimit reflect the latest call and results never alias the canned slice.
type fakeQuotaDispatchStore struct {
	mu         sync.Mutex
	candidates []db.DRRCandidate
	err        error
	calls      int
	lastLimit  int
}

// SelectQuotaDeferredDRR returns at most limit candidates, or err when configured.
// Pre-conditions: ctx is non-nil and limit caps the rows. Post-conditions: calls grows by one.
func (f *fakeQuotaDispatchStore) SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]db.DRRCandidate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastLimit = limit
	if f.err != nil {
		return nil, f.err
	}
	out := append([]db.DRRCandidate(nil), f.candidates...)
	if limit >= 0 && limit < len(out) {
		out = out[:limit]
	}
	return out, nil
}

// fakeDispatchQuotaChecker answers every QuotaChecker method from one canned status.
// Pre-conditions: status and err are populated before use. Post-conditions: reads are
// serialised by mu and no ledger state is mutated.
type fakeDispatchQuotaChecker struct {
	mu     sync.Mutex
	status youtube.QuotaStatus
	err    error
}

func (f *fakeDispatchQuotaChecker) snapshot() (youtube.QuotaStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status, f.err
}

// CanUpload reports whether one more upload fits the remaining units.
func (f *fakeDispatchQuotaChecker) CanUpload(context.Context, bool) (bool, youtube.QuotaStatus, error) {
	s, err := f.snapshot()
	return s.UnitsRemaining >= s.UploadCost, s, err
}

// ReserveUpload replays the canned post-reservation status.
func (f *fakeDispatchQuotaChecker) ReserveUpload(context.Context, bool) (youtube.QuotaStatus, error) {
	return f.snapshot()
}

// RecordExternalQuotaExhaustion replays the canned reconciled status.
func (f *fakeDispatchQuotaChecker) RecordExternalQuotaExhaustion(context.Context) (youtube.QuotaStatus, error) {
	return f.snapshot()
}

// Status replays the canned ledger snapshot.
func (f *fakeDispatchQuotaChecker) Status(context.Context) (youtube.QuotaStatus, error) {
	return f.snapshot()
}

// dispCand builds a candidate with planner-safe defaults (MaxDailyUploads 5, rank 1).
// Pre-conditions: id is non-empty; wave and recent7D feed the DRR fairness ratio.
func dispCand(id string, channelID int64, weight, recent7D, wave, reserved, cadence int) db.DRRCandidate {
	return db.DRRCandidate{
		WorkflowID: id, ChannelID: channelID, ChannelSlug: "chan-" + id,
		PriorityWeight: weight, ReservedDailySlots: reserved, MaxDailyUploads: 5,
		PublishCadenceHours: cadence, Recent7DUploads: recent7D, SlotWave: wave,
		PriorityRank: 1, StartedAt: time.Date(2026, time.June, 3, 9, 0, 0, 0, time.UTC),
	}
}

// planIDs plans candidates and asserts the emitted workflow IDs match want in order.
// Pre-conditions: cands, now and max are valid planner inputs. Post-conditions: err is nil.
func planIDs(t *testing.T, want []string, cands []db.DRRCandidate, now time.Time, max int) []DispatchPlanEntry {
	t.Helper()
	plan, err := PlanDRRDispatches(cands, now, max)
	require.NoError(t, err)
	ids := make([]string, 0, len(plan))
	for _, e := range plan {
		ids = append(ids, e.WorkflowID)
	}
	require.Equal(t, want, ids)
	return plan
}

func TestUploadDispatcher_PlanDRRAndBoundaries(t *testing.T) {
	now := time.Date(2026, time.June, 3, 14, 0, 0, 0, time.UTC)
	t.Run("invalid arguments and empty plans", func(t *testing.T) {
		cands := []db.DRRCandidate{dispCand("wf-b", 2, 6, 1, 1, 0, 0), dispCand("wf-a", 1, 10, 1, 1, 0, 0)}
		before := append([]db.DRRCandidate(nil), cands...)
		plan, err := PlanDRRDispatches(cands, now, -1)
		require.ErrorIs(t, err, ErrInvalidInput)
		require.Nil(t, plan)
		plan, err = PlanDRRDispatches(cands, time.Time{}, 3)
		require.ErrorIs(t, err, ErrInvalidInput)
		require.Nil(t, plan)
		plan, err = PlanDRRDispatches(nil, now, 3)
		require.NoError(t, err)
		require.Empty(t, plan)
		plan, err = PlanDRRDispatches(cands, now, 0)
		require.NoError(t, err)
		require.Empty(t, plan)
		require.Equal(t, before, cands, "planner must not reorder or mutate the caller slice")
	})
	t.Run("slot wave beyond daily cap is dropped", func(t *testing.T) {
		over := dispCand("wf-over", 1, 100, 0, 6, 0, 0)
		keep := dispCand("wf-keep", 2, 1, 0, 5, 0, 0)
		planIDs(t, []string{"wf-keep"}, []db.DRRCandidate{over, keep}, now, 5)
	})
	t.Run("reserved slots outrank higher drr", func(t *testing.T) {
		reserved := dispCand("wf-reserved", 1, 1, 0, 1, 2, 0)
		busy := dispCand("wf-busy", 2, 100, 0, 1, 0, 0)
		plan := planIDs(t, []string{"wf-reserved", "wf-busy"}, []db.DRRCandidate{busy, reserved}, now, 5)
		require.Equal(t, 1, plan[0].PriorityRank, "planner must emit the candidate priority rank")
	})
	t.Run("drr ratio and tie-breaks", func(t *testing.T) {
		top := dispCand("wf-top", 1, 10, 1, 1, 0, 0)
		lowRank := dispCand("wf-low-rank", 2, 6, 1, 1, 0, 0)
		lowRank.PriorityRank = 9
		highRank := dispCand("wf-high-rank", 3, 6, 1, 1, 0, 0)
		highRank.PriorityRank = 2
		earlier := dispCand("wf-earlier", 4, 6, 1, 1, 0, 0)
		earlier.StartedAt = earlier.StartedAt.Add(-time.Hour)
		planIDs(t, []string{"wf-top", "wf-earlier", "wf-aaa", "wf-zzz", "wf-high-rank", "wf-low-rank"},
			[]db.DRRCandidate{lowRank, highRank, dispCand("wf-zzz", 5, 6, 1, 1, 0, 0), top, dispCand("wf-aaa", 6, 6, 1, 1, 0, 0), earlier}, now, 6)
	})
	t.Run("per channel cadence spacing", func(t *testing.T) {
		chanA, chanB, chanC := dispCand("ch-a", 7, 5, 0, 1, 0, 3), dispCand("ch-b", 7, 5, 0, 1, 0, 3), dispCand("ch-c", 7, 5, 0, 1, 0, 3)
		plan := planIDs(t, []string{"ch-a", "ch-b", "ch-c"}, []db.DRRCandidate{chanC, chanB, chanA}, now, 3)
		require.Nil(t, plan[0].ScheduledPublishAt)
		require.NotNil(t, plan[1].ScheduledPublishAt)
		require.True(t, plan[1].ScheduledPublishAt.Equal(now.UTC().Add(3*time.Hour)))
		require.NotNil(t, plan[2].ScheduledPublishAt)
		require.True(t, plan[2].ScheduledPublishAt.Equal(now.UTC().Add(6*time.Hour)))
		def := planIDs(t, []string{"zc-a", "zc-b"}, []db.DRRCandidate{dispCand("zc-b", 8, 5, 0, 1, 0, -4), dispCand("zc-a", 8, 5, 0, 1, 0, 0)}, now, 2)
		require.Nil(t, def[0].ScheduledPublishAt)
		require.True(t, def[1].ScheduledPublishAt.Equal(now.UTC().Add(6*time.Hour)), "cadence <= 0 must default to 6h")
	})
}

func TestUploadDispatcher_ActivityValidationAndUnits(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, time.June, 3, 14, 0, 0, 0, time.UTC)
	store := &fakeQuotaDispatchStore{candidates: []db.DRRCandidate{dispCand("wf-1", 3, 10, 1, 1, 0, 6)}}
	quota := &fakeDispatchQuotaChecker{status: youtube.QuotaStatus{
		UsageDateString: "2026-06-03", DailyLimit: 6000, UploadCost: 1601,
		UnitsConsumed: 1601, UnitsRemaining: 4399, UploadsCount: 1, RemainingUploadSlots: 2,
	}}
	_, err := NewDispatcherActivities(nil, quota)
	require.ErrorIs(t, err, ErrInvalidConfig)
	_, err = NewDispatcherActivities(store, nil)
	require.ErrorIs(t, err, ErrInvalidConfig)
	acts, err := NewDispatcherActivities(store, quota)
	require.NoError(t, err)
	require.NotNil(t, acts)
	_, err = acts.SelectQuotaDeferredActivity(ctx, SelectQuotaDeferredInput{Now: now, Limit: -1})
	requireAppErrInvalidInput(t, err)
	out, err := acts.SelectQuotaDeferredActivity(ctx, SelectQuotaDeferredInput{Now: now, Limit: 0})
	require.NoError(t, err)
	require.Equal(t, 1, store.calls)
	require.Equal(t, DefaultDispatcherCandidateCap, store.lastLimit)
	require.Equal(t, 50, DefaultDispatcherCandidateCap)
	require.Len(t, out.Candidates, 1)
	require.Equal(t, "wf-1", out.Candidates[0].WorkflowID)
	require.Equal(t, "2026-06-03", out.QuotaStatus.UsageDateString)
	require.Equal(t, 4399, out.QuotaStatus.UnitsRemaining)
	require.Equal(t, 2, out.QuotaStatus.RemainingUploadSlots)
}

// udNewEnv builds a deterministic Temporal environment whose wall clock starts at now.
// Pre: now is a non-zero instant shared with the expectations of the calling subtest.
// Post: the dispatcher workflow and the DispatcherActivities receiver are registered, so
// OnActivity/OnSignalExternalWorkflow mocks and QueryWorkflow are usable on the result.
func udNewEnv(t *testing.T, now time.Time) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetStartTime(now)
	env.RegisterWorkflow(UploadDispatcherWorkflow)
	env.RegisterActivity(&DispatcherActivities{})
	return env
}

// TestUploadDispatcher_WorkflowQuotaCadenceFailureAndRace drives UploadDispatcherWorkflow
// over a mocked runtime to pin input validation, quota/candidate skips, the remaining-slot
// cap, per-channel cadence spacing in the signal payload, query snapshot isolation, partial
// signal failure accounting and planner/activity concurrency safety.
// Pre: every subtest registers its own selection and signal mocks before executing.
// Post: skipped runs report a reason and dispatch nothing; accepted runs appear in
// Dispatched only, failed ones only in FailedSignals; the race subtest must stay clean under -race.
func TestUploadDispatcher_WorkflowQuotaCadenceFailureAndRace(t *testing.T) {
	now := time.Date(2026, time.June, 3, 14, 0, 0, 0, time.UTC)

	// mockSelect answers the deferred-selection activity with slots remaining and cands.
	// Pre: env has not executed yet. Post: the activity returns a copy of cands each call.
	mockSelect := func(env *testsuite.TestWorkflowEnvironment, slots int, cands []db.DRRCandidate) {
		env.OnActivity(dispatcherActs.SelectQuotaDeferredActivity, mock.Anything, mock.Anything).Return(
			func(_ context.Context, _ SelectQuotaDeferredInput) (SelectQuotaDeferredOutput, error) {
				return SelectQuotaDeferredOutput{
					Candidates: append([]db.DRRCandidate(nil), cands...),
					QuotaStatus: youtube.QuotaStatus{
						UsageDateString: "2026-06-03", DailyLimit: 6000, UploadCost: 1601,
						UnitsRemaining: slots * 1601, RemainingUploadSlots: slots,
					},
				}, nil
			})
	}
	// runUD executes the dispatcher and harvests its result; out is only populated on success.
	runUD := func(env *testsuite.TestWorkflowEnvironment, in UploadDispatcherInput) (UploadDispatcherOutput, error) {
		env.ExecuteWorkflow(UploadDispatcherWorkflow, in)
		var out UploadDispatcherOutput
		if err := env.GetWorkflowError(); err != nil {
			return out, err
		}
		require.NoError(t, env.GetWorkflowResult(&out))
		return out, nil
	}

	t.Run("InvalidInputsRejected", func(t *testing.T) {
		env := udNewEnv(t, now)
		mockSelect(env, 6, []db.DRRCandidate{dispCand("wf-1", 1, 5, 0, 1, 0, 0)})
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(nil)
		_, err := runUD(env, UploadDispatcherInput{MaxDispatches: -1})
		requireAppErrInvalidInput(t, err)

		env2 := udNewEnv(t, now)
		mockSelect(env2, 6, []db.DRRCandidate{dispCand("wf-1", 1, 5, 0, 1, 0, 0)})
		env2.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(nil)
		_, err = runUD(env2, UploadDispatcherInput{CandidateCap: -1})
		requireAppErrInvalidInput(t, err)
	})

	t.Run("QuotaExhaustedAndEmptyCandidates", func(t *testing.T) {
		env := udNewEnv(t, now)
		mockSelect(env, 0, []db.DRRCandidate{dispCand("wf-1", 1, 5, 0, 1, 0, 0)})
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(nil)
		out, err := runUD(env, UploadDispatcherInput{})
		require.NoError(t, err)
		require.Equal(t, "quota_exhausted", out.SkippedReason)
		require.Empty(t, out.Dispatched)
		require.Zero(t, out.RemainingQuotaSlots)

		env2 := udNewEnv(t, now)
		mockSelect(env2, 6, nil)
		env2.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(nil)
		out2, err := runUD(env2, UploadDispatcherInput{})
		require.NoError(t, err)
		require.Equal(t, "no_deferred_runs", out2.SkippedReason)
		require.Empty(t, out2.Dispatched)
	})

	t.Run("RemainingSlotsCapAndCadenceSignals", func(t *testing.T) {
		five := []db.DRRCandidate{
			dispCand("wf-1", 1, 9, 0, 1, 0, 0), dispCand("wf-2", 2, 8, 0, 1, 0, 0),
			dispCand("wf-3", 3, 7, 0, 1, 0, 0), dispCand("wf-4", 4, 6, 0, 1, 0, 0),
			dispCand("wf-5", 5, 5, 0, 1, 0, 0),
		}
		envA := udNewEnv(t, now)
		mockSelect(envA, 2, five)
		envA.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(nil)
		outA, err := runUD(envA, UploadDispatcherInput{})
		require.NoError(t, err)
		require.Len(t, outA.Dispatched, 2)
		require.Empty(t, outA.FailedSignals)
		require.Equal(t, 2, outA.RemainingQuotaSlots)

		nine := []db.DRRCandidate{
			dispCand("wf-c7-1", 7, 10, 0, 1, 0, 4), dispCand("wf-c7-2", 7, 9, 0, 1, 0, 4),
			dispCand("wf-c1b", 1, 1, 1, 1, 0, 0),
		}
		for i := 1; i <= 6; i++ {
			nine = append(nine, dispCand(fmt.Sprintf("wf-c%d", i), int64(i), 1, 1, 1, 0, 0))
		}
		var mu sync.Mutex
		payloads := map[string]DispatchQuotaSlotSignalPayload{}
		envB := udNewEnv(t, now)
		mockSelect(envB, 6, nine)
		envB.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(
			func(_, wfID, _, _ string, arg any) error {
				var p DispatchQuotaSlotSignalPayload
				if typed, ok := arg.(DispatchQuotaSlotSignalPayload); ok {
					p = typed
				} else if ptr, ok := arg.(*DispatchQuotaSlotSignalPayload); ok && ptr != nil {
					p = *ptr
				}
				mu.Lock()
				defer mu.Unlock()
				payloads[wfID] = p
				return nil
			})

		outB, err := runUD(envB, UploadDispatcherInput{})
		require.NoError(t, err)
		require.Len(t, outB.Dispatched, 6)
		require.Empty(t, outB.FailedSignals)

		mu.Lock()
		first, second := payloads["wf-c7-1"], payloads["wf-c7-2"]
		require.Len(t, payloads, 6)
		mu.Unlock()
		require.Nil(t, first.ScheduledPublishAt, "first dispatch of a channel must publish immediately")
		require.NotNil(t, second.ScheduledPublishAt)
		require.True(t, second.ScheduledPublishAt.Equal(now.UTC().Add(4*time.Hour)), "second channel-7 dispatch must respect the 4h cadence")

		var snap UploadDispatcherOutput
		encoded, qErr := envB.QueryWorkflow(QueryUploadDispatcherStatus)
		require.NoError(t, qErr)
		require.NoError(t, encoded.Get(&snap))
		require.NotEmpty(t, snap.Dispatched)
		snap.Dispatched[0].WorkflowID = "mut"
		var snap2 UploadDispatcherOutput
		encoded2, q2Err := envB.QueryWorkflow(QueryUploadDispatcherStatus)
		require.NoError(t, q2Err)
		require.NoError(t, encoded2.Get(&snap2))
		require.NotEqual(t, "mut", snap2.Dispatched[0].WorkflowID, "query handler must return a deep copy")
	})

	t.Run("PartialSignalFailureAndConcurrentRace", func(t *testing.T) {
		cands := []db.DRRCandidate{dispCand("wf-bad", 1, 10, 0, 1, 0, 0), dispCand("wf-ok", 2, 9, 0, 1, 0, 0)}
		env := udNewEnv(t, now)
		mockSelect(env, 6, cands)
		env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", SignalDispatchQuotaSlot, mock.Anything).Return(
			func(_, wfID, _, _ string, _ any) error {
				if wfID == "wf-bad" {
					return errors.New("sig fail")
				}
				return nil
			})
		out, err := runUD(env, UploadDispatcherInput{})
		require.NoError(t, err)
		require.Equal(t, []string{"wf-bad"}, out.FailedSignals)
		require.Len(t, out.Dispatched, 1)
		require.Equal(t, "wf-ok", out.Dispatched[0].WorkflowID)

		shared := []db.DRRCandidate{
			dispCand("wf-r-1", 1, 10, 0, 1, 0, 2), dispCand("wf-r-2", 1, 9, 0, 1, 0, 2),
			dispCand("wf-r-3", 2, 8, 0, 1, 0, 0),
		}
		store := &fakeQuotaDispatchStore{candidates: append([]db.DRRCandidate(nil), shared...)}
		quota := &fakeDispatchQuotaChecker{status: youtube.QuotaStatus{
			UsageDateString: "2026-06-03", DailyLimit: 6000, UploadCost: 1601,
			UnitsRemaining: 3202, RemainingUploadSlots: 2,
		}}
		acts, aErr := NewDispatcherActivities(store, quota)
		require.NoError(t, aErr)
		pristine := append([]db.DRRCandidate(nil), shared...)
		var errs atomic.Int32
		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					plan, pErr := PlanDRRDispatches(shared, now, 3)
					if pErr != nil || len(plan) != 3 {
						errs.Add(1)
						continue
					}
					sel, sErr := acts.SelectQuotaDeferredActivity(context.Background(), SelectQuotaDeferredInput{Now: now, Limit: 3})
					if sErr != nil || len(sel.Candidates) != 3 || sel.QuotaStatus.RemainingUploadSlots != 2 {
						errs.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		require.Zero(t, errs.Load())
		require.Equal(t, pristine, shared, "planner must not mutate the shared candidate slice")
	})
}
