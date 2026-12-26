package retention

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

type stubRunLister struct {
	runs []RunRecord
	err  error
}

func (s *stubRunLister) ListRuns(context.Context) ([]RunRecord, error) {
	if s.err != nil {
		return nil, s.err
	}
	return slices.Clone(s.runs), nil
}

type stubPrefixDeleter struct {
	statsByPrefix map[string]PrefixStats
	statErrs      map[string]error
	delErrs       map[string]error
	statCalls     []string
	deleteCalls   []string
}

func (s *stubPrefixDeleter) StatPrefix(_ context.Context, prefix string) (PrefixStats, error) {
	s.statCalls = append(s.statCalls, prefix)
	return s.statsByPrefix[prefix], s.statErrs[prefix]
}

func (s *stubPrefixDeleter) DeletePrefix(_ context.Context, prefix string) (PrefixStats, error) {
	s.deleteCalls = append(s.deleteCalls, prefix)
	return s.statsByPrefix[prefix], s.delErrs[prefix]
}

func timePtr(t time.Time) *time.Time { return &t }

// TestNewCleanerValidation verifies constructor preconditions reject missing
// dependencies or non-positive TTLs.
//
// Pre-conditions: none.
// Post-conditions: every invalid Config returns ErrInvalidConfig and nil.
func TestNewCleanerValidation(t *testing.T) {
	lister := &stubRunLister{}
	deleter := &stubPrefixDeleter{}

	cases := []struct {
		name string
		cfg  Config
	}{
		{"nil_lister", Config{Deleter: deleter, RetentionTTL: time.Hour}},
		{"nil_deleter", Config{Lister: lister, RetentionTTL: time.Hour}},
		{"zero_ttl", Config{Lister: lister, Deleter: deleter, RetentionTTL: 0}},
		{"negative_ttl", Config{Lister: lister, Deleter: deleter, RetentionTTL: -time.Minute}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCleaner(tc.cfg)
			if !errors.Is(err, ErrInvalidConfig) || c != nil {
				t.Fatalf("NewCleaner(%s) = (%v, %v), want (nil, ErrInvalidConfig)", tc.name, c, err)
			}
		})
	}
}

// TestSafetyInvariantsNeverDeletePublishedOrActive proves that PUBLISHED,
// PUBLISHED_MANUAL, every non-terminal/active state, unknown states, and
// zero-timestamp runs are never deleted even when far older than RetentionTTL.
//
// Pre-conditions: none.
// Post-conditions: DeletePrefix is called exclusively for expired, rejected,
// and failed runs with valid old timestamps.
func TestSafetyInvariantsNeverDeletePublishedOrActive(t *testing.T) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	ancient := now.Add(-365 * 24 * time.Hour)

	protectedStates := []db.RunState{
		db.RunStatePublished,
		db.RunStatePublishedManual,
		db.RunStateDiscovering,
		db.RunStateScripting,
		db.RunStatePreProd,
		db.RunStateAwaitingScriptGate,
		db.RunStateReadyForVideoWindow,
		db.RunStateRenderingVideo,
		db.RunStateCompositing,
		db.RunStateAwaitingFinalReview,
		db.RunStateQuotaDeferred,
		db.RunStateUploading,
		db.RunState(""),
		db.RunState("UNKNOWN_CUSTOM_STATE"),
	}

	runs := make([]RunRecord, 0, len(protectedStates)+5)
	for i, st := range protectedStates {
		runs = append(runs, RunRecord{
			WorkflowID:  "protected-" + string(rune('a'+i)),
			State:       st,
			CompletedAt: timePtr(ancient),
			StartedAt:   ancient,
		})
	}
	// Zero-timestamp terminal run must also be refused.
	runs = append(runs, RunRecord{
		WorkflowID: "failed-zero-ts",
		State:      db.RunStateFailed,
	})
	// Four purgeable old runs covering every allowed terminal non-published state.
	runs = append(runs,
		RunRecord{WorkflowID: "wf-expired", State: RunStateExpired, CompletedAt: timePtr(ancient)},
		RunRecord{WorkflowID: "wf-expired-unrev", State: db.RunStateExpiredUnreviewed, CompletedAt: timePtr(ancient)},
		RunRecord{WorkflowID: "wf-rejected", State: db.RunStateRejected, CompletedAt: timePtr(ancient)},
		RunRecord{WorkflowID: "wf-failed", State: db.RunStateFailed, StartedAt: ancient},
	)

	deleter := &stubPrefixDeleter{
		statsByPrefix: map[string]PrefixStats{
			"runs/wf-expired/":       {Objects: 4, Bytes: 4000},
			"runs/wf-expired-unrev/": {Objects: 5, Bytes: 5000},
			"runs/wf-rejected/":      {Objects: 3, Bytes: 3000},
			"runs/wf-failed/":        {Objects: 2, Bytes: 2000},
		},
	}

	cleaner, err := NewCleaner(Config{
		Lister:       &stubRunLister{runs: runs},
		Deleter:      deleter,
		RetentionTTL: 7 * 24 * time.Hour,
		DryRun:       false,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCleaner: %v", err)
	}

	summary, err := cleaner.Clean(context.Background())
	if err != nil {
		t.Fatalf("Clean() err = %v, want nil", err)
	}

	wantDeleted := []string{
		"runs/wf-expired/",
		"runs/wf-expired-unrev/",
		"runs/wf-rejected/",
		"runs/wf-failed/",
	}
	if !slices.Equal(deleter.deleteCalls, wantDeleted) {
		t.Fatalf("DeletePrefix calls = %v, want %v", deleter.deleteCalls, wantDeleted)
	}
	if len(deleter.statCalls) != 0 {
		t.Fatalf("live mode called StatPrefix unexpectedly: %v", deleter.statCalls)
	}
	if summary.RunsInspected != len(runs) {
		t.Fatalf("RunsInspected = %d, want %d", summary.RunsInspected, len(runs))
	}
	if summary.RunsEligible != 4 {
		t.Fatalf("RunsEligible = %d, want 4", summary.RunsEligible)
	}
	if summary.ObjectsDeleted != 14 || summary.BytesReclaimed != 14000 {
		t.Fatalf("deleted = (%d objects, %d bytes), want (14, 14000)", summary.ObjectsDeleted, summary.BytesReclaimed)
	}
	if len(summary.Errors) != 0 {
		t.Fatalf("Errors = %v, want empty", summary.Errors)
	}
}

// TestDryRunCountsWithoutDeleting verifies that DryRun mode inspects eligible
// runs and counts objects/bytes without invoking DeletePrefix.
//
// Pre-conditions: none.
// Post-conditions: DeletePrefix is never called, ObjectsDeleted and
// BytesReclaimed are 0, and RunsEligible/ObjectsEligible/BytesEligible reflect
// the eligible set.
func TestDryRunCountsWithoutDeleting(t *testing.T) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	old := now.Add(-10 * 24 * time.Hour)

	runs := []RunRecord{
		{WorkflowID: "wf-pub", State: db.RunStatePublished, CompletedAt: timePtr(old)},
		{WorkflowID: "wf-rej", State: db.RunStateRejected, CompletedAt: timePtr(old)},
		{WorkflowID: "wf-fail", State: db.RunStateFailed, CompletedAt: timePtr(old)},
	}
	deleter := &stubPrefixDeleter{
		statsByPrefix: map[string]PrefixStats{
			"runs/wf-rej/":  {Objects: 6, Bytes: 60000},
			"runs/wf-fail/": {Objects: 4, Bytes: 40000},
		},
	}

	cleaner, err := NewCleaner(Config{
		Lister:       &stubRunLister{runs: runs},
		Deleter:      deleter,
		RetentionTTL: 7 * 24 * time.Hour,
		DryRun:       true,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCleaner: %v", err)
	}

	summary, err := cleaner.Clean(context.Background())
	if err != nil {
		t.Fatalf("Clean(dry-run) err = %v, want nil", err)
	}
	if !summary.DryRun {
		t.Fatalf("summary.DryRun = false, want true")
	}
	if len(deleter.deleteCalls) != 0 {
		t.Fatalf("DryRun called DeletePrefix: %v", deleter.deleteCalls)
	}
	wantStats := []string{"runs/wf-rej/", "runs/wf-fail/"}
	if !slices.Equal(deleter.statCalls, wantStats) {
		t.Fatalf("StatPrefix calls = %v, want %v", deleter.statCalls, wantStats)
	}
	if summary.RunsInspected != 3 || summary.RunsEligible != 2 {
		t.Fatalf("runs = (inspected=%d, eligible=%d), want (3, 2)", summary.RunsInspected, summary.RunsEligible)
	}
	if summary.ObjectsEligible != 10 || summary.BytesEligible != 100000 {
		t.Fatalf("eligible = (%d objects, %d bytes), want (10, 100000)", summary.ObjectsEligible, summary.BytesEligible)
	}
	if summary.ObjectsDeleted != 0 || summary.BytesReclaimed != 0 {
		t.Fatalf("deleted = (%d objects, %d bytes), want (0, 0) in DryRun", summary.ObjectsDeleted, summary.BytesReclaimed)
	}
}

// TestTTLBoundaryBehavior verifies exact cutoff semantics: age < TTL and
// age == TTL are preserved, while age > TTL (even by 1 nanosecond) is purged.
//
// Pre-conditions: none.
// Post-conditions: only the strictly older run is deleted.
func TestTTLBoundaryBehavior(t *testing.T) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	ttl := 24 * time.Hour
	exactCutoff := now.Add(-ttl)

	runs := []RunRecord{
		{WorkflowID: "wf-newer", State: db.RunStateFailed, CompletedAt: timePtr(exactCutoff.Add(time.Nanosecond))},
		{WorkflowID: "wf-exact", State: db.RunStateFailed, CompletedAt: timePtr(exactCutoff)},
		{WorkflowID: "wf-older", State: db.RunStateFailed, CompletedAt: timePtr(exactCutoff.Add(-time.Nanosecond))},
	}
	deleter := &stubPrefixDeleter{
		statsByPrefix: map[string]PrefixStats{
			"runs/wf-older/": {Objects: 2, Bytes: 512},
		},
	}

	cleaner, err := NewCleaner(Config{
		Lister:       &stubRunLister{runs: runs},
		Deleter:      deleter,
		RetentionTTL: ttl,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCleaner: %v", err)
	}

	summary, err := cleaner.Clean(context.Background())
	if err != nil {
		t.Fatalf("Clean() err = %v, want nil", err)
	}
	if !slices.Equal(deleter.deleteCalls, []string{"runs/wf-older/"}) {
		t.Fatalf("DeletePrefix calls = %v, want [runs/wf-older/]", deleter.deleteCalls)
	}
	if summary.RunsInspected != 3 || summary.RunsEligible != 1 || summary.ObjectsDeleted != 2 || summary.BytesReclaimed != 512 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
}

// TestPartialDeleteErrorsAndUnsafePrefix verifies partial delete counts are
// preserved, unsafe prefixes are rejected without calling storage, and
// subsequent eligible runs still complete.
//
// Pre-conditions: none.
// Post-conditions: summary contains partial + succeeding totals, Errors lists
// every failure, and returned error unwraps to both the storage sentinel and
// ErrInvalidPrefix.
func TestPartialDeleteErrorsAndUnsafePrefix(t *testing.T) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	old := now.Add(-48 * time.Hour)
	errS3Throttle := errors.New("s3: slow down")

	runs := []RunRecord{
		{WorkflowID: "../escape", State: db.RunStateFailed, CompletedAt: timePtr(old)},
		{WorkflowID: "wf-partial", State: db.RunStateRejected, CompletedAt: timePtr(old)},
		{WorkflowID: "wf-ok", State: db.RunStateExpiredUnreviewed, CompletedAt: timePtr(old)},
	}
	deleter := &stubPrefixDeleter{
		statsByPrefix: map[string]PrefixStats{
			"runs/wf-partial/": {Objects: 3, Bytes: 300},
			"runs/wf-ok/":      {Objects: 5, Bytes: 500},
		},
		delErrs: map[string]error{
			"runs/wf-partial/": errS3Throttle,
		},
	}

	cleaner, err := NewCleaner(Config{
		Lister:       &stubRunLister{runs: runs},
		Deleter:      deleter,
		RetentionTTL: 24 * time.Hour,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCleaner: %v", err)
	}

	summary, err := cleaner.Clean(context.Background())
	if err == nil {
		t.Fatalf("Clean() err = nil, want joined error")
	}
	if !errors.Is(err, ErrInvalidPrefix) {
		t.Fatalf("Clean() err = %v, want ErrInvalidPrefix", err)
	}
	if !errors.Is(err, errS3Throttle) {
		t.Fatalf("Clean() err = %v, want %v", err, errS3Throttle)
	}
	if !slices.Equal(deleter.deleteCalls, []string{"runs/wf-partial/", "runs/wf-ok/"}) {
		t.Fatalf("DeletePrefix calls = %v, want [runs/wf-partial/ runs/wf-ok/]", deleter.deleteCalls)
	}
	if summary.RunsEligible != 3 {
		t.Fatalf("RunsEligible = %d, want 3", summary.RunsEligible)
	}
	if summary.ObjectsDeleted != 8 || summary.BytesReclaimed != 800 {
		t.Fatalf("deleted = (%d, %d), want (8, 800)", summary.ObjectsDeleted, summary.BytesReclaimed)
	}
	if len(summary.Errors) != 2 {
		t.Fatalf("len(summary.Errors) = %d, want 2: %+v", len(summary.Errors), summary.Errors)
	}
}

// TestRunRecordFromDBAndListError verifies db.Run conversion and lister error
// propagation.
//
// Pre-conditions: none.
// Post-conditions: RunRecordFromDB copies all retention fields faithfully and
// Clean propagates ListRuns errors without touching Deleter.
func TestRunRecordFromDBAndListError(t *testing.T) {
	completed := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	started := completed.Add(-time.Hour)
	rec := RunRecordFromDB(db.Run{
		WorkflowID:  "wf-123",
		State:       db.RunStateFailed,
		StartedAt:   started,
		CompletedAt: &completed,
	})
	if rec.WorkflowID != "wf-123" || rec.State != db.RunStateFailed || rec.CompletedAt == nil || !rec.CompletedAt.Equal(completed) || !rec.StartedAt.Equal(started) {
		t.Fatalf("unexpected RunRecordFromDB result: %+v", rec)
	}

	errDB := errors.New("db unavailable")
	deleter := &stubPrefixDeleter{}
	cleaner, err := NewCleaner(Config{
		Lister:       &stubRunLister{err: errDB},
		Deleter:      deleter,
		RetentionTTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewCleaner: %v", err)
	}
	if _, err := cleaner.Clean(context.Background()); !errors.Is(err, errDB) {
		t.Fatalf("Clean() err = %v, want %v", err, errDB)
	}
	if len(deleter.deleteCalls) != 0 || len(deleter.statCalls) != 0 {
		t.Fatalf("deleter called on lister failure")
	}
}
