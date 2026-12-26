// Package retention implements deterministic object-store artifact cleanup for
// expired, rejected, and failed workflow runs.
//
// Safety invariants:
//   - Published runs (PUBLISHED, PUBLISHED_MANUAL) and all active/non-terminal
//     runs are never eligible for deletion regardless of age.
//   - Runs with zero timestamps are never eligible for deletion.
//   - Runs whose age is less than or equal to RetentionTTL are preserved; only
//     runs strictly older than RetentionTTL are eligible.
//   - DryRun mode enumerates eligible runs and objects without invoking any
//     delete operation.
package retention

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// RunStateExpired aliases the legacy short state name alongside
// db.RunStateExpiredUnreviewed so both forms are treated identically by the
// purge allowlist.
//
// Pre-conditions: none.
// Post-conditions: IsEligibleState returns true only for RunStateExpired,
// db.RunStateExpiredUnreviewed, db.RunStateRejected, and db.RunStateFailed.
const RunStateExpired db.RunState = "EXPIRED"

// Sentinel errors returned by this package. Callers should classify failures
// with errors.Is rather than string comparison.
//
// Pre-conditions: none.
// Post-conditions: ErrInvalidConfig identifies construction-time validation
// failures; ErrInvalidPrefix identifies unsafe run workflow IDs or prefixes
// refused before touching storage.
var (
	ErrInvalidConfig = errors.New("retention: invalid cleaner config")
	ErrInvalidPrefix = errors.New("retention: invalid artifact prefix")
)

// RunRecord is the minimal run projection inspected by Cleaner to evaluate
// retention eligibility.
//
// Pre-conditions: WorkflowID identifies one workflow execution; State is its
// current lifecycle state; CompletedAt (preferred) or StartedAt records when
// the run finished. ArtifactPrefix is optional and defaults to
// "runs/<WorkflowID>/" when blank.
// Post-conditions: instances are treated as immutable read-only input by
// Cleaner.
type RunRecord struct {
	WorkflowID     string
	State          db.RunState
	ArtifactPrefix string
	CompletedAt    *time.Time
	StartedAt      time.Time
}

// RunRecordFromDB converts a db.Run row into a RunRecord for retention checks.
//
// Pre-conditions: r is a workflow run row loaded from storage.
// Post-conditions: returns a RunRecord preserving WorkflowID, State,
// CompletedAt, and StartedAt with ArtifactPrefix left blank so Cleaner derives
// the canonical "runs/<WorkflowID>/" prefix.
func RunRecordFromDB(r db.Run) RunRecord {
	return RunRecord{
		WorkflowID:  r.WorkflowID,
		State:       r.State,
		CompletedAt: r.CompletedAt,
		StartedAt:   r.StartedAt,
	}
}

// PrefixStats summarizes object count and byte volume under one object-store
// prefix, either enumerated in dry-run mode or deleted in live mode.
//
// Pre-conditions: Objects and Bytes must be non-negative.
// Post-conditions: values are summed into CleanSummary without mutating the
// source struct.
type PrefixStats struct {
	Objects int64
	Bytes   int64
}

// RunLister is the consumer-defined interface for enumerating runs to inspect
// during a retention pass.
//
// Pre-conditions: implementations must honor ctx cancellation and return runs
// in a deterministic order.
// Post-conditions: returned records may span any lifecycle state; Cleaner
// enforces the terminal non-published allowlist independently.
type RunLister interface {
	ListRuns(ctx context.Context) ([]RunRecord, error)
}

// PrefixDeleter is the consumer-defined interface for inspecting and purging
// object-store artifacts beneath a run prefix.
//
// Pre-conditions: implementations must honor ctx cancellation and treat prefix
// strictly as a run-scoped key prefix (for example "runs/<workflow_id>/").
// Post-conditions:
//   - StatPrefix must be read-only and never delete or mutate objects.
//   - DeletePrefix deletes objects matching prefix and returns the count and
//     bytes actually deleted even when returning a partial-failure error.
type PrefixDeleter interface {
	StatPrefix(ctx context.Context, prefix string) (PrefixStats, error)
	DeletePrefix(ctx context.Context, prefix string) (PrefixStats, error)
}

// Config configures a Cleaner instance.
//
// Pre-conditions:
//   - Lister and Deleter must be non-nil.
//   - RetentionTTL must be strictly positive (> 0).
//   - Clock, when non-nil, returns the current reference instant; nil defaults
//     to time.Now.
//
// Post-conditions: Config is treated as read-only input by NewCleaner.
type Config struct {
	Lister       RunLister
	Deleter      PrefixDeleter
	RetentionTTL time.Duration
	DryRun       bool
	Clock        func() time.Time
}

// RunError records a failure encountered while evaluating, stating, or
// deleting artifacts for a single eligible run.
//
// Pre-conditions: WorkflowID identifies the affected run and Err is non-nil.
// Post-conditions: implements error and Unwrap so errors.Is works across
// joined retention errors.
type RunError struct {
	WorkflowID string
	Prefix     string
	Err        error
}

// Error returns a concise diagnostic string for the run failure.
//
// Pre-conditions: none.
// Post-conditions: includes WorkflowID, Prefix (when set), and the underlying
// error message without exposing credentials.
func (e RunError) Error() string {
	if e.Prefix == "" {
		return fmt.Sprintf("retention: run %q: %v", e.WorkflowID, e.Err)
	}
	return fmt.Sprintf("retention: run %q (prefix %q): %v", e.WorkflowID, e.Prefix, e.Err)
}

// Unwrap exposes the underlying error for errors.Is and errors.As inspection.
//
// Pre-conditions: none.
// Post-conditions: returns e.Err verbatim.
func (e RunError) Unwrap() error {
	return e.Err
}

// CleanSummary reports the deterministic outcome of one Cleaner.Clean pass.
//
// Pre-conditions: produced exclusively by Cleaner.Clean.
// Post-conditions:
//   - RunsInspected equals the number of runs examined before completion or
//     context cancellation.
//   - RunsEligible counts runs matching both the purgeable state allowlist and
//     strict age > RetentionTTL.
//   - In DryRun mode, ObjectsEligible and BytesEligible report what would be
//     reclaimed while ObjectsDeleted and BytesReclaimed remain strictly 0.
//   - In live mode, ObjectsDeleted and BytesReclaimed report the exact totals
//     deleted across all eligible runs (including partial deletes before error).
type CleanSummary struct {
	DryRun          bool
	RunsInspected   int
	RunsEligible    int
	ObjectsEligible int64
	BytesEligible   int64
	ObjectsDeleted  int64
	BytesReclaimed  int64
	Errors          []RunError
}

// IsEligibleState reports whether state is a terminal non-published state
// permitted for artifact deletion.
//
// Pre-conditions: none.
// Post-conditions: returns true strictly for EXPIRED, EXPIRED_UNREVIEWED,
// REJECTED, and FAILED; returns false for PUBLISHED, PUBLISHED_MANUAL, every
// active/in-progress state, empty strings, and unknown values.
func IsEligibleState(state db.RunState) bool {
	switch state {
	case RunStateExpired, db.RunStateExpiredUnreviewed, db.RunStateRejected, db.RunStateFailed:
		return true
	default:
		return false
	}
}

// Cleaner evaluates workflow runs against a retention TTL and purges expired,
// rejected, or failed run prefixes from object storage.
//
// Pre-conditions: construct with NewCleaner; a zero-value Cleaner is invalid.
// Post-conditions: Cleaner holds no mutable state after construction and is
// safe for concurrent Clean invocations provided its Lister and Deleter are
// concurrency-safe.
type Cleaner struct {
	lister       RunLister
	deleter      PrefixDeleter
	retentionTTL time.Duration
	dryRun       bool
	clock        func() time.Time
}

// NewCleaner validates cfg and constructs a ready-to-run Cleaner.
//
// Pre-conditions: cfg.Lister != nil, cfg.Deleter != nil, cfg.RetentionTTL > 0.
// Post-conditions: returns a non-nil *Cleaner on success, or nil and an error
// wrapping ErrInvalidConfig on validation failure.
func NewCleaner(cfg Config) (*Cleaner, error) {
	if cfg.Lister == nil {
		return nil, fmt.Errorf("%w: missing run lister", ErrInvalidConfig)
	}
	if cfg.Deleter == nil {
		return nil, fmt.Errorf("%w: missing prefix deleter", ErrInvalidConfig)
	}
	if cfg.RetentionTTL <= 0 {
		return nil, fmt.Errorf("%w: retention TTL must be positive, got %v", ErrInvalidConfig, cfg.RetentionTTL)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Cleaner{
		lister:       cfg.Lister,
		deleter:      cfg.Deleter,
		retentionTTL: cfg.RetentionTTL,
		dryRun:       cfg.DryRun,
		clock:        clock,
	}, nil
}

// Clean runs one deterministic retention pass over all runs returned by Lister.
//
// Pre-conditions: ctx must be non-nil; c must be constructed via NewCleaner.
// Post-conditions:
//   - Never deletes artifacts belonging to PUBLISHED, PUBLISHED_MANUAL, active,
//     unknown-state, zero-timestamp, or within-TTL runs.
//   - When DryRun is true, calls StatPrefix on eligible prefixes and never
//     calls DeletePrefix.
//   - When DeletePrefix or StatPrefix returns an error for one run, any
//     partial counts returned alongside the error are still accumulated, the
//     failure is appended to summary.Errors, and remaining runs continue to be
//     processed unless ctx is canceled.
//   - Returns a non-nil error if listing fails, ctx is canceled, or one or
//     more per-run errors occurred (joined via errors.Join).
func (c *Cleaner) Clean(ctx context.Context) (CleanSummary, error) {
	summary := CleanSummary{DryRun: c.dryRun}
	if ctx == nil {
		return summary, fmt.Errorf("%w: nil context", ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		return summary, err
	}

	runs, err := c.lister.ListRuns(ctx)
	if err != nil {
		return summary, fmt.Errorf("retention: list runs: %w", err)
	}

	cutoff := c.clock().UTC().Add(-c.retentionTTL)
	var errs []error

	for _, run := range runs {
		if ctxErr := ctx.Err(); ctxErr != nil {
			errs = append(errs, ctxErr)
			return summary, errors.Join(errs...)
		}

		summary.RunsInspected++
		if !isRunEligible(run, cutoff) {
			continue
		}
		summary.RunsEligible++

		prefix, prefixErr := resolveSafePrefix(run)
		if prefixErr != nil {
			re := RunError{WorkflowID: run.WorkflowID, Err: prefixErr}
			summary.Errors = append(summary.Errors, re)
			errs = append(errs, re)
			continue
		}

		if c.dryRun {
			stats, statErr := c.deleter.StatPrefix(ctx, prefix)
			if stats.Objects > 0 {
				summary.ObjectsEligible += stats.Objects
			}
			if stats.Bytes > 0 {
				summary.BytesEligible += stats.Bytes
			}
			if statErr != nil {
				re := RunError{WorkflowID: run.WorkflowID, Prefix: prefix, Err: statErr}
				summary.Errors = append(summary.Errors, re)
				errs = append(errs, re)
			}
			continue
		}

		stats, delErr := c.deleter.DeletePrefix(ctx, prefix)
		if stats.Objects > 0 {
			summary.ObjectsEligible += stats.Objects
			summary.ObjectsDeleted += stats.Objects
		}
		if stats.Bytes > 0 {
			summary.BytesEligible += stats.Bytes
			summary.BytesReclaimed += stats.Bytes
		}
		if delErr != nil {
			re := RunError{WorkflowID: run.WorkflowID, Prefix: prefix, Err: delErr}
			summary.Errors = append(summary.Errors, re)
			errs = append(errs, re)
		}
	}

	if len(errs) > 0 {
		return summary, errors.Join(errs...)
	}
	return summary, nil
}

// isRunEligible reports whether run is both in a purgeable terminal state and
// strictly older than cutoff.
//
// Pre-conditions: cutoff is now - RetentionTTL in UTC.
// Post-conditions: returns false for non-purgeable states, zero timestamps,
// and timestamps >= cutoff.
func isRunEligible(run RunRecord, cutoff time.Time) bool {
	if !IsEligibleState(run.State) {
		return false
	}
	ts, ok := retentionTimestamp(run)
	if !ok {
		return false
	}
	return ts.UTC().Before(cutoff)
}

// retentionTimestamp selects the authoritative reference timestamp for age
// calculation, preferring CompletedAt over StartedAt.
//
// Pre-conditions: none.
// Post-conditions: returns (ts, true) when a non-zero timestamp exists, or
// (zero, false) when both CompletedAt and StartedAt are unset/zero.
func retentionTimestamp(run RunRecord) (time.Time, bool) {
	if run.CompletedAt != nil && !run.CompletedAt.IsZero() {
		return *run.CompletedAt, true
	}
	if !run.StartedAt.IsZero() {
		return run.StartedAt, true
	}
	return time.Time{}, false
}

// resolveSafePrefix validates and normalizes the S3 prefix for run so a
// malformed workflow ID or prefix can never target the bucket root or a
// sibling run.
//
// Pre-conditions: run is an eligible RunRecord.
// Post-conditions: returns a non-empty, slash-terminated prefix scoped under
// "runs/<workflow_id>/" (or a validated explicit ArtifactPrefix with at least
// two non-empty segments and no traversal/control characters), or an error
// wrapping ErrInvalidPrefix.
func resolveSafePrefix(run RunRecord) (string, error) {
	if raw := strings.TrimSpace(run.ArtifactPrefix); raw != "" {
		return validateExplicitPrefix(raw)
	}
	id := strings.TrimSpace(run.WorkflowID)
	if id == "" || hasControlChar(id) || strings.ContainsAny(id, `/\.`) {
		return "", fmt.Errorf("%w: unsafe workflow id %q", ErrInvalidPrefix, run.WorkflowID)
	}
	return "runs/" + id + "/", nil
}

func validateExplicitPrefix(raw string) (string, error) {
	if hasControlChar(raw) || strings.HasPrefix(raw, "/") || strings.ContainsRune(raw, '\\') {
		return "", fmt.Errorf("%w: unsafe artifact prefix %q", ErrInvalidPrefix, raw)
	}
	trimmed := strings.TrimSuffix(raw, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) < 2 {
		return "", fmt.Errorf("%w: artifact prefix %q must be scoped beneath a directory", ErrInvalidPrefix, raw)
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("%w: artifact prefix %q contains invalid segment", ErrInvalidPrefix, raw)
		}
	}
	return trimmed + "/", nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
