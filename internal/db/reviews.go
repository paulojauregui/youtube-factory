package db

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// RecordReviewDecision appends an immutable human-gate audit row.
//
// Pre-conditions: WorkflowID, Gate, Reviewer and Decision are non-empty,
// GateVersion >= 1, and ReasonCode is nil or Valid.
// Post-conditions: returns the persisted row with database-assigned ID and
// decided_at; invalid input yields ErrInvalidInput and no database write.
func (s *Store) RecordReviewDecision(ctx context.Context, decision ReviewDecision) (ReviewDecision, error) {
	if strings.TrimSpace(decision.WorkflowID) == "" {
		return ReviewDecision{}, fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	if strings.TrimSpace(decision.Gate) == "" {
		return ReviewDecision{}, fmt.Errorf("%w: empty gate", ErrInvalidInput)
	}
	if strings.TrimSpace(decision.Reviewer) == "" {
		return ReviewDecision{}, fmt.Errorf("%w: empty reviewer", ErrInvalidInput)
	}
	if strings.TrimSpace(decision.Decision) == "" {
		return ReviewDecision{}, fmt.Errorf("%w: empty decision", ErrInvalidInput)
	}
	if decision.GateVersion < 1 {
		return ReviewDecision{}, fmt.Errorf("%w: gate version must be >= 1", ErrInvalidInput)
	}
	if decision.ReasonCode != nil && !decision.ReasonCode.Valid() {
		return ReviewDecision{}, fmt.Errorf("%w: invalid reason code", ErrInvalidInput)
	}

	var reasonArg *string
	if decision.ReasonCode != nil {
		reason := string(*decision.ReasonCode)
		reasonArg = &reason
	}
	var id int64
	var decidedAt time.Time
	err := s.pool.QueryRow(ctx, `
INSERT INTO review_decisions (
	workflow_id, gate, gate_version, reviewer, decision, reason_code, notes, decided_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
RETURNING id, decided_at`,
		decision.WorkflowID,
		decision.Gate,
		decision.GateVersion,
		decision.Reviewer,
		decision.Decision,
		reasonArg,
		decision.Notes,
	).Scan(&id, &decidedAt)
	if err != nil {
		return ReviewDecision{}, fmt.Errorf("db: record review decision: %w", err)
	}
	decision.ID = id
	decision.DecidedAt = decidedAt
	return decision, nil
}
