package db

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// CreateRun inserts a new workflow run row.
//
// Pre-conditions: run.WorkflowID != "", run.ChannelID > 0, run.State != "".
// Post-conditions:
//   - GateVersion defaults to 1 when <= 0.
//   - ActiveSceneVersions defaults to "{}" when empty and RenderProvenance
//     defaults to "pending" when empty.
//   - Returns ErrNotFound when the referenced channel or topic is missing.
func (s *Store) CreateRun(ctx context.Context, run Run) error {
	if strings.TrimSpace(run.WorkflowID) == "" {
		return fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	if run.ChannelID <= 0 {
		return fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if run.State == "" {
		return fmt.Errorf("%w: empty run state", ErrInvalidInput)
	}
	if run.GateVersion <= 0 {
		run.GateVersion = 1
	}
	if len(run.ActiveSceneVersions) == 0 {
		run.ActiveSceneVersions = json.RawMessage("{}")
	}
	if strings.TrimSpace(run.RenderProvenance) == "" {
		run.RenderProvenance = "pending"
	}

	tag, err := s.pool.Exec(ctx, `
INSERT INTO runs (
	workflow_id, topic_id, channel_id, state, gate_version, script_s3_key, final_s3_key,
	thumbnail_s3_key, contact_sheet_s3_key, word_timings_s3_key, active_scene_versions,
	render_provenance, degraded_reason, render_duration_ms, stage_timings_json,
	final_size_bytes, priority_rank, quota_deferred_until, expires_at, yt_video_id,
	error_message, started_at, completed_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
	$16, $17, $18, $19, $20, $21, COALESCE($22, NOW()), $23
)`,
		run.WorkflowID,
		run.TopicID,
		run.ChannelID,
		string(run.State),
		run.GateVersion,
		run.ScriptS3Key,
		run.FinalS3Key,
		run.ThumbnailS3Key,
		run.ContactSheetS3Key,
		run.WordTimingsS3Key,
		[]byte(run.ActiveSceneVersions),
		run.RenderProvenance,
		run.DegradedReason,
		run.RenderDurationMS,
		rawMessageBytes(run.StageTimingsJSON),
		run.FinalSizeBytes,
		run.PriorityRank,
		run.QuotaDeferredUntil,
		run.ExpiresAt,
		run.YTVideoID,
		run.ErrorMessage,
		timestampOrNull(run.StartedAt),
		run.CompletedAt,
	)
	if err != nil {
		if isForeignKeyViolation(err) {
			return fmt.Errorf("%w: create run %s: missing channel or topic", ErrNotFound, run.WorkflowID)
		}
		return fmt.Errorf("db: create run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: run %s not created", ErrNotFound, run.WorkflowID)
	}
	return nil
}

// GetRun loads one run by workflow id.
//
// Pre-conditions: workflowID != "".
// Post-conditions: returns ErrNotFound (wrapped) when no row matches.
func (s *Store) GetRun(ctx context.Context, workflowID string) (Run, error) {
	if strings.TrimSpace(workflowID) == "" {
		return Run{}, fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	row := s.pool.QueryRow(ctx, "SELECT "+runColumns+" FROM runs WHERE workflow_id = $1", workflowID)
	return scanRun(row)
}

// UpdateRunState advances the workflow state machine.
//
// Pre-conditions: workflowID != "" and state != "".
// Post-conditions:
//   - state and error_message are written; error_message may be nil to clear it.
//   - completed_at = NOW() when state is terminal, otherwise completed_at is
//     left untouched.
//   - Returns ErrNotFound when no row matched workflowID.
func (s *Store) UpdateRunState(ctx context.Context, workflowID string, state RunState, errMsg *string) error {
	if strings.TrimSpace(workflowID) == "" {
		return fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	if state == "" {
		return fmt.Errorf("%w: empty run state", ErrInvalidInput)
	}
	terminal := state.IsTerminal()
	tag, err := s.pool.Exec(ctx, `
UPDATE runs
SET state = $2,
    error_message = $3,
    completed_at = CASE WHEN $4::boolean THEN NOW() ELSE completed_at END
WHERE workflow_id = $1`,
		workflowID, string(state), errMsg, terminal,
	)
	if err != nil {
		return fmt.Errorf("db: update run state: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: run %s", ErrNotFound, workflowID)
	}
	return nil
}

// UpdateRun persists a workflow state transition together with any populated
// artifact keys, scene versions and gate metadata.
//
// Pre-conditions: run.WorkflowID != "" and run.State != "".
// Post-conditions:
//   - state, expires_at, quota_deferred_until and error_message are written directly
//     (allowing clears when nil); topic_id, gate_version, artifact keys,
//     render_provenance, degraded_reason and yt_video_id preserve existing column
//     values when the incoming field is nil or zero/empty; active_scene_versions
//     preserves the existing JSONB when incoming JSON is empty or "{}".
//   - completed_at is stamped once with NOW() when run.State.IsTerminal() is true.
//   - Returns ErrNotFound when no row matched run.WorkflowID or a foreign key fails.
func (s *Store) UpdateRun(ctx context.Context, run Run) error {
	if strings.TrimSpace(run.WorkflowID) == "" {
		return fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	if run.State == "" {
		return fmt.Errorf("%w: empty run state", ErrInvalidInput)
	}
	var rawScenes []byte
	if trimmed := strings.TrimSpace(string(run.ActiveSceneVersions)); trimmed != "" && trimmed != "{}" {
		rawScenes = []byte(trimmed)
	}
	terminal := run.State.IsTerminal()
	tag, err := s.pool.Exec(ctx, `
UPDATE runs
SET state = $2,
    gate_version = CASE WHEN $3 > 0 THEN $3 ELSE gate_version END,
    topic_id = COALESCE($4, topic_id),
    script_s3_key = COALESCE($5, script_s3_key),
    final_s3_key = COALESCE($6, final_s3_key),
    thumbnail_s3_key = COALESCE($7, thumbnail_s3_key),
    contact_sheet_s3_key = COALESCE($8, contact_sheet_s3_key),
    word_timings_s3_key = COALESCE($9, word_timings_s3_key),
    active_scene_versions = COALESCE($10, active_scene_versions),
    render_provenance = COALESCE(NULLIF($11, ''), render_provenance),
    degraded_reason = COALESCE($12, degraded_reason),
    expires_at = $13,
    quota_deferred_until = $14,
    yt_video_id = COALESCE($15, yt_video_id),
    error_message = $16,
    completed_at = CASE WHEN $17::boolean THEN COALESCE(completed_at, NOW()) ELSE completed_at END,
    final_size_bytes = COALESCE($18, final_size_bytes)
WHERE workflow_id = $1`,
		run.WorkflowID,
		string(run.State),
		run.GateVersion,
		run.TopicID,
		run.ScriptS3Key,
		run.FinalS3Key,
		run.ThumbnailS3Key,
		run.ContactSheetS3Key,
		run.WordTimingsS3Key,
		rawScenes,
		run.RenderProvenance,
		run.DegradedReason,
		run.ExpiresAt,
		run.QuotaDeferredUntil,
		run.YTVideoID,
		run.ErrorMessage,
		terminal,
		run.FinalSizeBytes,
	)
	if err != nil {
		if isForeignKeyViolation(err) {
			return fmt.Errorf("%w: update run %s: missing topic", ErrNotFound, run.WorkflowID)
		}
		return fmt.Errorf("db: update run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: run %s", ErrNotFound, run.WorkflowID)
	}
	return nil
}

// ListRunsByState returns runs in one state in dispatch order.
//
// Pre-conditions: state != "" and limit > 0.
// Post-conditions: rows are ordered by priority_rank ASC, started_at ASC.
func (s *Store) ListRunsByState(ctx context.Context, state RunState, limit int) ([]Run, error) {
	if state == "" {
		return nil, fmt.Errorf("%w: empty run state", ErrInvalidInput)
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	rows, err := s.pool.Query(ctx, `
SELECT `+runColumns+` FROM runs
WHERE state = $1
ORDER BY priority_rank ASC, started_at ASC
LIMIT $2`, string(state), limit)
	if err != nil {
		return nil, fmt.Errorf("db: list runs by state: %w", err)
	}
	defer rows.Close()

	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan run: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate runs: %w", err)
	}
	return out, nil
}
