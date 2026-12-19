// CPU-side Temporal run state persistence activities for the YouTube Shorts
// factory pipeline.
//
// Pre-conditions: CPUActivities instances must be constructed via
// NewCPUActivities so mandatory repository dependencies are validated at worker
// startup.
// Post-conditions: run rows and review decisions are persisted without storing
// artefact bytes or credentials in Temporal histories or repository error strings.
package workflows

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// UpdateRunStateInput describes one persisted run state transition.
//
// Pre-conditions: WorkflowID must be the id of the executing workflow and State
// must be a declared db.RunState value; when CreateIfMissing is true the caller
// must also supply ChannelID and State so the inserted row is complete; Decision,
// when non-nil, must already carry WorkflowID, Gate, GateVersion and Decision.
// Post-conditions: the struct only carries keys, identifiers and small JSON
// payloads, never artefact bytes and never credentials, so it is safe to expose in
// the Temporal UI history.
type UpdateRunStateInput struct {
	WorkflowID          string             `json:"workflow_id"`
	ChannelID           int64              `json:"channel_id"`
	TopicID             *int64             `json:"topic_id,omitempty"`
	CreateIfMissing     bool               `json:"create_if_missing,omitempty"`
	State               db.RunState        `json:"state"`
	GateVersion         int                `json:"gate_version"`
	ScriptS3Key         string             `json:"script_s3_key,omitempty"`
	FinalS3Key          string             `json:"final_s3_key,omitempty"`
	FinalSizeBytes      *int64             `json:"final_size_bytes,omitempty"`
	ThumbnailS3Key      string             `json:"thumbnail_s3_key,omitempty"`
	ContactSheetS3Key   string             `json:"contact_sheet_s3_key,omitempty"`
	WordTimingsS3Key    string             `json:"word_timings_s3_key,omitempty"`
	ActiveSceneVersions json.RawMessage    `json:"active_scene_versions,omitempty"`
	RenderProvenance    string             `json:"render_provenance,omitempty"`
	DegradedReason      string             `json:"degraded_reason,omitempty"`
	ExpiresAt           *time.Time         `json:"expires_at,omitempty"`
	QuotaDeferredUntil  *time.Time         `json:"quota_deferred_until,omitempty"`
	YTVideoID           string             `json:"yt_video_id,omitempty"`
	ErrorMessage        *string            `json:"error_message,omitempty"`
	Decision            *db.ReviewDecision `json:"decision,omitempty"`
}

// newRunFromStateInput maps an UpdateRunStateInput onto a fresh db.Run row.
//
// Pre-conditions: in must already have passed the UpdateRunStateActivity input
// validation.
// Post-conditions: returns a db.Run whose nullable string columns are nil whenever
// the matching input field is empty, whose StartedAt is the current UTC instant,
// and which never carries artefact bytes or credentials.
func newRunFromStateInput(in UpdateRunStateInput) db.Run {
	return db.Run{
		WorkflowID:          in.WorkflowID,
		TopicID:             in.TopicID,
		ChannelID:           in.ChannelID,
		State:               in.State,
		GateVersion:         in.GateVersion,
		ScriptS3Key:         optionalRunString(in.ScriptS3Key),
		FinalS3Key:          optionalRunString(in.FinalS3Key),
		FinalSizeBytes:      in.FinalSizeBytes,
		ThumbnailS3Key:      optionalRunString(in.ThumbnailS3Key),
		ContactSheetS3Key:   optionalRunString(in.ContactSheetS3Key),
		WordTimingsS3Key:    optionalRunString(in.WordTimingsS3Key),
		ActiveSceneVersions: in.ActiveSceneVersions,
		RenderProvenance:    in.RenderProvenance,
		DegradedReason:      optionalRunString(in.DegradedReason),
		ExpiresAt:           in.ExpiresAt,
		QuotaDeferredUntil:  in.QuotaDeferredUntil,
		YTVideoID:           optionalRunString(in.YTVideoID),
		ErrorMessage:        in.ErrorMessage,
		StartedAt:           time.Now().UTC(),
	}
}

// UpdateRunStateActivity persists a run state transition and, optionally, creates
// the run row or records a reviewer decision.
//
// Pre-conditions: a.repo must be configured; in.WorkflowID and in.State must be
// non-empty; when in.CreateIfMissing is true in.ChannelID must be positive;
// in.ActiveSceneVersions must be valid JSON when present.
// Post-conditions: with in.CreateIfMissing the activity inserts a complete run row
// through Repo.CreateRun, otherwise it updates state, error message and populated
// artifacts through Repo.UpdateRun, and when in.Decision is non-nil it records exactly one
// Repo.RecordReviewDecision afterwards; it returns a wrapped error for any
// repository failure (retryable) and ErrInvalidConfig or ErrInvalidInput for
// unusable input; it never writes to S3 and never logs artefact contents.
func (a *CPUActivities) UpdateRunStateActivity(ctx context.Context, in UpdateRunStateInput) error {
	if err := requireDependency(a.repo, "CPUActivitiesConfig.Repo"); err != nil {
		return err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return fmt.Errorf("%w: UpdateRunStateInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(string(in.State)) == "" {
		return fmt.Errorf("%w: UpdateRunStateInput.State is required", ErrInvalidInput)
	}
	if in.CreateIfMissing {
		if in.ChannelID <= 0 {
			return fmt.Errorf("%w: UpdateRunStateInput.ChannelID is required to create a run", ErrInvalidInput)
		}
		if err := a.repo.CreateRun(ctx, newRunFromStateInput(in)); err != nil {
			return fmt.Errorf("workflows: create run %q: %w", in.WorkflowID, err)
		}
	} else if err := a.repo.UpdateRun(ctx, newRunFromStateInput(in)); err != nil {
		return fmt.Errorf("workflows: update run %q state: %w", in.WorkflowID, err)
	}
	if in.Decision != nil {
		if _, err := a.repo.RecordReviewDecision(ctx, *in.Decision); err != nil {
			return fmt.Errorf("workflows: record review decision for %q: %w", in.WorkflowID, err)
		}
	}
	return nil
}
