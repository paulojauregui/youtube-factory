package db

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// channelColumns is the canonical SELECT list for Channel projections.
//
// Pre-conditions: none.
// Post-conditions: column order matches scanChannel exactly.
const channelColumns = `id, slug, niche, yt_channel_id, voice_preset, music_genre, gate_policy,
	script_gate_timeout_hours, final_gate_timeout_hours, timeout_action, reserved_daily_slots,
	priority_weight, publish_cadence_hours, max_daily_uploads, brand_tokens, oauth_status,
	enabled, created_at, updated_at`

// topicColumns is the canonical SELECT list for Topic projections.
//
// Pre-conditions: none.
// Post-conditions: column order matches scanTopic exactly.
const topicColumns = `id, channel_id, source_url_hash, title, summary, source_url,
	trending_score, status, discovered_at`

// runColumns is the canonical SELECT list for Run projections.
//
// Pre-conditions: none.
// Post-conditions: column order matches scanRun exactly.
const runColumns = `workflow_id, topic_id, channel_id, state, gate_version, script_s3_key,
	final_s3_key, thumbnail_s3_key, contact_sheet_s3_key, word_timings_s3_key,
	active_scene_versions, render_provenance, degraded_reason, render_duration_ms,
	stage_timings_json, final_size_bytes, priority_rank, quota_deferred_until, expires_at,
	yt_video_id, error_message, started_at, completed_at`

// reviewDecisionColumns is the canonical SELECT list for ReviewDecision rows.
//
// Pre-conditions: none.
// Post-conditions: column order matches scanReviewDecision exactly.
const reviewDecisionColumns = `id, workflow_id, gate, gate_version, reviewer, decision,
	reason_code, notes, decided_at`

// videoMetricColumns is the canonical SELECT list for VideoMetric rows.
//
// Pre-conditions: none.
// Post-conditions: column order matches scanVideoMetric exactly.
const videoMetricColumns = `id, workflow_id, yt_video_id, snapshot_date, views, engaged_views,
	avg_view_duration_sec, avg_view_pct, vvsa_pct, estimated_rpm_micros, synced_at`

// scanChannel projects one pgx row onto a Channel, decoding JSONB and enums.
//
// Pre-conditions: row yields exactly the channelColumns order.
// Post-conditions: brand_tokens JSON is unmarshalled into BrandTokens; enum
// TEXT values are converted to their typed representations.
func scanChannel(row pgx.Row) (Channel, error) {
	var (
		ch          Channel
		gatePolicy  string
		timeoutAct  string
		oauthStatus string
		brandRaw    []byte
	)
	err := row.Scan(
		&ch.ID,
		&ch.Slug,
		&ch.Niche,
		&ch.YTChannelID,
		&ch.VoicePreset,
		&ch.MusicGenre,
		&gatePolicy,
		&ch.ScriptGateTimeoutHours,
		&ch.FinalGateTimeoutHours,
		&timeoutAct,
		&ch.ReservedDailySlots,
		&ch.PriorityWeight,
		&ch.PublishCadenceHours,
		&ch.MaxDailyUploads,
		&brandRaw,
		&oauthStatus,
		&ch.Enabled,
		&ch.CreatedAt,
		&ch.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Channel{}, fmt.Errorf("%w: channel", ErrNotFound)
		}
		return Channel{}, fmt.Errorf("db: scan channel: %w", err)
	}
	ch.GatePolicy = config.GatePolicy(gatePolicy)
	ch.TimeoutAction = config.TimeoutAction(timeoutAct)
	ch.OAuthStatus = OAuthStatus(oauthStatus)
	if len(brandRaw) > 0 {
		if err := json.Unmarshal(brandRaw, &ch.BrandTokens); err != nil {
			return Channel{}, fmt.Errorf("db: decode brand tokens: %w", err)
		}
	}
	return ch, nil
}

// scanTopic projects one pgx row onto a Topic.
//
// Pre-conditions: row yields exactly the topicColumns order.
// Post-conditions: returns ErrNotFound (wrapped) for an empty result set.
func scanTopic(row pgx.Row) (Topic, error) {
	var t Topic
	err := row.Scan(
		&t.ID,
		&t.ChannelID,
		&t.SourceURLHash,
		&t.Title,
		&t.Summary,
		&t.SourceURL,
		&t.TrendingScore,
		&t.Status,
		&t.DiscoveredAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Topic{}, fmt.Errorf("%w: topic", ErrNotFound)
		}
		return Topic{}, fmt.Errorf("db: scan topic: %w", err)
	}
	return t, nil
}

// scanRun projects one pgx row onto a Run, decoding JSONB and enums.
//
// Pre-conditions: row yields exactly the runColumns order.
// Post-conditions: JSONB columns are carried as json.RawMessage and NULL
// columns leave their pointers nil.
func scanRun(row pgx.Row) (Run, error) {
	var (
		r               Run
		state           string
		activeSceneRaw  []byte
		stageTimingsRaw []byte
	)
	err := row.Scan(
		&r.WorkflowID,
		&r.TopicID,
		&r.ChannelID,
		&state,
		&r.GateVersion,
		&r.ScriptS3Key,
		&r.FinalS3Key,
		&r.ThumbnailS3Key,
		&r.ContactSheetS3Key,
		&r.WordTimingsS3Key,
		&activeSceneRaw,
		&r.RenderProvenance,
		&r.DegradedReason,
		&r.RenderDurationMS,
		&stageTimingsRaw,
		&r.FinalSizeBytes,
		&r.PriorityRank,
		&r.QuotaDeferredUntil,
		&r.ExpiresAt,
		&r.YTVideoID,
		&r.ErrorMessage,
		&r.StartedAt,
		&r.CompletedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Run{}, fmt.Errorf("%w: run", ErrNotFound)
		}
		return Run{}, fmt.Errorf("db: scan run: %w", err)
	}
	r.State = RunState(state)
	if len(activeSceneRaw) > 0 {
		r.ActiveSceneVersions = json.RawMessage(activeSceneRaw)
	}
	if len(stageTimingsRaw) > 0 {
		r.StageTimingsJSON = json.RawMessage(stageTimingsRaw)
	}
	return r, nil
}

// scanReviewDecision projects one pgx row onto a ReviewDecision.
//
// Pre-conditions: row yields exactly the reviewDecisionColumns order.
// Post-conditions: a NULL reason_code leaves ReasonCode nil.
func scanReviewDecision(row pgx.Row) (ReviewDecision, error) {
	var (
		d      ReviewDecision
		reason *string
	)
	err := row.Scan(
		&d.ID,
		&d.WorkflowID,
		&d.Gate,
		&d.GateVersion,
		&d.Reviewer,
		&d.Decision,
		&reason,
		&d.Notes,
		&d.DecidedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ReviewDecision{}, fmt.Errorf("%w: review decision", ErrNotFound)
		}
		return ReviewDecision{}, fmt.Errorf("db: scan review decision: %w", err)
	}
	if reason != nil {
		rc := ReasonCode(*reason)
		d.ReasonCode = &rc
	}
	return d, nil
}

// scanVideoMetric projects one pgx row onto a VideoMetric.
//
// Pre-conditions: row yields exactly the videoMetricColumns order.
// Post-conditions: returns ErrNotFound (wrapped) for an empty result set.
func scanVideoMetric(row pgx.Row) (VideoMetric, error) {
	var m VideoMetric
	err := row.Scan(
		&m.ID,
		&m.WorkflowID,
		&m.YTVideoID,
		&m.SnapshotDate,
		&m.Views,
		&m.EngagedViews,
		&m.AvgViewDurationSec,
		&m.AvgViewPct,
		&m.VVSAPct,
		&m.EstimatedRPMMicros,
		&m.SyncedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return VideoMetric{}, fmt.Errorf("%w: video metric", ErrNotFound)
		}
		return VideoMetric{}, fmt.Errorf("db: scan video metric: %w", err)
	}
	return m, nil
}
