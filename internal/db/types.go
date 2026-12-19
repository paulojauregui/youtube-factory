package db

import (
	"context"
	"encoding/json"
	"time"
	_ "time/tzdata"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// Domain constants shared by the store, quota accounting and crypto helpers.
//
// Pre-conditions: none; these are compile-time invariants.
// Post-conditions:
//   - PacificTimezone is the IANA zone anchoring all daily quota accounting.
//   - AES256KeyLength and GCMNonceLength match AES-256-GCM as implemented by
//     crypto/aes plus cipher.NewGCM (96-bit nonce, no AAD length prefix).
//   - DefaultDailyQuotaLimit and DefaultUploadQuotaCost mirror the YouTube
//     Data API v1 default daily quota (10000 units) and the cost of one
//     multipart upload (1650 units).
const (
	PacificTimezone        = "America/Los_Angeles"
	AES256KeyLength        = 32
	GCMNonceLength         = 12
	DefaultDailyQuotaLimit = 10000
	DefaultUploadQuotaCost = 1650
)

// OAuthStatus enumerates the YouTube OAuth lifecycle states persisted in
// channels.oauth_status.
//
// Pre-conditions: values are written verbatim to a TEXT column.
// Post-conditions: only these four values are valid for channels.oauth_status.
type OAuthStatus string

// OAuthStatus values.
//
// Pre-conditions: none.
// Post-conditions: string forms match the SQL defaults in 0001_init.sql.
const (
	OAuthStatusUnconfigured OAuthStatus = "UNCONFIGURED"
	OAuthStatusActive       OAuthStatus = "ACTIVE"
	OAuthStatusExpired      OAuthStatus = "YT_OAUTH_EXPIRED"
	OAuthStatusError        OAuthStatus = "ERROR"
)

// RunState enumerates the workflow state machine values persisted in
// runs.state.
//
// Pre-conditions: values are written verbatim to a TEXT column.
// Post-conditions: terminal states trigger completed_at on UpdateRunState.
type RunState string

// RunState values.
//
// Pre-conditions: none.
// Post-conditions: TerminalRunStates lists the states that end a run.
const (
	RunStateDiscovering         RunState = "DISCOVERING"
	RunStateScripting           RunState = "SCRIPTING"
	RunStatePreProd             RunState = "PREPROD"
	RunStateAwaitingScriptGate  RunState = "AWAITING_SCRIPT_GATE"
	RunStateReadyForVideoWindow RunState = "READY_FOR_VIDEO_WINDOW"
	RunStateRenderingVideo      RunState = "RENDERING_VIDEO"
	RunStateCompositing         RunState = "COMPOSITING"
	RunStateAwaitingFinalReview RunState = "AWAITING_FINAL_REVIEW"
	RunStateQuotaDeferred       RunState = "QUOTA_DEFERRED"
	RunStateUploading           RunState = "UPLOADING"
	RunStatePublished           RunState = "PUBLISHED"
	RunStatePublishedManual     RunState = "PUBLISHED_MANUAL"
	RunStateRejected            RunState = "REJECTED"
	RunStateExpiredUnreviewed   RunState = "EXPIRED_UNREVIEWED"
	RunStateFailed              RunState = "FAILED"
)

// terminalRunStates is the set of states that stamp runs.completed_at.
//
// Pre-conditions: none.
// Post-conditions: the map is read-only after package initialization.
var terminalRunStates = map[RunState]bool{
	RunStatePublished:         true,
	RunStatePublishedManual:   true,
	RunStateRejected:          true,
	RunStateExpiredUnreviewed: true,
	RunStateFailed:            true,
}

// IsTerminal reports whether s terminates the workflow lifecycle.
//
// Pre-conditions: none.
// Post-conditions: returns true exactly for the five terminal states.
func (s RunState) IsTerminal() bool {
	return terminalRunStates[s]
}

// ReasonCode enumerates the whitelisted rejection reasons accepted by
// review_decisions.reason_code.
//
// Pre-conditions: values are written verbatim to a TEXT column guarded by a
// SQL CHECK constraint.
// Post-conditions: Valid reports membership of this closed set.
type ReasonCode string

// ReasonCode values.
//
// Pre-conditions: none.
// Post-conditions: the set matches the SQL CHECK constraint exactly.
const (
	ReasonHallucination  ReasonCode = "hallucination"
	ReasonVisualArtifact ReasonCode = "visual_artifact"
	ReasonSubtitleDesync ReasonCode = "subtitle_desync"
	ReasonAudioIssue     ReasonCode = "audio_issue"
	ReasonPolicyRisk     ReasonCode = "policy_risk"
	ReasonLowHook        ReasonCode = "low_hook"
	ReasonOther          ReasonCode = "other"
)

// Valid reports whether r is one of the seven declared reason codes.
//
// Pre-conditions: none.
// Post-conditions: returns true iff r matches a declared ReasonCode constant.
func (r ReasonCode) Valid() bool {
	switch r {
	case ReasonHallucination, ReasonVisualArtifact, ReasonSubtitleDesync,
		ReasonAudioIssue, ReasonPolicyRisk, ReasonLowHook, ReasonOther:
		return true
	default:
		return false
	}
}

// Channel is the persisted projection of a channels.yaml channel entry.
//
// Pre-conditions: fields are populated exclusively by store scanners or by
// callers building rows for insert.
// Post-conditions: GatePolicy and TimeoutAction mirror the SQL CHECK
// whitelists; BrandTokens round-trips through JSONB.
type Channel struct {
	ID                     int64                `json:"id"`
	Slug                   string               `json:"slug"`
	Niche                  string               `json:"niche"`
	YTChannelID            string               `json:"yt_channel_id"`
	VoicePreset            string               `json:"voice_preset"`
	MusicGenre             string               `json:"music_genre"`
	GatePolicy             config.GatePolicy    `json:"gate_policy"`
	ScriptGateTimeoutHours int                  `json:"script_gate_timeout_hours"`
	FinalGateTimeoutHours  int                  `json:"final_gate_timeout_hours"`
	TimeoutAction          config.TimeoutAction `json:"timeout_action"`
	ReservedDailySlots     int                  `json:"reserved_daily_slots"`
	PriorityWeight         int                  `json:"priority_weight"`
	PublishCadenceHours    int                  `json:"publish_cadence_hours"`
	MaxDailyUploads        int                  `json:"max_daily_uploads"`
	BrandTokens            config.BrandTokens   `json:"brand_tokens"`
	OAuthStatus            OAuthStatus          `json:"oauth_status"`
	Enabled                bool                 `json:"enabled"`
	CreatedAt              time.Time            `json:"created_at"`
	UpdatedAt              time.Time            `json:"updated_at"`
}

// ChannelOAuthToken holds decrypted OAuth material for one channel.
//
// Pre-conditions: TokenJSON is only ever populated by GetChannelOAuthToken
// after successful AES-256-GCM authentication.
// Post-conditions: TokenJSON is excluded from JSON serialization so it can
// never leak through logs, HTTP responses or telemetry dumps.
type ChannelOAuthToken struct {
	ChannelID      int64      `json:"channel_id"`
	TokenJSON      []byte     `json:"-"`
	TokenExpiry    *time.Time `json:"token_expiry,omitempty"`
	LastVerifiedAt *time.Time `json:"last_verified_at,omitempty"`
	LastError      *string    `json:"last_error,omitempty"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// Topic is a discovered subject candidate awaiting scripting.
//
// Pre-conditions: SourceURLHash is a stable digest of the originating URL.
// Post-conditions: Status starts at "DISCOVERED" for freshly inserted rows.
type Topic struct {
	ID            int64     `json:"id"`
	ChannelID     int64     `json:"channel_id"`
	SourceURLHash string    `json:"source_url_hash"`
	Title         string    `json:"title"`
	Summary       string    `json:"summary"`
	SourceURL     string    `json:"source_url"`
	TrendingScore float64   `json:"trending_score"`
	Status        string    `json:"status"`
	DiscoveredAt  time.Time `json:"discovered_at"`
}

// Run is one end-to-end workflow execution row.
//
// Pre-conditions: WorkflowID is globally unique; ActiveSceneVersions and
// StageTimingsJSON hold raw JSONB bytes (or nil when the column is NULL).
// Post-conditions: scanners never leave JSONB fields as invalid JSON, and
// terminal states are reported by RunState.IsTerminal.
type Run struct {
	WorkflowID          string          `json:"workflow_id"`
	TopicID             *int64          `json:"topic_id,omitempty"`
	ChannelID           int64           `json:"channel_id"`
	State               RunState        `json:"state"`
	GateVersion         int             `json:"gate_version"`
	ScriptS3Key         *string         `json:"script_s3_key,omitempty"`
	FinalS3Key          *string         `json:"final_s3_key,omitempty"`
	ThumbnailS3Key      *string         `json:"thumbnail_s3_key,omitempty"`
	ContactSheetS3Key   *string         `json:"contact_sheet_s3_key,omitempty"`
	WordTimingsS3Key    *string         `json:"word_timings_s3_key,omitempty"`
	ActiveSceneVersions json.RawMessage `json:"active_scene_versions,omitempty"`
	RenderProvenance    string          `json:"render_provenance"`
	DegradedReason      *string         `json:"degraded_reason,omitempty"`
	RenderDurationMS    *int64          `json:"render_duration_ms,omitempty"`
	StageTimingsJSON    json.RawMessage `json:"stage_timings_json,omitempty"`
	FinalSizeBytes      *int64          `json:"final_size_bytes,omitempty"`
	PriorityRank        int             `json:"priority_rank"`
	QuotaDeferredUntil  *time.Time      `json:"quota_deferred_until,omitempty"`
	ExpiresAt           *time.Time      `json:"expires_at,omitempty"`
	YTVideoID           *string         `json:"yt_video_id,omitempty"`
	ErrorMessage        *string         `json:"error_message,omitempty"`
	StartedAt           time.Time       `json:"started_at"`
	CompletedAt         *time.Time      `json:"completed_at,omitempty"`
}

// ReviewDecision is an immutable audit row for one human gate decision.
//
// Pre-conditions: GateVersion >= 1 and ReasonCode, when set, is Valid.
// Post-conditions: DecidedAt is assigned by the database clock.
type ReviewDecision struct {
	ID          int64       `json:"id"`
	WorkflowID  string      `json:"workflow_id"`
	Gate        string      `json:"gate"`
	GateVersion int         `json:"gate_version"`
	Reviewer    string      `json:"reviewer"`
	Decision    string      `json:"decision"`
	ReasonCode  *ReasonCode `json:"reason_code,omitempty"`
	Notes       string      `json:"notes"`
	DecidedAt   time.Time   `json:"decided_at"`
}

// QuotaLedger is the per-Pacific-day YouTube API quota accounting row.
//
// Pre-conditions: UsageDatePT is midnight UTC of the PT calendar day as
// produced by PTUsageDate.
// Post-conditions: a missing ledger row is reported as a zeroed ledger rather
// than ErrNotFound.
type QuotaLedger struct {
	UsageDatePT   time.Time `json:"usage_date_pt"`
	UnitsConsumed int       `json:"units_consumed"`
	UploadsCount  int       `json:"uploads_count"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// VideoMetric is one daily analytics snapshot for a published run.
//
// Pre-conditions: WorkflowID, YTVideoID and SnapshotDate are non-empty.
// Post-conditions: at most one row exists per (workflow_id, snapshot_date).
type VideoMetric struct {
	ID                 int64     `json:"id"`
	WorkflowID         string    `json:"workflow_id"`
	YTVideoID          string    `json:"yt_video_id"`
	SnapshotDate       time.Time `json:"snapshot_date"`
	Views              int64     `json:"views"`
	EngagedViews       int64     `json:"engaged_views"`
	AvgViewDurationSec float32   `json:"avg_view_duration_sec"`
	AvgViewPct         float32   `json:"avg_view_pct"`
	VVSAPct            float32   `json:"vvsa_pct"`
	EstimatedRPMMicros int64     `json:"estimated_rpm_micros"`
	SyncedAt           time.Time `json:"synced_at"`
}

// DRRCandidate is one deficit-round-robin dispatch candidate produced by
// SelectQuotaDeferredDRR or RankDRRCandidates.
//
// Pre-conditions: SlotWave is the 1-based upload slot the run would occupy
// today, and SlotWave <= MaxDailyUploads.
// Post-conditions: RankDRRCandidates orders candidates by reserved slot, then
// by the fairness ratio PriorityWeight/(Recent7DUploads+SlotWave).
type DRRCandidate struct {
	WorkflowID          string    `json:"workflow_id"`
	ChannelID           int64     `json:"channel_id"`
	ChannelSlug         string    `json:"channel_slug"`
	PriorityWeight      int       `json:"priority_weight"`
	ReservedDailySlots  int       `json:"reserved_daily_slots"`
	MaxDailyUploads     int       `json:"max_daily_uploads"`
	PublishCadenceHours int       `json:"publish_cadence_hours"`
	UploadsToday        int       `json:"uploads_today"`
	Recent7DUploads     int       `json:"recent_7d_uploads"`
	SlotWave            int       `json:"slot_wave"`
	PriorityRank        int       `json:"priority_rank"`
	StartedAt           time.Time `json:"started_at"`
}

// DBTX is the consumer-defined subset of pgx used by single-statement
// repositories, allowing in-package test doubles.
//
// Pre-conditions: implementations must be safe for concurrent use.
// Post-conditions: QueryRow returns a pgx.Row that yields pgx.ErrNoRows when
// the result set is empty.
type DBTX interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Pool is the consumer-defined database handle used by Store: the DBTX surface
// plus explicit transactions, health checks and teardown.
//
// Pre-conditions: implementations must be safe for concurrent use.
// Post-conditions: BeginTx returns a pgx.Tx whose Commit/Rollback are the only
// ways the transaction ends.
type Pool interface {
	DBTX
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Ping(ctx context.Context) error
	Close()
}

// Compile-time proof that the real driver satisfies the consumer interface.
//
// Pre-conditions: none.
// Post-conditions: any pgxpool.Pool API regression breaks the build, not
// production.
var _ Pool = (*pgxpool.Pool)(nil)

// PTUsageDate normalizes t to midnight UTC of its America/Los_Angeles calendar
// day, the anchor for daily quota accounting.
//
// Pre-conditions: none (any instant, any location).
// Post-conditions: the result has time zone time.UTC and time 00:00:00.000 of
// the PT calendar day containing t.
func PTUsageDate(t time.Time) time.Time {
	loc, err := time.LoadLocation(PacificTimezone)
	if err != nil {
		loc = time.UTC
	}
	pt := t.In(loc)
	return time.Date(pt.Year(), pt.Month(), pt.Day(), 0, 0, 0, 0, time.UTC)
}

// PTDateString renders the PT calendar day of t as an ISO-8601 date.
//
// Pre-conditions: none.
// Post-conditions: returns "YYYY-MM-DD" for PTUsageDate(t).
func PTDateString(t time.Time) string {
	return PTUsageDate(t).Format("2006-01-02")
}

// timestampOrNull maps the zero time to a SQL NULL for COALESCE-backed columns.
//
// Pre-conditions: none.
// Post-conditions: returns nil for a zero time, otherwise the value itself.
func timestampOrNull(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// rawMessageBytes converts optional JSONB to a SQL NULL-safe argument.
//
// Pre-conditions: none.
// Post-conditions: returns nil for empty JSON, otherwise the raw bytes so
// PostgreSQL stores them as jsonb.
func rawMessageBytes(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return []byte(raw)
}
