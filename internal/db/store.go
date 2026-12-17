// Package db implements the PostgreSQL persistence layer for the YouTube
// Factory pipeline: embedded idempotent migrations, typed repositories for
// channels, topics, runs, review decisions, the Pacific-time quota ledger and
// video metrics, plus an AES-256-GCM encrypted YouTube OAuth token store whose
// ciphertexts are cryptographically bound to their owning channel id.
package db

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulojauregui/youtube-factory/internal/config"

	_ "time/tzdata"
)

// migrationsFS embeds every SQL migration shipped with this package so the
// binary is self-contained (no on-disk migration directory at runtime).
//
// Pre-conditions: none (populated by the compiler at build time).
// Post-conditions: files live under the "migrations" directory of the embed FS.
//
//go:embed migrations/*.sql
var migrationsFS embed.FS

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

// Sentinel errors. Callers MUST classify failures with errors.Is rather than
// string comparison.
//
// Pre-conditions: none.
// Post-conditions:
//   - Errors are never constructed by concatenating user data, key material or
//     plaintext OAuth payloads; wrap with fmt.Errorf("%w: ...") to add context.
//   - ErrQuotaExceeded signals the atomic conditional upsert tripped.
var (
	ErrNotFound      = errors.New("db: record not found")
	ErrQuotaExceeded = errors.New("db: daily youtube quota exceeded")
	ErrInvalidKey    = errors.New("db: invalid oauth encryption key")
	ErrDecryptFailed = errors.New("db: oauth token decryption failed")
	ErrInvalidInput  = errors.New("db: invalid input")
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

// TokenCipher encrypts and decrypts OAuth token payloads with AES-256-GCM.
//
// Pre-conditions: the zero value is not usable; construct via
// NewTokenCipher or NewTokenCipherFromBase64.
// Post-conditions: the key is a defensive copy that callers cannot mutate, and
// randReader supplies nonce entropy (crypto/rand.Reader by default, swappable
// inside this package for deterministic failure injection in tests).
type TokenCipher struct {
	key        []byte
	randReader io.Reader
}

// NewTokenCipher builds a TokenCipher from a raw 32-byte key.
//
// Pre-conditions: len(key) == AES256KeyLength (32).
// Post-conditions:
//   - Returns ErrInvalidKey (wrapped) when the length is wrong; key contents
//     are never echoed in the error.
//   - The stored key is a defensive copy, so later caller mutation of key has
//     no effect on the cipher.
func NewTokenCipher(key []byte) (*TokenCipher, error) {
	if len(key) != AES256KeyLength {
		return nil, fmt.Errorf("%w: expected %d bytes", ErrInvalidKey, AES256KeyLength)
	}
	copied := make([]byte, len(key))
	copy(copied, key)
	return &TokenCipher{key: copied, randReader: rand.Reader}, nil
}

// NewTokenCipherFromBase64 builds a TokenCipher from a standard-base64 encoded
// 32-byte key such as the value supplied in OAUTH_ENC_KEY.
//
// Pre-conditions: b64Key is standard base64 (padded) decoding to exactly
// AES256KeyLength bytes; surrounding whitespace is tolerated.
// Post-conditions: returns ErrInvalidKey (wrapped) on decoding or length
// failure without echoing the secret input.
func NewTokenCipherFromBase64(b64Key string) (*TokenCipher, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64Key))
	if err != nil {
		return nil, fmt.Errorf("%w: base64 decode failed", ErrInvalidKey)
	}
	if len(raw) != AES256KeyLength {
		return nil, fmt.Errorf("%w: decoded length %d", ErrInvalidKey, len(raw))
	}
	return NewTokenCipher(raw)
}

// Encrypt seals plaintext with AES-256-GCM under a fresh random nonce.
//
// Pre-conditions: c != nil and len(plaintext) > 0.
// Post-conditions:
//   - nonce has exactly GCMNonceLength bytes and is drawn from c.randReader.
//   - ciphertext authenticates plaintext together with aad; reusing the same
//     cipher on identical plaintext yields distinct nonces.
//   - Entropy failures return ErrDecryptFailed-free wrapped errors, never
//     partial ciphertext.
func (c *TokenCipher) Encrypt(plaintext, aad []byte) ([]byte, []byte, error) {
	if c == nil {
		return nil, nil, fmt.Errorf("%w: nil cipher", ErrInvalidInput)
	}
	if len(plaintext) == 0 {
		return nil, nil, fmt.Errorf("%w: empty plaintext", ErrInvalidInput)
	}
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrInvalidKey, err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(c.randReader, nonce); err != nil {
		return nil, nil, fmt.Errorf("db: nonce generation failed: %w", err)
	}
	return gcm.Seal(nil, nonce, plaintext, aad), nonce, nil
}

// Decrypt authenticates and opens an AES-256-GCM ciphertext.
//
// Pre-conditions: c != nil, len(nonce) == GCMNonceLength and
// len(ciphertext) >= gcm.Overhead().
// Post-conditions: returns the exact plaintext on success; returns
// ErrDecryptFailed (wrapped) for bad nonce length, undersized ciphertext, or
// any authentication failure (tampered ciphertext, wrong key, wrong nonce or
// wrong AAD). No plaintext is ever included in error text.
func (c *TokenCipher) Decrypt(ciphertext, nonce, aad []byte) ([]byte, error) {
	if c == nil {
		return nil, fmt.Errorf("%w: nil cipher", ErrInvalidInput)
	}
	if len(nonce) != GCMNonceLength {
		return nil, fmt.Errorf("%w: nonce length %d", ErrDecryptFailed, len(nonce))
	}
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	if len(ciphertext) < gcm.Overhead() {
		return nil, fmt.Errorf("%w: ciphertext shorter than tag", ErrDecryptFailed)
	}
	plaintext, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("%w: authentication failed", ErrDecryptFailed)
	}
	return plaintext, nil
}

// channelTokenAAD binds channel_oauth_tokens ciphertexts to their owning
// channel id.
//
// Pre-conditions: channelID is the channel that owns the token row.
// Post-conditions: returns the deterministic bytes "channel:<channelID>";
// decrypting under a different channel id always fails authentication.
func channelTokenAAD(channelID int64) []byte {
	return []byte(fmt.Sprintf("channel:%d", channelID))
}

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

// Store is the persistence facade over a connection pool and the OAuth cipher.
//
// Pre-conditions: construct with New or NewWithPool; the zero value is invalid.
// Post-conditions: all repository methods are safe for concurrent use and
// never log or echo plaintext OAuth material.
type Store struct {
	pool   Pool
	cipher *TokenCipher
}

// New opens a pool from dsn and returns a ready Store.
//
// Pre-conditions: dsn is a non-empty PostgreSQL connection string and
// oauthKeyBase64 is standard base64 of a 32-byte AES-256 key.
// Post-conditions:
//   - On success the pool is live (Ping succeeded under ctx) and owned by the
//     returned Store; call Close when done.
//   - On any failure no resources leak: the cipher error is returned directly,
//     and a ping failure closes the pool before returning.
func New(ctx context.Context, dsn string, oauthKeyBase64 string) (*Store, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty dsn", ErrInvalidInput)
	}
	tokenCipher, err := NewTokenCipherFromBase64(oauthKeyBase64)
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("db: parse dsn: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("db: ping pool: %w", err)
	}
	return &Store{pool: pool, cipher: tokenCipher}, nil
}

// NewWithPool wires an existing pool (or test double) and cipher into a Store.
//
// Pre-conditions: pool != nil and cipher != nil.
// Post-conditions: returns ErrInvalidInput when either dependency is missing;
// otherwise the Store borrows the pool without owning its lifecycle.
func NewWithPool(pool Pool, tokenCipher *TokenCipher) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: nil pool", ErrInvalidInput)
	}
	if tokenCipher == nil {
		return nil, fmt.Errorf("%w: nil cipher", ErrInvalidInput)
	}
	return &Store{pool: pool, cipher: tokenCipher}, nil
}

// Ping verifies pool connectivity.
//
// Pre-conditions: s != nil.
// Post-conditions: returns nil only when a server round-trip succeeded.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close releases the underlying pool.
//
// Pre-conditions: s != nil and Close is called at most once.
// Post-conditions: subsequent repository calls fail rather than panic.
func (s *Store) Close() {
	s.pool.Close()
}

// Migrate applies the embedded migrations under "migrations".
//
// Pre-conditions: s != nil and ctx is not already cancelled.
// Post-conditions: returns the versions applied by this call, in lexicographic
// order; previously applied versions are skipped and omitted.
func (s *Store) Migrate(ctx context.Context) ([]string, error) {
	return s.MigrateFS(ctx, migrationsFS, "migrations")
}

// MigrateFS applies every *.sql file of dir in lexicographic order.
//
// Pre-conditions: s != nil, fsys != nil and dir != "".
// Post-conditions:
//   - schema_migrations exists.
//   - Each not-yet-applied file runs in its own transaction together with its
//     version insert, so a failing migration leaves no partial state and no
//     schema_migrations row.
//   - Already-applied versions are skipped without executing their SQL.
//   - On the first failure the migration run stops and the error is returned.
func (s *Store) MigrateFS(ctx context.Context, fsys fs.FS, dir string) ([]string, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: nil store", ErrInvalidInput)
	}
	if fsys == nil {
		return nil, fmt.Errorf("%w: nil migration fs", ErrInvalidInput)
	}
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("%w: empty migration dir", ErrInvalidInput)
	}
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
	version TEXT PRIMARY KEY,
	applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`); err != nil {
		return nil, fmt.Errorf("db: ensure schema_migrations: %w", err)
	}
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("db: read migrations dir: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)

	applied := make([]string, 0, len(names))
	for _, version := range names {
		didApply, err := s.applyMigration(ctx, fsys, dir, version)
		if err != nil {
			return applied, err
		}
		if didApply {
			applied = append(applied, version)
		}
	}
	return applied, nil
}

// applyMigration runs one migration file inside its own transaction.
//
// Pre-conditions: fsys contains dir/name and s is initialized.
// Post-conditions:
//   - Returns (true, nil) when the SQL and its schema_migrations insert
//     committed atomically in this call.
//   - Returns (false, nil) when the version was already recorded, in which case
//     the file's SQL is not executed at all.
//   - Returns (false, err) with the transaction rolled back on any failure.
func (s *Store) applyMigration(ctx context.Context, fsys fs.FS, dir, version string) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("db: begin migration tx %s: %w", version, err)
	}
	defer func() {
		// Best-effort cleanup: a no-op once the tx is committed.
		_ = tx.Rollback(ctx)
	}()

	var alreadyApplied bool
	if err := tx.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)", version,
	).Scan(&alreadyApplied); err != nil {
		return false, fmt.Errorf("db: check migration %s: %w", version, err)
	}
	if alreadyApplied {
		return false, nil
	}

	sqlBytes, err := fs.ReadFile(fsys, path.Join(dir, version))
	if err != nil {
		return false, fmt.Errorf("db: read migration %s: %w", version, err)
	}
	if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
		return false, fmt.Errorf("db: apply migration %s: %w", version, err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version) VALUES ($1)", version); err != nil {
		return false, fmt.Errorf("db: record migration %s: %w", version, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("db: commit migration %s: %w", version, err)
	}
	return true, nil
}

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

// UpsertChannel inserts or refreshes a channel from its declarative config.
//
// Pre-conditions: ch.Slug != "".
// Post-conditions:
//   - Declarative fields (niche, voice, music, gates, cadence, brand tokens,
//     enablement) are synced from channels.yaml.
//   - oauth_status and id are preserved on conflict because they are runtime
//     state owned by the OAuth and scheduler subsystems.
//   - Returns the fully scanned row as stored.
func (s *Store) UpsertChannel(ctx context.Context, ch config.ChannelConfig) (Channel, error) {
	if strings.TrimSpace(ch.Slug) == "" {
		return Channel{}, fmt.Errorf("%w: empty channel slug", ErrInvalidInput)
	}
	brandTokens, err := json.Marshal(ch.BrandTokens)
	if err != nil {
		return Channel{}, fmt.Errorf("db: marshal brand tokens: %w", err)
	}
	row := s.pool.QueryRow(ctx, `
INSERT INTO channels (
	slug, niche, yt_channel_id, voice_preset, music_genre, gate_policy,
	script_gate_timeout_hours, final_gate_timeout_hours, timeout_action,
	reserved_daily_slots, priority_weight, publish_cadence_hours,
	max_daily_uploads, brand_tokens, enabled
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
)
ON CONFLICT (slug) DO UPDATE SET
	niche = EXCLUDED.niche,
	yt_channel_id = EXCLUDED.yt_channel_id,
	voice_preset = EXCLUDED.voice_preset,
	music_genre = EXCLUDED.music_genre,
	gate_policy = EXCLUDED.gate_policy,
	script_gate_timeout_hours = EXCLUDED.script_gate_timeout_hours,
	final_gate_timeout_hours = EXCLUDED.final_gate_timeout_hours,
	timeout_action = EXCLUDED.timeout_action,
	reserved_daily_slots = EXCLUDED.reserved_daily_slots,
	priority_weight = EXCLUDED.priority_weight,
	publish_cadence_hours = EXCLUDED.publish_cadence_hours,
	max_daily_uploads = EXCLUDED.max_daily_uploads,
	brand_tokens = EXCLUDED.brand_tokens,
	enabled = EXCLUDED.enabled,
	updated_at = NOW()
RETURNING `+channelColumns,
		ch.Slug,
		ch.Niche,
		ch.YTChannelID,
		ch.VoicePreset,
		ch.MusicGenre,
		string(ch.GatePolicy),
		ch.ScriptGateTimeoutHours,
		ch.FinalGateTimeoutHours,
		string(ch.TimeoutAction),
		ch.ReservedDailySlots,
		ch.PriorityWeight,
		ch.PublishCadenceHours,
		ch.MaxDailyUploads,
		brandTokens,
		ch.Enabled,
	)
	return scanChannel(row)
}

// GetChannelBySlug loads one channel by its unique slug.
//
// Pre-conditions: slug != "".
// Post-conditions: returns ErrNotFound (wrapped) when no row matches.
func (s *Store) GetChannelBySlug(ctx context.Context, slug string) (Channel, error) {
	if strings.TrimSpace(slug) == "" {
		return Channel{}, fmt.Errorf("%w: empty slug", ErrInvalidInput)
	}
	row := s.pool.QueryRow(ctx, "SELECT "+channelColumns+" FROM channels WHERE slug = $1", slug)
	return scanChannel(row)
}

// GetChannelByID loads one channel by primary key.
//
// Pre-conditions: id > 0.
// Post-conditions: returns ErrNotFound (wrapped) when no row matches.
func (s *Store) GetChannelByID(ctx context.Context, id int64) (Channel, error) {
	if id <= 0 {
		return Channel{}, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	row := s.pool.QueryRow(ctx, "SELECT "+channelColumns+" FROM channels WHERE id = $1", id)
	return scanChannel(row)
}

// ListEnabledChannels returns every enabled channel in scheduling order.
//
// Pre-conditions: none.
// Post-conditions: rows are ordered by priority_weight DESC, id ASC; an empty
// result is a nil slice and a nil error.
func (s *Store) ListEnabledChannels(ctx context.Context) ([]Channel, error) {
	rows, err := s.pool.Query(ctx,
		"SELECT "+channelColumns+" FROM channels WHERE enabled = TRUE ORDER BY priority_weight DESC, id ASC")
	if err != nil {
		return nil, fmt.Errorf("db: list enabled channels: %w", err)
	}
	defer rows.Close()

	var out []Channel
	for rows.Next() {
		ch, err := scanChannel(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan enabled channel: %w", err)
		}
		out = append(out, ch)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate enabled channels: %w", err)
	}
	return out, nil
}

// UpdateChannelOAuthStatus flips the persisted OAuth status of a channel.
//
// Pre-conditions: channelID > 0 and status != "".
// Post-conditions: updated_at is refreshed; returns ErrNotFound when no row
// matched channelID.
func (s *Store) UpdateChannelOAuthStatus(ctx context.Context, channelID int64, status OAuthStatus) error {
	if channelID <= 0 {
		return fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if status == "" {
		return fmt.Errorf("%w: empty oauth status", ErrInvalidInput)
	}
	tag, err := s.pool.Exec(ctx,
		"UPDATE channels SET oauth_status = $2, updated_at = NOW() WHERE id = $1",
		channelID, string(status))
	if err != nil {
		return fmt.Errorf("db: update oauth status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: channel %d", ErrNotFound, channelID)
	}
	return nil
}

// UpsertChannelOAuthToken stores AES-256-GCM encrypted OAuth material and
// marks the channel ACTIVE inside a single transaction.
//
// Pre-conditions: channelID > 0 and len(tokenJSON) > 0.
// Post-conditions:
//   - channel_oauth_tokens holds ciphertext plus a fresh 12-byte nonce bound to
//     the AAD "channel:<channelID>"; plaintext is never persisted.
//   - last_error is cleared, last_verified_at and updated_at are NOW().
//   - channels.oauth_status becomes 'ACTIVE'; if no channel row matched, the
//     transaction is rolled back and ErrNotFound is returned.
func (s *Store) UpsertChannelOAuthToken(ctx context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error {
	if channelID <= 0 {
		return fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if len(tokenJSON) == 0 {
		return fmt.Errorf("%w: empty oauth token payload", ErrInvalidInput)
	}
	aad := channelTokenAAD(channelID)
	ciphertext, nonce, err := s.cipher.Encrypt(tokenJSON, aad)
	if err != nil {
		return err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("db: begin oauth upsert: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	if _, err := tx.Exec(ctx, `
INSERT INTO channel_oauth_tokens (
	channel_id, encrypted_token_json, nonce, token_expiry, last_verified_at, last_error, updated_at
) VALUES ($1, $2, $3, $4, NOW(), NULL, NOW())
ON CONFLICT (channel_id) DO UPDATE SET
	encrypted_token_json = EXCLUDED.encrypted_token_json,
	nonce = EXCLUDED.nonce,
	token_expiry = EXCLUDED.token_expiry,
	last_verified_at = NOW(),
	last_error = NULL,
	updated_at = NOW()`,
		channelID, ciphertext, nonce, expiry,
	); err != nil {
		return fmt.Errorf("db: upsert oauth token: %w", err)
	}
	tag, err := tx.Exec(ctx,
		"UPDATE channels SET oauth_status = $2, updated_at = NOW() WHERE id = $1",
		channelID, string(OAuthStatusActive))
	if err != nil {
		return fmt.Errorf("db: activate channel: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: channel %d", ErrNotFound, channelID)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: commit oauth upsert: %w", err)
	}
	return nil
}

// GetChannelOAuthToken loads and decrypts the OAuth token of one channel.
//
// Pre-conditions: channelID > 0.
// Post-conditions:
//   - Returns ErrNotFound (wrapped) when no token row exists.
//   - Returns ErrDecryptFailed when authentication fails, including when the
//     row was written under a different channel id (AAD mismatch).
//   - ChannelOAuthToken.TokenJSON carries the exact plaintext bytes.
func (s *Store) GetChannelOAuthToken(ctx context.Context, channelID int64) (ChannelOAuthToken, error) {
	if channelID <= 0 {
		return ChannelOAuthToken{}, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	var (
		out        ChannelOAuthToken
		ciphertext []byte
		nonce      []byte
	)
	err := s.pool.QueryRow(ctx, `
SELECT encrypted_token_json, nonce, token_expiry, last_verified_at, last_error, updated_at
FROM channel_oauth_tokens WHERE channel_id = $1`, channelID,
	).Scan(&ciphertext, &nonce, &out.TokenExpiry, &out.LastVerifiedAt, &out.LastError, &out.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ChannelOAuthToken{}, fmt.Errorf("%w: oauth token for channel %d", ErrNotFound, channelID)
		}
		return ChannelOAuthToken{}, fmt.Errorf("db: get oauth token: %w", err)
	}
	plaintext, err := s.cipher.Decrypt(ciphertext, nonce, channelTokenAAD(channelID))
	if err != nil {
		return ChannelOAuthToken{}, err
	}
	out.ChannelID = channelID
	out.TokenJSON = plaintext
	return out, nil
}

// RecordChannelOAuthError records an OAuth failure and its channel status
// inside a single transaction.
//
// Pre-conditions: channelID > 0 and status != "".
// Post-conditions:
//   - channels.oauth_status becomes status and channels.updated_at is refreshed.
//   - channel_oauth_tokens.last_error becomes errMsg with updated_at = NOW().
//   - Returns ErrNotFound, with the transaction rolled back, when no channel row
//     matched channelID.
func (s *Store) RecordChannelOAuthError(ctx context.Context, channelID int64, status OAuthStatus, errMsg string) error {
	if channelID <= 0 {
		return fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if status == "" {
		return fmt.Errorf("%w: empty oauth status", ErrInvalidInput)
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("db: begin oauth error: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	tag, err := tx.Exec(ctx,
		"UPDATE channels SET oauth_status = $2, updated_at = NOW() WHERE id = $1",
		channelID, string(status))
	if err != nil {
		return fmt.Errorf("db: record oauth error status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: channel %d", ErrNotFound, channelID)
	}
	if _, err := tx.Exec(ctx,
		"UPDATE channel_oauth_tokens SET last_error = $2, updated_at = NOW() WHERE channel_id = $1",
		channelID, errMsg,
	); err != nil {
		return fmt.Errorf("db: record oauth error detail: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: commit oauth error: %w", err)
	}
	return nil
}

// UpsertTopic inserts a discovered topic, deduplicating on source_url_hash.
//
// Pre-conditions: topic.ChannelID > 0 and SourceURLHash, Title and SourceURL
// are all non-empty.
// Post-conditions:
//   - Fresh insert: returns the persisted row and inserted == true.
//   - Duplicate source_url_hash: returns the pre-existing row and inserted ==
//     false, leaving the stored row untouched.
func (s *Store) UpsertTopic(ctx context.Context, topic Topic) (Topic, bool, error) {
	if topic.ChannelID <= 0 {
		return Topic{}, false, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(topic.SourceURLHash) == "" {
		return Topic{}, false, fmt.Errorf("%w: empty source url hash", ErrInvalidInput)
	}
	if strings.TrimSpace(topic.Title) == "" {
		return Topic{}, false, fmt.Errorf("%w: empty topic title", ErrInvalidInput)
	}
	if strings.TrimSpace(topic.SourceURL) == "" {
		return Topic{}, false, fmt.Errorf("%w: empty source url", ErrInvalidInput)
	}

	row := s.pool.QueryRow(ctx, `
INSERT INTO topics (
	channel_id, source_url_hash, title, summary, source_url, trending_score, status, discovered_at
) VALUES ($1, $2, $3, $4, $5, $6, COALESCE(NULLIF($7, ''), 'DISCOVERED'), COALESCE($8, NOW()))
ON CONFLICT (source_url_hash) DO NOTHING
RETURNING `+topicColumns,
		topic.ChannelID,
		topic.SourceURLHash,
		topic.Title,
		topic.Summary,
		topic.SourceURL,
		topic.TrendingScore,
		topic.Status,
		timestampOrNull(topic.DiscoveredAt),
	)
	inserted, err := scanTopic(row)
	if err == nil {
		return inserted, true, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Topic{}, false, err
	}
	existing, err := scanTopic(s.pool.QueryRow(ctx,
		"SELECT "+topicColumns+" FROM topics WHERE source_url_hash = $1", topic.SourceURLHash))
	if err != nil {
		return Topic{}, false, err
	}
	return existing, false, nil
}

// ListPendingTopics returns discovered topics for one channel, hottest first.
//
// Pre-conditions: channelID > 0 and limit > 0.
// Post-conditions: rows have status 'DISCOVERED' and are ordered by
// trending_score DESC, discovered_at DESC; ErrInvalidInput on bad arguments.
func (s *Store) ListPendingTopics(ctx context.Context, channelID int64, limit int) ([]Topic, error) {
	if channelID <= 0 {
		return nil, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	rows, err := s.pool.Query(ctx, `
SELECT `+topicColumns+` FROM topics
WHERE channel_id = $1 AND status = 'DISCOVERED'
ORDER BY trending_score DESC, discovered_at DESC
LIMIT $2`, channelID, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list pending topics: %w", err)
	}
	defer rows.Close()

	var out []Topic
	for rows.Next() {
		t, err := scanTopic(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan pending topic: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate pending topics: %w", err)
	}
	return out, nil
}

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

// GetQuotaLedger reads the Pacific-day quota row.
//
// Pre-conditions: none.
// Post-conditions: a missing row is reported as a zeroed ledger anchored to
// PTUsageDate(now), not as ErrNotFound.
func (s *Store) GetQuotaLedger(ctx context.Context, now time.Time) (QuotaLedger, error) {
	usageDate := PTUsageDate(now)
	var out QuotaLedger
	err := s.pool.QueryRow(ctx, `
SELECT usage_date_pt, units_consumed, uploads_count, updated_at
FROM quota_ledger WHERE usage_date_pt = $1`, usageDate,
	).Scan(&out.UsageDatePT, &out.UnitsConsumed, &out.UploadsCount, &out.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return QuotaLedger{UsageDatePT: usageDate}, nil
		}
		return QuotaLedger{}, fmt.Errorf("db: get quota ledger: %w", err)
	}
	return out, nil
}

// CanConsumeQuota reports whether cost fits the remaining daily budget.
//
// Pre-conditions: cost >= 0 and dailyLimit > 0.
// Post-conditions: returns the current ledger alongside the boolean so callers
// can log both without a second query; boundary equality is allowed.
func (s *Store) CanConsumeQuota(ctx context.Context, now time.Time, cost int, dailyLimit int) (bool, QuotaLedger, error) {
	if cost < 0 {
		return false, QuotaLedger{}, fmt.Errorf("%w: cost must be non-negative", ErrInvalidInput)
	}
	if dailyLimit <= 0 {
		return false, QuotaLedger{}, fmt.Errorf("%w: daily limit must be positive", ErrInvalidInput)
	}
	ledger, err := s.GetQuotaLedger(ctx, now)
	if err != nil {
		return false, QuotaLedger{}, err
	}
	return ledger.UnitsConsumed+cost <= dailyLimit, ledger, nil
}

// ReserveQuotaUnits atomically consumes quota units for the current PT day.
//
// Pre-conditions: units > 0, uploadsDelta >= 0, dailyLimit > 0 and
// units <= dailyLimit.
// Post-conditions:
//   - The conditional upsert increments units_consumed and uploads_count for
//     PTUsageDate(now) only when the new total stays within dailyLimit.
//   - Returns the post-update ledger on success.
//   - Returns ErrQuotaExceeded, without consuming anything, when the guard
//     trips or units alone exceed dailyLimit.
func (s *Store) ReserveQuotaUnits(ctx context.Context, now time.Time, units int, uploadsDelta int, dailyLimit int) (QuotaLedger, error) {
	if units <= 0 {
		return QuotaLedger{}, fmt.Errorf("%w: units must be positive", ErrInvalidInput)
	}
	if uploadsDelta < 0 {
		return QuotaLedger{}, fmt.Errorf("%w: uploads delta must be non-negative", ErrInvalidInput)
	}
	if dailyLimit <= 0 {
		return QuotaLedger{}, fmt.Errorf("%w: daily limit must be positive", ErrInvalidInput)
	}
	if units > dailyLimit {
		return QuotaLedger{}, fmt.Errorf("%w: units %d exceed daily limit %d", ErrQuotaExceeded, units, dailyLimit)
	}
	usageDate := PTUsageDate(now)
	var out QuotaLedger
	err := s.pool.QueryRow(ctx, `
INSERT INTO quota_ledger (usage_date_pt, units_consumed, uploads_count, updated_at)
VALUES ($1, $2, $3, NOW())
ON CONFLICT (usage_date_pt) DO UPDATE
SET units_consumed = quota_ledger.units_consumed + EXCLUDED.units_consumed,
    uploads_count  = quota_ledger.uploads_count + EXCLUDED.uploads_count,
    updated_at     = NOW()
WHERE quota_ledger.units_consumed + EXCLUDED.units_consumed <= $4
RETURNING usage_date_pt, units_consumed, uploads_count, updated_at`,
		usageDate, units, uploadsDelta, dailyLimit,
	).Scan(&out.UsageDatePT, &out.UnitsConsumed, &out.UploadsCount, &out.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return QuotaLedger{}, fmt.Errorf("%w: cannot consume %d of %d daily units", ErrQuotaExceeded, units, dailyLimit)
		}
		return QuotaLedger{}, fmt.Errorf("db: reserve quota units: %w", err)
	}
	return out, nil
}

// selectQuotaDeferredDRRSQL selects dispatchable QUOTA_DEFERRED runs together
// with today's and last-7-days upload counts per channel.
//
// Pre-conditions: $1 is the PT usage date, $2 the 7-day window start, $3 the
// current instant and $4 the row cap.
// Post-conditions: reserved daily slots sort first, then the Deficit
// Round-Robin fairness ratio priority_weight/(recent_7d_uploads+slot_wave),
// then priority_rank and started_at.
const selectQuotaDeferredDRRSQL = `
WITH today_uploads AS (
	SELECT r.channel_id, COUNT(*)::int AS cnt
	FROM runs r
	WHERE r.state IN ('PUBLISHED', 'PUBLISHED_MANUAL')
	  AND (r.completed_at AT TIME ZONE 'America/Los_Angeles')::date = $1
	GROUP BY r.channel_id
),
recent_uploads AS (
	SELECT r.channel_id, COUNT(*)::int AS cnt
	FROM runs r
	WHERE r.state IN ('PUBLISHED', 'PUBLISHED_MANUAL')
	  AND (r.completed_at AT TIME ZONE 'America/Los_Angeles')::date >= $2
	GROUP BY r.channel_id
),
queued AS (
	SELECT r.workflow_id,
	       r.channel_id,
	       c.slug AS channel_slug,
	       c.priority_weight,
	       c.reserved_daily_slots,
	       c.max_daily_uploads,
	       c.publish_cadence_hours,
	       r.priority_rank,
	       r.started_at,
	       (COALESCE(tu.cnt, 0) + ROW_NUMBER() OVER (
	            PARTITION BY r.channel_id
	            ORDER BY r.priority_rank ASC, r.started_at ASC
	        ))::int AS slot_wave
	FROM runs r
	JOIN channels c ON c.id = r.channel_id
	WHERE r.state = 'QUOTA_DEFERRED'
	  AND c.enabled = TRUE
	  AND c.oauth_status = 'ACTIVE'
	  AND (r.quota_deferred_until IS NULL OR r.quota_deferred_until <= $3)
)
SELECT q.workflow_id,
       q.channel_id,
       q.channel_slug,
       q.priority_weight,
       q.reserved_daily_slots,
       q.max_daily_uploads,
       q.publish_cadence_hours,
       COALESCE(tu.cnt, 0)::int AS uploads_today,
       COALESCE(ru.cnt, 0)::int AS recent_7d_uploads,
       q.slot_wave,
       q.priority_rank,
       q.started_at
FROM queued q
LEFT JOIN today_uploads tu ON tu.channel_id = q.channel_id
LEFT JOIN recent_uploads ru ON ru.channel_id = q.channel_id
WHERE q.slot_wave <= q.max_daily_uploads
ORDER BY
	CASE WHEN q.slot_wave <= q.reserved_daily_slots THEN 0 ELSE 1 END ASC,
	(q.priority_weight::double precision / (COALESCE(ru.cnt, 0) + q.slot_wave)::double precision) DESC,
	q.priority_rank ASC,
	q.started_at ASC,
	q.workflow_id ASC
LIMIT $4`

// SelectQuotaDeferredDRR returns Deficit Round-Robin dispatch candidates.
//
// Pre-conditions: limit > 0.
// Post-conditions:
//   - Candidates are limited to QUOTA_DEFERRED runs on enabled channels whose
//     OAuth status is ACTIVE and whose quota_deferred_until has elapsed.
//   - Candidates whose slot_wave exceeds the channel's max_daily_uploads are
//     filtered out.
//   - Ordering honours reserved daily slots first, then the DRR fairness ratio,
//     then priority_rank and started_at; at most limit rows are returned.
func (s *Store) SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]DRRCandidate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	ptDate := PTUsageDate(now)
	windowStart := ptDate.AddDate(0, 0, -7)

	rows, err := s.pool.Query(ctx, selectQuotaDeferredDRRSQL, ptDate, windowStart, now, limit)
	if err != nil {
		return nil, fmt.Errorf("db: select drr candidates: %w", err)
	}
	defer rows.Close()

	var out []DRRCandidate
	for rows.Next() {
		var c DRRCandidate
		if err := rows.Scan(
			&c.WorkflowID,
			&c.ChannelID,
			&c.ChannelSlug,
			&c.PriorityWeight,
			&c.ReservedDailySlots,
			&c.MaxDailyUploads,
			&c.PublishCadenceHours,
			&c.UploadsToday,
			&c.Recent7DUploads,
			&c.SlotWave,
			&c.PriorityRank,
			&c.StartedAt,
		); err != nil {
			return nil, fmt.Errorf("db: scan drr candidate: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate drr candidates: %w", err)
	}
	return out, nil
}

// RankDRRCandidates mirrors the SQL DRR ordering in pure Go.
//
// Pre-conditions: candidates is caller-owned; limit > 0.
// Post-conditions:
//   - The caller's slice is never mutated; a copy is sorted and filtered.
//   - Candidates with SlotWave > MaxDailyUploads are dropped.
//   - Order: reserved slot first, then PriorityWeight/(Recent7DUploads+SlotWave)
//     descending, then PriorityRank ascending, then StartedAt ascending, then
//     WorkflowID ascending; at most limit candidates are returned.
func RankDRRCandidates(candidates []DRRCandidate, limit int) []DRRCandidate {
	if limit <= 0 {
		return nil
	}
	ranked := make([]DRRCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c.SlotWave > c.MaxDailyUploads {
			continue
		}
		ranked = append(ranked, c)
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		aReserved := a.SlotWave <= a.ReservedDailySlots
		bReserved := b.SlotWave <= b.ReservedDailySlots
		if aReserved != bReserved {
			return aReserved
		}
		aRatio := drrFairnessRatio(a)
		bRatio := drrFairnessRatio(b)
		if aRatio != bRatio {
			return aRatio > bRatio
		}
		if a.PriorityRank != b.PriorityRank {
			return a.PriorityRank < b.PriorityRank
		}
		if !a.StartedAt.Equal(b.StartedAt) {
			return a.StartedAt.Before(b.StartedAt)
		}
		return a.WorkflowID < b.WorkflowID
	})
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}
	return ranked
}

// drrFairnessRatio computes the Deficit Round-Robin score of one candidate.
//
// Pre-conditions: SlotWave >= 0.
// Post-conditions: returns PriorityWeight/(Recent7DUploads+SlotWave); a
// non-positive denominator yields 0 so unranked candidates sort last.
func drrFairnessRatio(c DRRCandidate) float64 {
	denominator := float64(c.Recent7DUploads + c.SlotWave)
	if denominator <= 0 {
		return 0
	}
	return float64(c.PriorityWeight) / denominator
}

// UpsertVideoMetric writes or refreshes a daily analytics snapshot.
//
// Pre-conditions: metric.WorkflowID != "", metric.YTVideoID != "" and
// metric.SnapshotDate is not the zero time.
// Post-conditions: the row for (workflow_id, snapshot_date) reflects the
// latest values; the persisted row (including id and synced_at) is returned.
func (s *Store) UpsertVideoMetric(ctx context.Context, metric VideoMetric) (VideoMetric, error) {
	if strings.TrimSpace(metric.WorkflowID) == "" {
		return VideoMetric{}, fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	if strings.TrimSpace(metric.YTVideoID) == "" {
		return VideoMetric{}, fmt.Errorf("%w: empty youtube video id", ErrInvalidInput)
	}
	if metric.SnapshotDate.IsZero() {
		return VideoMetric{}, fmt.Errorf("%w: empty snapshot date", ErrInvalidInput)
	}
	snapshotDate := PTUsageDate(metric.SnapshotDate)
	row := s.pool.QueryRow(ctx, `
INSERT INTO video_metrics (
	workflow_id, yt_video_id, snapshot_date, views, engaged_views,
	avg_view_duration_sec, avg_view_pct, vvsa_pct, estimated_rpm_micros, synced_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
ON CONFLICT (workflow_id, snapshot_date) DO UPDATE SET
	yt_video_id = EXCLUDED.yt_video_id,
	views = EXCLUDED.views,
	engaged_views = EXCLUDED.engaged_views,
	avg_view_duration_sec = EXCLUDED.avg_view_duration_sec,
	avg_view_pct = EXCLUDED.avg_view_pct,
	vvsa_pct = EXCLUDED.vvsa_pct,
	estimated_rpm_micros = EXCLUDED.estimated_rpm_micros,
	synced_at = NOW()
RETURNING `+videoMetricColumns,
		metric.WorkflowID,
		metric.YTVideoID,
		snapshotDate,
		metric.Views,
		metric.EngagedViews,
		metric.AvgViewDurationSec,
		metric.AvgViewPct,
		metric.VVSAPct,
		metric.EstimatedRPMMicros,
	)
	return scanVideoMetric(row)
}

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

// isForeignKeyViolation reports whether err is a PostgreSQL 23503 violation.
//
// Pre-conditions: none.
// Post-conditions: returns true only for foreign-key constraint failures,
// letting callers translate them into ErrNotFound.
func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23503"
	}
	return false
}
