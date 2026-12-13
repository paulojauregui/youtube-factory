# Milestone M06 Specification: CNPG Migrations, Store & Encrypted OAuth Repo

**Target Repository:** `/home/tron/workspace/youtube-factory`
**Branch:** `feat/youtube-factory-v1`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `go.mod` and `go.sum` (add `github.com/jackc/pgx/v5`)
- `internal/db/migrations/0001_init.sql`
- `internal/db/store.go`
- `internal/db/store_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/db && go vet ./internal/db/... && go test -v -race ./internal/db/...
```

---

## 1. Module & Dependency Contract (`go.mod` / `go.sum`)

- Module path: `github.com/paulojauregui/youtube-factory`
- Go toolchain directive: `go 1.27` (normalize with `go mod edit -go=1.27` if any command bumps it to a patch version).
- Add `github.com/jackc/pgx/v5` (`v5.13.0`, via `go get github.com/jackc/pgx/v5@v5.13.0`).
- Zero external mock libraries (`testify`, `pgxmock`, etc. are not required and must not be added); use pure Go consumer-defined interfaces (`DBTX`, `Pool`) and in-package test doubles.
- Run `go mod edit -go=1.27 && go mod tidy && go mod verify` after implementing `internal/db/store.go` and `internal/db/store_test.go`.

---

## 2. General Engineering Invariants (`internal/db/store.go`)

1. **Embedded Timezone Data:** Must include `import _ "time/tzdata"` so `America/Los_Angeles` loads deterministically inside minimal or distroless containers lacking `/usr/share/zoneinfo`.
2. **Design by Contract (DbC):** Every exported type, constant group, sentinel error block, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
3. **Zero Emojis:** No emojis in SQL migrations, Go source code, comments, error messages, or tests.
4. **Secret Hygiene:** `ChannelOAuthToken.TokenJSON` MUST carry `json:"-"`. Error messages must never echo raw base64 encryption keys, raw key bytes, or plaintext OAuth JSON payloads.
5. **Formatting & Linting:** Clean under `gofmt -l internal/db`, `go vet ./internal/db/...`, and `go test -v -race ./internal/db/...`.

---

## 3. SQL Migration Schema (`internal/db/migrations/0001_init.sql`)

All DDL statements in `internal/db/migrations/0001_init.sql` MUST be idempotent (`CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`) and MUST NOT contain `ALTER TABLE ... OWNER TO` statements (so migrations execute cleanly when connected as `youtube_factory` or any test PostgreSQL role; CNPG bootstrap already initializes `schema_migrations` owned by `youtube_factory`).

### 3.1 `schema_migrations`
```sql
CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 3.2 `channels`
```sql
CREATE TABLE IF NOT EXISTS channels (
    id BIGSERIAL PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    niche TEXT NOT NULL,
    yt_channel_id TEXT NOT NULL DEFAULT '',
    voice_preset TEXT NOT NULL,
    music_genre TEXT NOT NULL,
    gate_policy TEXT NOT NULL CHECK (gate_policy IN ('auto_render', 'gate_script', 'gate_script_and_final')),
    script_gate_timeout_hours INT NOT NULL DEFAULT 24 CHECK (script_gate_timeout_hours > 0),
    final_gate_timeout_hours INT NOT NULL DEFAULT 168 CHECK (final_gate_timeout_hours > 0),
    timeout_action TEXT NOT NULL DEFAULT 'expire_and_archive' CHECK (timeout_action IN ('expire_and_archive', 'auto_advance')),
    reserved_daily_slots INT NOT NULL DEFAULT 0 CHECK (reserved_daily_slots >= 0),
    priority_weight INT NOT NULL DEFAULT 5 CHECK (priority_weight >= 1 AND priority_weight <= 100),
    publish_cadence_hours INT NOT NULL DEFAULT 6 CHECK (publish_cadence_hours > 0),
    max_daily_uploads INT NOT NULL DEFAULT 2 CHECK (max_daily_uploads >= 1),
    brand_tokens JSONB NOT NULL,
    oauth_status TEXT NOT NULL DEFAULT 'UNCONFIGURED',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (reserved_daily_slots <= max_daily_uploads)
);

CREATE INDEX IF NOT EXISTS idx_channels_enabled
    ON channels (enabled)
    WHERE enabled = TRUE;
```

### 3.3 `channel_oauth_tokens`
```sql
CREATE TABLE IF NOT EXISTS channel_oauth_tokens (
    channel_id BIGINT PRIMARY KEY REFERENCES channels(id) ON DELETE CASCADE,
    encrypted_token_json BYTEA NOT NULL,
    nonce BYTEA NOT NULL CHECK (octet_length(nonce) = 12),
    token_expiry TIMESTAMPTZ,
    last_verified_at TIMESTAMPTZ,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 3.4 `topics`
```sql
CREATE TABLE IF NOT EXISTS topics (
    id BIGSERIAL PRIMARY KEY,
    channel_id BIGINT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    source_url_hash TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    summary TEXT NOT NULL DEFAULT '',
    source_url TEXT NOT NULL,
    trending_score DOUBLE PRECISION NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'DISCOVERED',
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_topics_channel_status_score
    ON topics (channel_id, status, trending_score DESC, discovered_at DESC);
```

### 3.5 `runs`
```sql
CREATE TABLE IF NOT EXISTS runs (
    workflow_id TEXT PRIMARY KEY,
    topic_id BIGINT REFERENCES topics(id) ON DELETE SET NULL,
    channel_id BIGINT NOT NULL REFERENCES channels(id) ON DELETE RESTRICT,
    state TEXT NOT NULL,
    gate_version INT NOT NULL DEFAULT 1 CHECK (gate_version >= 1),
    script_s3_key TEXT,
    final_s3_key TEXT,
    thumbnail_s3_key TEXT,
    contact_sheet_s3_key TEXT,
    word_timings_s3_key TEXT,
    active_scene_versions JSONB NOT NULL DEFAULT '{}'::jsonb,
    render_provenance TEXT NOT NULL DEFAULT 'pending',
    degraded_reason TEXT,
    render_duration_ms BIGINT,
    stage_timings_json JSONB,
    final_size_bytes BIGINT,
    priority_rank INT NOT NULL DEFAULT 100,
    quota_deferred_until TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    yt_video_id TEXT,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_runs_state_priority
    ON runs (state, priority_rank ASC, started_at ASC);

CREATE INDEX IF NOT EXISTS idx_runs_channel_state_completed
    ON runs (channel_id, state, completed_at DESC);

CREATE INDEX IF NOT EXISTS idx_runs_topic_id
    ON runs (topic_id);
```

### 3.6 `review_decisions`
```sql
CREATE TABLE IF NOT EXISTS review_decisions (
    id BIGSERIAL PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES runs(workflow_id) ON DELETE CASCADE,
    gate TEXT NOT NULL,
    gate_version INT NOT NULL CHECK (gate_version >= 1),
    reviewer TEXT NOT NULL,
    decision TEXT NOT NULL,
    reason_code TEXT CHECK (reason_code IS NULL OR reason_code IN ('hallucination', 'visual_artifact', 'subtitle_desync', 'audio_issue', 'policy_risk', 'low_hook', 'other')),
    notes TEXT NOT NULL DEFAULT '',
    decided_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_review_decisions_workflow
    ON review_decisions (workflow_id, decided_at DESC);
```

### 3.7 `quota_ledger`
```sql
CREATE TABLE IF NOT EXISTS quota_ledger (
    usage_date_pt DATE PRIMARY KEY,
    units_consumed INT NOT NULL DEFAULT 0 CHECK (units_consumed >= 0),
    uploads_count INT NOT NULL DEFAULT 0 CHECK (uploads_count >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 3.8 `video_metrics`
```sql
CREATE TABLE IF NOT EXISTS video_metrics (
    id BIGSERIAL PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES runs(workflow_id) ON DELETE CASCADE,
    yt_video_id TEXT NOT NULL,
    snapshot_date DATE NOT NULL,
    views BIGINT NOT NULL DEFAULT 0,
    engaged_views BIGINT NOT NULL DEFAULT 0,
    avg_view_duration_sec REAL NOT NULL DEFAULT 0,
    avg_view_pct REAL NOT NULL DEFAULT 0,
    vvsa_pct REAL NOT NULL DEFAULT 0,
    estimated_rpm_micros BIGINT NOT NULL DEFAULT 0,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (workflow_id, snapshot_date)
);

CREATE INDEX IF NOT EXISTS idx_video_metrics_yt_video_date
    ON video_metrics (yt_video_id, snapshot_date DESC);
```

---

## 4. Go Package Architecture (`internal/db/store.go`)

Package name: `db`.

### 4.1 Embedded Migrations
```go
//go:embed migrations/*.sql
var migrationsFS embed.FS
```

### 4.2 Constants & Sentinel Errors
- Constants:
  - `PacificTimezone = "America/Los_Angeles"`
  - `AES256KeyLength = 32`
  - `GCMNonceLength = 12`
  - `DefaultDailyQuotaLimit = 10000`
  - `DefaultUploadQuotaCost = 1650`
- Sentinel errors:
  - `ErrNotFound = errors.New("db: record not found")`
  - `ErrQuotaExceeded = errors.New("db: daily youtube quota exceeded")`
  - `ErrInvalidKey = errors.New("db: invalid oauth encryption key")`
  - `ErrDecryptFailed = errors.New("db: oauth token decryption failed")`
  - `ErrInvalidInput = errors.New("db: invalid input")`

### 4.3 Enums & Domain Models
- `type OAuthStatus string`:
  - `OAuthStatusUnconfigured OAuthStatus = "UNCONFIGURED"`
  - `OAuthStatusActive OAuthStatus = "ACTIVE"`
  - `OAuthStatusExpired OAuthStatus = "YT_OAUTH_EXPIRED"`
  - `OAuthStatusError OAuthStatus = "ERROR"`
- `type RunState string`:
  - `RunStateDiscovering RunState = "DISCOVERING"`
  - `RunStateScripting RunState = "SCRIPTING"`
  - `RunStatePreProd RunState = "PREPROD"`
  - `RunStateAwaitingScriptGate RunState = "AWAITING_SCRIPT_GATE"`
  - `RunStateReadyForVideoWindow RunState = "READY_FOR_VIDEO_WINDOW"`
  - `RunStateRenderingVideo RunState = "RENDERING_VIDEO"`
  - `RunStateCompositing RunState = "COMPOSITING"`
  - `RunStateAwaitingFinalReview RunState = "AWAITING_FINAL_REVIEW"`
  - `RunStateQuotaDeferred RunState = "QUOTA_DEFERRED"`
  - `RunStateUploading RunState = "UPLOADING"`
  - `RunStatePublished RunState = "PUBLISHED"`
  - `RunStatePublishedManual RunState = "PUBLISHED_MANUAL"`
  - `RunStateRejected RunState = "REJECTED"`
  - `RunStateExpiredUnreviewed RunState = "EXPIRED_UNREVIEWED"`
  - `RunStateFailed RunState = "FAILED"`
- `type ReasonCode string`:
  - `ReasonHallucination ReasonCode = "hallucination"`
  - `ReasonVisualArtifact ReasonCode = "visual_artifact"`
  - `ReasonSubtitleDesync ReasonCode = "subtitle_desync"`
  - `ReasonAudioIssue ReasonCode = "audio_issue"`
  - `ReasonPolicyRisk ReasonCode = "policy_risk"`
  - `ReasonLowHook ReasonCode = "low_hook"`
  - `ReasonOther ReasonCode = "other"`
  - `(r ReasonCode) Valid() bool`: returns `true` iff `r` is one of the 7 declared reason codes.
- Structs:
  - `Channel`:
    - `ID int64`
    - `Slug string`
    - `Niche string`
    - `YTChannelID string`
    - `VoicePreset string`
    - `MusicGenre string`
    - `GatePolicy config.GatePolicy`
    - `ScriptGateTimeoutHours int`
    - `FinalGateTimeoutHours int`
    - `TimeoutAction config.TimeoutAction`
    - `ReservedDailySlots int`
    - `PriorityWeight int`
    - `PublishCadenceHours int`
    - `MaxDailyUploads int`
    - `BrandTokens config.BrandTokens`
    - `OAuthStatus OAuthStatus`
    - `Enabled bool`
    - `CreatedAt time.Time`
    - `UpdatedAt time.Time`
  - `ChannelOAuthToken`:
    - `ChannelID int64`
    - `TokenJSON []byte` with struct tag `json:"-"`
    - `TokenExpiry *time.Time`
    - `LastVerifiedAt *time.Time`
    - `LastError *string`
    - `UpdatedAt time.Time`
  - `Topic`:
    - `ID int64`
    - `ChannelID int64`
    - `SourceURLHash string`
    - `Title string`
    - `Summary string`
    - `SourceURL string`
    - `TrendingScore float64`
    - `Status string`
    - `DiscoveredAt time.Time`
  - `Run`:
    - `WorkflowID string`
    - `TopicID *int64`
    - `ChannelID int64`
    - `State RunState`
    - `GateVersion int`
    - `ScriptS3Key *string`
    - `FinalS3Key *string`
    - `ThumbnailS3Key *string`
    - `ContactSheetS3Key *string`
    - `WordTimingsS3Key *string`
    - `ActiveSceneVersions json.RawMessage`
    - `RenderProvenance string`
    - `DegradedReason *string`
    - `RenderDurationMS *int64`
    - `StageTimingsJSON json.RawMessage`
    - `FinalSizeBytes *int64`
    - `PriorityRank int`
    - `QuotaDeferredUntil *time.Time`
    - `ExpiresAt *time.Time`
    - `YTVideoID *string`
    - `ErrorMessage *string`
    - `StartedAt time.Time`
    - `CompletedAt *time.Time`
  - `ReviewDecision`:
    - `ID int64`
    - `WorkflowID string`
    - `Gate string`
    - `GateVersion int`
    - `Reviewer string`
    - `Decision string`
    - `ReasonCode *ReasonCode`
    - `Notes string`
    - `DecidedAt time.Time`
  - `QuotaLedger`:
    - `UsageDatePT time.Time`
    - `UnitsConsumed int`
    - `UploadsCount int`
    - `UpdatedAt time.Time`
  - `VideoMetric`:
    - `ID int64`
    - `WorkflowID string`
    - `YTVideoID string`
    - `SnapshotDate time.Time`
    - `Views int64`
    - `EngagedViews int64`
    - `AvgViewDurationSec float32`
    - `AvgViewPct float32`
    - `VVSAPct float32`
    - `EstimatedRPMMicros int64`
    - `SyncedAt time.Time`
  - `DRRCandidate`:
    - `WorkflowID string`
    - `ChannelID int64`
    - `ChannelSlug string`
    - `PriorityWeight int`
    - `ReservedDailySlots int`
    - `MaxDailyUploads int`
    - `PublishCadenceHours int`
    - `UploadsToday int`
    - `Recent7DUploads int`
    - `SlotWave int`
    - `PriorityRank int`
    - `StartedAt time.Time`

### 4.4 Consumer Database Interfaces
```go
type DBTX interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type Pool interface {
	DBTX
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Ping(ctx context.Context) error
	Close()
}
```
Include compile-time verification `var _ Pool = (*pgxpool.Pool)(nil)`.

### 4.5 AES-256-GCM Cipher (`TokenCipher`)
- `type TokenCipher struct`: holds a defensive copy of the 32-byte AES-256 key and an `io.Reader` entropy source defaulting to `crypto/rand.Reader` (for deterministic testing of RNG failures inside package tests).
- `NewTokenCipher(key []byte) (*TokenCipher, error)`:
  - Pre-conditions: `len(key) == AES256KeyLength` (`32`).
  - Returns `ErrInvalidKey` (wrapped) if length != 32. Copies `key` defensively so caller mutation cannot corrupt the cipher.
- `NewTokenCipherFromBase64(b64Key string) (*TokenCipher, error)`:
  - Pre-conditions: `b64Key` is standard base64 decoding to 32 bytes.
  - Decodes via `base64.StdEncoding.DecodeString(strings.TrimSpace(b64Key))`. Never echoes `b64Key` on error; returns `ErrInvalidKey` (wrapped).
- `(c *TokenCipher) Encrypt(plaintext, aad []byte) (ciphertext, nonce []byte, err error)`:
  - Pre-conditions: `c != nil`, `len(plaintext) > 0`.
  - Post-conditions: generates a fresh 12-byte random nonce from `c.randReader` (`GCMNonceLength == 12`), seals via `cipher.NewGCM` (`aes.NewCipher`) with `aad`, returns `ciphertext` and `nonce`.
- `(c *TokenCipher) Decrypt(ciphertext, nonce, aad []byte) ([]byte, error)`:
  - Pre-conditions: `c != nil`, `len(nonce) == GCMNonceLength`, `len(ciphertext) >= gcm.Overhead()`.
  - Post-conditions: authenticates and decrypts `ciphertext` with `nonce` and `aad`; returns `ErrDecryptFailed` (wrapped) if length checks fail or authentication fails (tampered ciphertext, wrong key, wrong nonce, or wrong AAD).

AAD convention for `channel_oauth_tokens`:
- `channelTokenAAD(channelID int64) []byte` returning `[]byte(fmt.Sprintf("channel:%d", channelID))` so ciphertexts are cryptographically bound to their owning `channel_id`.

### 4.6 PT Date Helpers
- `PTUsageDate(t time.Time) time.Time`:
  - Loads `America/Los_Angeles` (`time.LoadLocation(PacificTimezone)`), converts `t.In(loc)`, and returns `time.Date(pt.Year(), pt.Month(), pt.Day(), 0, 0, 0, 0, time.UTC)`.
- `PTDateString(t time.Time) string`:
  - Returns `PTUsageDate(t).Format("2006-01-02")`.

### 4.7 `Store` Constructors & Migration Runner
- `type Store struct { pool Pool; cipher *TokenCipher }`
- `New(ctx context.Context, dsn string, oauthKeyBase64 string) (*Store, error)`:
  - Validates `dsn` non-empty, builds `TokenCipher` via `NewTokenCipherFromBase64`, parses `pgxpool.ParseConfig(dsn)`, creates `pgxpool.NewWithConfig`, pings `ctx`, and returns `*Store`. Closes pool on ping failure.
- `NewWithPool(pool Pool, cipher *TokenCipher) (*Store, error)`:
  - Validates `pool != nil` and `cipher != nil` (returning `ErrInvalidInput` otherwise).
- `(s *Store) Ping(ctx context.Context) error` and `(s *Store) Close()`.
- `(s *Store) Migrate(ctx context.Context) ([]string, error)`:
  - Delegates to `s.MigrateFS(ctx, migrationsFS, "migrations")`.
- `(s *Store) MigrateFS(ctx context.Context, fsys fs.FS, dir string) ([]string, error)`:
  - Pre-conditions: `s != nil`, `fsys != nil`, `dir != ""`.
  - Post-conditions:
    1. Ensures `schema_migrations(version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())` exists via `s.pool.Exec`.
    2. Reads directory `dir` from `fsys`, collects entries whose filenames end with `.sql`, sorts filenames lexicographically ascending.
    3. For each `.sql` file in sorted order:
       - Starts a transaction via `s.pool.BeginTx(ctx, pgx.TxOptions{})`.
       - Queries `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`.
       - If already applied: rolls back / closes tx cleanly and skips without executing the SQL.
       - Otherwise: reads file bytes, executes SQL via `tx.Exec(ctx, string(sqlBytes))`, inserts `INSERT INTO schema_migrations (version) VALUES ($1)`, commits transaction, and appends `version` to returned slice.
       - On any SQL or insert error: rolls back tx immediately and returns the error.

### 4.8 Repository Methods

#### Channels
- `(s *Store) UpsertChannel(ctx context.Context, ch config.ChannelConfig) (Channel, error)`:
  - Validates `ch.Slug != ""`, marshals `ch.BrandTokens` to JSONB, executes `INSERT INTO channels (...) VALUES (...) ON CONFLICT (slug) DO UPDATE SET ... RETURNING ...` (preserving `oauth_status` on conflict while syncing declarative fields from `channels.yaml`).
- `(s *Store) GetChannelBySlug(ctx context.Context, slug string) (Channel, error)`:
  - Maps `pgx.ErrNoRows` -> `ErrNotFound`.
- `(s *Store) GetChannelByID(ctx context.Context, id int64) (Channel, error)`:
  - Maps `pgx.ErrNoRows` -> `ErrNotFound`.
- `(s *Store) ListEnabledChannels(ctx context.Context) ([]Channel, error)`:
  - Queries `WHERE enabled = TRUE ORDER BY priority_weight DESC, id ASC`.
- `(s *Store) UpdateChannelOAuthStatus(ctx context.Context, channelID int64, status OAuthStatus) error`:
  - Updates `oauth_status` and `updated_at = NOW()`; returns `ErrNotFound` if `RowsAffected() == 0`.

#### Encrypted OAuth Token Store
- `(s *Store) UpsertChannelOAuthToken(ctx context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error`:
  - Pre-conditions: `channelID > 0`, `len(tokenJSON) > 0`.
  - Executes inside a transaction (`BeginTx`):
    1. Encrypts `tokenJSON` with AAD `channel:<channelID>` using `s.cipher.Encrypt`.
    2. Upserts `channel_oauth_tokens (channel_id, encrypted_token_json, nonce, token_expiry, last_verified_at, last_error, updated_at)` setting `last_error = NULL` and `last_verified_at = NOW()`.
    3. Updates `channels SET oauth_status = 'ACTIVE', updated_at = NOW() WHERE id = $1` (returns `ErrNotFound` if `RowsAffected() == 0`).
    4. Commits transaction.
- `(s *Store) GetChannelOAuthToken(ctx context.Context, channelID int64) (ChannelOAuthToken, error)`:
  - Pre-conditions: `channelID > 0`.
  - Queries `encrypted_token_json, nonce, token_expiry, last_verified_at, last_error, updated_at FROM channel_oauth_tokens WHERE channel_id = $1`.
  - Maps `pgx.ErrNoRows` -> `ErrNotFound`.
  - Decrypts using `s.cipher.Decrypt(ciphertext, nonce, channelTokenAAD(channelID))` and returns `ChannelOAuthToken`.
- `(s *Store) RecordChannelOAuthError(ctx context.Context, channelID int64, status OAuthStatus, errMsg string) error`:
  - Pre-conditions: `channelID > 0`, `status != ""`.
  - Executes inside a transaction (`BeginTx`):
    1. Updates `channels SET oauth_status = $2, updated_at = NOW() WHERE id = $1` (returns `ErrNotFound` if `RowsAffected() == 0`).
    2. Updates `channel_oauth_tokens SET last_error = $2, updated_at = NOW() WHERE channel_id = $1`.
    3. Commits transaction.

#### Topics
- `(s *Store) UpsertTopic(ctx context.Context, topic Topic) (Topic, bool, error)`:
  - Validates `topic.ChannelID > 0`, `topic.SourceURLHash != ""`, `topic.Title != ""`, `topic.SourceURL != ""`.
  - Executes `INSERT INTO topics (...) VALUES (...) ON CONFLICT (source_url_hash) DO NOTHING RETURNING ...`.
  - If `pgx.ErrNoRows` (duplicate `source_url_hash`), queries the existing row by `source_url_hash` and returns `(existing, false, nil)`. On fresh insert returns `(inserted, true, nil)`.
- `(s *Store) ListPendingTopics(ctx context.Context, channelID int64, limit int) ([]Topic, error)`:
  - Queries `WHERE channel_id = $1 AND status = 'DISCOVERED' ORDER BY trending_score DESC, discovered_at DESC LIMIT $2`.

#### Runs & Review Decisions
- `(s *Store) CreateRun(ctx context.Context, run Run) error`:
  - Validates `run.WorkflowID != ""`, `run.ChannelID > 0`, `run.State != ""`. Defaults `GateVersion = 1` if `<= 0`, `ActiveSceneVersions = []byte("{}")` if empty, `RenderProvenance = "pending"` if empty.
- `(s *Store) GetRun(ctx context.Context, workflowID string) (Run, error)`:
  - Maps `pgx.ErrNoRows` -> `ErrNotFound`.
- `(s *Store) UpdateRunState(ctx context.Context, workflowID string, state RunState, errMsg *string) error`:
  - Updates `state` and `error_message`; sets `completed_at = NOW()` when `state` is terminal (`PUBLISHED`, `PUBLISHED_MANUAL`, `REJECTED`, `EXPIRED_UNREVIEWED`, `FAILED`). Returns `ErrNotFound` if `RowsAffected() == 0`.
- `(s *Store) ListRunsByState(ctx context.Context, state RunState, limit int) ([]Run, error)`:
  - Queries `WHERE state = $1 ORDER BY priority_rank ASC, started_at ASC LIMIT $2`.
- `(s *Store) RecordReviewDecision(ctx context.Context, decision ReviewDecision) (ReviewDecision, error)`:
  - Validates `decision.WorkflowID != ""`, `decision.Gate != ""`, `decision.Reviewer != ""`, `decision.Decision != ""`, `decision.GateVersion >= 1`; if `decision.ReasonCode != nil`, asserts `decision.ReasonCode.Valid()`, returning `ErrInvalidInput` otherwise.

#### Pacific Time Quota Ledger
- `(s *Store) GetQuotaLedger(ctx context.Context, now time.Time) (QuotaLedger, error)`:
  - Computes `usageDate := PTUsageDate(now)`.
  - Queries `quota_ledger WHERE usage_date_pt = $1`.
  - On `pgx.ErrNoRows`, returns `QuotaLedger{UsageDatePT: usageDate, UnitsConsumed: 0, UploadsCount: 0}, nil`.
- `(s *Store) CanConsumeQuota(ctx context.Context, now time.Time, cost int, dailyLimit int) (bool, QuotaLedger, error)`:
  - Validates `cost >= 0`, `dailyLimit > 0`.
  - Calls `GetQuotaLedger(ctx, now)` and returns `ledger.UnitsConsumed+cost <= dailyLimit, ledger, nil`.
- `(s *Store) ReserveQuotaUnits(ctx context.Context, now time.Time, units int, uploadsDelta int, dailyLimit int) (QuotaLedger, error)`:
  - Validates `units > 0`, `uploadsDelta >= 0`, `dailyLimit > 0`, `units <= dailyLimit`.
  - Executes atomic conditional upsert anchored to `PTUsageDate(now)`:
    ```sql
    INSERT INTO quota_ledger (usage_date_pt, units_consumed, uploads_count, updated_at)
    VALUES ($1, $2, $3, NOW())
    ON CONFLICT (usage_date_pt) DO UPDATE
    SET units_consumed = quota_ledger.units_consumed + EXCLUDED.units_consumed,
        uploads_count  = quota_ledger.uploads_count + EXCLUDED.uploads_count,
        updated_at     = NOW()
    WHERE quota_ledger.units_consumed + EXCLUDED.units_consumed <= $4
    RETURNING usage_date_pt, units_consumed, uploads_count, updated_at
    ```
  - Maps `pgx.ErrNoRows` -> `ErrQuotaExceeded` (atomic guard tripped because consuming `units` would exceed `dailyLimit`).

#### Deficit Round-Robin (DRR) Quota Dispatch Query
- `(s *Store) SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]DRRCandidate, error)`:
  - Validates `limit > 0`.
  - Computes `ptDate := PTUsageDate(now)` and `windowStart := ptDate.AddDate(0, 0, -7)`.
  - Executes a single SQL query using CTEs:
    - `today_uploads`: counts runs per `channel_id` with `state IN ('PUBLISHED', 'PUBLISHED_MANUAL')` and `(completed_at AT TIME ZONE 'America/Los_Angeles')::date = $1`.
    - `recent_uploads`: counts runs per `channel_id` with `state IN ('PUBLISHED', 'PUBLISHED_MANUAL')` and `(completed_at AT TIME ZONE 'America/Los_Angeles')::date >= $2` (last 7 days).
    - `queued`: selects runs with `r.state = 'QUOTA_DEFERRED'` joined to `channels c` (`c.enabled = TRUE` and `c.oauth_status = 'ACTIVE'`) where `(r.quota_deferred_until IS NULL OR r.quota_deferred_until <= $3)`, computing `slot_wave = COALESCE(tu.cnt, 0) + ROW_NUMBER() OVER (PARTITION BY r.channel_id ORDER BY r.priority_rank ASC, r.started_at ASC)`.
    - Filters `slot_wave <= c.max_daily_uploads`.
    - Orders by:
      1. `CASE WHEN slot_wave <= c.reserved_daily_slots THEN 0 ELSE 1 END ASC` (reserved daily slots dispatched first),
      2. `(c.priority_weight::double precision / (COALESCE(ru.cnt, 0) + slot_wave)::double precision) DESC` (Deficit Round-Robin fairness ratio),
      3. `r.priority_rank ASC, r.started_at ASC`.
    - Caps output with `LIMIT $4`.
- `RankDRRCandidates(candidates []DRRCandidate, limit int) []DRRCandidate`:
  - Pure deterministic Go helper applying the exact same filter (`SlotWave <= MaxDailyUploads`) and ordering (`reserved slot` -> `PriorityWeight / (Recent7DUploads + SlotWave)` desc -> `PriorityRank` asc -> `StartedAt` asc -> `WorkflowID` asc), returning at most `limit` candidates without mutating the caller's slice.

#### Video Metrics
- `(s *Store) UpsertVideoMetric(ctx context.Context, metric VideoMetric) (VideoMetric, error)`:
  - Validates `metric.WorkflowID != ""`, `metric.YTVideoID != ""`, `!metric.SnapshotDate.IsZero()`.
  - Executes `INSERT INTO video_metrics (...) VALUES (...) ON CONFLICT (workflow_id, snapshot_date) DO UPDATE SET ... RETURNING ...`.

---

## 5. Unit Test Contract (`internal/db/store_test.go`)

All unit tests MUST run in sub-second time with `-race` enabled and zero external PostgreSQL instances, using in-memory `Pool`/`Tx`/`Rows`/`Row` test doubles:

1. **Migration SQL Verification:** Assert `0001_init.sql` is embedded, non-empty, contains all 7 tables (`channels`, `channel_oauth_tokens`, `topics`, `runs`, `review_decisions`, `quota_ledger`, `video_metrics`) plus `schema_migrations`, enforces `usage_date_pt DATE PRIMARY KEY`, 12-byte nonce check, all `gate_policy` / `timeout_action` / `reason_code` checks, and contains zero `ALTER TABLE ... OWNER TO` statements or emojis.
2. **Migration Runner Tests:**
   - Applies sorted `.sql` files in `MigrateFS`, skips already-applied versions idempotently, records applied versions in `schema_migrations`.
   - Verifies rollback on failing migration SQL and prevents subsequent migrations from executing.
   - Verifies `Migrate(ctx)` executes embedded `0001_init.sql` cleanly.
3. **AES-256-GCM Cipher Tests:**
   - Rejects short/long raw keys and malformed or wrong-length base64 keys with `ErrInvalidKey` without echoing the secret input in the error string.
   - Round-trips plaintext OAuth JSON with AAD binding.
   - Produces distinct 12-byte nonces across consecutive encryptions of identical plaintext.
   - Rejects tampered ciphertext, tampered nonce, wrong key, wrong AAD (`channel:2` vs `channel:1`), and empty plaintext.
4. **Encrypted OAuth Repository Tests:**
   - `UpsertChannelOAuthToken` executes inside a transaction, persists encrypted ciphertext + 12-byte nonce (never plaintext), sets `channels.oauth_status = 'ACTIVE'`, and commits.
   - `GetChannelOAuthToken` decrypts stored ciphertext back to exact plaintext JSON and maps `pgx.ErrNoRows` to `ErrNotFound`.
   - `RecordChannelOAuthError` updates `channels.oauth_status` (e.g., `YT_OAUTH_EXPIRED`) and `channel_oauth_tokens.last_error`.
   - `json.Marshal(ChannelOAuthToken{...})` omits `TokenJSON` (`json:"-"`).
5. **PT Quota Ledger Tests:**
   - `PTUsageDate` & `PTDateString` across UTC midnight boundaries in both PDT (`2026-07-15T06:59:59Z` -> `2026-07-14`, `2026-07-15T07:00:00Z` -> `2026-07-15`) and PST (`2026-12-06T07:59:59Z` -> `2026-12-05`, `2026-12-06T08:00:00Z` -> `2026-12-06`).
   - `GetQuotaLedger` returns zeroed `QuotaLedger` when `pgx.ErrNoRows` occurs.
   - `CanConsumeQuota` returns `true` at boundary (`8350 + 1650 <= 10000`) and `false` above (`8351 + 1650 > 10000`).
   - `ReserveQuotaUnits` returns updated ledger on success and `ErrQuotaExceeded` when conditional upsert yields `pgx.ErrNoRows`.
6. **Deficit Round-Robin (DRR) Tests:**
   - `SelectQuotaDeferredDRR` passes PT usage date, 7-day window start, `now`, and `limit` cleanly, and scans returned candidates accurately.
   - `RankDRRCandidates` verifies: reserved daily slots precede unreserved slots, higher `priority_weight / (recent_7d_uploads + slot_wave)` wins among unreserved slots, `slot_wave > max_daily_uploads` is filtered out, `priority_rank` breaks ties deterministically, and `limit` caps output.
7. **Channels, Topics, Runs, ReviewDecisions & VideoMetrics Tests:**
   - `UpsertChannel` & `ListEnabledChannels` scanning and JSONB `BrandTokens` round-trip.
   - `UpsertTopic` deduplication (`inserted == true` on new row, `inserted == false` on `source_url_hash` conflict).
   - `CreateRun`, `GetRun` (`ErrNotFound`), `UpdateRunState` (terminal vs non-terminal), `RecordReviewDecision` (valid and invalid `ReasonCode` rejection), and `UpsertVideoMetric`.
