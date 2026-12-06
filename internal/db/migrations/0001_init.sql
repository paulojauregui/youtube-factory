-- Milestone M06 initial schema for the youtube-factory control plane.
--
-- Contract:
--   1. Every statement is idempotent (CREATE TABLE IF NOT EXISTS / CREATE INDEX
--      IF NOT EXISTS) so Migrate can be re-run safely against a warm CNPG
--      primary at every deploy.
--   2. No ALTER TABLE ... OWNER TO statements appear anywhere in this file: the
--      migration must execute cleanly when connected as the youtube_factory
--      role or as any ephemeral test PostgreSQL role. CloudNativePG bootstrap
--      already initializes schema_migrations owned by youtube_factory.
--   3. No emoji characters: comments, identifiers, constraints and literals are
--      strict ASCII so the migration is diff-safe across terminals and CI logs.

-- ---------------------------------------------------------------------------
-- schema_migrations
-- ---------------------------------------------------------------------------
-- Applied-version bookkeeping. Created defensively by MigrateFS as well, so a
-- cluster whose bootstrap did not pre-create it still migrates cleanly.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- channels
-- ---------------------------------------------------------------------------
-- Declarative mirror of config/channels.yaml. Governance bounds (gate policy,
-- timeouts, reserved slots, priority weight, cadence and daily upload caps) are
-- enforced here as well as in the config layer, because the dispatcher and the
-- approval dashboard both read these rows directly.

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

-- Partial index: the dispatcher only ever scans enabled channels, so the index
-- stays small as disabled channels accumulate over time.
CREATE INDEX IF NOT EXISTS idx_channels_enabled
    ON channels (enabled)
    WHERE enabled = TRUE;

-- ---------------------------------------------------------------------------
-- channel_oauth_tokens
-- ---------------------------------------------------------------------------
-- AES-256-GCM envelope for the YouTube OAuth token. encrypted_token_json and
-- nonce are the only representation of the credential at rest: plaintext token
-- JSON never reaches this database. The 12-byte nonce CHECK pins the GCM
-- standard nonce width so a mis-serialized row is rejected at write time
-- instead of silently failing to authenticate on read.

CREATE TABLE IF NOT EXISTS channel_oauth_tokens (
    channel_id BIGINT PRIMARY KEY REFERENCES channels(id) ON DELETE CASCADE,
    encrypted_token_json BYTEA NOT NULL,
    nonce BYTEA NOT NULL CHECK (octet_length(nonce) = 12),
    token_expiry TIMESTAMPTZ,
    last_verified_at TIMESTAMPTZ,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- topics
-- ---------------------------------------------------------------------------
-- Discovered story candidates. source_url_hash is the idempotency key that
-- makes the discovery activity safely retryable.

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

-- Covers the pending-topic poll: WHERE channel_id = ? AND status = ?
-- ORDER BY trending_score DESC, discovered_at DESC LIMIT ?.
CREATE INDEX IF NOT EXISTS idx_topics_channel_status_score
    ON topics (channel_id, status, trending_score DESC, discovered_at DESC);

-- ---------------------------------------------------------------------------
-- runs
-- ---------------------------------------------------------------------------
-- One workflow instance. workflow_id is the Temporal workflow id and therefore
-- the natural primary key: replaying a workflow restarts the same row rather
-- than forking a duplicate render.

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

-- Dispatch order for the CPU queue and the DRR quota dispatcher.
CREATE INDEX IF NOT EXISTS idx_runs_state_priority
    ON runs (state, priority_rank ASC, started_at ASC);

-- Per-channel throughput accounting (daily and rolling 7-day upload counts) and
-- dashboard history.
CREATE INDEX IF NOT EXISTS idx_runs_channel_state_completed
    ON runs (channel_id, state, completed_at DESC);

-- Topic drill-down from the dashboard topic view.
CREATE INDEX IF NOT EXISTS idx_runs_topic_id
    ON runs (topic_id);

-- ---------------------------------------------------------------------------
-- review_decisions
-- ---------------------------------------------------------------------------
-- Append-only audit log of every human gate decision. gate_version makes a
-- re-gated script (after a REVISE loop) distinguishable from the decision that
-- approved it, and reason_code feeds the prompt/LUT regression dashboard.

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

-- ---------------------------------------------------------------------------
-- quota_ledger
-- ---------------------------------------------------------------------------
-- YouTube's quota bucket resets at Pacific midnight, so the primary key is the
-- PT usage date rather than a UTC date. units_consumed is compared against
-- YOUTUBE_DAILY_QUOTA_LIMIT by the atomic conditional upsert in
-- Store.ReserveQuotaUnits.

CREATE TABLE IF NOT EXISTS quota_ledger (
    usage_date_pt DATE PRIMARY KEY,
    units_consumed INT NOT NULL DEFAULT 0 CHECK (units_consumed >= 0),
    uploads_count INT NOT NULL DEFAULT 0 CHECK (uploads_count >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- video_metrics
-- ---------------------------------------------------------------------------
-- Nightly Analytics snapshots. (workflow_id, snapshot_date) is unique so the
-- sync activity is idempotent and a re-run refreshes the row in place.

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
