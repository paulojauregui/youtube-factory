package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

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
