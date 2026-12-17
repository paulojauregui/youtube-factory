// Package db implements the PostgreSQL persistence layer for the YouTube
// Factory pipeline: embedded idempotent migrations, typed repositories for
// channels, topics, runs, review decisions, the Pacific-time quota ledger and
// video metrics, plus an AES-256-GCM encrypted YouTube OAuth token store whose
// ciphertexts are cryptographically bound to their owning channel id.
package db

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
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
