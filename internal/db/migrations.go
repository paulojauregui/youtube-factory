package db

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// migrationsFS embeds every SQL migration shipped with this package so the
// binary is self-contained (no on-disk migration directory at runtime).
//
// Pre-conditions: none (populated by the compiler at build time).
// Post-conditions: files live under the "migrations" directory of the embed FS.
//
//go:embed migrations/*.sql
var migrationsFS embed.FS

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
