package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// ---------------------------------------------------------------------------
// Mocks. Deliberately compact and reflection free: every test writes explicit
// typed scan closures.
// ---------------------------------------------------------------------------

// mockRow implements pgx.Row.
//
// Pre: scan may be nil, which models "no rows returned".
// Post: Scan forwards to scan verbatim.
type mockRow struct {
	scan func(dest ...any) error
}

func (m *mockRow) Scan(dest ...any) error {
	if m.scan == nil {
		return pgx.ErrNoRows
	}
	return m.scan(dest...)
}

// errRow returns a pgx.Row whose Scan always fails with err.
//
// Pre: err is a sentinel such as pgx.ErrNoRows.
func errRow(err error) pgx.Row {
	return &mockRow{scan: func(dest ...any) error { return err }}
}

// mockRows implements pgx.Rows over a fixed list of scan closures.
//
// Pre: each closure matches the column layout of the query under test.
// Post: Next reports true once per closure; Scan consumes them in order.
type mockRows struct {
	pgx.Rows
	scans  []func(dest ...any) error
	idx    int
	err    error
	closed bool
}

func (m *mockRows) Next() bool {
	if m.err != nil {
		return false
	}
	return m.idx < len(m.scans)
}

func (m *mockRows) Scan(dest ...any) error {
	if m.err != nil {
		return m.err
	}
	if m.idx >= len(m.scans) {
		return errors.New("mockRows: Scan called past the last row")
	}
	fn := m.scans[m.idx]
	m.idx++
	if fn == nil {
		return nil
	}
	return fn(dest...)
}

func (m *mockRows) Err() error { return m.err }

func (m *mockRows) Close() { m.closed = true }

// mockTx implements the subset of pgx.Tx that store.go exercises.
//
// Pre: execFn/queryRowFn model the statements issued inside the tx.
// Post: commits counts Commit calls, rollbacks counts Rollback calls.
type mockTx struct {
	pgx.Tx
	mu         sync.Mutex
	execFn     func(query string, args ...any) (pgconn.CommandTag, error)
	queryRowFn func(query string, args ...any) pgx.Row
	commits    int
	rollbacks  int
	commitErr  error
}

func (m *mockTx) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	m.mu.Lock()
	fn := m.execFn
	m.mu.Unlock()
	if fn == nil {
		return pgconn.CommandTag{}, fmt.Errorf("mockTx: unexpected Exec: %s", query)
	}
	return fn(query, args...)
}

func (m *mockTx) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return nil, fmt.Errorf("mockTx: unexpected Query: %s", query)
}

func (m *mockTx) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	m.mu.Lock()
	fn := m.queryRowFn
	m.mu.Unlock()
	if fn == nil {
		return errRow(pgx.ErrNoRows)
	}
	return fn(query, args...)
}

func (m *mockTx) Commit(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commits++
	return m.commitErr
}

func (m *mockTx) Rollback(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rollbacks++
	return nil
}

func (m *mockTx) counts() (int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commits, m.rollbacks
}

// mockPool implements Pool.
type mockPool struct {
	mu         sync.Mutex
	execFn     func(query string, args ...any) (pgconn.CommandTag, error)
	queryFn    func(query string, args ...any) (pgx.Rows, error)
	queryRowFn func(query string, args ...any) pgx.Row
	beginFn    func() (pgx.Tx, error)
	pingFn     func() error
}

var (
	_ Pool     = (*mockPool)(nil)
	_ pgx.Tx   = (*mockTx)(nil)
	_ pgx.Rows = (*mockRows)(nil)
	_ pgx.Row  = (*mockRow)(nil)
)

func (m *mockPool) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	m.mu.Lock()
	fn := m.execFn
	m.mu.Unlock()
	if fn == nil {
		return pgconn.CommandTag{}, fmt.Errorf("mockPool: unexpected Exec: %s", query)
	}
	return fn(query, args...)
}

func (m *mockPool) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	m.mu.Lock()
	fn := m.queryFn
	m.mu.Unlock()
	if fn == nil {
		return nil, fmt.Errorf("mockPool: unexpected Query: %s", query)
	}
	return fn(query, args...)
}

func (m *mockPool) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	m.mu.Lock()
	fn := m.queryRowFn
	m.mu.Unlock()
	if fn == nil {
		return errRow(pgx.ErrNoRows)
	}
	return fn(query, args...)
}

func (m *mockPool) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	m.mu.Lock()
	fn := m.beginFn
	m.mu.Unlock()
	if fn == nil {
		return nil, errors.New("mockPool: unexpected BeginTx")
	}
	return fn()
}

func (m *mockPool) Ping(ctx context.Context) error {
	m.mu.Lock()
	fn := m.pingFn
	m.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn()
}

func (m *mockPool) Close() {}

// ---------------------------------------------------------------------------
// Test helpers.
// ---------------------------------------------------------------------------

// call captures one statement issued against a mock.
type call struct {
	query string
	args  []any
}

// queryLog records statements in call order. It is safe to use from a single
// test goroutine and to snapshot from assertions.
type queryLog struct {
	mu    sync.Mutex
	calls []call
}

func (l *queryLog) add(query string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call{query: query, args: append([]any(nil), args...)})
}

func (l *queryLog) snapshot() []call {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]call, len(l.calls))
	copy(out, l.calls)
	return out
}

// indexOf returns the index of the first recorded statement whose query
// contains sub, or -1 when nothing matched.
func (l *queryLog) indexOf(sub string) int {
	for i, c := range l.snapshot() {
		if strings.Contains(strings.ToUpper(c.query), strings.ToUpper(sub)) {
			return i
		}
	}
	return -1
}

func (l *queryLog) contains(sub string) bool { return l.indexOf(sub) >= 0 }

// argsFor returns the args of the first statement matching sub.
func (l *queryLog) argsFor(sub string) []any {
	i := l.indexOf(sub)
	if i < 0 {
		return nil
	}
	return l.snapshot()[i].args
}

func (l *queryLog) dump() string {
	var b strings.Builder
	for i, c := range l.snapshot() {
		fmt.Fprintf(&b, "\n  [%d] %s args=%#v", i, collapseSpace(c.query), c.args)
	}
	return b.String()
}

func collapseSpace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// commandTag builds a pgconn.CommandTag such as "UPDATE 1".
//
// Pre: rows >= 0.
// Post: the tag reports RowsAffected() == rows.
func commandTag(rows int64) pgconn.CommandTag {
	return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", rows))
}

// testCipher builds a TokenCipher with a fresh random key.
func testCipher(t *testing.T) *TokenCipher {
	t.Helper()
	key := make([]byte, AES256KeyLength)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	c, err := NewTokenCipher(key)
	if err != nil {
		t.Fatalf("NewTokenCipher: %v", err)
	}
	return c
}

// newTestStore wires a Store onto a mock pool with a valid cipher.
func newTestStore(t *testing.T, pool Pool) *Store {
	t.Helper()
	st, err := NewWithPool(pool, testCipher(t))
	if err != nil {
		t.Fatalf("NewWithPool: %v", err)
	}
	return st
}

// failingReader always fails, to drive cipher randomness error paths.
type failingReader struct{}

func (failingReader) Read(p []byte) (int, error) { return 0, errors.New("mock: rand reader exhausted") }

func fixedTime(sec int) time.Time {
	return time.Date(2026, time.July, 15, 1, 2, sec, 0, time.UTC)
}

// ---------------------------------------------------------------------------
// 1. Embedded migration SQL.
// ---------------------------------------------------------------------------

func TestEmbeddedMigrationSQL(t *testing.T) {
	data, err := migrationsFS.ReadFile("migrations/0001_init.sql")
	if err != nil {
		t.Fatalf("ReadFile(migrations/0001_init.sql): %v", err)
	}
	if len(data) == 0 {
		t.Fatal("migrations/0001_init.sql is empty")
	}
	for i, b := range data {
		if b > 127 {
			t.Fatalf("migration contains a non-ASCII byte %#x at offset %d", b, i)
		}
	}

	sql := string(data)
	stripped := stripSQLComments(sql)
	flat := strings.Join(strings.Fields(stripped), " ")
	upperFlat := strings.ToUpper(flat)

	t.Run("tables", func(t *testing.T) {
		names := migrationTableNames(stripped)
		seen := map[string]bool{}
		uniq := make([]string, 0, len(names))
		for _, n := range names {
			if !seen[n] {
				seen[n] = true
				uniq = append(uniq, n)
			}
		}
		sort.Strings(uniq)
		if len(uniq) != 8 {
			t.Fatalf("found %d CREATE TABLE IF NOT EXISTS tables %v, want 8", len(uniq), uniq)
		}
		want := []string{
			"channel_oauth_tokens",
			"channels",
			"quota_ledger",
			"review_decisions",
			"runs",
			"schema_migrations",
			"topics",
			"video_metrics",
		}
		for _, w := range want {
			if !seen[w] {
				t.Errorf("missing table %q in %v", w, uniq)
			}
		}
	})

	t.Run("quota ledger primary key", func(t *testing.T) {
		if !strings.Contains(upperFlat, "USAGE_DATE_PT DATE PRIMARY KEY") {
			t.Errorf("quota_ledger must key on usage_date_pt DATE PRIMARY KEY; sql=%s", flat)
		}
	})

	t.Run("nonce length constraint", func(t *testing.T) {
		if !strings.Contains(strings.ToUpper(strings.ReplaceAll(flat, " ", "")), "OCTET_LENGTH(NONCE)=12") {
			t.Errorf("channel_oauth_tokens must constrain octet_length(nonce) = 12; sql=%s", flat)
		}
	})

	t.Run("channel policy columns", func(t *testing.T) {
		for _, col := range []string{"gate_policy", "timeout_action"} {
			if !strings.Contains(strings.ToLower(flat), col) {
				t.Errorf("migration missing column %q", col)
			}
		}
	})

	t.Run("reason codes", func(t *testing.T) {
		for _, rc := range []ReasonCode{
			ReasonHallucination,
			ReasonVisualArtifact,
			ReasonSubtitleDesync,
			ReasonAudioIssue,
			ReasonPolicyRisk,
			ReasonLowHook,
			ReasonOther,
		} {
			if !strings.Contains(sql, string(rc)) {
				t.Errorf("migration does not mention reason_code %q", string(rc))
			}
		}
	})

	t.Run("no ownership statements", func(t *testing.T) {
		if strings.Contains(upperFlat, "OWNER TO") {
			t.Error("migration must not contain OWNER TO (not portable across roles)")
		}
	})
}

// stripSQLComments removes full-line SQL comments (lines whose trimmed content
// starts with "--"), which otherwise make textual DDL assertions such as
// "CREATE TABLE IF NOT EXISTS" and "OWNER TO" match the migration header notes.
//
// Pre-conditions: s is UTF-8 SQL text.
// Post-conditions: comment lines are dropped and the remaining lines keep their
// original order and content.
func stripSQLComments(s string) string {
	lines := strings.Split(s, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// migrationTableNames extracts lowercased table names from
// "CREATE TABLE IF NOT EXISTS <name>" statements, preserving order.
func migrationTableNames(sql string) []string {
	const marker = "CREATE TABLE IF NOT EXISTS"
	upper := strings.ToUpper(sql)
	var names []string
	for offset := 0; ; {
		i := strings.Index(upper[offset:], marker)
		if i < 0 {
			return names
		}
		rest := sql[offset+i+len(marker):]
		offset += i + len(marker)
		rest = strings.TrimLeft(rest, " \t\r\n")
		end := strings.IndexAny(rest, " \t\r\n(")
		if end < 0 {
			end = len(rest)
		}
		name := strings.Trim(rest[:end], "`\"';,")
		if j := strings.LastIndex(name, "."); j >= 0 {
			name = name[j+1:]
		}
		if name == "" {
			continue
		}
		names = append(names, strings.ToLower(name))
	}
}

// ---------------------------------------------------------------------------
// 2. MigrateFS / Migrate.
// ---------------------------------------------------------------------------

// migratePool wires a pool that behaves like the migration runner: it reports
// already applied versions and optionally fails statements matching a marker.
func migratePool(t *testing.T, log *queryLog, applied []string, failOn string) (*mockPool, *[]*mockTx) {
	t.Helper()
	ExecErr := func(query string) error {
		if failOn != "" && strings.Contains(query, failOn) {
			return fmt.Errorf("mock: syntax error at or near %q", failOn)
		}
		return nil
	}
	txExec := func(query string, args ...any) (pgconn.CommandTag, error) {
		log.add(query, args...)
		if err := ExecErr(query); err != nil {
			return pgconn.CommandTag{}, err
		}
		return commandTag(1), nil
	}
	poolExec := func(query string, args ...any) (pgconn.CommandTag, error) {
		log.add(query, args...)
		if err := ExecErr(query); err != nil {
			return pgconn.CommandTag{}, err
		}
		return commandTag(1), nil
	}
	poolQuery := func(query string, args ...any) (pgx.Rows, error) {
		log.add(query, args...)
		var scans []func(dest ...any) error
		for _, v := range applied {
			version := v
			scans = append(scans, func(dest ...any) error {
				if len(dest) != 1 {
					return fmt.Errorf("applied-versions scan: got %d dests, want 1", len(dest))
				}
				*dest[0].(*string) = version
				return nil
			})
		}
		return &mockRows{scans: scans}, nil
	}
	isApplied := func(arg any) bool {
		version := fmt.Sprint(arg)
		for _, v := range applied {
			if v == version {
				return true
			}
		}
		return false
	}
	txQueryRow := func(query string, args ...any) pgx.Row {
		log.add(query, args...)
		if strings.Contains(query, "SELECT EXISTS") {
			return &mockRow{scan: func(dest ...any) error {
				if len(dest) != 1 {
					return fmt.Errorf("applied-version check: got %d dests, want 1", len(dest))
				}
				if len(args) == 0 {
					return errors.New("applied-version check: no version bound")
				}
				*dest[0].(*bool) = isApplied(args[0])
				return nil
			}}
		}
		return errRow(pgx.ErrNoRows)
	}
	txs := []*mockTx{}
	pool := &mockPool{
		execFn:  poolExec,
		queryFn: poolQuery,
		queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return errRow(pgx.ErrNoRows)
		},
		beginFn: func() (pgx.Tx, error) {
			tx := &mockTx{execFn: txExec, queryRowFn: txQueryRow}
			txs = append(txs, tx)
			return tx, nil
		},
	}
	return pool, &txs
}

func TestMigrateFSAndMigrate(t *testing.T) {
	ctx := context.Background()

	t.Run("NewWithPool rejects nil pool", func(t *testing.T) {
		if _, err := NewWithPool(nil, testCipher(t)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NewWithPool(nil, cipher) error = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("applies pending files in sorted order and skips applied", func(t *testing.T) {
		log := &queryLog{}
		// Declared out of order on purpose: the runner must sort by filename.
		mapfs := fstest.MapFS{
			"migrations/0002_b.sql": {Data: []byte("SELECT 'body_b';")},
			"migrations/0001_a.sql": {Data: []byte("SELECT 'body_a';")},
			"migrations/notes.txt":  {Data: []byte("SELECT 'not_sql';")},
		}
		// Seed both plausible version spellings so the skip works regardless
		// of whether versions are stored with or without the .sql suffix.
		pool, txs := migratePool(t, log, []string{"0001_a", "0001_a.sql"}, "")
		st := newTestStore(t, pool)

		applied, err := st.MigrateFS(ctx, mapfs, "migrations")
		if err != nil {
			t.Fatalf("MigrateFS: %v%s", err, log.dump())
		}
		if len(applied) != 1 {
			t.Fatalf("applied = %v, want exactly one migration (0001_a must be skipped)", applied)
		}
		if !strings.Contains(applied[0], "0002_b") {
			t.Fatalf("applied = %v, want the 0002_b migration", applied)
		}
		if !log.contains("body_b") {
			t.Errorf("0002_b.sql body was never executed%s", log.dump())
		}
		if log.contains("body_a") {
			t.Errorf("already applied 0001_a.sql ran again%s", log.dump())
		}
		if log.contains("not_sql") {
			t.Errorf("non-sql file notes.txt was executed%s", log.dump())
		}
		if got := log.indexOf("body_b"); got < 0 {
			t.Fatalf("no body_b statement%s", log.dump())
		}
		totalCommits := 0
		for _, tx := range *txs {
			c, _ := tx.counts()
			totalCommits += c
		}
		if totalCommits != 1 {
			t.Errorf("total tx commits = %d, want 1 (only the applied 0002_b.sql commits)%s", totalCommits, log.dump())
		}
	})

	t.Run("rolls back and stops at the first failing file", func(t *testing.T) {
		log := &queryLog{}
		mapfs := fstest.MapFS{
			"migrations/0001_a.sql": {Data: []byte("SELECT 'body_a';")},
			"migrations/0002_b.sql": {Data: []byte("INVALID STATEMENT;")},
			"migrations/0003_c.sql": {Data: []byte("SELECT 'body_c';")},
		}
		pool, txs := migratePool(t, log, nil, "INVALID")
		st := newTestStore(t, pool)

		applied, err := st.MigrateFS(ctx, mapfs, "migrations")
		if err == nil {
			t.Fatalf("MigrateFS error = nil, want failure; applied=%v%s", applied, log.dump())
		}
		if len(applied) != 1 || applied[0] != "0001_a.sql" {
			t.Errorf("applied = %v, want the version committed before the failure", applied)
		}
		if !log.contains("body_a") {
			t.Errorf("0001_a.sql should have run before the failure%s", log.dump())
		}
		if log.contains("body_c") {
			t.Errorf("runner did not stop before 0003_c.sql%s", log.dump())
		}
		if len(*txs) == 0 {
			t.Fatal("migrations did not run inside transactions")
		}
		commits, rollbacks := 0, 0
		for _, tx := range *txs {
			c, r := tx.counts()
			commits += c
			rollbacks += r
		}
		if commits != 1 {
			t.Errorf("commits = %d, want 1 (only 0001_a.sql committed)", commits)
		}
		if rollbacks < 1 {
			t.Errorf("rollbacks = %d, want >= 1", rollbacks)
		}
	})

	t.Run("Migrate applies the embedded migration", func(t *testing.T) {
		log := &queryLog{}
		pool, _ := migratePool(t, log, nil, "")
		st := newTestStore(t, pool)

		applied, err := st.Migrate(ctx)
		if err != nil {
			t.Fatalf("Migrate: %v%s", err, log.dump())
		}
		if len(applied) != 1 || !strings.Contains(applied[0], "0001_init") {
			t.Fatalf("applied = %v, want the embedded 0001_init migration", applied)
		}
		if !log.contains("CREATE TABLE") {
			t.Errorf("embedded schema was never executed%s", log.dump())
		}
	})

	t.Run("Migrate tolerates a second run", func(t *testing.T) {
		log := &queryLog{}
		pool, _ := migratePool(t, log, []string{"0001_init", "0001_init.sql"}, "")
		st := newTestStore(t, pool)

		applied, err := st.Migrate(ctx)
		if err != nil {
			t.Fatalf("Migrate: %v%s", err, log.dump())
		}
		if len(applied) != 0 {
			t.Fatalf("applied = %v, want none when 0001_init is already recorded", applied)
		}
		if log.contains("CREATE TABLE IF NOT EXISTS channels") {
			t.Errorf("already applied embedded migration ran again%s", log.dump())
		}
	})

	t.Run("Ping and Close", func(t *testing.T) {
		pool := &mockPool{pingFn: func() error { return nil }}
		st := newTestStore(t, pool)
		if err := st.Ping(ctx); err != nil {
			t.Fatalf("Ping: %v", err)
		}
		st.Close()

		poolDown := &mockPool{pingFn: func() error { return errors.New("down") }}
		stDown := newTestStore(t, poolDown)
		if err := stDown.Ping(ctx); err == nil {
			t.Fatal("Ping error = nil, want the pool error")
		}
	})
}

// ---------------------------------------------------------------------------
// 3. Token cipher.
// ---------------------------------------------------------------------------

func TestTokenCipherAES256GCM(t *testing.T) {
	plain := []byte(`{"access_token":"ya29.secret","refresh_token":"1//secret"}`)
	aad := channelTokenAAD(7)

	t.Run("rejects bad key lengths", func(t *testing.T) {
		for _, n := range []int{0, 16, 31, 33, 64} {
			if _, err := NewTokenCipher(make([]byte, n)); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("NewTokenCipher(len %d) error = %v, want ErrInvalidKey", n, err)
			}
		}
	})

	t.Run("copies the key defensively", func(t *testing.T) {
		key := make([]byte, AES256KeyLength)
		if _, err := rand.Read(key); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		c, err := NewTokenCipher(key)
		if err != nil {
			t.Fatalf("NewTokenCipher: %v", err)
		}
		for i := range key {
			key[i] = 0
		}
		ct, nonce, err := c.Encrypt(plain, aad)
		if err != nil {
			t.Fatalf("Encrypt after zeroing caller key: %v", err)
		}
		got, err := c.Decrypt(ct, nonce, aad)
		if err != nil {
			t.Fatalf("Decrypt after zeroing caller key: %v", err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatalf("round trip mismatch: got %q", got)
		}
	})

	t.Run("base64 constructor", func(t *testing.T) {
		key := make([]byte, AES256KeyLength)
		if _, err := rand.Read(key); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		good := base64.StdEncoding.EncodeToString(key)
		if _, err := NewTokenCipherFromBase64(good); err != nil {
			t.Fatalf("NewTokenCipherFromBase64(valid): %v", err)
		}
		secret := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("S"), AES256KeyLength))
		for _, name := range []string{"not-base64-###", "", base64.StdEncoding.EncodeToString(make([]byte, 16))} {
			_, err := NewTokenCipherFromBase64(name)
			if !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("NewTokenCipherFromBase64(%q) error = %v, want ErrInvalidKey", name, err)
			}
			if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "AAAA") {
				t.Errorf("NewTokenCipherFromBase64 error leaks key material: %v", err)
			}
		}
	})

	t.Run("round trip with channel AAD", func(t *testing.T) {
		c := testCipher(t)
		ct, nonce, err := c.Encrypt(plain, aad)
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		if len(nonce) != GCMNonceLength {
			t.Fatalf("nonce length = %d, want %d", len(nonce), GCMNonceLength)
		}
		if bytes.Equal(ct, plain) || bytes.Contains(ct, plain) {
			t.Fatal("ciphertext contains the plaintext")
		}
		got, err := c.Decrypt(ct, nonce, aad)
		if err != nil {
			t.Fatalf("Decrypt: %v", err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatalf("Decrypt = %q, want %q", got, plain)
		}
	})

	t.Run("nonces are random", func(t *testing.T) {
		c := testCipher(t)
		_, n1, err := c.Encrypt(plain, aad)
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		_, n2, err := c.Encrypt(plain, aad)
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		if bytes.Equal(n1, n2) {
			t.Fatal("two Encrypt calls reused the same nonce")
		}
	})

	t.Run("rejects empty plaintext", func(t *testing.T) {
		c := testCipher(t)
		if _, _, err := c.Encrypt(nil, aad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("Encrypt(nil) error = %v, want ErrInvalidInput", err)
		}
		if _, _, err := c.Encrypt([]byte{}, aad); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("Encrypt(empty) error = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("surfaces nonce generation failures", func(t *testing.T) {
		c := testCipher(t)
		c.randReader = failingReader{}
		if _, _, err := c.Encrypt(plain, aad); err == nil {
			t.Fatal("Encrypt error = nil, want the rand.Reader failure")
		}
	})

	t.Run("rejects tampered material", func(t *testing.T) {
		c := testCipher(t)
		ct, nonce, err := c.Encrypt(plain, aad)
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		other, err := NewTokenCipher(bytes.Repeat([]byte{0x5a}, AES256KeyLength))
		if err != nil {
			t.Fatalf("NewTokenCipher: %v", err)
		}

		tamperedCT := append([]byte(nil), ct...)
		tamperedCT[len(tamperedCT)-1] ^= 0xff
		tamperedNonce := append([]byte(nil), nonce...)
		tamperedNonce[0] ^= 0xff

		cases := []struct {
			name   string
			cipher *TokenCipher
			ct     []byte
			nonce  []byte
			aad    []byte
		}{
			{"tampered ciphertext", c, tamperedCT, nonce, aad},
			{"tampered nonce", c, ct, tamperedNonce, aad},
			{"short nonce", c, ct, nonce[:GCMNonceLength-1], aad},
			{"long nonce", c, ct, append(nonce, 0), aad},
			{"short ciphertext", c, ct[:2], nonce, aad},
			{"nil ciphertext", c, nil, nonce, aad},
			{"wrong key", other, ct, nonce, aad},
			{"wrong aad", c, ct, nonce, channelTokenAAD(8)},
			{"nil aad", c, ct, nonce, nil},
		}
		for _, tc := range cases {
			got, err := tc.cipher.Decrypt(tc.ct, tc.nonce, tc.aad)
			if !errors.Is(err, ErrDecryptFailed) {
				t.Errorf("%s: Decrypt error = %v (got %q), want ErrDecryptFailed", tc.name, err, got)
			}
		}
	})
}

// ---------------------------------------------------------------------------
// 4. Encrypted OAuth repository.
// ---------------------------------------------------------------------------

func TestEncryptedOAuthRepository(t *testing.T) {
	ctx := context.Background()
	plain := []byte(`{"access_token":"ya29.secret-access","refresh_token":"1//secret-refresh","expiry":"2026-08-01T00:00:00Z"}`)

	t.Run("UpsertChannelOAuthToken encrypts and commits", func(t *testing.T) {
		log := &queryLog{}
		var tx *mockTx
		pool := &mockPool{
			execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(1), nil
			},
			beginFn: func() (pgx.Tx, error) {
				tx = &mockTx{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
					log.add(query, args...)
					if strings.Contains(strings.ToUpper(query), "UPDATE CHANNELS") {
						return commandTag(1), nil
					}
					return commandTag(1), nil
				}}
				return tx, nil
			},
		}
		st, err := NewWithPool(pool, sharedTestCipher(t))
		if err != nil {
			t.Fatalf("NewWithPool: %v", err)
		}
		expiry := fixedTime(1).Add(24 * time.Hour)

		if err := st.UpsertChannelOAuthToken(ctx, 7, plain, &expiry); err != nil {
			t.Fatalf("UpsertChannelOAuthToken: %v%s", err, log.dump())
		}

		tokenArgs := log.argsFor("channel_oauth_tokens")
		if tokenArgs == nil {
			t.Fatalf("no statement touched channel_oauth_tokens%s", log.dump())
		}
		if len(tokenArgs) < 4 {
			t.Fatalf("channel_oauth_tokens args = %d, want 4 (channel id, ciphertext, nonce, expiry)%s", len(tokenArgs), log.dump())
		}
		if got, ok := tokenArgs[0].(int64); !ok || got != 7 {
			t.Fatalf("channel id arg = %#v, want int64(7)", tokenArgs[0])
		}
		ct, ok := tokenArgs[1].([]byte)
		if !ok {
			t.Fatalf("ciphertext arg = %T, want []byte", tokenArgs[1])
		}
		if bytes.Contains(ct, plain) || bytes.Equal(ct, plain) {
			t.Fatal("plaintext token was written to the database")
		}
		nonce, ok := tokenArgs[2].([]byte)
		if !ok {
			t.Fatalf("nonce arg = %T, want []byte", tokenArgs[2])
		}
		if len(nonce) != GCMNonceLength {
			t.Fatalf("nonce length = %d, want %d", len(nonce), GCMNonceLength)
		}
		if got := log.argsFor("UPDATE channels"); got == nil {
			t.Fatalf("channels oauth_status was never updated%s", log.dump())
		}

		// The row must be readable with the channel bound as additional
		// authenticated data, and unreadable under a different channel.
		roundTrip, err := mustDecryptWith(t, ct, nonce, channelTokenAAD(7))
		if err != nil {
			t.Fatalf("Decrypt(channelTokenAAD(7)): %v", err)
		}
		if !bytes.Equal(roundTrip, plain) {
			t.Fatalf("stored token decrypts to %q, want %q", roundTrip, plain)
		}
		if _, err := mustDecryptWith(t, ct, nonce, channelTokenAAD(8)); !errors.Is(err, ErrDecryptFailed) {
			t.Fatalf("cross-channel decrypt error = %v, want ErrDecryptFailed", err)
		}

		if got := fmt.Sprint(log.argsFor("UPDATE channels")[1]); got != string(OAuthStatusActive) {
			t.Errorf("channels oauth_status arg = %q, want %q", got, string(OAuthStatusActive))
		}
		if tx == nil {
			t.Fatal("token upsert did not run in a transaction")
		}
		if c, r := tx.counts(); c != 1 || r < 1 {
			t.Errorf("committed tx: commits = %d, rollbacks = %d; want 1 commit", c, r)
		}
	})

	t.Run("UpsertChannelOAuthToken rolls back when the channel is missing", func(t *testing.T) {
		log := &queryLog{}
		var tx *mockTx
		pool := &mockPool{
			beginFn: func() (pgx.Tx, error) {
				tx = &mockTx{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
					log.add(query, args...)
					if strings.Contains(strings.ToUpper(query), "UPDATE CHANNELS") {
						return commandTag(0), nil
					}
					return commandTag(1), nil
				}}
				return tx, nil
			},
		}
		st := newTestStore(t, pool)

		err := st.UpsertChannelOAuthToken(ctx, 99, plain, nil)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("UpsertChannelOAuthToken error = %v, want ErrNotFound%s", err, log.dump())
		}
		if tx == nil {
			t.Fatal("no transaction was started")
		}
		if c, r := tx.counts(); c != 0 || r < 1 {
			t.Errorf("failed tx: commits = %d, rollbacks = %d; want 0 commits and >= 1 rollback", c, r)
		}
	})

	t.Run("GetChannelOAuthToken decrypts", func(t *testing.T) {
		cipher := testCipher(t)
		ct, nonce, err := cipher.Encrypt(plain, channelTokenAAD(7))
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		log := &queryLog{}
		pool := &mockPool{}
		pool.queryRowFn = func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			expiry := fixedTime(2)
			verified := fixedTime(3)
			lastErr := "transient"
			return &mockRow{scan: func(dest ...any) error {
				if len(dest) != 6 {
					return fmt.Errorf("oauth token scan: got %d dests, want 6", len(dest))
				}
				*dest[0].(*[]byte) = ct
				*dest[1].(*[]byte) = nonce
				*dest[2].(**time.Time) = &expiry
				*dest[3].(**time.Time) = &verified
				*dest[4].(**string) = &lastErr
				*dest[5].(*time.Time) = fixedTime(4)
				return nil
			}}
		}
		st, err := NewWithPool(pool, cipher)
		if err != nil {
			t.Fatalf("NewWithPool: %v", err)
		}

		tok, err := st.GetChannelOAuthToken(ctx, 7)
		if err != nil {
			t.Fatalf("GetChannelOAuthToken: %v%s", err, log.dump())
		}
		if !bytes.Equal(tok.TokenJSON, plain) {
			t.Errorf("token payload was not decrypted: %#v", tok)
		}
		if len(log.argsFor("channel_oauth_tokens")) == 0 {
			t.Errorf("token lookup did not bind the channel id%s", log.dump())
		}
	})

	t.Run("GetChannelOAuthToken missing row", func(t *testing.T) {
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			return errRow(pgx.ErrNoRows)
		}}
		st := newTestStore(t, pool)
		if _, err := st.GetChannelOAuthToken(ctx, 42); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetChannelOAuthToken error = %v, want ErrNotFound", err)
		}
	})

	t.Run("GetChannelOAuthToken detects AAD mismatch", func(t *testing.T) {
		cipher := testCipher(t)
		ct, nonce, err := cipher.Encrypt(plain, channelTokenAAD(999))
		if err != nil {
			t.Fatalf("Encrypt: %v", err)
		}
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			return &mockRow{scan: func(dest ...any) error {
				*dest[0].(*[]byte) = ct
				*dest[1].(*[]byte) = nonce
				*dest[2].(**time.Time) = nil
				*dest[3].(**time.Time) = nil
				*dest[4].(**string) = nil
				*dest[5].(*time.Time) = time.Time{}
				return nil
			}}
		}}
		st, err := NewWithPool(pool, cipher)
		if err != nil {
			t.Fatalf("NewWithPool: %v", err)
		}
		if _, err := st.GetChannelOAuthToken(ctx, 7); !errors.Is(err, ErrDecryptFailed) {
			t.Fatal("GetChannelOAuthToken with foreign AAD: want ErrDecryptFailed")
		}
	})

	t.Run("RecordChannelOAuthError marks expiry and last error", func(t *testing.T) {
		log := &queryLog{}
		var tx *mockTx
		pool := &mockPool{beginFn: func() (pgx.Tx, error) {
			tx = &mockTx{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				if strings.Contains(strings.ToUpper(query), "UPDATE CHANNELS") {
					return commandTag(1), nil
				}
				return commandTag(1), nil
			}}
			return tx, nil
		}}
		st := newTestStore(t, pool)

		msg := "token has been revoked by the user"
		if err := st.RecordChannelOAuthError(ctx, 7, OAuthStatusExpired, msg); err != nil {
			t.Fatalf("RecordChannelOAuthError: %v%s", err, log.dump())
		}
		chArgs := log.argsFor("UPDATE channels")
		if chArgs == nil {
			t.Fatalf("channels was never updated%s", log.dump())
		}
		if got := fmt.Sprint(chArgs[1]); got != string(OAuthStatusExpired) {
			t.Errorf("channels status arg = %q, want %q", got, string(OAuthStatusExpired))
		}
		if !log.contains("channel_oauth_tokens") {
			t.Errorf("token row was never updated%s", log.dump())
		}
		var sawMsg bool
		for _, c := range log.snapshot() {
			for _, a := range c.args {
				if fmt.Sprint(a) == msg {
					sawMsg = true
				}
			}
		}
		if !sawMsg {
			t.Errorf("last_error %q was never bound%s", msg, log.dump())
		}
		if c, r := tx.counts(); c != 1 {
			t.Errorf("RecordChannelOAuthError tx: commits = %d, rollbacks = %d; want 1 commit", c, r)
		}
	})

	t.Run("RecordChannelOAuthError propagates ErrNotFound", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{beginFn: func() (pgx.Tx, error) {
			return &mockTx{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(0), nil
			}}, nil
		}}
		st := newTestStore(t, pool)
		if err := st.RecordChannelOAuthError(ctx, 55, OAuthStatusError, "boom"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("RecordChannelOAuthError error = %v, want ErrNotFound%s", err, log.dump())
		}
	})

	t.Run("ChannelOAuthToken JSON hides the token", func(t *testing.T) {
		secret := "super-secret-token-payload"
		tok := ChannelOAuthToken{TokenJSON: []byte(secret)}
		b, err := json.Marshal(tok)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		if bytes.Contains(b, []byte(secret)) {
			t.Errorf("marshalled token leaks plaintext: %s", b)
		}
		if bytes.Contains(b, []byte(base64.StdEncoding.EncodeToString([]byte(secret)))) {
			t.Errorf("marshalled token leaks base64 plaintext: %s", b)
		}
	})
}

// mustDecryptWith decrypts using a throwaway cipher that shares the key of the
// test cipher, so repository ciphertext can be verified independently.
func mustDecryptWith(t *testing.T, ct, nonce, aad []byte) ([]byte, error) {
	t.Helper()
	return sharedTestCipher(t).Decrypt(ct, nonce, aad)
}

var (
	sharedCipherOnce sync.Once
	sharedCipherVal  *TokenCipher
	sharedCipherErr  error
)

func sharedTestCipher(t *testing.T) *TokenCipher {
	t.Helper()
	sharedCipherOnce.Do(func() {
		sharedCipherVal, sharedCipherErr = NewTokenCipher(bytes.Repeat([]byte{0x11}, AES256KeyLength))
	})
	if sharedCipherErr != nil {
		t.Fatalf("shared cipher: %v", sharedCipherErr)
	}
	return sharedCipherVal
}

// ---------------------------------------------------------------------------
// 5. Pacific time quota ledger.
// ---------------------------------------------------------------------------

func TestPTQuotaLedger(t *testing.T) {
	loc, err := time.LoadLocation(PacificTimezone)
	if err != nil {
		t.Fatalf("LoadLocation(%q): %v", PacificTimezone, err)
	}
	if loc == nil {
		t.Fatalf("LoadLocation(%q) returned nil", PacificTimezone)
	}

	cases := []struct {
		name string
		utc  string
		want string
	}{
		{"PDT minute before rollover", "2026-07-15T06:59:59Z", "2026-07-14"},
		{"PDT rollover instant", "2026-07-15T07:00:00Z", "2026-07-15"},
		{"PST minute before rollover", "2026-12-06T07:59:59Z", "2026-12-05"},
		{"PST rollover instant", "2026-12-06T08:00:00Z", "2026-12-06"},
	}
	ctx := context.Background()

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			ts, err := time.Parse(time.RFC3339, tc.utc)
			if err != nil {
				t.Fatalf("parse %q: %v", tc.utc, err)
			}
			got := PTUsageDate(ts)
			if got.Format("2006-01-02") != tc.want {
				t.Errorf("PTUsageDate(%s) = %s, want %s", tc.utc, got.Format("2006-01-02"), tc.want)
			}
			if !got.In(loc).Equal(got.In(loc).Truncate(24 * time.Hour)) {
				t.Errorf("PTUsageDate(%s) = %s, want local midnight", tc.utc, got)
			}
			if got := PTDateString(ts); got != tc.want {
				t.Errorf("PTDateString(%s) = %q, want %q", tc.utc, got, tc.want)
			}
		})
	}

	t.Run("PTDateString of a naive time", func(t *testing.T) {
		naive := time.Date(2026, time.March, 9, 22, 30, 0, 0, time.UTC)
		if got := PTDateString(naive); got != "2026-03-09" {
			t.Fatalf("PTDateString = %q, want 2026-03-09", got)
		}
	})

	t.Run("GetQuotaLedger defaults to zero", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return errRow(pgx.ErrNoRows)
		}}
		st := newTestStore(t, pool)
		now := time.Date(2026, time.July, 15, 7, 0, 0, 0, time.UTC)

		led, err := st.GetQuotaLedger(ctx, now)
		if err != nil {
			t.Fatalf("GetQuotaLedger: %v%s", err, log.dump())
		}
		if led.UnitsConsumed != 0 || led.UploadsCount != 0 {
			t.Errorf("ledger = %+v, want zero counters on a missing row", led)
		}
		if got, want := led.UsageDatePT.Format("2006-01-02"), PTDateString(now); got != want {
			t.Errorf("ledger date = %q, want %q", got, want)
		}
	})

	t.Run("GetQuotaLedger scans the row", func(t *testing.T) {
		updatedAt := fixedTime(30)
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			return &mockRow{scan: func(dest ...any) error {
				if len(dest) != 4 {
					return fmt.Errorf("quota scan: got %d dests, want 4", len(dest))
				}
				*dest[0].(*time.Time) = fixedTime(31)
				*dest[1].(*int) = 3300
				*dest[2].(*int) = 2
				*dest[3].(*time.Time) = updatedAt
				return nil
			}}
		}}
		st := newTestStore(t, pool)
		led, err := st.GetQuotaLedger(ctx, time.Now())
		if err != nil {
			t.Fatalf("GetQuotaLedger: %v", err)
		}
		if led.UnitsConsumed != 3300 || led.UploadsCount != 2 || !led.UpdatedAt.Equal(updatedAt) {
			t.Fatalf("ledger = %+v", led)
		}
	})

	t.Run("CanConsumeQuota boundary", func(t *testing.T) {
		for _, tc := range []struct {
			consumed int
			want     bool
		}{
			{8350, true},  // 8350 + 1650 == 10000
			{8351, false}, // 8351 + 1650 == 10001
		} {
			consumed := tc.consumed
			log := &queryLog{}
			pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
				log.add(query, args...)
				return &mockRow{scan: func(dest ...any) error {
					if len(dest) != 4 {
						return fmt.Errorf("quota scan: got %d dests, want 4", len(dest))
					}
					*dest[0].(*time.Time) = fixedTime(32)
					*dest[1].(*int) = consumed
					*dest[2].(*int) = 5
					*dest[3].(*time.Time) = fixedTime(33)
					return nil
				}}
			}}
			st := newTestStore(t, pool)
			now := time.Date(2026, time.July, 15, 7, 0, 0, 0, time.UTC)

			ok, led, err := st.CanConsumeQuota(ctx, now, DefaultUploadQuotaCost, DefaultDailyQuotaLimit)
			if err != nil {
				t.Fatalf("CanConsumeQuota(consumed=%d): %v%s", consumed, err, log.dump())
			}
			if ok != tc.want {
				t.Errorf("CanConsumeQuota(consumed=%d) = %v, want %v", consumed, ok, tc.want)
			}
			if led.UnitsConsumed != consumed {
				t.Errorf("ledger = %+v, want the current counters", led)
			}
		}
	})

	t.Run("ReserveQuotaUnits succeeds", func(t *testing.T) {
		log := &queryLog{}
		updated := fixedTime(40)
		scan := func(dest ...any) error {
			if len(dest) != 4 {
				return fmt.Errorf("reserve scan: got %d dests, want 4", len(dest))
			}
			*dest[0].(*time.Time) = fixedTime(41)
			*dest[1].(*int) = 1650
			*dest[2].(*int) = 1
			*dest[3].(*time.Time) = updated
			return nil
		}
		var tx *mockTx
		pool := &mockPool{
			queryRowFn: func(query string, args ...any) pgx.Row {
				log.add(query, args...)
				return &mockRow{scan: scan}
			},
			execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(1), nil
			},
			beginFn: func() (pgx.Tx, error) {
				tx = &mockTx{
					execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
						log.add(query, args...)
						return commandTag(1), nil
					},
					queryRowFn: func(query string, args ...any) pgx.Row {
						log.add(query, args...)
						return &mockRow{scan: scan}
					},
				}
				return tx, nil
			},
		}
		st := newTestStore(t, pool)
		now := time.Date(2026, time.July, 15, 7, 0, 0, 0, time.UTC)

		led, err := st.ReserveQuotaUnits(ctx, now, DefaultUploadQuotaCost, 1, DefaultDailyQuotaLimit)
		if err != nil {
			t.Fatalf("ReserveQuotaUnits: %v%s", err, log.dump())
		}
		if led.UnitsConsumed != 1650 || led.UploadsCount != 1 {
			t.Errorf("ledger = %+v, want the post reservation counters", led)
		}
		if tx != nil {
			if c, _ := tx.counts(); c != 1 {
				t.Errorf("reserve tx commits = %d, want 1", c)
			}
		}
		if !argsContainInt(log, DefaultUploadQuotaCost) {
			t.Errorf("reservation units were never bound%s", log.dump())
		}
		if !argsContainInt(log, DefaultDailyQuotaLimit) {
			t.Errorf("daily limit was never bound%s", log.dump())
		}
	})

	t.Run("ReserveQuotaUnits rejects over quota", func(t *testing.T) {
		log := &queryLog{}
		noRows := func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return errRow(pgx.ErrNoRows)
		}
		pool := &mockPool{
			queryRowFn: noRows,
			execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(0), nil
			},
			beginFn: func() (pgx.Tx, error) {
				return &mockTx{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
					log.add(query, args...)
					return commandTag(0), nil
				}, queryRowFn: noRows}, nil
			},
		}
		st := newTestStore(t, pool)
		now := time.Date(2026, time.July, 15, 7, 0, 0, 0, time.UTC)

		_, err := st.ReserveQuotaUnits(ctx, now, DefaultDailyQuotaLimit+1, 1, DefaultDailyQuotaLimit)
		if !errors.Is(err, ErrQuotaExceeded) {
			t.Fatalf("ReserveQuotaUnits error = %v, want ErrQuotaExceeded%s", err, log.dump())
		}
	})
}

// argsContainInt reports whether any recorded statement bound an integer
// argument equal to want.
func argsContainInt(log *queryLog, want int) bool {
	for _, c := range log.snapshot() {
		for _, a := range c.args {
			switch v := a.(type) {
			case int:
				if v == want {
					return true
				}
			case int64:
				if int(v) == want {
					return true
				}
			case int32:
				if int(v) == want {
					return true
				}
			}
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// 6. Deficit round robin.
// ---------------------------------------------------------------------------

func drrScan(c DRRCandidate) func(dest ...any) error {
	return func(dest ...any) error {
		if len(dest) != 12 {
			return fmt.Errorf("drr scan: got %d dests, want 12", len(dest))
		}
		*dest[0].(*string) = c.WorkflowID
		*dest[1].(*int64) = c.ChannelID
		*dest[2].(*string) = c.ChannelSlug
		*dest[3].(*int) = c.PriorityWeight
		*dest[4].(*int) = c.ReservedDailySlots
		*dest[5].(*int) = c.MaxDailyUploads
		*dest[6].(*int) = c.PublishCadenceHours
		*dest[7].(*int) = c.UploadsToday
		*dest[8].(*int) = c.Recent7DUploads
		*dest[9].(*int) = c.SlotWave
		*dest[10].(*int) = c.PriorityRank
		*dest[11].(*time.Time) = c.StartedAt
		return nil
	}
}

func TestDeficitRoundRobin(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, time.December, 5, 18, 0, 0, 0, time.UTC)

	candidates := []DRRCandidate{
		{WorkflowID: "wf-reserved", ChannelID: 1, ChannelSlug: "reserved", PriorityWeight: 1,
			ReservedDailySlots: 2, MaxDailyUploads: 5, PublishCadenceHours: 24,
			UploadsToday: 0, Recent7DUploads: 4, SlotWave: 1, PriorityRank: 9, StartedAt: base.Add(3 * time.Minute)},
		{WorkflowID: "wf-high", ChannelID: 2, ChannelSlug: "high", PriorityWeight: 10,
			ReservedDailySlots: 0, MaxDailyUploads: 5, PublishCadenceHours: 24,
			UploadsToday: 1, Recent7DUploads: 4, SlotWave: 1, PriorityRank: 8, StartedAt: base.Add(2 * time.Minute)},
		{WorkflowID: "wf-low-b", ChannelID: 3, ChannelSlug: "low", PriorityWeight: 1,
			ReservedDailySlots: 0, MaxDailyUploads: 5, PublishCadenceHours: 24,
			UploadsToday: 0, Recent7DUploads: 4, SlotWave: 1, PriorityRank: 1, StartedAt: base.Add(1 * time.Minute)},
		{WorkflowID: "wf-low-a", ChannelID: 3, ChannelSlug: "low", PriorityWeight: 1,
			ReservedDailySlots: 0, MaxDailyUploads: 5, PublishCadenceHours: 24,
			UploadsToday: 0, Recent7DUploads: 4, SlotWave: 1, PriorityRank: 1, StartedAt: base.Add(1 * time.Minute)},
	}

	t.Run("SelectQuotaDeferredDRR binds the PT window and scans candidates", func(t *testing.T) {
		now := time.Date(2026, time.December, 5, 20, 30, 0, 0, time.UTC)
		limit := 25
		rowA, rowB := candidates[0], candidates[1]
		log := &queryLog{}
		pool := &mockPool{queryFn: func(query string, args ...any) (pgx.Rows, error) {
			log.add(query, args...)
			return &mockRows{scans: []func(dest ...any) error{drrScan(rowA), drrScan(rowB)}}, nil
		}}
		st := newTestStore(t, pool)

		got, err := st.SelectQuotaDeferredDRR(ctx, now, limit)
		if err != nil {
			t.Fatalf("SelectQuotaDeferredDRR: %v%s", err, log.dump())
		}
		if len(got) != 2 {
			t.Fatalf("candidates = %d, want 2", len(got))
		}
		if got[0].WorkflowID != "wf-reserved" || got[0].ChannelSlug != "reserved" || got[0].SlotWave != 1 {
			t.Fatalf("first candidate = %+v", got[0])
		}
		if got[1].PriorityWeight != 10 || !got[1].StartedAt.Equal(base.Add(2*time.Minute)) {
			t.Fatalf("second candidate = %+v", got[1])
		}

		calls := log.snapshot()
		if len(calls) == 0 {
			t.Fatalf("no query issued%s", log.dump())
		}
		args := calls[0].args
		if len(args) != 4 {
			t.Fatalf("query args = %d (%#v), want 4: pt date, window start, now, limit", len(args), args)
		}
		wantDate := PTUsageDate(now)
		if gotArg, ok := args[0].(time.Time); !ok || !gotArg.Equal(wantDate) {
			t.Errorf("arg[0] = %#v, want PTUsageDate %s", args[0], wantDate)
		}
		wantWindow := wantDate.AddDate(0, 0, -7)
		if gotArg, ok := args[1].(time.Time); !ok || !gotArg.Equal(wantWindow) {
			t.Errorf("arg[1] = %#v, want window start %s", args[1], wantWindow)
		}
		if gotArg, ok := args[2].(time.Time); !ok || !gotArg.Equal(now) {
			t.Errorf("arg[2] = %#v, want now %s", args[2], now)
		}
		if !argsContainInt(log, limit) {
			t.Errorf("limit %d was never bound%s", limit, log.dump())
		}
	})

	t.Run("SelectQuotaDeferredDRR rejects a non-positive limit", func(t *testing.T) {
		for _, limit := range []int{0, -1} {
			log := &queryLog{}
			pool := &mockPool{queryFn: func(query string, args ...any) (pgx.Rows, error) {
				log.add(query, args...)
				return &mockRows{}, nil
			}}
			st := newTestStore(t, pool)
			got, err := st.SelectQuotaDeferredDRR(ctx, time.Now(), limit)
			if err == nil {
				t.Fatalf("SelectQuotaDeferredDRR(limit=%d) error = nil, want ErrInvalidInput", limit)
			}
			if !errors.Is(err, ErrInvalidInput) {
				t.Errorf("SelectQuotaDeferredDRR(limit=%d) error = %v, want ErrInvalidInput", limit, err)
			}
			if got != nil {
				t.Errorf("SelectQuotaDeferredDRR(limit=%d) = %v, want nil", limit, got)
			}
			if len(log.snapshot()) != 0 {
				t.Errorf("SelectQuotaDeferredDRR(limit=%d) hit the database: %s", limit, log.dump())
			}
		}
	})

	t.Run("RankDRRCandidates orders by reservation then deficit", func(t *testing.T) {
		got := RankDRRCandidates(candidates, len(candidates))
		if len(got) != len(candidates) {
			t.Fatalf("ranked %d candidates, want %d", len(got), len(candidates))
		}
		order := make([]string, len(got))
		for i, c := range got {
			order[i] = c.WorkflowID
		}
		want := []string{"wf-reserved", "wf-high", "wf-low-a", "wf-low-b"}
		for i := range want {
			if order[i] != want[i] {
				t.Fatalf("rank order = %v, want %v", order, want)
			}
		}
	})

	t.Run("RankDRRCandidates drops saturated channels", func(t *testing.T) {
		withSaturated := append(append([]DRRCandidate{}, candidates...), DRRCandidate{
			WorkflowID: "wf-saturated", ChannelID: 9, ChannelSlug: "saturated", PriorityWeight: 100,
			ReservedDailySlots: 0, MaxDailyUploads: 5, PublishCadenceHours: 24,
			UploadsToday: 5, Recent7DUploads: 0, SlotWave: 6, PriorityRank: 0, StartedAt: base,
		})
		got := RankDRRCandidates(withSaturated, 0)
		for _, c := range got {
			if c.WorkflowID == "wf-saturated" {
				t.Fatalf("saturated channel survived ranking: %+v", got)
			}
		}
	})

	t.Run("RankDRRCandidates honours limit without mutating input", func(t *testing.T) {
		original := append([]DRRCandidate{}, candidates...)
		got := RankDRRCandidates(candidates, 2)
		if len(got) != 2 {
			t.Fatalf("ranked %d candidates, want the limit of 2", len(got))
		}
		if got[0].WorkflowID != "wf-reserved" || got[1].WorkflowID != "wf-high" {
			t.Fatalf("truncated order = %v, want %v", []string{got[0].WorkflowID, got[1].WorkflowID}, []string{"wf-reserved", "wf-high"})
		}
		if len(candidates) != len(original) {
			t.Fatalf("input slice length changed: %d -> %d", len(original), len(candidates))
		}
		for i := range original {
			if candidates[i].WorkflowID != original[i].WorkflowID {
				t.Fatalf("input slice reordered at %d: %v", i, candidates)
			}
		}
	})

	t.Run("RankDRRCandidates breaks ties deterministically", func(t *testing.T) {
		started := base.Add(5 * time.Minute)
		tied := []DRRCandidate{
			{WorkflowID: "wf-c", ChannelID: 3, ChannelSlug: "c", PriorityWeight: 4, ReservedDailySlots: 0,
				MaxDailyUploads: 5, PublishCadenceHours: 24, Recent7DUploads: 1, SlotWave: 1, PriorityRank: 2, StartedAt: started},
			{WorkflowID: "wf-a", ChannelID: 1, ChannelSlug: "a", PriorityWeight: 4, ReservedDailySlots: 0,
				MaxDailyUploads: 5, PublishCadenceHours: 24, Recent7DUploads: 1, SlotWave: 1, PriorityRank: 7, StartedAt: started},
			{WorkflowID: "wf-b", ChannelID: 2, ChannelSlug: "b", PriorityWeight: 4, ReservedDailySlots: 0,
				MaxDailyUploads: 5, PublishCadenceHours: 24, Recent7DUploads: 1, SlotWave: 1, PriorityRank: 7, StartedAt: started.Add(-time.Minute)},
		}
		got := RankDRRCandidates(tied, len(tied))
		want := []string{"wf-c", "wf-b", "wf-a"}
		for i := range want {
			if got[i].WorkflowID != want[i] {
				t.Fatalf("tie break order = %v, want %v", []string{got[0].WorkflowID, got[1].WorkflowID, got[2].WorkflowID}, want)
			}
		}
	})

	t.Run("RankDRRCandidates on empty input", func(t *testing.T) {
		if got := RankDRRCandidates(nil, 5); len(got) != 0 {
			t.Fatalf("RankDRRCandidates(nil) = %v, want empty", got)
		}
	})
}

// ---------------------------------------------------------------------------
// 7. Channels, topics, runs, reviews, metrics.
// ---------------------------------------------------------------------------

func channelScan(id int64, slug string) func(dest ...any) error {
	return func(dest ...any) error {
		if len(dest) != 19 {
			return fmt.Errorf("channel scan: got %d dests, want 19", len(dest))
		}
		*dest[0].(*int64) = id
		*dest[1].(*string) = slug
		*dest[2].(*string) = "tech"
		*dest[3].(*string) = "UC" + strings.ToUpper(slug)
		*dest[4].(*string) = "voice-a"
		*dest[5].(*string) = "synthwave"
		*dest[6].(*string) = string(config.GatePolicyGateScriptAndFinal)
		*dest[7].(*int) = 12
		*dest[8].(*int) = 24
		*dest[9].(*string) = string(config.TimeoutActionExpireAndArchive)
		*dest[10].(*int) = 1
		*dest[11].(*int) = 5
		*dest[12].(*int) = 24
		*dest[13].(*int) = 2
		*dest[14].(*[]byte) = []byte(`{"font_family":"Inter"}`)
		*dest[15].(*string) = string(OAuthStatusActive)
		*dest[16].(*bool) = true
		*dest[17].(*time.Time) = fixedTime(50)
		*dest[18].(*time.Time) = fixedTime(51)
		return nil
	}
}

func topicScan(id, channelID int64, title string) func(dest ...any) error {
	return func(dest ...any) error {
		if len(dest) != 9 {
			return fmt.Errorf("topic scan: got %d dests, want 9", len(dest))
		}
		*dest[0].(*int64) = id
		*dest[1].(*int64) = channelID
		*dest[2].(*string) = "sha256:abcd"
		*dest[3].(*string) = title
		*dest[4].(*string) = "summary of " + title
		*dest[5].(*string) = "https://example.com/t"
		*dest[6].(*float64) = 87.5
		*dest[7].(*string) = "pending"
		*dest[8].(*time.Time) = fixedTime(52)
		return nil
	}
}

func runScan(workflowID string) func(dest ...any) error {
	return func(dest ...any) error {
		if len(dest) != 23 {
			return fmt.Errorf("run scan: got %d dests, want 23", len(dest))
		}
		topicID := int64(11)
		script := "s3://bucket/script.json"
		final := "s3://bucket/final.mp4"
		thumb := "s3://bucket/thumb.jpg"
		sheet := "s3://bucket/sheet.jpg"
		timings := "s3://bucket/timings.json"
		degraded := "tts fallback"
		render := int64(4200)
		size := int64(1024 * 1024)
		deferred := fixedTime(53)
		expires := fixedTime(54)
		yt := "yt-video-1"
		errMsg := "none"
		completed := fixedTime(55)
		*dest[0].(*string) = workflowID
		*dest[1].(**int64) = &topicID
		*dest[2].(*int64) = 7
		*dest[3].(*string) = string(RunStateCompositing)
		*dest[4].(*int) = 2
		*dest[5].(**string) = &script
		*dest[6].(**string) = &final
		*dest[7].(**string) = &thumb
		*dest[8].(**string) = &sheet
		*dest[9].(**string) = &timings
		*dest[10].(*[]byte) = []byte(`{"scene-1":3}`)
		*dest[11].(*string) = "flux+wan"
		*dest[12].(**string) = &degraded
		*dest[13].(**int64) = &render
		*dest[14].(*[]byte) = []byte(`{"compose":1200}`)
		*dest[15].(**int64) = &size
		*dest[16].(*int) = 3
		*dest[17].(**time.Time) = &deferred
		*dest[18].(**time.Time) = &expires
		*dest[19].(**string) = &yt
		*dest[20].(**string) = &errMsg
		*dest[21].(*time.Time) = fixedTime(56)
		*dest[22].(**time.Time) = &completed
		return nil
	}
}

func metricScan(id int64, workflowID, ytVideoID string) func(dest ...any) error {
	return func(dest ...any) error {
		if len(dest) != 11 {
			return fmt.Errorf("metric scan: got %d dests, want 11", len(dest))
		}
		*dest[0].(*int64) = id
		*dest[1].(*string) = workflowID
		*dest[2].(*string) = ytVideoID
		*dest[3].(*time.Time) = fixedTime(57)
		*dest[4].(*int64) = 1200
		*dest[5].(*int64) = 900
		*dest[6].(*float32) = 42.5
		*dest[7].(*float32) = 51.25
		*dest[8].(*float32) = 1.9
		*dest[9].(*int64) = 450000
		*dest[10].(*time.Time) = fixedTime(58)
		return nil
	}
}

func sampleChannelConfig() config.ChannelConfig {
	return config.ChannelConfig{
		Slug:                   "tech-signal",
		Niche:                  "technology",
		YTChannelID:            "UCtechsignal",
		VoicePreset:            "narrator-01",
		MusicGenre:             "synthwave",
		GatePolicy:             config.GatePolicyGateScriptAndFinal,
		ScriptGateTimeoutHours: 12,
		FinalGateTimeoutHours:  24,
		TimeoutAction:          config.TimeoutActionExpireAndArchive,
		ReservedDailySlots:     1,
		PriorityWeight:         5,
		PublishCadenceHours:    24,
		MaxDailyUploads:        2,
		Enabled:                true,
		BrandTokens: config.BrandTokens{
			FontFamily:       "Inter",
			FontFile:         "fonts/inter.ttf",
			PrimaryColor:     "#101820",
			ActiveWordColor:  "#F5C518",
			LUTName:          "cinematic-warm",
			FluxStyleAnchor:  "clean studio look",
			WanMotionProfile: "slow-push",
			SeriesBadgeLabel: "Signal",
			VoiceFallback:    "narrator-02",
		},
	}
}

func TestChannelsTopicsRunsReviewsAndMetrics(t *testing.T) {
	ctx := context.Background()

	t.Run("UpsertChannel", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{
			execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(1), nil
			},
			queryRowFn: func(query string, args ...any) pgx.Row {
				log.add(query, args...)
				return &mockRow{scan: channelScan(42, "tech-signal")}
			},
		}
		st := newTestStore(t, pool)

		ch, err := st.UpsertChannel(ctx, sampleChannelConfig())
		if err != nil {
			t.Fatalf("UpsertChannel: %v%s", err, log.dump())
		}
		if ch.ID != 42 || ch.Slug != "tech-signal" {
			t.Fatalf("channel = %+v", ch)
		}
		if !log.contains("channels") {
			t.Errorf("no statement touched channels%s", log.dump())
		}
		if !log.contains("ON CONFLICT") {
			t.Errorf("upsert is not idempotent (no ON CONFLICT)%s", log.dump())
		}
	})

	t.Run("GetChannelBySlug", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return &mockRow{scan: channelScan(3, "tech-signal")}
		}}
		st := newTestStore(t, pool)

		ch, err := st.GetChannelBySlug(ctx, "tech-signal")
		if err != nil {
			t.Fatalf("GetChannelBySlug: %v%s", err, log.dump())
		}
		if ch.ID != 3 || ch.Slug != "tech-signal" {
			t.Fatalf("channel = %+v", ch)
		}
		args := log.argsFor("slug")
		if len(args) == 0 || fmt.Sprint(args[0]) != "tech-signal" {
			t.Errorf("slug was not bound as the lookup key%s", log.dump())
		}
	})

	t.Run("GetChannelBySlug missing", func(t *testing.T) {
		pool := &mockPool{
			queryRowFn: func(query string, args ...any) pgx.Row { return errRow(pgx.ErrNoRows) },
			execFn:     func(query string, args ...any) (pgconn.CommandTag, error) { return commandTag(0), nil },
		}
		st := newTestStore(t, pool)
		if _, err := st.GetChannelBySlug(ctx, "nope"); !errors.Is(err, ErrNotFound) {
			t.Fatal("GetChannelBySlug: want ErrNotFound")
		}
	})

	t.Run("GetChannelByID missing", func(t *testing.T) {
		pool := &mockPool{
			queryRowFn: func(query string, args ...any) pgx.Row { return errRow(pgx.ErrNoRows) },
			execFn:     func(query string, args ...any) (pgconn.CommandTag, error) { return commandTag(0), nil },
		}
		st := newTestStore(t, pool)
		if _, err := st.GetChannelByID(ctx, 12); !errors.Is(err, ErrNotFound) {
			t.Fatal("GetChannelByID: want ErrNotFound")
		}
	})

	t.Run("GetChannelByID", func(t *testing.T) {
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			return &mockRow{scan: channelScan(7, "tech-signal")}
		}}
		st := newTestStore(t, pool)
		ch, err := st.GetChannelByID(ctx, 7)
		if err != nil {
			t.Fatalf("GetChannelByID: %v", err)
		}
		if ch.ID != 7 {
			t.Fatalf("channel id = %d, want 7", ch.ID)
		}
	})

	t.Run("ListEnabledChannels", func(t *testing.T) {
		pool := &mockPool{queryFn: func(query string, args ...any) (pgx.Rows, error) {
			if !strings.Contains(strings.ToUpper(query), "ENABLED") {
				return nil, fmt.Errorf("list query does not filter on enabled: %s", query)
			}
			return &mockRows{scans: []func(dest ...any) error{
				channelScan(1, "alpha"),
				channelScan(2, "beta"),
			}}, nil
		}}
		st := newTestStore(t, pool)
		chs, err := st.ListEnabledChannels(ctx)
		if err != nil {
			t.Fatalf("ListEnabledChannels: %v", err)
		}
		if len(chs) != 2 || chs[0].ID != 1 || chs[1].Slug != "beta" {
			t.Fatalf("channels = %+v", chs)
		}
	})

	t.Run("UpdateChannelOAuthStatus", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			log.add(query, args...)
			return commandTag(1), nil
		}}
		st := newTestStore(t, pool)
		if err := st.UpdateChannelOAuthStatus(ctx, 7, OAuthStatusExpired); err != nil {
			t.Fatalf("UpdateChannelOAuthStatus: %v%s", err, log.dump())
		}
		args := log.argsFor("UPDATE channels")
		if args == nil {
			t.Fatalf("channels was never updated%s", log.dump())
		}
		if len(args) < 2 {
			t.Fatalf("args = %d, want at least (id, status)", len(args))
		}
		if fmt.Sprint(args[0]) != "7" {
			t.Errorf("channel id arg = %#v, want 7", args[0])
		}
		if fmt.Sprint(args[1]) != string(OAuthStatusExpired) {
			t.Errorf("status arg = %#v, want %q", args[1], string(OAuthStatusExpired))
		}
	})

	t.Run("UpdateChannelOAuthStatus missing channel", func(t *testing.T) {
		pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			return commandTag(0), nil
		}}
		st := newTestStore(t, pool)
		if err := st.UpdateChannelOAuthStatus(ctx, 77, OAuthStatusActive); !errors.Is(err, ErrNotFound) {
			t.Fatal("UpdateChannelOAuthStatus: want ErrNotFound")
		}
	})

	t.Run("UpsertTopic fresh insert", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return &mockRow{scan: topicScan(21, 7, "New topic")}
		}}
		st := newTestStore(t, pool)

		got, inserted, err := st.UpsertTopic(ctx, Topic{
			ChannelID:     7,
			SourceURLHash: "sha256:abcd",
			Title:         "New topic",
			Summary:       "summary",
			SourceURL:     "https://example.com/t",
			TrendingScore: 87.5,
			Status:        "pending",
			DiscoveredAt:  fixedTime(52),
		})
		if err != nil {
			t.Fatalf("UpsertTopic: %v%s", err, log.dump())
		}
		if !inserted {
			t.Error("inserted = false, want true for a fresh topic")
		}
		if got.ID != 21 || got.Title != "New topic" || got.TrendingScore != 87.5 {
			t.Fatalf("topic = %+v", got)
		}
	})

	t.Run("UpsertTopic conflict returns the existing row", func(t *testing.T) {
		log := &queryLog{}
		calls := 0
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			calls++
			if calls == 1 {
				return errRow(pgx.ErrNoRows)
			}
			return &mockRow{scan: topicScan(21, 7, "Existing topic")}
		}}
		st := newTestStore(t, pool)

		got, inserted, err := st.UpsertTopic(ctx, Topic{
			ChannelID:     7,
			SourceURLHash: "sha256:abcd",
			Title:         "Duplicate topic",
			Summary:       "summary",
			SourceURL:     "https://example.com/t",
			TrendingScore: 87.5,
			Status:        "pending",
			DiscoveredAt:  fixedTime(52),
		})
		if err != nil {
			t.Fatalf("UpsertTopic on conflict: %v%s", err, log.dump())
		}
		if inserted {
			t.Error("inserted = true, want false for a conflicting topic")
		}
		if calls != 2 {
			t.Errorf("QueryRow calls = %d, want 2 (insert then re-read)", calls)
		}
		if got.ID != 21 || got.Title != "Existing topic" {
			t.Fatalf("topic = %+v, want the pre-existing row", got)
		}
	})

	t.Run("ListPendingTopics", func(t *testing.T) {
		pool := &mockPool{queryFn: func(query string, args ...any) (pgx.Rows, error) {
			if !strings.Contains(strings.ToUpper(query), "DISCOVERED") {
				return nil, fmt.Errorf("list query does not filter on discovered: %s", query)
			}
			return &mockRows{scans: []func(dest ...any) error{
				topicScan(1, 7, "one"),
				topicScan(2, 7, "two"),
				topicScan(3, 7, "three"),
			}}, nil
		}}
		st := newTestStore(t, pool)
		got, err := st.ListPendingTopics(ctx, 7, 3)
		if err != nil {
			t.Fatalf("ListPendingTopics: %v", err)
		}
		if len(got) != 3 || got[2].Title != "three" {
			t.Fatalf("topics = %+v", got)
		}
	})

	t.Run("CreateRun applies defaults", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			log.add(query, args...)
			return commandTag(1), nil
		}}
		st := newTestStore(t, pool)

		if err := st.CreateRun(ctx, Run{WorkflowID: "wf-new", ChannelID: 7, State: RunStateDiscovering}); err != nil {
			t.Fatalf("CreateRun: %v%s", err, log.dump())
		}
		if !log.contains("INSERT INTO runs") {
			t.Errorf("no insert into runs%s", log.dump())
		}
		if !argsContainString(log, "wf-new") {
			t.Errorf("workflow id was never bound%s", log.dump())
		}
	})

	t.Run("CreateRun maps foreign key violations to ErrNotFound", func(t *testing.T) {
		pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, &pgconn.PgError{Code: "23503", Message: "insert or update on table \"runs\" violates foreign key constraint"}
		}}
		st := newTestStore(t, pool)
		err := st.CreateRun(ctx, Run{WorkflowID: "wf-bad", ChannelID: 999, State: RunStateDiscovering})
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("CreateRun error = %v, want ErrNotFound", err)
		}
	})

	t.Run("GetRun", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return &mockRow{scan: runScan("wf-1")}
		}}
		st := newTestStore(t, pool)
		run, err := st.GetRun(ctx, "wf-1")
		if err != nil {
			t.Fatalf("GetRun: %v%s", err, log.dump())
		}
		if run.WorkflowID != "wf-1" || run.ChannelID != 7 {
			t.Fatalf("run = %+v", run)
		}
		if run.State != RunStateCompositing {
			t.Errorf("run state = %q, want %q", run.State, RunStateCompositing)
		}
	})

	t.Run("GetRun missing", func(t *testing.T) {
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			return errRow(pgx.ErrNoRows)
		}}
		st := newTestStore(t, pool)
		if _, err := st.GetRun(ctx, "nope"); !errors.Is(err, ErrNotFound) {
			t.Fatal("GetRun: want ErrNotFound")
		}
	})

	t.Run("UpdateRunState binds the terminal flag", func(t *testing.T) {
		for _, tc := range []struct {
			state    RunState
			terminal bool
		}{
			{RunStateCompositing, false},
			{RunStateQuotaDeferred, false},
			{RunStatePublished, true},
			{RunStateFailed, true},
		} {
			log := &queryLog{}
			pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(1), nil
			}}
			st := newTestStore(t, pool)
			msg := "boom"
			if err := st.UpdateRunState(ctx, "wf-1", tc.state, &msg); err != nil {
				t.Fatalf("UpdateRunState(%s): %v%s", tc.state, err, log.dump())
			}
			args := log.argsFor("UPDATE runs")
			if len(args) < 4 {
				t.Fatalf("UpdateRunState(%s) args = %d, want 4 (id, state, error, terminal)%s", tc.state, len(args), log.dump())
			}
			if fmt.Sprint(args[1]) != string(tc.state) {
				t.Errorf("state arg = %#v, want %q", args[1], string(tc.state))
			}
			term, ok := args[3].(bool)
			if !ok {
				t.Fatalf("terminal arg = %T, want bool", args[3])
			}
			if term != tc.terminal {
				t.Errorf("UpdateRunState(%s) terminal = %v, want %v", tc.state, term, tc.terminal)
			}
			if s, ok := argString(args[2]); !ok || s != msg {
				t.Errorf("error message arg = %#v, want %q", args[2], msg)
			}
		}
	})

	t.Run("UpdateRunState missing run", func(t *testing.T) {
		pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			return commandTag(0), nil
		}}
		st := newTestStore(t, pool)
		if err := st.UpdateRunState(ctx, "nope", RunStateFailed, nil); !errors.Is(err, ErrNotFound) {
			t.Fatal("UpdateRunState: want ErrNotFound")
		}
	})

	t.Run("UpdateRun persists artifact keys and terminal state", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			log.add(query, args...)
			return commandTag(1), nil
		}}
		st := newTestStore(t, pool)
		topicID := int64(391)
		scriptKey := "runs/wf-1/script_v1.json"
		thumbKey := "runs/wf-1/thumbnail_v1.png"
		wtKey := "runs/wf-1/word_timings.json"
		exp := time.Date(2026, 12, 16, 17, 0, 0, 0, time.UTC)
		finalSize := int64(41604548)
		if err := st.UpdateRun(ctx, Run{
			WorkflowID:          "wf-1",
			TopicID:             &topicID,
			State:               RunStateAwaitingScriptGate,
			GateVersion:         1,
			ScriptS3Key:         &scriptKey,
			ThumbnailS3Key:      &thumbKey,
			WordTimingsS3Key:    &wtKey,
			ActiveSceneVersions: json.RawMessage(`{"1":{"keyframe_version":1}}`),
			RenderProvenance:    "pending",
			ExpiresAt:           &exp,
			FinalSizeBytes:      &finalSize,
		}); err != nil {
			t.Fatalf("UpdateRun: %v%s", err, log.dump())
		}
		args := log.argsFor("UPDATE runs")
		if len(args) != 18 {
			t.Fatalf("UpdateRun args = %d, want 18%s", len(args), log.dump())
		}
		if got := fmt.Sprint(args[1]); got != string(RunStateAwaitingScriptGate) {
			t.Errorf("state arg = %q, want %q", got, string(RunStateAwaitingScriptGate))
		}
		if s, ok := argString(args[4]); !ok || s != scriptKey {
			t.Errorf("script_s3_key arg = %#v, want %q", args[4], scriptKey)
		}
		if term, ok := args[16].(bool); !ok || term {
			t.Errorf("terminal arg = %#v, want false", args[16])
		}
		if sz, ok := args[17].(*int64); !ok || sz == nil || *sz != finalSize {
			t.Errorf("final_size_bytes arg = %#v, want %d", args[17], finalSize)
		}
		if err := st.UpdateRun(ctx, Run{
			WorkflowID: "wf-1",
			State:      RunStatePublished,
		}); err != nil {
			t.Fatalf("UpdateRun nil FinalSizeBytes: %v%s", err, log.dump())
		}
		calls := log.snapshot()
		if len(calls) < 2 {
			t.Fatalf("expected second UpdateRun entry")
		}
		secondArgs := calls[len(calls)-1].args
		if sz, ok := secondArgs[17].(*int64); !ok || sz != nil {
			t.Errorf("second final_size_bytes arg = %#v, want nil to preserve COALESCE value", secondArgs[17])
		}

		missPool := &mockPool{execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
			return commandTag(0), nil
		}}
		if err := newTestStore(t, missPool).UpdateRun(ctx, Run{WorkflowID: "missing", State: RunStateFailed}); !errors.Is(err, ErrNotFound) {
			t.Errorf("UpdateRun missing = %v, want ErrNotFound", err)
		}
		if err := st.UpdateRun(ctx, Run{State: RunStateFailed}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("UpdateRun empty id = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("ListRunsByState", func(t *testing.T) {
		pool := &mockPool{queryFn: func(query string, args ...any) (pgx.Rows, error) {
			if len(args) == 0 || fmt.Sprint(args[0]) != string(RunStateQuotaDeferred) {
				return nil, fmt.Errorf("list query does not bind the state as args[0]: %s args=%#v", query, args)
			}
			return &mockRows{scans: []func(dest ...any) error{runScan("wf-a"), runScan("wf-b")}}, nil
		}}
		st := newTestStore(t, pool)
		runs, err := st.ListRunsByState(ctx, RunStateQuotaDeferred, 10)
		if err != nil {
			t.Fatalf("ListRunsByState: %v", err)
		}
		if len(runs) != 2 || runs[0].WorkflowID != "wf-a" {
			t.Fatalf("runs = %+v", runs)
		}
	})

	t.Run("RecordReviewDecision accepts a valid reason", func(t *testing.T) {
		log := &queryLog{}
		decided := fixedTime(60)
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return &mockRow{scan: func(dest ...any) error {
				if len(dest) != 2 {
					return fmt.Errorf("review scan: got %d dests, want 2", len(dest))
				}
				*dest[0].(*int64) = 5
				*dest[1].(*time.Time) = decided
				return nil
			}}
		}}
		st := newTestStore(t, pool)

		reason := ReasonLowHook
		got, err := st.RecordReviewDecision(ctx, ReviewDecision{
			WorkflowID:  "wf-1",
			Gate:        "script",
			GateVersion: 1,
			Reviewer:    "paulo",
			Decision:    "reject",
			ReasonCode:  &reason,
		})
		if err != nil {
			t.Fatalf("RecordReviewDecision: %v%s", err, log.dump())
		}
		if got.ID != 5 || !got.DecidedAt.Equal(decided) {
			t.Fatalf("decision = %+v", got)
		}
		if !argsContainString(log, string(ReasonLowHook)) {
			t.Errorf("reason code was never bound%s", log.dump())
		}
	})

	t.Run("RecordReviewDecision rejects an invalid reason", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{queryRowFn: func(query string, args ...any) pgx.Row {
			log.add(query, args...)
			return &mockRow{scan: func(dest ...any) error { return nil }}
		}}
		st := newTestStore(t, pool)

		bad := ReasonCode("NOT_A_REASON")
		_, err := st.RecordReviewDecision(ctx, ReviewDecision{
			WorkflowID:  "wf-1",
			Gate:        "script",
			GateVersion: 1,
			Reviewer:    "paulo",
			Decision:    "reject",
			ReasonCode:  &bad,
		})
		if err == nil {
			t.Fatalf("RecordReviewDecision accepted an invalid reason code%s", log.dump())
		}
		if !errors.Is(err, ErrInvalidInput) {
			t.Errorf("error = %v, want ErrInvalidInput", err)
		}
		if len(log.snapshot()) != 0 {
			t.Errorf("invalid review reached the database: %s", log.dump())
		}
	})

	t.Run("UpsertVideoMetric", func(t *testing.T) {
		log := &queryLog{}
		pool := &mockPool{
			queryRowFn: func(query string, args ...any) pgx.Row {
				log.add(query, args...)
				return &mockRow{scan: metricScan(9, "wf-1", "yt-video-1")}
			},
			execFn: func(query string, args ...any) (pgconn.CommandTag, error) {
				log.add(query, args...)
				return commandTag(1), nil
			},
		}
		st := newTestStore(t, pool)

		got, err := st.UpsertVideoMetric(ctx, VideoMetric{
			WorkflowID:         "wf-1",
			YTVideoID:          "yt-video-1",
			SnapshotDate:       fixedTime(57),
			Views:              1200,
			EngagedViews:       900,
			AvgViewDurationSec: 42.5,
			AvgViewPct:         51.25,
			VVSAPct:            1.9,
			EstimatedRPMMicros: 450000,
			SyncedAt:           fixedTime(58),
		})
		if err != nil {
			t.Fatalf("UpsertVideoMetric: %v%s", err, log.dump())
		}
		if got.ID != 9 || got.YTVideoID != "yt-video-1" || got.Views != 1200 {
			t.Fatalf("metric = %+v", got)
		}
		if !log.contains("video_metrics") {
			t.Errorf("no statement touched video_metrics%s", log.dump())
		}
	})
}

// argString renders a bound argument as a string, dereferencing the pointer
// types the store uses for nullable columns (*string, **string) so callers can
// compare against the pointed-to value instead of an address.
func argString(a any) (string, bool) {
	switch v := a.(type) {
	case string:
		return v, true
	case *string:
		if v == nil {
			return "", false
		}
		return *v, true
	case **string:
		if v == nil || *v == nil {
			return "", false
		}
		return **v, true
	}
	return "", false
}

// argsContainString reports whether any recorded statement bound a string
// argument equal to want.
func argsContainString(log *queryLog, want string) bool {
	for _, c := range log.snapshot() {
		for _, a := range c.args {
			if s, ok := argString(a); ok && s == want {
				return true
			}
			if fmt.Sprint(a) == want {
				return true
			}
		}
	}
	return false
}

// log_of builds a throwaway log holding a single query so argsContainString can
// inspect a query that was not recorded by the caller.
func log_of(query string) *queryLog {
	l := &queryLog{}
	l.add(query)
	return l
}
