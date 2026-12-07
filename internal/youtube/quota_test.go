package youtube

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
)

var (
	_ QuotaLedgerStore = (*db.Store)(nil)
	_ QuotaLedgerStore = (*fakeQuotaLedgerStore)(nil)
	_ TokenStore       = (*db.Store)(nil)
	_ TokenStore       = (*fakeTokenStore)(nil)
)

// fakeQuotaLedgerStore is an in-memory QuotaLedgerStore mirroring db.Store.
//
// Pre-conditions: now is non-nil; the receiver is used through its pointer only.
// Post-conditions:
//   - Rows are keyed by db.PTUsageDate(now).Format("2006-01-02").
//   - A missing row is a zeroed ledger anchored to PTUsageDate(now), never
//     db.ErrNotFound, exactly like db.Store.
//   - ReserveQuotaUnits allows boundary equality and otherwise reports
//     db.ErrQuotaExceeded without mutating state.
type fakeQuotaLedgerStore struct {
	mu      sync.Mutex
	ledgers map[string]db.QuotaLedger
	now     func() time.Time
}

func newFakeQuotaLedgerStore(now func() time.Time) *fakeQuotaLedgerStore {
	return &fakeQuotaLedgerStore{ledgers: map[string]db.QuotaLedger{}, now: now}
}

func (f *fakeQuotaLedgerStore) GetQuotaLedger(_ context.Context, now time.Time) (db.QuotaLedger, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	usageDate := db.PTUsageDate(now)
	row, ok := f.ledgers[usageDate.Format("2006-01-02")]
	if !ok {
		return db.QuotaLedger{UsageDatePT: usageDate}, nil
	}
	return row, nil
}

func (f *fakeQuotaLedgerStore) CanConsumeQuota(_ context.Context, now time.Time, cost int, dailyLimit int) (bool, db.QuotaLedger, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	usageDate := db.PTUsageDate(now)
	row := f.ledgers[usageDate.Format("2006-01-02")]
	if row.UsageDatePT.IsZero() {
		row.UsageDatePT = usageDate
	}
	return row.UnitsConsumed+cost <= dailyLimit, row, nil
}

func (f *fakeQuotaLedgerStore) ReserveQuotaUnits(_ context.Context, now time.Time, units int, uploadsDelta int, dailyLimit int) (db.QuotaLedger, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	usageDate := db.PTUsageDate(now)
	key := usageDate.Format("2006-01-02")
	row := f.ledgers[key]
	if row.UnitsConsumed+units > dailyLimit {
		return db.QuotaLedger{}, db.ErrQuotaExceeded
	}
	row.UsageDatePT = usageDate
	row.UnitsConsumed += units
	row.UploadsCount += uploadsDelta
	row.UpdatedAt = f.now()
	f.ledgers[key] = row
	return row, nil
}

// oauthErrRecord is one recorded RecordChannelOAuthError call.
//
// Pre-conditions: none.
// Post-conditions: Status is terminal and Msg is the verbatim caller message.
type oauthErrRecord struct {
	Status db.OAuthStatus
	Msg    string
}

// fakeTokenStore is an in-memory TokenStore mirroring db.Store's OAuth rows.
//
// Pre-conditions: the receiver is used through its pointer only.
// Post-conditions: every call is recorded under its channel ID and safe for
// concurrent use; a missing token yields db.ErrNotFound.
type fakeTokenStore struct {
	mu          sync.Mutex
	tokens      map[int64]db.ChannelOAuthToken
	errors      map[int64]oauthErrRecord
	upsertCount map[int64]int
}

func newFakeTokenStore() *fakeTokenStore {
	return &fakeTokenStore{
		tokens:      map[int64]db.ChannelOAuthToken{},
		errors:      map[int64]oauthErrRecord{},
		upsertCount: map[int64]int{},
	}
}

func (f *fakeTokenStore) GetChannelOAuthToken(_ context.Context, channelID int64) (db.ChannelOAuthToken, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	tok, ok := f.tokens[channelID]
	if !ok {
		return db.ChannelOAuthToken{}, db.ErrNotFound
	}
	return tok, nil
}

func (f *fakeTokenStore) UpsertChannelOAuthToken(_ context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.tokens[channelID] = db.ChannelOAuthToken{
		ChannelID:   channelID,
		TokenJSON:   append([]byte(nil), tokenJSON...),
		TokenExpiry: expiry,
		UpdatedAt:   time.Now().UTC(),
	}
	f.upsertCount[channelID]++
	return nil
}

func (f *fakeTokenStore) RecordChannelOAuthError(_ context.Context, channelID int64, status db.OAuthStatus, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.errors[channelID] = oauthErrRecord{Status: status, Msg: errMsg}
	return nil
}

func fixedClock(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func newGuard(t *testing.T, store QuotaLedgerStore, now func() time.Time) *QuotaGuard {
	t.Helper()

	g, err := NewQuotaGuard(store, QuotaGuardConfig{
		DailyLimit: DefaultDailyQuotaLimit,
		UploadCost: DefaultUploadQuotaCost,
		Timezone:   DefaultQuotaTimezone,
		Clock:      now,
	})
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}
	return g
}

// TestQuotaGuard_PTCalendarAndDST pins the Pacific usage day, reset instants and
// DST-aware durations used by the daily dispatcher.
func TestQuotaGuard_PTCalendarAndDST(t *testing.T) {
	ctx := context.Background()

	// 2026-12-07T02:00:00Z is 2026-12-06 18:00 PST, so the usage day is the 6th.
	dec := fixedClock(time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC))
	st, err := newGuard(t, newFakeQuotaLedgerStore(dec), dec).Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.UsageDateString != "2026-12-06" {
		t.Fatalf("UsageDateString = %q, want 2026-12-06", st.UsageDateString)
	}
	wantReset := time.Date(2026, 12, 7, 0, 0, 0, 0, time.FixedZone("PST", -8*3600))
	if !st.NextResetPT.Equal(wantReset) {
		t.Fatalf("NextResetPT = %v, want %v", st.NextResetPT, wantReset)
	}
	if got, want := st.NextDispatcherWindowPT.Format("2006-01-02 15:04:05 -0700"), "2026-12-07 00:05:00 -0800"; got != want {
		t.Fatalf("NextDispatcherWindowPT = %s, want %s", got, want)
	}

	// Spring forward: 2026-03-08 midnight PST reaches 2026-03-09 00:00 PDT in 23h.
	mar := time.Date(2026, 3, 8, 0, 0, 0, 0, time.FixedZone("PST", -8*3600))
	if got := TimeUntilResetPT(mar); got != 23*time.Hour {
		t.Fatalf("TimeUntilResetPT spring-forward = %v, want %v", got, 23*time.Hour)
	}
	if got, want := NextMidnightPT(mar).Format("2006-01-02 15:04:05 -0700"), "2026-03-09 00:00:00 -0700"; got != want {
		t.Fatalf("NextMidnightPT spring-forward = %s, want %s", got, want)
	}

	// Fall back: 2026-11-01 midnight PDT reaches 2026-11-02 00:00 PST in 25h.
	nov := time.Date(2026, 11, 1, 0, 0, 0, 0, time.FixedZone("PDT", -7*3600))
	if got := TimeUntilResetPT(nov); got != 25*time.Hour {
		t.Fatalf("TimeUntilResetPT fall-back = %v, want %v", got, 25*time.Hour)
	}
	if got, want := NextDispatcherWindowPT(nov).Format("2006-01-02 15:04:05 -0700"), "2026-11-02 00:05:00 -0800"; got != want {
		t.Fatalf("NextDispatcherWindowPT fall-back = %s, want %s", got, want)
	}
}

// TestQuotaGuard_DailyCapBoundaryAndExhaustion covers the 10000-unit budget:
// six uploads, the refusal of a seventh, exact equality and external exhaustion.
func TestQuotaGuard_DailyCapBoundaryAndExhaustion(t *testing.T) {
	ctx := context.Background()
	now := fixedClock(time.Date(2026, 12, 6, 20, 0, 0, 0, time.UTC))
	store := newFakeQuotaLedgerStore(now)
	guard := newGuard(t, store, now)

	for i := 1; i <= 6; i++ {
		st, err := guard.ReserveUpload(ctx, true)
		if err != nil {
			t.Fatalf("ReserveUpload #%d: %v", i, err)
		}
		if want := i * DefaultUploadQuotaCost; st.UnitsConsumed != want {
			t.Fatalf("ReserveUpload #%d UnitsConsumed = %d, want %d", i, st.UnitsConsumed, want)
		}
	}

	st, err := guard.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.UnitsConsumed != 9900 || st.UnitsRemaining != 100 {
		t.Fatalf("UnitsConsumed/UnitsRemaining = %d/%d, want 9900/100", st.UnitsConsumed, st.UnitsRemaining)
	}
	if st.RemainingUploadSlots != 0 {
		t.Fatalf("RemainingUploadSlots = %d, want 0", st.RemainingUploadSlots)
	}

	ok, _, err := guard.CanUpload(ctx, true)
	if err != nil {
		t.Fatalf("CanUpload: %v", err)
	}
	if ok {
		t.Fatal("CanUpload = true at the cap boundary, want false")
	}

	if _, err := guard.ReserveUpload(ctx, true); err == nil {
		t.Fatal("ReserveUpload #7 = nil error, want quota exceeded")
	} else {
		if !errors.Is(err, ErrQuotaExceeded) {
			t.Fatalf("ReserveUpload #7 err %v does not wrap ErrQuotaExceeded", err)
		}
		if !errors.Is(err, db.ErrQuotaExceeded) {
			t.Fatalf("ReserveUpload #7 err %v does not wrap db.ErrQuotaExceeded", err)
		}
	}

	// Boundary equality must succeed: 8350 + 1650 == 10000 units exactly.
	exact := newFakeQuotaLedgerStore(now)
	usageDate := db.PTUsageDate(now())
	exact.ledgers[usageDate.Format("2006-01-02")] = db.QuotaLedger{
		UsageDatePT: usageDate, UnitsConsumed: 8350, UploadsCount: 5, UpdatedAt: now(),
	}
	if _, err := newGuard(t, exact, now).Reserve(ctx, DefaultUploadQuotaCost, 1); err != nil {
		t.Fatalf("Reserve to the exact daily limit: %v", err)
	}
	if row, err := exact.GetQuotaLedger(ctx, now()); err != nil {
		t.Fatalf("GetQuotaLedger: %v", err)
	} else if row.UnitsConsumed != DefaultDailyQuotaLimit {
		t.Fatalf("boundary UnitsConsumed = %d, want %d", row.UnitsConsumed, DefaultDailyQuotaLimit)
	}

	// External exhaustion saturates the ledger without crediting an upload.
	exhausted, err := guard.RecordExternalQuotaExhaustion(ctx)
	if err != nil {
		t.Fatalf("RecordExternalQuotaExhaustion: %v", err)
	}
	if exhausted.UnitsConsumed != DefaultDailyQuotaLimit || exhausted.UnitsRemaining != 0 {
		t.Fatalf("exhausted UnitsConsumed/UnitsRemaining = %d/%d, want %d/0",
			exhausted.UnitsConsumed, exhausted.UnitsRemaining, DefaultDailyQuotaLimit)
	}
	row, err := store.GetQuotaLedger(ctx, now())
	if err != nil {
		t.Fatalf("GetQuotaLedger: %v", err)
	}
	if row.UploadsCount != 6 {
		t.Fatalf("UploadsCount = %d, want 6 (exhaustion must not bump uploads)", row.UploadsCount)
	}

	cfg := QuotaGuardConfigFromConfig(config.YouTubeConfig{
		DailyQuotaLimit: DefaultDailyQuotaLimit,
		UploadQuotaCost: DefaultUploadQuotaCost,
		QuotaTimezone:   DefaultQuotaTimezone,
	})
	if cfg.DailyLimit != DefaultDailyQuotaLimit || cfg.UploadCost != DefaultUploadQuotaCost {
		t.Fatalf("QuotaGuardConfigFromConfig limits = %+v, want %d/%d",
			cfg, DefaultDailyQuotaLimit, DefaultUploadQuotaCost)
	}
	if cfg.Timezone != DefaultQuotaTimezone {
		t.Fatalf("cfg.Timezone = %q, want %q", cfg.Timezone, DefaultQuotaTimezone)
	}
}

// TestFakeTokenStore verifies the OAuth fake honours the TokenStore contract so
// the compile-time assertions above stay meaningful.
func TestFakeTokenStore(t *testing.T) {
	ctx := context.Background()
	tokens := newFakeTokenStore()

	if _, err := tokens.GetChannelOAuthToken(ctx, 7); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("GetChannelOAuthToken missing = %v, want db.ErrNotFound", err)
	}

	expiry := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	var store TokenStore = tokens
	if err := store.UpsertChannelOAuthToken(ctx, 7, []byte(`{"access_token":"a"}`), &expiry); err != nil {
		t.Fatalf("UpsertChannelOAuthToken: %v", err)
	}
	if err := store.RecordChannelOAuthError(ctx, 7, db.OAuthStatusExpired, "revoked"); err != nil {
		t.Fatalf("RecordChannelOAuthError: %v", err)
	}

	tok, err := tokens.GetChannelOAuthToken(ctx, 7)
	if err != nil {
		t.Fatalf("GetChannelOAuthToken: %v", err)
	}
	if tok.TokenExpiry == nil || !tok.TokenExpiry.Equal(expiry) {
		t.Fatalf("TokenExpiry = %v, want %v", tok.TokenExpiry, expiry)
	}
	if tokens.upsertCount[7] != 1 {
		t.Fatalf("upsertCount[7] = %d, want 1", tokens.upsertCount[7])
	}
	if rec := tokens.errors[7]; rec.Status != db.OAuthStatusExpired || rec.Msg != "revoked" {
		t.Fatalf("errors[7] = %+v, want expired/revoked", rec)
	}
}
