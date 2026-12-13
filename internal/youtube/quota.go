// Package youtube implements the YouTube Data API v3 uploader, the multi-channel
// OAuth2 token lifecycle and the Pacific-time daily quota guard described by
// milestone M21.
//
// This file (quota.go) is intentionally self-contained: it defines the quota
// constants, the sentinel errors and the quota guard so the package compiles
// before the HTTP uploader lands.
//
// Pre-conditions: none (package-level documentation).
// Post-conditions:
//   - All daily quota accounting is anchored to the America/Los_Angeles calendar
//     day, matching internal/db PTUsageDate semantics.
//   - Embedded tzdata is imported so the zone resolves in distroless images.
package youtube

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"

	_ "time/tzdata"
)

// Quota accounting constants for the YouTube Data API v3 default project.
//
// Pre-conditions: none; these are compile-time invariants and mirror the values
// exported by internal/db so both layers agree without an import cycle.
//
// Post-conditions:
//   - DefaultQuotaTimezone is the IANA zone anchoring every usage_date_pt.
//   - DefaultDailyQuotaLimit is the YouTube default project budget (10000 units).
//   - VideoInsertQuotaCost (1600) is videos.insert and ThumbnailSetQuotaCost (50)
//     is thumbnails.set, so DefaultUploadQuotaCost (1650) equals their sum.
//   - ChannelProbeQuotaCost (1) is the channels.list?mine=true probe cost.
//   - DispatcherWindowOffset shifts the daily reset to 00:05 America/Los_Angeles
//     so the dispatcher never races the ledger rollover.
const (
	DefaultQuotaTimezone   = db.PacificTimezone        // "America/Los_Angeles"
	DefaultDailyQuotaLimit = db.DefaultDailyQuotaLimit // 10000
	VideoInsertQuotaCost   = 1600
	ThumbnailSetQuotaCost  = 50
	DefaultUploadQuotaCost = db.DefaultUploadQuotaCost // 1650 (videos.insert + thumbnails.set)
	ChannelProbeQuotaCost  = 1
	DispatcherWindowOffset = 5 * time.Minute // 00:05 America/Los_Angeles
)

// usageDateLayout is the ISO-8601 date rendering used by QuotaStatus and the
// quota_ledger primary key.
//
// Pre-conditions: none.
// Post-conditions: layout renders exactly "YYYY-MM-DD" for a UTC-midnight day.
const usageDateLayout = "2006-01-02"

// Sentinel errors surfaced by the quota guard. Callers MUST classify failures
// with errors.Is rather than string comparison.
//
// Pre-conditions: none.
//
// Post-conditions:
//   - ErrInvalidInput marks every caller contract violation (nil store, nil
//     receiver, non-positive or out-of-range costs, unknown timezone).
//   - ErrQuotaExceeded marks a refused consumption and is always paired with
//     db.ErrQuotaExceeded via multiple %w wrapping so both errors.Is checks
//     succeed for callers of Reserve.
var (
	ErrInvalidInput  = errors.New("youtube: invalid input")
	ErrQuotaExceeded = errors.New("youtube: daily youtube api quota exceeded")
)

// QuotaLedgerStore is the persistence contract the quota guard depends on. It is
// natively satisfied by *db.Store, which keeps the PT-day row, the fit check and
// the atomic conditional upsert.
//
// Pre-conditions:
//   - Implementations treat now as the clock reading that selects the Pacific
//     usage day; they MUST normalize it exactly like db.PTUsageDate.
//   - ctx is honoured for cancellation and deadlines on every call.
//
// Post-conditions:
//   - GetQuotaLedger returns a zeroed ledger anchored to the current PT day
//     rather than a not-found error when no row exists yet.
//   - CanConsumeQuota allows boundary equality (consumed+cost == dailyLimit).
//   - ReserveQuotaUnits either consumes units atomically and returns the
//     post-update ledger, or returns db.ErrQuotaExceeded consuming nothing.
type QuotaLedgerStore interface {
	GetQuotaLedger(ctx context.Context, now time.Time) (db.QuotaLedger, error)
	CanConsumeQuota(ctx context.Context, now time.Time, cost int, dailyLimit int) (bool, db.QuotaLedger, error)
	ReserveQuotaUnits(ctx context.Context, now time.Time, units int, uploadsDelta int, dailyLimit int) (db.QuotaLedger, error)
}

// Compile-time proof that the production store satisfies the consumer interface.
//
// Pre-conditions: none.
// Post-conditions: any drift in db.Store's quota methods fails the build.
var _ QuotaLedgerStore = (*db.Store)(nil)

// QuotaGuardConfig parameterises NewQuotaGuard. The zero value is valid and
// selects every default.
//
// Pre-conditions:
//   - DailyLimit is 0 (default 10000) or strictly positive.
//   - UploadCost is 0 (default 1650), or in [1, DailyLimit].
//   - Timezone is blank (default America/Los_Angeles) or a loadable IANA zone.
//   - Clock is nil (default time.Now) or a pure, monotonic-enough reader.
//
// Post-conditions:
//   - NewQuotaGuard normalizes the config into QuotaGuard; the struct itself is
//     not mutated and remains safe to reuse for another construction.
type QuotaGuardConfig struct {
	DailyLimit int
	UploadCost int
	Timezone   string
	Clock      func() time.Time
}

// QuotaStatus is the snapshot returned to schedulers and the dashboard.
//
// Pre-conditions:
//   - Only produced by QuotaGuard methods; the zero value is not meaningful.
//
// Post-conditions:
//   - UsageDatePT is UTC midnight of the Pacific usage day and UsageDateString
//     is its "YYYY-MM-DD" rendering.
//   - UnitsRemaining and RemainingUploadSlots are never negative.
//   - NextDispatcherWindowPT equals NextResetPT + DispatcherWindowOffset.
//   - TimeUntilReset equals NextResetPT minus the guard clock reading used to
//     build the snapshot.
type QuotaStatus struct {
	UsageDatePT            time.Time     `json:"usage_date_pt"`
	UsageDateString        string        `json:"usage_date_string"`
	DailyLimit             int           `json:"daily_limit"`
	UploadCost             int           `json:"upload_cost"`
	UnitsConsumed          int           `json:"units_consumed"`
	UnitsRemaining         int           `json:"units_remaining"`
	UploadsCount           int           `json:"uploads_count"`
	RemainingUploadSlots   int           `json:"remaining_upload_slots"`
	NextResetPT            time.Time     `json:"next_reset_pt"`
	NextDispatcherWindowPT time.Time     `json:"next_dispatcher_window_pt"`
	TimeUntilReset         time.Duration `json:"time_until_reset"`
}

// QuotaGuard is a stateless, concurrency-safe facade over the PT-day quota
// ledger. It holds no mutable state of its own: every read and write goes
// through QuotaLedgerStore, so the atomicity guarantees of the store's
// conditional upsert are preserved.
//
// Pre-conditions:
//   - Built with NewQuotaGuard; the zero value is invalid because store, loc and
//     clock would be nil.
//
// Post-conditions:
//   - All methods are safe for concurrent use by multiple goroutines.
//   - dailyLimit, uploadCost, loc and clock are immutable after construction,
//     so no lock is required.
type QuotaGuard struct {
	store      QuotaLedgerStore
	dailyLimit int
	uploadCost int
	loc        *time.Location
	clock      func() time.Time
}

// QuotaGuardConfigFromConfig projects config.YouTube into a QuotaGuardConfig.
//
// Pre-conditions:
//   - cfg may be the zero value or a validated config.YouTube; no field is
//     dereferenced and no field is required to be non-zero.
//
// Post-conditions:
//   - DailyLimit, UploadCost and Timezone are copied verbatim from
//     cfg.DailyQuotaLimit, cfg.UploadQuotaCost and cfg.QuotaTimezone.
//   - Clock stays nil so NewQuotaGuard applies its own time.Now default.
//   - No OAuth blob from cfg is carried into the returned value.
func QuotaGuardConfigFromConfig(cfg config.YouTubeConfig) QuotaGuardConfig {
	return QuotaGuardConfig{
		DailyLimit: cfg.DailyQuotaLimit,
		UploadCost: cfg.UploadQuotaCost,
		Timezone:   cfg.QuotaTimezone,
		Clock:      nil,
	}
}

// UploadCost reports the quota cost of a video upload for the package-level
// defaults, independent of any guard instance.
//
// Pre-conditions: none; withThumbnail is a plain boolean.
//
// Post-conditions:
//   - Returns DefaultUploadQuotaCost (1650) when withThumbnail is true, i.e.
//     videos.insert plus thumbnails.set.
//   - Returns VideoInsertQuotaCost (1600) when withThumbnail is false.
func UploadCost(withThumbnail bool) int {
	if withThumbnail {
		return DefaultUploadQuotaCost
	}
	return VideoInsertQuotaCost
}

// UsageDateInLocation returns the UTC-midnight instant naming the calendar day of
// t as observed in loc. It mirrors db.PTUsageDate for an arbitrary zone.
//
// Pre-conditions:
//   - t is any instant; loc may be nil.
//
// Post-conditions:
//   - When loc is nil, DefaultQuotaTimezone is loaded, falling back to time.UTC
//     on an unexpected load failure so the helper never panics.
//   - The result is time.Date(y, m, d, 0, 0, 0, 0, time.UTC) for the local date
//     of t, and is therefore directly comparable with quota_ledger.usage_date_pt.
func UsageDateInLocation(t time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = defaultLocation()
	}
	local := t.In(loc)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
}

// NextMidnightInLocation returns the instant of the next local midnight strictly
// after the start of t's local day, evaluated in loc.
//
// Pre-conditions:
//   - t is any instant; loc may be nil.
//
// Post-conditions:
//   - When loc is nil, DefaultQuotaTimezone is loaded, falling back to time.UTC
//     on an unexpected load failure.
//   - The result is time.Date(y, m, d+1, 0, 0, 0, 0, loc), normalized by
//     time.Date across month and year boundaries.
//   - DST-safe: a spring-forward day yields a 23-hour gap and a fall-back day a
//     25-hour gap, because the wall-clock arguments are interpreted by
//     time.Location rather than by fixed arithmetic.
func NextMidnightInLocation(t time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = defaultLocation()
	}
	local := t.In(loc)
	return time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, loc)
}

// NextMidnightPT returns the next America/Los_Angeles midnight after t.
//
// Pre-conditions: t is any instant.
//
// Post-conditions:
//   - Equivalent to NextMidnightInLocation(t, loadable DefaultQuotaTimezone).
//   - DST-safe across spring-forward (23h) and fall-back (25h) days.
func NextMidnightPT(t time.Time) time.Time {
	return NextMidnightInLocation(t, defaultLocation())
}

// NextDispatcherWindowPT returns the 00:05 Pacific instant when the daily
// dispatcher is allowed to resume uploads.
//
// Pre-conditions: t is any instant.
//
// Post-conditions:
//   - Equals NextMidnightPT(t).Add(DispatcherWindowOffset), i.e. 00:05
//     America/Los_Angeles of the following local day.
//   - Monotonic in t: two instants in the same local day share one window.
func NextDispatcherWindowPT(t time.Time) time.Time {
	return NextMidnightPT(t).Add(DispatcherWindowOffset)
}

// TimeUntilResetPT returns how long remains until the next Pacific reset.
//
// Pre-conditions: t is any instant.
//
// Post-conditions:
//   - Equals NextMidnightPT(t).Sub(t) and is strictly positive for every t
//     earlier than the returned midnight.
//   - Reflects real elapsed wall-clock time, so it is 23h or 25h around DST
//     transitions rather than a fixed 24h.
func TimeUntilResetPT(t time.Time) time.Duration {
	return NextMidnightPT(t).Sub(t)
}

// NewQuotaGuard validates cfg and builds a reusable, race-safe guard.
//
// Pre-conditions:
//   - store must not be nil.
//   - cfg.DailyLimit is 0 or positive; cfg.UploadCost is 0, or in
//     [1, resolved DailyLimit]; cfg.Timezone is blank or a loadable IANA zone;
//     cfg.Clock is nil or a function returning the current instant.
//
// Post-conditions:
//   - A nil or blank field takes its default: DefaultDailyQuotaLimit,
//     DefaultUploadQuotaCost, DefaultQuotaTimezone and time.Now.
//   - Violations return an error wrapping ErrInvalidInput; an unknown timezone
//     wraps both ErrInvalidInput and the time.LoadLocation cause.
//   - On success the guard never mutates store state on its own: reads and writes
//     only happen through Status, CanConsume, Reserve and friends.
func NewQuotaGuard(store QuotaLedgerStore, cfg QuotaGuardConfig) (*QuotaGuard, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: quota ledger store must not be nil", ErrInvalidInput)
	}

	dailyLimit := cfg.DailyLimit
	switch {
	case dailyLimit == 0:
		dailyLimit = DefaultDailyQuotaLimit
	case dailyLimit < 0:
		return nil, fmt.Errorf("%w: daily limit %d must be positive", ErrInvalidInput, dailyLimit)
	}

	uploadCost := cfg.UploadCost
	switch {
	case uploadCost == 0:
		uploadCost = DefaultUploadQuotaCost
	case uploadCost < 0:
		return nil, fmt.Errorf("%w: upload cost %d must be non-negative", ErrInvalidInput, uploadCost)
	case uploadCost > dailyLimit:
		return nil, fmt.Errorf("%w: upload cost %d exceeds daily limit %d", ErrInvalidInput, uploadCost, dailyLimit)
	}

	timezoneName := strings.TrimSpace(cfg.Timezone)
	if timezoneName == "" {
		timezoneName = DefaultQuotaTimezone
	}
	loc, err := time.LoadLocation(timezoneName)
	if err != nil {
		return nil, fmt.Errorf("%w: unknown quota timezone %q: %w", ErrInvalidInput, timezoneName, err)
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	return &QuotaGuard{
		store:      store,
		dailyLimit: dailyLimit,
		uploadCost: uploadCost,
		loc:        loc,
		clock:      clock,
	}, nil
}

// DailyLimit returns the effective daily quota budget of the guard.
//
// Pre-conditions:
//   - The receiver must not be nil; a nil guard reports ErrInvalidInput
//     semantics by yielding 0 rather than panicking.
//
// Post-conditions:
//   - Returns the configured limit, or DefaultDailyQuotaLimit when the guard was
//     built with a zero DailyLimit.
func (g *QuotaGuard) DailyLimit() int {
	if g == nil {
		return 0
	}
	return g.dailyLimit
}

// ConfiguredUploadCost returns the guard's full-upload quota cost.
//
// Pre-conditions:
//   - The receiver must not be nil; a nil guard reports ErrInvalidInput
//     semantics by yielding 0 rather than panicking.
//
// Post-conditions:
//   - Returns the configured cost, or DefaultUploadQuotaCost when the guard was
//     built with a zero UploadCost.
//   - The value is always in [1, DailyLimit].
func (g *QuotaGuard) ConfiguredUploadCost() int {
	if g == nil {
		return 0
	}
	return g.uploadCost
}

// CostForUpload returns the units this guard would consume for one upload.
//
// Pre-conditions:
//   - The receiver must not be nil; a nil guard falls back to the package-level
//     UploadCost so callers can hold an optional guard.
//
// Post-conditions:
//   - withThumbnail true returns g.uploadCost (1650 by default).
//   - withThumbnail false returns VideoInsertQuotaCost (1600) unless the guard
//     was configured below that figure, in which case g.uploadCost is returned so
//     a conservative budget is never over-charged.
func (g *QuotaGuard) CostForUpload(withThumbnail bool) int {
	if g == nil {
		return UploadCost(withThumbnail)
	}
	if withThumbnail {
		return g.uploadCost
	}
	if g.uploadCost < VideoInsertQuotaCost {
		return g.uploadCost
	}
	return VideoInsertQuotaCost
}

// Status reads the current Pacific-day ledger and renders a snapshot.
//
// Pre-conditions:
//   - The receiver must not be nil; ctx is non-nil and may carry a deadline.
//
// Post-conditions:
//   - A nil receiver yields QuotaStatus{} and an error wrapping ErrInvalidInput.
//   - Uses g.clock() once, so every derived field is consistent with one read.
//   - UsageDatePT comes from the ledger when it names a real day (normalized to
//     UTC midnight) and otherwise from UsageDateInLocation(now, g.loc).
//   - UnitsRemaining is max(0, dailyLimit-units_consumed) and
//     RemainingUploadSlots is UnitsRemaining/uploadCost, so neither is negative.
//   - NextResetPT, NextDispatcherWindowPT and TimeUntilReset are derived from
//     g.loc and now; store errors are returned unwrapped.
func (g *QuotaGuard) Status(ctx context.Context) (QuotaStatus, error) {
	if g == nil {
		return QuotaStatus{}, fmt.Errorf("%w: quota guard must not be nil", ErrInvalidInput)
	}
	now := g.clock()
	ledger, err := g.store.GetQuotaLedger(ctx, now)
	if err != nil {
		return QuotaStatus{}, err
	}
	return g.statusFromLedger(now, ledger), nil
}

// CanConsume reports whether units fit inside the remaining daily budget.
//
// Pre-conditions:
//   - The receiver must not be nil; ctx is non-nil; units must be strictly
//     positive.
//
// Post-conditions:
//   - Contract violations return false, QuotaStatus{} and an error wrapping
//     ErrInvalidInput.
//   - Delegates the fit decision to store.CanConsumeQuota with g.dailyLimit, so
//     boundary equality (consumed+units == dailyLimit) reports true.
//   - The QuotaStatus is rendered from the ledger returned by the same store call,
//     avoiding a second query; store errors are returned unwrapped.
func (g *QuotaGuard) CanConsume(ctx context.Context, units int) (bool, QuotaStatus, error) {
	if g == nil {
		return false, QuotaStatus{}, fmt.Errorf("%w: quota guard must not be nil", ErrInvalidInput)
	}
	if units <= 0 {
		return false, QuotaStatus{}, fmt.Errorf("%w: units %d must be positive", ErrInvalidInput, units)
	}
	now := g.clock()
	ok, ledger, err := g.store.CanConsumeQuota(ctx, now, units, g.dailyLimit)
	if err != nil {
		return false, QuotaStatus{}, err
	}
	return ok, g.statusFromLedger(now, ledger), nil
}

// CanUpload reports whether one upload fits inside the remaining daily budget.
//
// Pre-conditions:
//   - The receiver must not be nil; ctx is non-nil.
//
// Post-conditions:
//   - Exactly equivalent to g.CanConsume(ctx, g.CostForUpload(withThumbnail)).
//   - Never consumes quota; callers must still call ReserveUpload to commit.
func (g *QuotaGuard) CanUpload(ctx context.Context, withThumbnail bool) (bool, QuotaStatus, error) {
	return g.CanConsume(ctx, g.CostForUpload(withThumbnail))
}

// Reserve atomically consumes units and optionally credits one upload.
//
// Pre-conditions:
//   - The receiver must not be nil; ctx is non-nil; units must be strictly
//     positive and uploadsDelta must be non-negative.
//
// Post-conditions:
//   - Contract violations return QuotaStatus{} and an error wrapping
//     ErrInvalidInput without touching the store.
//   - Delegates to store.ReserveQuotaUnits with g.dailyLimit, so the ledger write
//     is atomic and races between goroutines are resolved by the store.
//   - On success returns the post-update ledger rendered as QuotaStatus.
//   - When the store reports db.ErrQuotaExceeded the returned error wraps BOTH
//     ErrQuotaExceeded and db.ErrQuotaExceeded, so errors.Is succeeds for either
//     sentinel and nothing was consumed. Other store errors are returned as-is.
func (g *QuotaGuard) Reserve(ctx context.Context, units int, uploadsDelta int) (QuotaStatus, error) {
	if g == nil {
		return QuotaStatus{}, fmt.Errorf("%w: quota guard must not be nil", ErrInvalidInput)
	}
	if units <= 0 {
		return QuotaStatus{}, fmt.Errorf("%w: units %d must be positive", ErrInvalidInput, units)
	}
	if uploadsDelta < 0 {
		return QuotaStatus{}, fmt.Errorf("%w: uploads delta %d must be non-negative", ErrInvalidInput, uploadsDelta)
	}
	now := g.clock()
	ledger, err := g.store.ReserveQuotaUnits(ctx, now, units, uploadsDelta, g.dailyLimit)
	if err != nil {
		if errors.Is(err, db.ErrQuotaExceeded) {
			return QuotaStatus{}, fmt.Errorf("%w: %w", ErrQuotaExceeded, err)
		}
		return QuotaStatus{}, err
	}
	return g.statusFromLedger(now, ledger), nil
}

// ReserveUpload atomically reserves the quota for one upload attempt.
//
// Pre-conditions:
//   - The receiver must not be nil; ctx is non-nil.
//
// Post-conditions:
//   - Exactly equivalent to g.Reserve(ctx, g.CostForUpload(withThumbnail), 1).
//   - Returns an error wrapping both ErrQuotaExceeded and db.ErrQuotaExceeded
//     when the daily budget is exhausted, consuming nothing in that case.
func (g *QuotaGuard) ReserveUpload(ctx context.Context, withThumbnail bool) (QuotaStatus, error) {
	return g.Reserve(ctx, g.CostForUpload(withThumbnail), 1)
}

// RecordExternalQuotaExhaustion saturates the local ledger after YouTube itself
// returned HTTP 403 quotaExceeded before the guard reached dailyLimit.
//
// Pre-conditions:
//   - The receiver must not be nil; ctx is non-nil.
//   - Only meaningful when the remote project is out of quota; the guard does not
//     verify that itself, it only reconciles the local view.
//
// Post-conditions:
//   - Reads the current ledger; when units remain (dailyLimit-units_consumed > 0)
//     it reserves exactly the remainder with uploadsDelta 0, so today's budget
//     cannot be retried against a rejected project.
//   - A concurrent reservation that trips db.ErrQuotaExceeded is not an error:
//     the method re-reads g.Status(ctx) and returns that snapshot.
//   - When nothing remains, or after a successful saturation, the resulting
//     QuotaStatus shows UnitsRemaining 0.
//   - Genuine store errors are returned unwrapped.
func (g *QuotaGuard) RecordExternalQuotaExhaustion(ctx context.Context) (QuotaStatus, error) {
	if g == nil {
		return QuotaStatus{}, fmt.Errorf("%w: quota guard must not be nil", ErrInvalidInput)
	}
	now := g.clock()
	ledger, err := g.store.GetQuotaLedger(ctx, now)
	if err != nil {
		return QuotaStatus{}, err
	}
	remaining := g.dailyLimit - ledger.UnitsConsumed
	if remaining <= 0 {
		return g.statusFromLedger(now, ledger), nil
	}
	updated, err := g.store.ReserveQuotaUnits(ctx, now, remaining, 0, g.dailyLimit)
	if err != nil {
		if errors.Is(err, db.ErrQuotaExceeded) {
			return g.Status(ctx)
		}
		return QuotaStatus{}, err
	}
	return g.statusFromLedger(now, updated), nil
}

// statusFromLedger renders one ledger into a QuotaStatus using the guard's
// immutable configuration and the single clock reading now.
//
// Pre-conditions:
//   - g is non-nil; ledger is any value returned by QuotaLedgerStore.
//
// Post-conditions:
//   - UsageDatePT is ledger.UsageDatePT normalized to UTC midnight when non-zero,
//     otherwise UsageDateInLocation(now, g.loc).
//   - UnitsRemaining and RemainingUploadSlots are clamped at 0, and
//     RemainingUploadSlots divides by g.uploadCost only when it is positive.
func (g *QuotaGuard) statusFromLedger(now time.Time, ledger db.QuotaLedger) QuotaStatus {
	usageDate := UsageDateInLocation(now, g.loc)
	if !ledger.UsageDatePT.IsZero() {
		usageDate = normalizeUsageDate(ledger.UsageDatePT)
	}

	unitsConsumed := ledger.UnitsConsumed
	if unitsConsumed < 0 {
		unitsConsumed = 0
	}
	unitsRemaining := g.dailyLimit - unitsConsumed
	if unitsRemaining < 0 {
		unitsRemaining = 0
	}
	remainingSlots := 0
	if g.uploadCost > 0 {
		remainingSlots = unitsRemaining / g.uploadCost
	}

	nextReset := NextMidnightInLocation(now, g.loc)
	return QuotaStatus{
		UsageDatePT:            usageDate,
		UsageDateString:        usageDate.Format(usageDateLayout),
		DailyLimit:             g.dailyLimit,
		UploadCost:             g.uploadCost,
		UnitsConsumed:          unitsConsumed,
		UnitsRemaining:         unitsRemaining,
		UploadsCount:           ledger.UploadsCount,
		RemainingUploadSlots:   remainingSlots,
		NextResetPT:            nextReset,
		NextDispatcherWindowPT: nextReset.Add(DispatcherWindowOffset),
		TimeUntilReset:         nextReset.Sub(now),
	}
}

// defaultLocation loads DefaultQuotaTimezone, degrading to time.UTC so quota
// math stays deterministic even if the zone database is unavailable.
//
// Pre-conditions: none.
//
// Post-conditions:
//   - Returns the America/Los_Angeles location when it loads (guaranteed by the
//     embedded time/tzdata import), otherwise time.UTC.
//   - Never returns nil.
func defaultLocation() *time.Location {
	loc, err := time.LoadLocation(DefaultQuotaTimezone)
	if err != nil {
		return time.UTC
	}
	return loc
}

// normalizeUsageDate truncates a ledger usage date to UTC midnight of its own
// calendar day.
//
// Pre-conditions: t is a non-zero instant read from quota_ledger.usage_date_pt.
//
// Post-conditions:
//   - Returns time.Date(y, m, d, 0, 0, 0, 0, time.UTC) for the UTC date of t, so
//     the value is comparable with UsageDateInLocation output and stable in JSON.
func normalizeUsageDate(t time.Time) time.Time {
	utc := t.UTC()
	return time.Date(utc.Year(), utc.Month(), utc.Day(), 0, 0, 0, 0, time.UTC)
}
