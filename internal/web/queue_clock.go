package web

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// loadPacificLocation resolves the America/Los_Angeles location shared by every
// queue clock label so the dashboard speaks a single timezone.
//
// Pre-conditions: none; safe to call before DB initialisation.
// Post-conditions: always returns a non-nil *time.Location, namely the real
// America/Los_Angeles zone (DST aware) when tzdata resolves, and time.UTC as a
// deterministic fallback otherwise so labels stay renderable.
func loadPacificLocation() *time.Location {
	if loc, err := time.LoadLocation(db.PacificTimezone); err == nil && loc != nil {
		return loc
	}
	return time.UTC
}

// isGPUWindowActive reports whether the nightly GPU maintenance window is open.
//
// Pre-conditions: now is a meaningful instant; loc may be nil (resolved
// lazily); gpu reflects the latest telemetry snapshot for this render pass.
// Post-conditions: with gpu.OverrideSet the answer is gpu.Active verbatim, so
// operator overrides always win over the clock heuristic. Otherwise the result
// is true exactly when the wall clock in loc falls in the half-open interval
// [00:30, 05:45) PT, compared at minute granularity (seconds ignored).
func isGPUWindowActive(now time.Time, loc *time.Location, gpu GPUWindowTelemetry) bool {
	if gpu.OverrideSet {
		return gpu.Active
	}
	if loc == nil {
		loc = loadPacificLocation()
	}

	pt := now.In(loc)
	minuteOfDay := pt.Hour()*60 + pt.Minute()
	start := DefaultGPUWindowStartHour*60 + DefaultGPUWindowStartMin
	end := DefaultGPUWindowEndHour*60 + DefaultGPUWindowEndMin

	return minuteOfDay >= start && minuteOfDay < end
}

// formatGPUWindowLabel renders the header pill describing GPU window state.
//
// Pre-conditions: now, loc and gpu follow the isGPUWindowActive contract.
// Post-conditions: returns "GPU WINDOW: ACTIVE (vLLM PAUSED)" while the window
// is open and "GPU WINDOW: IDLE (NEXT 00:30 PT)" otherwise; never empty.
func formatGPUWindowLabel(now time.Time, loc *time.Location, gpu GPUWindowTelemetry) string {
	if isGPUWindowActive(now, loc, gpu) {
		return "GPU WINDOW: ACTIVE (vLLM PAUSED)"
	}
	return "GPU WINDOW: IDLE (NEXT 00:30 PT)"
}

// formatResetCountdown renders a zero-padded HH:MM:SS countdown to the next PT
// quota reset.
//
// Pre-conditions: d is the remaining duration until reset, typically from
// youtube.TimeUntilResetPT; negative values are tolerated.
// Post-conditions: returns exactly 8 characters in HH:MM:SS form. Hours are NOT
// taken modulo 24, so a DST fall-back day of ~25h renders as "24:30:00" instead
// of silently wrapping to "01:30:00". Negative durations clamp to "00:00:00"
// and sub-second remainders truncate toward zero rather than rounding up.
func formatResetCountdown(d time.Duration) string {
	totalSec := int64(d / time.Second)
	if totalSec < 0 {
		totalSec = 0
	}

	hours, mins, secs := totalSec/3600, (totalSec%3600)/60, totalSec%60
	return fmt.Sprintf("%02d:%02d:%02d", hours, mins, secs)
}

// formatExpiringBadge renders the "T-HH:MM EXPIRING" badge for rows whose review
// deadline is approaching.
//
// Pre-conditions: now and expiresAt are absolute instants; expiresAt may already
// be in the past.
// Post-conditions: returns (false, "") when more than ExpiringWarningWindow
// remains so the caller can omit the badge, and (true, "T-HH:MM EXPIRING")
// computed from whole minutes otherwise. Already-expired rows clamp to
// "T-00:00 EXPIRING" rather than showing a negative countdown.
func formatExpiringBadge(now time.Time, expiresAt time.Time) (bool, string) {
	rem := expiresAt.Sub(now)
	if rem > ExpiringWarningWindow {
		return false, ""
	}
	if rem < 0 {
		rem = 0
	}

	totalMin := int64(rem / time.Minute)
	return true, fmt.Sprintf("T-%02d:%02d EXPIRING", totalMin/60, totalMin%60)
}

// formatTimeoutActionHint describes what the reaper will do to a row once its
// review deadline passes.
//
// Pre-conditions: action is one of the config.TimeoutAction constants;
// expiresAt may be nil when the row has no deadline; loc may be nil.
// Post-conditions: returns "" when expiresAt is nil, so no misleading time is
// shown. Auto-advance rows hint at "Auto-advances to READY_FOR_VIDEO_WINDOW at
// HH:MM PT" and every other action at "Auto-expires to EXPIRED_UNREVIEWED at
// HH:MM PT", both rendered in loc.
func formatTimeoutActionHint(action config.TimeoutAction, expiresAt *time.Time, loc *time.Location) string {
	if expiresAt == nil {
		return ""
	}
	if loc == nil {
		loc = loadPacificLocation()
	}

	pt := expiresAt.In(loc).Format("15:04 PT")
	if action == config.TimeoutActionAutoAdvance {
		return "Auto-advances to READY_FOR_VIDEO_WINDOW at " + pt
	}
	return "Auto-expires to EXPIRED_UNREVIEWED at " + pt
}

// formatNextEligiblePT renders when a deferred run becomes dispatchable again.
//
// Pre-conditions: now is the render instant; deferredUntil may be nil for
// non-deferred rows; loc may be nil.
// Post-conditions: returns "00:05 PT" when deferredUntil is nil, matching the
// default next-dispatch cadence shown elsewhere. Same-calendar-day (in loc)
// targets render as "HH:MM PT"; other days render as "Mon DD HH:MM PT" so the
// date is never ambiguous.
func formatNextEligiblePT(now time.Time, deferredUntil *time.Time, loc *time.Location) string {
	if deferredUntil == nil {
		return "00:05 PT"
	}
	if loc == nil {
		loc = loadPacificLocation()
	}

	nowPT := now.In(loc)
	untilPT := deferredUntil.In(loc)
	if nowPT.Year() == untilPT.Year() && nowPT.Month() == untilPT.Month() && nowPT.Day() == untilPT.Day() {
		return untilPT.Format("15:04 PT")
	}
	return untilPT.Format("Jan 02 15:04 PT")
}

// formatNextDiscoveryPT renders the scheduled timestamp of the next discovery
// sweep.
//
// Pre-conditions: next may be nil when discovery is unscheduled; loc may be nil.
// Post-conditions: returns "00:05 PT" when next is nil, otherwise
// "Mon DD HH:MM PT" in loc. The date is always included because sweeps may be
// queued days ahead.
func formatNextDiscoveryPT(next *time.Time, loc *time.Location) string {
	if next == nil {
		return "00:05 PT"
	}
	if loc == nil {
		loc = loadPacificLocation()
	}
	return next.In(loc).Format("Jan 02 15:04 PT")
}

// formatCommaInt renders an integer with thousands separators.
//
// Pre-conditions: n is any in-range int64; no unit is assumed.
// Post-conditions: digits are grouped in threes from the right ("10,000",
// "28,400,000"), zero renders as "0", and the sign is preserved for negatives
// ("-1,234"). Output holds only ASCII digits, commas and at most one leading
// '-', built without locale tables.
func formatCommaInt(n int64) string {
	negative := n < 0
	// Format the magnitude first: strconv handles int64 min, avoiding the
	// overflow a naive negation would cause.
	digits := strconv.FormatInt(n, 10)
	if negative {
		digits = digits[1:]
	}
	var b strings.Builder
	b.Grow(len(digits) + (len(digits)-1)/3 + 1)
	if negative {
		b.WriteByte('-')
	}
	if len(digits) <= 3 {
		b.WriteString(digits)
		return b.String()
	}
	lead := len(digits) % 3
	if lead == 0 {
		lead = 3
	}
	b.WriteString(digits[:lead])
	for i := lead; i < len(digits); i += 3 {
		b.WriteByte(',')
		b.WriteString(digits[i : i+3])
	}
	return b.String()
}

// formatByteSize renders a nullable byte size as a human readable value.
//
// Pre-conditions: size may be nil when the asset has not been measured yet.
// Post-conditions: returns "--" for nil or non-positive sizes, an honest
// placeholder instead of a misleading "0 B"; otherwise the comma-grouped value
// suffixed with " B".
func formatByteSize(size *int64) string {
	if size == nil || *size <= 0 {
		return "--"
	}
	return formatCommaInt(*size) + " B"
}

// buildQuotaStripView projects the raw quota ledger onto the dashboard strip.
//
// Pre-conditions: now is the render instant; loc may be nil (resolved lazily);
// snapshot is a fully populated QueueSnapshot from the queue handler whose
// counters the caller has NOT pre-clamped, leaving normalisation to this layer.
// Post-conditions: every counter is non-negative and limits fall back to the db
// defaults when the snapshot carries a zero or negative limit/cost. SlotsOpen is
// DailyUploadSlotLimit - UploadsUsed floored at zero, and SlotSegments holds
// exactly DailyUploadSlotLimit entries flagged "USED" for the first UploadsUsed
// indexes and "OPEN" for the remainder. ResetLabel embeds the HH:MM:SS countdown
// from formatResetCountdown over youtube.TimeUntilResetPT, and the formatted
// unit fields are comma-grouped strings derived from the normalised counters.
func buildQuotaStripView(now time.Time, loc *time.Location, snapshot QueueSnapshot) QuotaStripView {
	uploadsUsed := snapshot.Quota.UploadsCount
	if uploadsUsed < 0 {
		uploadsUsed = 0
	}
	unitsConsumed := snapshot.Quota.UnitsConsumed
	if unitsConsumed < 0 {
		unitsConsumed = 0
	}

	unitsLimit := snapshot.DailyQuotaLimit
	if unitsLimit <= 0 {
		unitsLimit = db.DefaultDailyQuotaLimit
	}
	uploadCost := snapshot.UploadQuotaCost
	if uploadCost <= 0 {
		uploadCost = db.DefaultUploadQuotaCost
	}

	slotsOpen := DailyUploadSlotLimit - uploadsUsed
	if slotsOpen < 0 {
		slotsOpen = 0
	}

	countdown := formatResetCountdown(youtube.TimeUntilResetPT(now))

	segments := make([]QuotaSlotSegment, 0, DailyUploadSlotLimit)
	for i := 1; i <= DailyUploadSlotLimit; i++ {
		used := i <= uploadsUsed
		status := "OPEN"
		if used {
			status = "USED"
		}
		segments = append(segments, QuotaSlotSegment{Index: i, Used: used, Status: status})
	}

	return QuotaStripView{
		UploadsUsed:            uploadsUsed,
		UploadsLimit:           DailyUploadSlotLimit,
		SlotsOpen:              slotsOpen,
		UnitsConsumed:          unitsConsumed,
		UnitsLimit:             unitsLimit,
		UploadCost:             uploadCost,
		UnitsConsumedFormatted: formatCommaInt(int64(unitsConsumed)),
		UnitsLimitFormatted:    formatCommaInt(int64(unitsLimit)),
		UploadCostFormatted:    formatCommaInt(int64(uploadCost)),
		ResetCountdown:         countdown,
		ResetLabel:             fmt.Sprintf("Resets in %s (00:00 PT)", countdown),
		NextDispatchLabel:      "00:05 PT",
		SlotSegments:           segments,
	}
}
