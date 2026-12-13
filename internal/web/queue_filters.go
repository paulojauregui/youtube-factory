package web

import (
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// queuePendingStates is the state set counted by the backpressure banner.
// Post-conditions: only non-terminal generation states; published and
// uploading runs no longer consume queue pressure.
var queuePendingStates = map[db.RunState]bool{
	db.RunStateAwaitingScriptGate:  true,
	db.RunStateReadyForVideoWindow: true,
	db.RunStateAwaitingFinalReview: true,
	db.RunStateQuotaDeferred:       true,
}

// queueDegradedProvenances lists the render provenances treated as degraded.
// Post-conditions: keys are lowercase and compared case-insensitively.
var queueDegradedProvenances = map[string]bool{
	"wan22_ti2v_5b":  true,
	"stock_fallback": true,
	"mixed_degraded": true,
}

// queueTerminalStates lists states excluded from degraded-run detection.
// Post-conditions: published outcomes never contribute a degraded entry.
var queueTerminalStates = map[db.RunState]bool{
	db.RunStatePublished:       true,
	db.RunStatePublishedManual: true,
}

// parseQueueFilter normalises raw query parameters into a QueueFilter.
// Pre-conditions: q may be nil; url.Values.Get returns "" for missing keys.
// Post-conditions: Channel and Provenance are lowercased and trimmed, Gate is
// trimmed only, Query preserves its submitted case so the form echoes the
// exact term, and ForceLoading is true only for state=loading.
func parseQueueFilter(q url.Values) QueueFilter {
	return QueueFilter{
		Channel:      strings.ToLower(strings.TrimSpace(q.Get("channel"))),
		Gate:         strings.TrimSpace(q.Get("gate")),
		Provenance:   strings.ToLower(strings.TrimSpace(q.Get("provenance"))),
		Query:        strings.TrimSpace(q.Get("q")),
		ForceLoading: strings.EqualFold(strings.TrimSpace(q.Get("state")), "loading"),
	}
}

// isDegradedProvenance reports whether a render provenance is degraded.
// Pre-conditions: p is a raw provenance token; empty strings are accepted.
// Post-conditions: true exactly for wan22_ti2v_5b, stock_fallback and
// mixed_degraded, compared case-insensitively.
func isDegradedProvenance(p string) bool {
	return queueDegradedProvenances[strings.ToLower(strings.TrimSpace(p))]
}

// matchesChannelFilter reports whether a channel slug passes the filter.
// Pre-conditions: filterChannel is the normalised (lowercased, trimmed) value.
// Post-conditions: an empty filter or "all" matches every slug, otherwise the
// comparison is case-insensitive equality.
func matchesChannelFilter(slug string, filterChannel string) bool {
	if filterChannel == "" || strings.EqualFold(filterChannel, "all") {
		return true
	}
	return strings.EqualFold(slug, filterChannel)
}

// matchesQueryFilter reports whether a run matches the free-text query.
// Pre-conditions: query is the trimmed submitted term with case preserved.
// Post-conditions: an empty query matches everything; otherwise a
// case-insensitive substring hit on topic title, channel slug or workflow ID
// is required.
func matchesQueryFilter(rec QueueRunRecord, query string) bool {
	if query == "" {
		return true
	}
	needle := strings.ToLower(query)
	for _, candidate := range []string{rec.TopicTitle, rec.ChannelSlug, rec.Run.WorkflowID} {
		if strings.Contains(strings.ToLower(candidate), needle) {
			return true
		}
	}
	return false
}

// matchesGateFilter reports whether a run state passes the gate filter.
// Pre-conditions: filterGate is the trimmed gate parameter from the UI.
// Post-conditions: "" and "all" match every state; "script"/"final" or the raw
// state names match their single corresponding state; unknown values match
// nothing.
func matchesGateFilter(state db.RunState, filterGate string) bool {
	if filterGate == "" || strings.EqualFold(filterGate, "all") {
		return true
	}
	switch {
	case strings.EqualFold(filterGate, "script"), strings.EqualFold(filterGate, string(db.RunStateAwaitingScriptGate)):
		return state == db.RunStateAwaitingScriptGate
	case strings.EqualFold(filterGate, "final"), strings.EqualFold(filterGate, string(db.RunStateAwaitingFinalReview)):
		return state == db.RunStateAwaitingFinalReview
	default:
		return false
	}
}

// matchesProvenanceFilter reports whether a provenance passes the filter.
// Pre-conditions: prov may be empty for runs that have not rendered yet.
// Post-conditions: "" and "all" match everything; an empty prov normalises to
// "pending" before the case-insensitive comparison.
func matchesProvenanceFilter(prov string, filterProv string) bool {
	if filterProv == "" || strings.EqualFold(filterProv, "all") {
		return true
	}
	effectiveProv := prov
	if strings.TrimSpace(effectiveProv) == "" {
		effectiveProv = "pending"
	}
	return strings.EqualFold(effectiveProv, filterProv)
}

// buildBackpressureView computes the generation backpressure banner view.
// Pre-conditions: snapshot carries the unfiltered queue; user filters are
// intentionally ignored here.
// Post-conditions: TotalQueued counts the four pending generation states, Cap
// is BackpressureQueueThreshold, Active is strictly TotalQueued > Cap, and
// Channels is a stable-sorted copy ordered QueuedCount DESC then Slug ASC.
func buildBackpressureView(snapshot QueueSnapshot) BackpressureView {
	totalQueued := 0
	for _, r := range snapshot.Runs {
		if queuePendingStates[r.Run.State] {
			totalQueued++
		}
	}

	channels := make([]ChannelBacklogEntry, len(snapshot.Channels))
	copy(channels, snapshot.Channels)
	sort.SliceStable(channels, func(i, j int) bool {
		if channels[i].QueuedCount != channels[j].QueuedCount {
			return channels[i].QueuedCount > channels[j].QueuedCount
		}
		return channels[i].Slug < channels[j].Slug
	})

	return BackpressureView{TotalQueued: totalQueued, Cap: BackpressureQueueThreshold,
		Active: totalQueued > BackpressureQueueThreshold, Channels: channels}
}

// buildOAuthAlert builds the expired-OAuth alert for the queue page.
// Pre-conditions: channels may be empty or contain duplicate slugs.
// Post-conditions: slugs are unique expired channels sorted ascending; a
// non-empty set yields code YT_OAUTH_EXPIRED with the repair CTA enabled, an
// empty set yields the zero OAuthAlertView.
func buildOAuthAlert(channels []ChannelBacklogEntry) OAuthAlertView {
	seen := make(map[string]bool, len(channels))
	slugs := make([]string, 0, len(channels))
	for _, ch := range channels {
		if ch.OAuthStatus != db.OAuthStatusExpired || seen[ch.Slug] {
			continue
		}
		seen[ch.Slug] = true
		slugs = append(slugs, ch.Slug)
	}
	if len(slugs) == 0 {
		return OAuthAlertView{}
	}
	sort.Strings(slugs)

	return OAuthAlertView{
		Code:               "YT_OAUTH_EXPIRED",
		ChannelSlugs:       slugs,
		Message:            "YouTube channel OAuth token expired; uploads are paused for affected channels.",
		ShowOAuthRepairCTA: true,
	}
}

// buildTriageRows filters, sorts and maps the gate triage table rows.
// Pre-conditions: now and loc must be valid; loc is forwarded to the clock
// formatters.
// Post-conditions: source states are strictly AWAITING_SCRIPT_GATE and
// AWAITING_FINAL_REVIEW with totalUnfiltered counted before filtering; rows
// order non-nil ExpiresAt first (earliest first), then PriorityRank, StartedAt
// and WorkflowID ascending.
func buildTriageRows(runs []QueueRunRecord, filter QueueFilter, now time.Time, loc *time.Location) ([]TriageRowView, int) {
	selected := make([]QueueRunRecord, 0, len(runs))
	totalUnfiltered := 0
	for _, rec := range runs {
		if rec.Run.State != db.RunStateAwaitingScriptGate && rec.Run.State != db.RunStateAwaitingFinalReview {
			continue
		}
		totalUnfiltered++
		if !matchesChannelFilter(rec.ChannelSlug, filter.Channel) ||
			!matchesGateFilter(rec.Run.State, filter.Gate) ||
			!matchesProvenanceFilter(rec.Run.RenderProvenance, filter.Provenance) ||
			!matchesQueryFilter(rec, filter.Query) {
			continue
		}
		selected = append(selected, rec)
	}

	sort.SliceStable(selected, func(i, j int) bool {
		a, b := selected[i], selected[j]
		ae, be := a.Run.ExpiresAt, b.Run.ExpiresAt
		if ae != nil && be == nil {
			return true
		}
		if ae == nil && be != nil {
			return false
		}
		if ae != nil && be != nil && !ae.Equal(*be) {
			return ae.Before(*be)
		}
		if a.Run.PriorityRank != b.Run.PriorityRank {
			return a.Run.PriorityRank < b.Run.PriorityRank
		}
		if !a.Run.StartedAt.Equal(b.Run.StartedAt) {
			return a.Run.StartedAt.Before(b.Run.StartedAt)
		}
		return a.Run.WorkflowID < b.Run.WorkflowID
	})

	rows := make([]TriageRowView, 0, len(selected))
	for _, rec := range selected {
		gateLabel, gateParam := "SCRIPT GATE", "script"
		if rec.Run.State == db.RunStateAwaitingFinalReview {
			gateLabel, gateParam = "FINAL GATE", "final"
		}
		prov := normalizeProvenance(rec.Run.RenderProvenance)

		row := TriageRowView{
			WorkflowID: rec.Run.WorkflowID, ChannelSlug: rec.ChannelSlug,
			TopicTitle: rec.TopicTitle, GateLabel: gateLabel, GateParam: gateParam,
			RenderProvenance: prov, IsDegradedProvenance: isDegradedProvenance(prov),
			PriorityRank: rec.Run.PriorityRank, ExpiresAt: rec.Run.ExpiresAt,
			TimeoutActionHint: formatTimeoutActionHint(rec.ChannelTimeoutAction, rec.Run.ExpiresAt, loc),
		}
		if rec.Run.DegradedReason != nil {
			row.DegradedReason = *rec.Run.DegradedReason
		}
		if rec.Run.ExpiresAt != nil {
			row.IsExpiringSoon, row.ExpiringBadgeLabel = formatExpiringBadge(now, *rec.Run.ExpiresAt)
		}
		rows = append(rows, row)
	}

	return rows, totalUnfiltered
}

// normalizeProvenance maps an empty render provenance to "pending".
// Pre-conditions: raw may be empty or whitespace only.
// Post-conditions: the returned value is never blank.
func normalizeProvenance(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return "pending"
	}
	return raw
}

// slotPublishRank orders assigned runs: published bundles before uploads.
// Pre-conditions: state is one of the three daily-slot states.
// Post-conditions: PUBLISHED and PUBLISHED_MANUAL map to 0, else 1.
func slotPublishRank(state db.RunState) int {
	if state == db.RunStatePublished || state == db.RunStatePublishedManual {
		return 0
	}
	return 1
}

// buildTodaySlots renders the six daily upload slots and capacity summary.
// Pre-conditions: quotaView must come from buildQuotaStripView for the same
// snapshot and instant; loc is a valid, non-nil location.
// Post-conditions: exactly DailyUploadSlotLimit slots are returned with Index
// 1..6; assigned runs are published/uploading capped at the slot limit
// (published first, then dispatch time, rank, start time, ID); usedCount is
// max(quotaView.UploadsUsed, occupiedCount) clamped to [0,
// DailyUploadSlotLimit]; openCount is the complement.
func buildTodaySlots(snapshot QueueSnapshot, quotaView QuotaStripView, loc *time.Location) ([]TodaySlotView, int, int, int, string) {
	selected := make([]QueueRunRecord, 0, len(snapshot.Runs))
	for _, rec := range snapshot.Runs {
		switch rec.Run.State {
		case db.RunStatePublished, db.RunStatePublishedManual, db.RunStateUploading:
			selected = append(selected, rec)
		}
	}

	sort.SliceStable(selected, func(i, j int) bool {
		a, b := selected[i], selected[j]
		aPub, bPub := slotPublishRank(a.Run.State), slotPublishRank(b.Run.State)
		if aPub != bPub {
			return aPub < bPub
		}
		as, bs := a.ScheduledDispatchPT, b.ScheduledDispatchPT
		if as != nil && bs == nil {
			return true
		}
		if as == nil && bs != nil {
			return false
		}
		if as != nil && bs != nil && !as.Equal(*bs) {
			return as.Before(*bs)
		}
		if a.Run.PriorityRank != b.Run.PriorityRank {
			return a.Run.PriorityRank < b.Run.PriorityRank
		}
		if !a.Run.StartedAt.Equal(b.Run.StartedAt) {
			return a.Run.StartedAt.Before(b.Run.StartedAt)
		}
		return a.Run.WorkflowID < b.Run.WorkflowID
	})

	assigned := selected
	if len(assigned) > DailyUploadSlotLimit {
		assigned = assigned[:DailyUploadSlotLimit]
	}
	occupiedCount := len(assigned)

	slots := make([]TodaySlotView, 0, DailyUploadSlotLimit)
	for idx := 1; idx <= DailyUploadSlotLimit; idx++ {
		if idx-1 >= len(assigned) {
			slots = append(slots, TodaySlotView{Index: idx, Status: "OPEN", BadgeKey: "quota", DispatchTimePT: "00:05 PT"})
			continue
		}
		rec := assigned[idx-1]
		status, badgeKey := "PUBLISHED", "approved"
		if rec.Run.State == db.RunStateUploading {
			status, badgeKey = "UPLOADING", "generating"
		}
		dispatch := "00:05 PT"
		if rec.ScheduledDispatchPT != nil {
			dispatch = rec.ScheduledDispatchPT.In(loc).Format("15:04 PT")
		}
		slots = append(slots, TodaySlotView{
			Index: idx, Status: status, BadgeKey: badgeKey,
			WorkflowID: rec.Run.WorkflowID, ChannelSlug: rec.ChannelSlug,
			TopicTitle: rec.TopicTitle, DispatchTimePT: dispatch,
			DRRSummary: fmt.Sprintf("Res: %d | Wt: %d | Max: %d/d | Cadence: %dh",
				rec.ChannelReservedSlots, rec.ChannelPriorityWeight,
				rec.ChannelMaxDailyUploads, rec.ChannelPublishCadenceHours),
		})
	}

	usedCount := quotaView.UploadsUsed
	if occupiedCount > usedCount {
		usedCount = occupiedCount
	}
	if usedCount < 0 {
		usedCount = 0
	}
	if usedCount > DailyUploadSlotLimit {
		usedCount = DailyUploadSlotLimit
	}
	openCount := DailyUploadSlotLimit - usedCount

	capacitySummary := fmt.Sprintf("%d / %d slots used (%s / %s units) -- %d slots open",
		usedCount, DailyUploadSlotLimit, quotaView.UnitsConsumedFormatted, quotaView.UnitsLimitFormatted, openCount)

	return slots, occupiedCount, usedCount, openCount, capacitySummary
}

// projectTomorrowSlots ranks deferred runs per channel into tomorrow's slots.
// Pre-conditions: deferred must contain only QUOTA_DEFERRED runs; grouping is
// per ChannelID+slug (or per slug when ChannelID is unset).
// Post-conditions: keys are workflow IDs projected into 1..DailyUploadSlotLimit
// by db.RankDRRCandidates; unranked workflows are absent from the map.
func projectTomorrowSlots(deferred []QueueRunRecord) map[string]int {
	groups := make(map[string][]QueueRunRecord, len(deferred))
	for _, rec := range deferred {
		key := fmt.Sprintf("%d:%s", rec.Run.ChannelID, strings.ToLower(rec.ChannelSlug))
		if rec.Run.ChannelID == 0 {
			key = strings.ToLower(rec.ChannelSlug)
		}
		groups[key] = append(groups[key], rec)
	}

	candidates := make([]db.DRRCandidate, 0, len(deferred))
	for _, group := range groups {
		sort.SliceStable(group, func(i, j int) bool {
			a, b := group[i], group[j]
			if a.Run.PriorityRank != b.Run.PriorityRank {
				return a.Run.PriorityRank < b.Run.PriorityRank
			}
			if !a.Run.StartedAt.Equal(b.Run.StartedAt) {
				return a.Run.StartedAt.Before(b.Run.StartedAt)
			}
			return a.Run.WorkflowID < b.Run.WorkflowID
		})
		for idx, rec := range group {
			maxDaily := rec.ChannelMaxDailyUploads
			if maxDaily <= 0 {
				maxDaily = DailyUploadSlotLimit
			}
			candidates = append(candidates, db.DRRCandidate{
				WorkflowID: rec.Run.WorkflowID, ChannelID: rec.Run.ChannelID,
				ChannelSlug: rec.ChannelSlug, PriorityWeight: rec.ChannelPriorityWeight,
				ReservedDailySlots: rec.ChannelReservedSlots, MaxDailyUploads: maxDaily,
				PublishCadenceHours: rec.ChannelPublishCadenceHours,
				UploadsToday:        0, Recent7DUploads: rec.Recent7DUploads,
				SlotWave: idx + 1, PriorityRank: rec.Run.PriorityRank, StartedAt: rec.Run.StartedAt,
			})
		}
	}

	projected := make(map[string]int, len(candidates))
	for ranked, candidate := range db.RankDRRCandidates(candidates, DailyUploadSlotLimit) {
		if candidate.WorkflowID == "" {
			continue
		}
		projected[candidate.WorkflowID] = ranked + 1
	}
	return projected
}

// buildDeferredRows filters and sorts the quota-deferred table rows.
// Pre-conditions: now and loc must be valid; loc is forwarded to
// formatNextEligiblePT.
// Post-conditions: totalUnfiltered counts every QUOTA_DEFERRED run before
// filtering; tomorrow slots are projected over all deferred runs before user
// filters; every row carries ExpiryFrozen true with label "EXPIRY FROZEN";
// rows sort projected slots 1..6 ascending first, then unprojected rows by
// PriorityRank and WorkflowID ascending.
func buildDeferredRows(runs []QueueRunRecord, filter QueueFilter, now time.Time, loc *time.Location) ([]DeferredRowView, int) {
	deferredRuns := make([]QueueRunRecord, 0, len(runs))
	for _, rec := range runs {
		if rec.Run.State == db.RunStateQuotaDeferred {
			deferredRuns = append(deferredRuns, rec)
		}
	}
	totalUnfiltered := len(deferredRuns)
	projectedSlots := projectTomorrowSlots(deferredRuns)

	rows := make([]DeferredRowView, 0, len(deferredRuns))
	for _, rec := range deferredRuns {
		if !matchesChannelFilter(rec.ChannelSlug, filter.Channel) || !matchesQueryFilter(rec, filter.Query) {
			continue
		}
		prov := normalizeProvenance(rec.Run.RenderProvenance)
		slot := projectedSlots[rec.Run.WorkflowID]
		label := ""
		if slot > 0 {
			label = fmt.Sprintf("Tomorrow Slot %d", slot)
		}
		rows = append(rows, DeferredRowView{
			WorkflowID: rec.Run.WorkflowID, ChannelSlug: rec.ChannelSlug,
			TopicTitle: rec.TopicTitle, PriorityRank: rec.Run.PriorityRank,
			ExpiryFrozen: true, ExpiryStatusLabel: "EXPIRY FROZEN",
			NextEligiblePT:        formatNextEligiblePT(now, rec.Run.QuotaDeferredUntil, loc),
			ProjectedTomorrowSlot: slot, ProjectedSlotLabel: label,
			RenderProvenance: prov, IsDegradedProvenance: isDegradedProvenance(prov),
			FinalSizeFormatted: formatByteSize(rec.Run.FinalSizeBytes),
		})
	}

	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		aProjected, bProjected := a.ProjectedTomorrowSlot > 0, b.ProjectedTomorrowSlot > 0
		if aProjected != bProjected {
			return aProjected
		}
		if aProjected && a.ProjectedTomorrowSlot != b.ProjectedTomorrowSlot {
			return a.ProjectedTomorrowSlot < b.ProjectedTomorrowSlot
		}
		if a.PriorityRank != b.PriorityRank {
			return a.PriorityRank < b.PriorityRank
		}
		return a.WorkflowID < b.WorkflowID
	})

	return rows, totalUnfiltered
}

// buildDegradedState derives the degraded banner visibility and messages.
// Pre-conditions: snapshot.GPU must reflect the latest telemetry poll.
// Post-conditions: messages cover fallback (with detail when present) and
// delayed refresh, and the generic degraded-run message appears only when no
// other message was produced; the flag is true when fallback, delayed refresh
// or a degraded active run is present.
func buildDegradedState(snapshot QueueSnapshot) (bool, []string) {
	fallbackActive := snapshot.GPU.FallbackActive
	refreshDelayed := snapshot.GPU.RefreshDelayed

	hasDegradedRun := false
	for _, r := range snapshot.Runs {
		if queueTerminalStates[r.Run.State] {
			continue
		}
		if isDegradedProvenance(r.Run.RenderProvenance) {
			hasDegradedRun = true
			break
		}
	}

	msgs := make([]string, 0, 3)
	if fallbackActive {
		detail := strings.TrimSpace(snapshot.GPU.FallbackDetail)
		if detail == "" {
			detail = "New renders using stock_fallback / Kokoro-82M CPU pipeline"
		}
		msgs = append(msgs, "DGX Spark (happy) GPU Fallback Active -- "+detail)
	}
	if refreshDelayed {
		msgs = append(msgs, "Live queue refresh delayed -- retrying in 15s")
	}
	if hasDegradedRun && len(msgs) == 0 {
		msgs = append(msgs, "Degraded render provenance detected on active queue items")
	}

	return fallbackActive || refreshDelayed || hasDegradedRun, msgs
}

// buildQueuePageData assembles the full queue page view model.
// Pre-conditions: snapshot is the freshly loaded queue snapshot, now is the
// request time, and loc may be nil (Pacific is then loaded).
// Post-conditions: every QueuePageData field is populated from the
// sub-builders with ActiveNav "review" and QuotaLimit DailyUploadSlotLimit;
// State is DEGRADED under degraded telemetry, EMPTY when no triage rows,
// deferred rows, occupied slots or uploads exist, otherwise NOMINAL.
func buildQueuePageData(snapshot QueueSnapshot, filter QueueFilter, now time.Time, loc *time.Location, isFragment bool) QueuePageData {
	if loc == nil {
		loc = loadPacificLocation()
	}

	quotaView := buildQuotaStripView(now, loc, snapshot)
	backpressure := buildBackpressureView(snapshot)
	oauthAlert := buildOAuthAlert(snapshot.Channels)
	triageItems, totalTriage := buildTriageRows(snapshot.Runs, filter, now, loc)
	todaySlots, occupiedCount, usedCount, openCount, capacitySummary := buildTodaySlots(snapshot, quotaView, loc)
	deferredItems, totalDeferred := buildDeferredRows(snapshot.Runs, filter, now, loc)
	isDegraded, degradedMsgs := buildDegradedState(snapshot)

	state := QueueStateNominal
	if isDegraded {
		state = QueueStateDegraded
	} else if totalTriage == 0 && totalDeferred == 0 && occupiedCount == 0 && quotaView.UploadsUsed == 0 {
		state = QueueStateEmpty
	}

	return QueuePageData{
		ActiveNav: "review", QuotaUsed: strconv.Itoa(quotaView.UploadsUsed),
		QuotaLimit: strconv.Itoa(DailyUploadSlotLimit),
		Filter:     filter, Quota: quotaView, Backpressure: backpressure, OAuthAlert: oauthAlert,
		GPUWindowLabel:     formatGPUWindowLabel(now, loc, snapshot.GPU),
		State:              state,
		IsFragment:         isFragment,
		TriageItems:        triageItems,
		TodaySlots:         todaySlots,
		DeferredItems:      deferredItems,
		SlotsUsedCount:     usedCount,
		SlotsOpenCount:     openCount,
		CapacitySummary:    capacitySummary,
		ShowBackpressure:   backpressure.Active,
		ShowOAuthRepairCTA: oauthAlert.ShowOAuthRepairCTA,
		ShowDegradedBanner: isDegraded,
		DegradedMessages:   degradedMsgs,
		NextDiscoveryLabel: formatNextDiscoveryPT(snapshot.NextDiscoveryPT, loc),
		NowPT:              now.In(loc).Format("15:04 PT"),
		GeneratedAt:        now,
	}
}
