package db

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// GetQuotaLedger reads the Pacific-day quota row.
//
// Pre-conditions: none.
// Post-conditions: a missing row is reported as a zeroed ledger anchored to
// PTUsageDate(now), not as ErrNotFound.
func (s *Store) GetQuotaLedger(ctx context.Context, now time.Time) (QuotaLedger, error) {
	usageDate := PTUsageDate(now)
	var out QuotaLedger
	err := s.pool.QueryRow(ctx, `
SELECT usage_date_pt, units_consumed, uploads_count, updated_at
FROM quota_ledger WHERE usage_date_pt = $1`, usageDate,
	).Scan(&out.UsageDatePT, &out.UnitsConsumed, &out.UploadsCount, &out.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return QuotaLedger{UsageDatePT: usageDate}, nil
		}
		return QuotaLedger{}, fmt.Errorf("db: get quota ledger: %w", err)
	}
	return out, nil
}

// CanConsumeQuota reports whether cost fits the remaining daily budget.
//
// Pre-conditions: cost >= 0 and dailyLimit > 0.
// Post-conditions: returns the current ledger alongside the boolean so callers
// can log both without a second query; boundary equality is allowed.
func (s *Store) CanConsumeQuota(ctx context.Context, now time.Time, cost int, dailyLimit int) (bool, QuotaLedger, error) {
	if cost < 0 {
		return false, QuotaLedger{}, fmt.Errorf("%w: cost must be non-negative", ErrInvalidInput)
	}
	if dailyLimit <= 0 {
		return false, QuotaLedger{}, fmt.Errorf("%w: daily limit must be positive", ErrInvalidInput)
	}
	ledger, err := s.GetQuotaLedger(ctx, now)
	if err != nil {
		return false, QuotaLedger{}, err
	}
	return ledger.UnitsConsumed+cost <= dailyLimit, ledger, nil
}

// ReserveQuotaUnits atomically consumes quota units for the current PT day.
//
// Pre-conditions: units > 0, uploadsDelta >= 0, dailyLimit > 0 and
// units <= dailyLimit.
// Post-conditions:
//   - The conditional upsert increments units_consumed and uploads_count for
//     PTUsageDate(now) only when the new total stays within dailyLimit.
//   - Returns the post-update ledger on success.
//   - Returns ErrQuotaExceeded, without consuming anything, when the guard
//     trips or units alone exceed dailyLimit.
func (s *Store) ReserveQuotaUnits(ctx context.Context, now time.Time, units int, uploadsDelta int, dailyLimit int) (QuotaLedger, error) {
	if units <= 0 {
		return QuotaLedger{}, fmt.Errorf("%w: units must be positive", ErrInvalidInput)
	}
	if uploadsDelta < 0 {
		return QuotaLedger{}, fmt.Errorf("%w: uploads delta must be non-negative", ErrInvalidInput)
	}
	if dailyLimit <= 0 {
		return QuotaLedger{}, fmt.Errorf("%w: daily limit must be positive", ErrInvalidInput)
	}
	if units > dailyLimit {
		return QuotaLedger{}, fmt.Errorf("%w: units %d exceed daily limit %d", ErrQuotaExceeded, units, dailyLimit)
	}
	usageDate := PTUsageDate(now)
	var out QuotaLedger
	err := s.pool.QueryRow(ctx, `
INSERT INTO quota_ledger (usage_date_pt, units_consumed, uploads_count, updated_at)
VALUES ($1, $2, $3, NOW())
ON CONFLICT (usage_date_pt) DO UPDATE
SET units_consumed = quota_ledger.units_consumed + EXCLUDED.units_consumed,
    uploads_count  = quota_ledger.uploads_count + EXCLUDED.uploads_count,
    updated_at     = NOW()
WHERE quota_ledger.units_consumed + EXCLUDED.units_consumed <= $4
RETURNING usage_date_pt, units_consumed, uploads_count, updated_at`,
		usageDate, units, uploadsDelta, dailyLimit,
	).Scan(&out.UsageDatePT, &out.UnitsConsumed, &out.UploadsCount, &out.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return QuotaLedger{}, fmt.Errorf("%w: cannot consume %d of %d daily units", ErrQuotaExceeded, units, dailyLimit)
		}
		return QuotaLedger{}, fmt.Errorf("db: reserve quota units: %w", err)
	}
	return out, nil
}

// selectQuotaDeferredDRRSQL selects dispatchable QUOTA_DEFERRED runs together
// with today's and last-7-days upload counts per channel.
//
// Pre-conditions: $1 is the PT usage date, $2 the 7-day window start, $3 the
// current instant and $4 the row cap.
// Post-conditions: reserved daily slots sort first, then the Deficit
// Round-Robin fairness ratio priority_weight/(recent_7d_uploads+slot_wave),
// then priority_rank and started_at.
const selectQuotaDeferredDRRSQL = `
WITH today_uploads AS (
	SELECT r.channel_id, COUNT(*)::int AS cnt
	FROM runs r
	WHERE r.state IN ('PUBLISHED', 'PUBLISHED_MANUAL')
	  AND (r.completed_at AT TIME ZONE 'America/Los_Angeles')::date = $1
	GROUP BY r.channel_id
),
recent_uploads AS (
	SELECT r.channel_id, COUNT(*)::int AS cnt
	FROM runs r
	WHERE r.state IN ('PUBLISHED', 'PUBLISHED_MANUAL')
	  AND (r.completed_at AT TIME ZONE 'America/Los_Angeles')::date >= $2
	GROUP BY r.channel_id
),
queued AS (
	SELECT r.workflow_id,
	       r.channel_id,
	       c.slug AS channel_slug,
	       c.priority_weight,
	       c.reserved_daily_slots,
	       c.max_daily_uploads,
	       c.publish_cadence_hours,
	       r.priority_rank,
	       r.started_at,
	       (COALESCE(tu.cnt, 0) + ROW_NUMBER() OVER (
	            PARTITION BY r.channel_id
	            ORDER BY r.priority_rank ASC, r.started_at ASC
	        ))::int AS slot_wave
	FROM runs r
	JOIN channels c ON c.id = r.channel_id
	WHERE r.state = 'QUOTA_DEFERRED'
	  AND c.enabled = TRUE
	  AND c.oauth_status = 'ACTIVE'
	  AND (r.quota_deferred_until IS NULL OR r.quota_deferred_until <= $3)
)
SELECT q.workflow_id,
       q.channel_id,
       q.channel_slug,
       q.priority_weight,
       q.reserved_daily_slots,
       q.max_daily_uploads,
       q.publish_cadence_hours,
       COALESCE(tu.cnt, 0)::int AS uploads_today,
       COALESCE(ru.cnt, 0)::int AS recent_7d_uploads,
       q.slot_wave,
       q.priority_rank,
       q.started_at
FROM queued q
LEFT JOIN today_uploads tu ON tu.channel_id = q.channel_id
LEFT JOIN recent_uploads ru ON ru.channel_id = q.channel_id
WHERE q.slot_wave <= q.max_daily_uploads
ORDER BY
	CASE WHEN q.slot_wave <= q.reserved_daily_slots THEN 0 ELSE 1 END ASC,
	(q.priority_weight::double precision / (COALESCE(ru.cnt, 0) + q.slot_wave)::double precision) DESC,
	q.priority_rank ASC,
	q.started_at ASC,
	q.workflow_id ASC
LIMIT $4`

// SelectQuotaDeferredDRR returns Deficit Round-Robin dispatch candidates.
//
// Pre-conditions: limit > 0.
// Post-conditions:
//   - Candidates are limited to QUOTA_DEFERRED runs on enabled channels whose
//     OAuth status is ACTIVE and whose quota_deferred_until has elapsed.
//   - Candidates whose slot_wave exceeds the channel's max_daily_uploads are
//     filtered out.
//   - Ordering honours reserved daily slots first, then the DRR fairness ratio,
//     then priority_rank and started_at; at most limit rows are returned.
func (s *Store) SelectQuotaDeferredDRR(ctx context.Context, now time.Time, limit int) ([]DRRCandidate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	ptDate := PTUsageDate(now)
	windowStart := ptDate.AddDate(0, 0, -7)

	rows, err := s.pool.Query(ctx, selectQuotaDeferredDRRSQL, ptDate, windowStart, now, limit)
	if err != nil {
		return nil, fmt.Errorf("db: select drr candidates: %w", err)
	}
	defer rows.Close()

	var out []DRRCandidate
	for rows.Next() {
		var c DRRCandidate
		if err := rows.Scan(
			&c.WorkflowID,
			&c.ChannelID,
			&c.ChannelSlug,
			&c.PriorityWeight,
			&c.ReservedDailySlots,
			&c.MaxDailyUploads,
			&c.PublishCadenceHours,
			&c.UploadsToday,
			&c.Recent7DUploads,
			&c.SlotWave,
			&c.PriorityRank,
			&c.StartedAt,
		); err != nil {
			return nil, fmt.Errorf("db: scan drr candidate: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate drr candidates: %w", err)
	}
	return out, nil
}

// RankDRRCandidates mirrors the SQL DRR ordering in pure Go.
//
// Pre-conditions: candidates is caller-owned; limit > 0.
// Post-conditions:
//   - The caller's slice is never mutated; a copy is sorted and filtered.
//   - Candidates with SlotWave > MaxDailyUploads are dropped.
//   - Order: reserved slot first, then PriorityWeight/(Recent7DUploads+SlotWave)
//     descending, then PriorityRank ascending, then StartedAt ascending, then
//     WorkflowID ascending; at most limit candidates are returned.
func RankDRRCandidates(candidates []DRRCandidate, limit int) []DRRCandidate {
	if limit <= 0 {
		return nil
	}
	ranked := make([]DRRCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c.SlotWave > c.MaxDailyUploads {
			continue
		}
		ranked = append(ranked, c)
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		aReserved := a.SlotWave <= a.ReservedDailySlots
		bReserved := b.SlotWave <= b.ReservedDailySlots
		if aReserved != bReserved {
			return aReserved
		}
		aRatio := drrFairnessRatio(a)
		bRatio := drrFairnessRatio(b)
		if aRatio != bRatio {
			return aRatio > bRatio
		}
		if a.PriorityRank != b.PriorityRank {
			return a.PriorityRank < b.PriorityRank
		}
		if !a.StartedAt.Equal(b.StartedAt) {
			return a.StartedAt.Before(b.StartedAt)
		}
		return a.WorkflowID < b.WorkflowID
	})
	if len(ranked) > limit {
		ranked = ranked[:limit]
	}
	return ranked
}

// drrFairnessRatio computes the Deficit Round-Robin score of one candidate.
//
// Pre-conditions: SlotWave >= 0.
// Post-conditions: returns PriorityWeight/(Recent7DUploads+SlotWave); a
// non-positive denominator yields 0 so unranked candidates sort last.
func drrFairnessRatio(c DRRCandidate) float64 {
	denominator := float64(c.Recent7DUploads + c.SlotWave)
	if denominator <= 0 {
		return 0
	}
	return float64(c.PriorityWeight) / denominator
}
