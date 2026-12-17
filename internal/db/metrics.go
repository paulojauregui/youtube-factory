package db

import (
	"context"
	"fmt"
	"strings"
)

// UpsertVideoMetric writes or refreshes a daily analytics snapshot.
//
// Pre-conditions: metric.WorkflowID != "", metric.YTVideoID != "" and
// metric.SnapshotDate is not the zero time.
// Post-conditions: the row for (workflow_id, snapshot_date) reflects the
// latest values; the persisted row (including id and synced_at) is returned.
func (s *Store) UpsertVideoMetric(ctx context.Context, metric VideoMetric) (VideoMetric, error) {
	if strings.TrimSpace(metric.WorkflowID) == "" {
		return VideoMetric{}, fmt.Errorf("%w: empty workflow id", ErrInvalidInput)
	}
	if strings.TrimSpace(metric.YTVideoID) == "" {
		return VideoMetric{}, fmt.Errorf("%w: empty youtube video id", ErrInvalidInput)
	}
	if metric.SnapshotDate.IsZero() {
		return VideoMetric{}, fmt.Errorf("%w: empty snapshot date", ErrInvalidInput)
	}
	snapshotDate := PTUsageDate(metric.SnapshotDate)
	row := s.pool.QueryRow(ctx, `
INSERT INTO video_metrics (
	workflow_id, yt_video_id, snapshot_date, views, engaged_views,
	avg_view_duration_sec, avg_view_pct, vvsa_pct, estimated_rpm_micros, synced_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
ON CONFLICT (workflow_id, snapshot_date) DO UPDATE SET
	yt_video_id = EXCLUDED.yt_video_id,
	views = EXCLUDED.views,
	engaged_views = EXCLUDED.engaged_views,
	avg_view_duration_sec = EXCLUDED.avg_view_duration_sec,
	avg_view_pct = EXCLUDED.avg_view_pct,
	vvsa_pct = EXCLUDED.vvsa_pct,
	estimated_rpm_micros = EXCLUDED.estimated_rpm_micros,
	synced_at = NOW()
RETURNING `+videoMetricColumns,
		metric.WorkflowID,
		metric.YTVideoID,
		snapshotDate,
		metric.Views,
		metric.EngagedViews,
		metric.AvgViewDurationSec,
		metric.AvgViewPct,
		metric.VVSAPct,
		metric.EstimatedRPMMicros,
	)
	return scanVideoMetric(row)
}
