package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// UpsertTopic inserts a discovered topic, deduplicating on source_url_hash.
//
// Pre-conditions: topic.ChannelID > 0 and SourceURLHash, Title and SourceURL
// are all non-empty.
// Post-conditions:
//   - Fresh insert: returns the persisted row and inserted == true.
//   - Duplicate source_url_hash: returns the pre-existing row and inserted ==
//     false, leaving the stored row untouched.
func (s *Store) UpsertTopic(ctx context.Context, topic Topic) (Topic, bool, error) {
	if topic.ChannelID <= 0 {
		return Topic{}, false, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(topic.SourceURLHash) == "" {
		return Topic{}, false, fmt.Errorf("%w: empty source url hash", ErrInvalidInput)
	}
	if strings.TrimSpace(topic.Title) == "" {
		return Topic{}, false, fmt.Errorf("%w: empty topic title", ErrInvalidInput)
	}
	if strings.TrimSpace(topic.SourceURL) == "" {
		return Topic{}, false, fmt.Errorf("%w: empty source url", ErrInvalidInput)
	}

	row := s.pool.QueryRow(ctx, `
INSERT INTO topics (
	channel_id, source_url_hash, title, summary, source_url, trending_score, status, discovered_at
) VALUES ($1, $2, $3, $4, $5, $6, COALESCE(NULLIF($7, ''), 'DISCOVERED'), COALESCE($8, NOW()))
ON CONFLICT (source_url_hash) DO NOTHING
RETURNING `+topicColumns,
		topic.ChannelID,
		topic.SourceURLHash,
		topic.Title,
		topic.Summary,
		topic.SourceURL,
		topic.TrendingScore,
		topic.Status,
		timestampOrNull(topic.DiscoveredAt),
	)
	inserted, err := scanTopic(row)
	if err == nil {
		return inserted, true, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return Topic{}, false, err
	}
	existing, err := scanTopic(s.pool.QueryRow(ctx,
		"SELECT "+topicColumns+" FROM topics WHERE source_url_hash = $1", topic.SourceURLHash))
	if err != nil {
		return Topic{}, false, err
	}
	return existing, false, nil
}

// ListPendingTopics returns discovered topics for one channel, hottest first.
//
// Pre-conditions: channelID > 0 and limit > 0.
// Post-conditions: rows have status 'DISCOVERED' and are ordered by
// trending_score DESC, discovered_at DESC; ErrInvalidInput on bad arguments.
func (s *Store) ListPendingTopics(ctx context.Context, channelID int64, limit int) ([]Topic, error) {
	if channelID <= 0 {
		return nil, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	rows, err := s.pool.Query(ctx, `
SELECT `+topicColumns+` FROM topics
WHERE channel_id = $1 AND status = 'DISCOVERED'
ORDER BY trending_score DESC, discovered_at DESC
LIMIT $2`, channelID, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list pending topics: %w", err)
	}
	defer rows.Close()

	var out []Topic
	for rows.Next() {
		t, err := scanTopic(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan pending topic: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate pending topics: %w", err)
	}
	return out, nil
}
