package discovery

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// hnItem models a Hacker News Firebase item.
//
// Pre-conditions: decoded from /v0/item/<id>.json only.
// Post-conditions: read-only value used to build RawCandidate values.
type hnItem struct {
	ID          int64    `json:"id"`
	Title       string   `json:"title"`
	URL         string   `json:"url"`
	Score       int      `json:"score"`
	Descendants int      `json:"descendants"`
	Time        int64    `json:"time"`
	Deleted     bool     `json:"deleted"`
	Dead        bool     `json:"dead"`
	Type        string   `json:"type"`
	Text        string   `json:"text"`
	Parents     []int64  `json:"parents"`
	Kids        []int64  `json:"kids"`
	Parts       []int64  `json:"parts"`
	By          string   `json:"by"`
	Tags        []string `json:"tags"`
}

// FetchTechNews returns trending technology stories.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// from Hacker News tagged "hackernews" with engagement populated, or from the
// TechCrunch RSS fallback tagged "techcrunch-rss". Blank or deleted items are
// skipped; when every Hacker News item fails the TechCrunch fallback runs, and
// if it fails too a joined error combining both causes is returned. Messages
// never contain credentials.
func (f *Fetcher) FetchTechNews(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	candidates, primaryErr := f.fetchHackerNews(ctx, limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.TechCrunchRSSURL, NicheTechNews, "techcrunch-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: hackernews returned no candidates", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: techcrunch returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}

// fetchHackerNews retrieves the top limit stories from the Hacker News API.
//
// Pre-conditions: f must be non-nil, limit > 0, ctx must be non-nil.
// Post-conditions: returns candidates tagged "hackernews" in feed order with
// Upvotes, Comments and HasEngagement set; blank titles and deleted/missing
// items are skipped. Errors only when the top-stories list fails or every item
// request failed.
func (f *Fetcher) fetchHackerNews(ctx context.Context, limit int) ([]RawCandidate, error) {
	base := strings.TrimRight(f.endpoints.HackerNewsBaseURL, "/")
	var ids []int64
	if err := f.doJSON(ctx, base+"/v0/topstories.json", &ids); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: hackernews returned no story ids", ErrFeedUnavailable)
	}
	if len(ids) > limit {
		ids = ids[:limit]
	}

	out := make([]RawCandidate, 0, len(ids))
	itemFailures := 0
	for _, id := range ids {
		var item hnItem
		if err := f.doJSON(ctx, fmt.Sprintf("%s/v0/item/%d.json", base, id), &item); err != nil {
			itemFailures++
			continue
		}
		title := cleanText(item.Title)
		if title == "" || item.Deleted || item.Dead {
			continue
		}
		sourceURL := strings.TrimSpace(item.URL)
		if sourceURL == "" {
			sourceURL = fmt.Sprintf("%s/item?id=%d", strings.TrimRight(f.endpoints.HackerNewsItemWebBaseURL, "/"), id)
		}
		cand := RawCandidate{
			Niche:         NicheTechNews,
			Title:         title,
			Summary:       cleanText(fmt.Sprintf("Hacker News trending story (%d points, %d comments): %s", item.Score, item.Descendants, title)),
			SourceURL:     sourceURL,
			SourceName:    "hackernews",
			Upvotes:       item.Score,
			Comments:      item.Descendants,
			HasEngagement: true,
		}
		if item.Time > 0 {
			cand.PublishedAt = time.Unix(item.Time, 0).UTC()
		}
		out = append(out, cand)
	}
	if len(out) == 0 && itemFailures > 0 {
		return nil, fmt.Errorf("%w: hackernews items unavailable", ErrFeedUnavailable)
	}
	return out, nil
}
