package discovery

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// wikipediaSelectedResponse models the OnThisDay "selected" feed.
//
// Pre-conditions: decoded from the Wikipedia REST feed only.
// Post-conditions: read-only value used to build RawCandidate values.
type wikipediaSelectedResponse struct {
	Selected []struct {
		Text  string `json:"text"`
		Year  int    `json:"year"`
		Years []struct {
			Text string `json:"text"`
			Year int    `json:"year"`
		} `json:"years"`
		Pages []struct {
			Title       string `json:"title"`
			Description string `json:"description"`
			Extract     string `json:"extract"`
			URL         string `json:"url"`
			ContentURLs struct {
				Desktop struct {
					Page string `json:"page"`
				} `json:"desktop"`
			} `json:"content_urls"`
		} `json:"pages"`
	} `json:"selected"`
}

// FetchHistory returns historical "On This Day" events for date.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil. A zero date selects
// f.now().UTC().
// Post-conditions: returns at most limit candidates (default
// DefaultHistoryFetchLimit) tagged SourceName "wikipedia-onthisday", each with
// a bracketed year title when the event year is known, a cleaned summary
// truncated to DefaultMaxSummaryRunes, a page or request SourceURL and
// PublishedAt at midnight UTC of the requested day. On upstream failure a
// wrapped ErrFeedUnavailable, ErrFeedPayloadTooLarge or ErrFeedDecode is
// returned.
func (f *Fetcher) FetchHistory(ctx context.Context, date time.Time, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	if date.IsZero() {
		date = f.now().UTC()
	}
	limit = resolveLimit(limit, DefaultHistoryFetchLimit)

	endpoint := fmt.Sprintf("%s/api/rest_v1/feed/onthisday/selected/%02d/%02d",
		strings.TrimRight(f.endpoints.WikipediaBaseURL, "/"),
		int(date.Month()), date.Day())

	var payload wikipediaSelectedResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, err
	}

	published := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, time.UTC)
	out := make([]RawCandidate, 0, limit)
	for _, ev := range payload.Selected {
		if len(out) >= limit {
			break
		}
		text := cleanText(ev.Text)
		if text == "" && len(ev.Years) > 0 {
			text = cleanText(ev.Years[0].Text)
		}
		if text == "" {
			continue
		}
		title := text
		if ev.Year != 0 {
			title = fmt.Sprintf("[%d] %s", ev.Year, text)
		}

		summary := ""
		sourceURL := ""
		if len(ev.Pages) > 0 {
			summary = cleanText(ev.Pages[0].Extract)
			sourceURL = strings.TrimSpace(ev.Pages[0].ContentURLs.Desktop.Page)
		}
		if summary == "" {
			summary = text
		}
		summary = truncateRunes(summary, DefaultMaxSummaryRunes)
		if sourceURL == "" {
			sourceURL = endpoint
		}

		out = append(out, RawCandidate{
			Niche:       NicheHistory,
			Title:       title,
			Summary:     summary,
			SourceURL:   sourceURL,
			SourceName:  "wikipedia-onthisday",
			PublishedAt: published,
		})
	}
	return out, nil
}
