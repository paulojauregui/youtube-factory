package discovery

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// congressResponse models the Congress.gov /v3/bill listing.
//
// Pre-conditions: decoded from the Congress.gov REST API only.
// Post-conditions: read-only value used to build RawCandidate values; it never
// carries the API key.
type congressResponse struct {
	Bills []struct {
		Title        string `json:"title"`
		Type         string `json:"type"`
		Number       string `json:"number"`
		URL          string `json:"url"`
		UpdateDate   string `json:"updateDate"`
		LatestAction struct {
			Text       string `json:"text"`
			ActionDate string `json:"actionDate"`
		} `json:"latestAction"`
	} `json:"bills"`
}

// FetchPoliticsLaws returns legislative candidates.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: when a CongressAPIKey is configured the Congress.gov REST
// API is queried first (candidates tagged "congress-gov"); otherwise, or when
// it errors or yields nothing, the GovInfo bills RSS feed is used and tagged
// "govinfo-bills-rss". Returns at most limit candidates (default
// DefaultFetchLimit). No returned error, message or wrapped cause ever contains
// the Congress API key.
func (f *Fetcher) FetchPoliticsLaws(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	var primaryErr error
	if strings.TrimSpace(f.congressAPIKey) != "" {
		candidates, err := f.fetchCongressBills(ctx, limit)
		if err == nil && len(candidates) > 0 {
			return candidates, nil
		}
		primaryErr = err
		if primaryErr == nil {
			primaryErr = fmt.Errorf("%w: congress.gov returned no candidates", ErrFeedUnavailable)
		}
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.GovInfoBillsRSSURL, NichePoliticsLaws, "govinfo-bills-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: congress api key not configured", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: govinfo returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}

// fetchCongressBills queries the Congress.gov bill listing.
//
// Pre-conditions: f must be non-nil, f.congressAPIKey must be non-blank,
// limit > 0 and ctx must be non-nil.
// Post-conditions: returns at most limit candidates tagged "congress-gov";
// every error is returned via the redacting wrapper so the configured API key
// can never appear in the message.
func (f *Fetcher) fetchCongressBills(ctx context.Context, limit int) ([]RawCandidate, error) {
	endpoint := fmt.Sprintf("%s/v3/bill?api_key=%s&limit=%d&format=json",
		strings.TrimRight(f.endpoints.CongressBaseURL, "/"),
		url.QueryEscape(f.congressAPIKey), limit)

	var payload congressResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, f.redactError(err)
	}

	out := make([]RawCandidate, 0, limit)
	for _, b := range payload.Bills {
		if len(out) >= limit {
			break
		}
		title := strings.TrimSpace(b.Title)
		if title == "" {
			continue
		}
		if bt := strings.TrimSpace(b.Type); bt != "" {
			if num := strings.TrimSpace(b.Number); num != "" {
				title = strings.TrimSpace(fmt.Sprintf("%s %s: %s", bt, num, title))
			} else {
				title = strings.TrimSpace(fmt.Sprintf("%s: %s", bt, title))
			}
		} else if num := strings.TrimSpace(b.Number); num != "" {
			title = strings.TrimSpace(fmt.Sprintf("%s: %s", num, title))
		}

		actionText := cleanText(b.LatestAction.Text)
		var summary string
		if actionText != "" {
			summary = truncateRunes("Latest Action: "+actionText, DefaultMaxSummaryRunes)
		} else {
			summary = truncateRunes(title, DefaultMaxSummaryRunes)
		}

		sourceURL := strings.TrimSpace(b.URL)
		if sourceURL == "" {
			sourceURL = "https://www.congress.gov"
		}

		cand := RawCandidate{
			Niche:      NichePoliticsLaws,
			Title:      title,
			Summary:    summary,
			SourceURL:  sourceURL,
			SourceName: "congress-gov",
		}
		if t := parseDate(b.LatestAction.ActionDate, "2006-01-02"); !t.IsZero() {
			cand.PublishedAt = t.UTC()
		} else if t := parseDate(b.UpdateDate, "2006-01-02", time.RFC3339); !t.IsZero() {
			cand.PublishedAt = t.UTC()
		}
		out = append(out, cand)
	}
	return out, nil
}
