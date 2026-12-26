package discovery

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// nasaAPODResponse models the NASA APOD document.
//
// Pre-conditions: decoded from /planetary/apod only.
// Post-conditions: read-only value used to build RawCandidate values; it never
// carries the API key.
type nasaAPODResponse struct {
	Title       string `json:"title"`
	Explanation string `json:"explanation"`
	HDURL       string `json:"hdurl"`
	URL         string `json:"url"`
	Date        string `json:"date"`
	Copyright   string `json:"copyright"`
	MediaType   string `json:"media_type"`
}

// FetchScience returns science candidates from NASA APOD and arXiv.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// combining NASA APOD ("nasa-apod") and arXiv ("arxiv-atom") results. Partial
// success is resilient: if one source fails but the other yields at least one
// candidate, those candidates are returned with a nil error. An error is
// returned only when both sources fail or yield nothing, and no returned error
// ever contains the NASA API key.
func (f *Fetcher) FetchScience(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	apod, apodErr := f.fetchNASAPOD(ctx)
	arxiv, arxivErr := f.fetchFeed(ctx, f.endpoints.ArXivAtomURL, NicheScience, "arxiv-atom", limit)

	out := make([]RawCandidate, 0, limit)
	if apodErr == nil {
		out = append(out, apod...)
	}
	if arxivErr == nil {
		out = append(out, arxiv...)
	}
	if len(out) > limit {
		out = out[:limit]
	}
	if len(out) > 0 {
		return out, nil
	}
	if apodErr == nil {
		apodErr = fmt.Errorf("%w: nasa apod returned no candidates", ErrFeedUnavailable)
	}
	if arxivErr == nil {
		arxivErr = fmt.Errorf("%w: arxiv returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(apodErr, arxivErr)
}

// fetchNASAPOD retrieves the current Astronomy Picture of the Day.
//
// Pre-conditions: f must be non-nil, ctx must be non-nil.
// Post-conditions: returns zero or one candidate tagged "nasa-apod" with a
// "NASA APOD: " prefixed title; all errors are secret redacted.
func (f *Fetcher) fetchNASAPOD(ctx context.Context) ([]RawCandidate, error) {
	endpoint := fmt.Sprintf("%s/planetary/apod?api_key=%s",
		strings.TrimRight(f.endpoints.NASABaseURL, "/"),
		url.QueryEscape(f.nasaAPIKey))

	var payload nasaAPODResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, f.redactError(err)
	}
	title := cleanText(payload.Title)
	if title == "" {
		return nil, nil
	}
	summary := cleanText(payload.Explanation)
	if summary == "" {
		summary = title
	}
	summary = truncateRunes(summary, DefaultMaxSummaryRunes)

	sourceURL := firstNonEmpty(payload.HDURL, payload.URL)
	if sourceURL == "" {
		sourceURL = "https://apod.nasa.gov"
	}

	cand := RawCandidate{
		Niche:      NicheScience,
		Title:      "NASA APOD: " + title,
		Summary:    summary,
		SourceURL:  sourceURL,
		SourceName: "nasa-apod",
	}
	if t := parseDate(payload.Date, "2006-01-02", time.RFC3339); !t.IsZero() {
		cand.PublishedAt = t.UTC()
	}
	return []RawCandidate{cand}, nil
}
