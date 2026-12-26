package discovery

import (
	"context"
	"errors"
	"fmt"
)

// FetchCelebrity returns celebrity news candidates.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// from the TMZ RSS feed tagged "tmz-rss", or from the Google Trends RSS
// fallback tagged "google-trends-rss" when TMZ errors or yields nothing. A
// joined error is returned only when both sources fail.
func (f *Fetcher) FetchCelebrity(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	candidates, primaryErr := f.fetchFeed(ctx, f.endpoints.TMZRSSURL, NicheCelebrity, "tmz-rss", limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.GoogleTrendsRSSURL, NicheCelebrity, "google-trends-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: tmz returned no candidates", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: google trends returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}
