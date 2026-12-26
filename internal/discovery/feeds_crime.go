package discovery

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// FetchTrueCrime returns true-crime and justice prosecution candidates from
// unauthenticated RSS feeds (DOJ Press Releases primary, Law & Crime fallback).
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default
// DefaultTrueCrimeFetchLimit) from Endpoints.TrueCrimePrimaryRSSURL tagged
// "doj-news-rss" with HTML-stripped summaries; when the primary feed fails or
// yields nothing and Endpoints.TrueCrimeFallbackRSSURL is configured, that feed
// is parsed and tagged "true-crime-rss". A joined error is returned when both
// fail.
func (f *Fetcher) FetchTrueCrime(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultTrueCrimeFetchLimit)

	candidates, primaryErr := f.fetchFeed(ctx, f.endpoints.TrueCrimePrimaryRSSURL, NicheTrueCrime, "doj-news-rss", limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	if strings.TrimSpace(f.endpoints.TrueCrimeFallbackRSSURL) != "" {
		fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.TrueCrimeFallbackRSSURL, NicheTrueCrime, "true-crime-rss", limit)
		if fallbackErr == nil && len(fallback) > 0 {
			return fallback, nil
		}
		if primaryErr == nil {
			primaryErr = fmt.Errorf("%w: true crime primary feed returned no candidates", ErrFeedUnavailable)
		}
		if fallbackErr == nil {
			fallbackErr = fmt.Errorf("%w: true crime fallback feed returned no candidates", ErrFeedUnavailable)
		}
		return nil, errors.Join(primaryErr, fallbackErr)
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: true crime primary feed returned no candidates", ErrFeedUnavailable)
	}
	return nil, primaryErr
}
