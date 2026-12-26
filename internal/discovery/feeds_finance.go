package discovery

import (
	"context"
	"errors"
	"fmt"
)

// FetchStockMarket returns market news candidates from unauthenticated RSS
// feeds (CNBC Finance primary, SEC Press Releases fallback).
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// from Endpoints.StockMarketPrimaryRSSURL tagged "cnbc-finance-rss", or from
// Endpoints.StockMarketFallbackRSSURL tagged "sec-press-releases-rss" when the
// primary feed errors or yields nothing usable. A joined error is returned only
// when both sources fail.
func (f *Fetcher) FetchStockMarket(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	candidates, primaryErr := f.fetchFeed(ctx, f.endpoints.StockMarketPrimaryRSSURL, NicheStockMarket, "cnbc-finance-rss", limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.StockMarketFallbackRSSURL, NicheStockMarket, "sec-press-releases-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: stock market primary feed returned no candidates", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: stock market fallback feed returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}
