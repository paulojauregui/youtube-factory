package broll

import "context"

// NoopFetcher satisfies stock B-roll candidate lookup when no external stock
// provider API keys (Pexels / Pixabay) are configured, enabling pure local GPU
// rendering without outbound stock-video API calls.
//
// Pre-conditions: construct with NewNoopFetcher.
// Post-conditions: FetchSceneCandidates returns an empty slice and nil error
// unless ctx is already cancelled.
type NoopFetcher struct{}

// NewNoopFetcher returns a stateless no-op stock B-roll fetcher.
//
// Pre-conditions: none.
// Post-conditions: returned pointer is non-nil and safe for concurrent use.
func NewNoopFetcher() *NoopFetcher {
	return &NoopFetcher{}
}

// FetchSceneCandidates honours context cancellation and otherwise returns no
// stock candidates without performing network or object-store I/O.
//
// Pre-conditions: ctx must be non-nil.
// Post-conditions: returns (nil, ctx.Err()) when ctx is done, else (nil, nil).
func (n *NoopFetcher) FetchSceneCandidates(ctx context.Context, _ ObjectStore, _ SceneFetchRequest) ([]StoredCandidate, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return nil, nil
}
