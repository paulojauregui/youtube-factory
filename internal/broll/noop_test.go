package broll

import (
	"context"
	"errors"
	"testing"
)

// TestNoopFetcher verifies pure-GPU disabled B-roll mode and context cancellation.
//
// Pre-conditions: none.
// Post-conditions: live context returns empty slice and nil error; cancelled
// context propagates context.Canceled.
func TestNoopFetcher(t *testing.T) {
	t.Parallel()
	f := NewNoopFetcher()
	cands, err := f.FetchSceneCandidates(context.Background(), nil, SceneFetchRequest{
		WorkflowID:  "wf-1",
		SceneNumber: 1,
		Query:       "gpu datacenter",
		Count:       2,
	})
	if err != nil || len(cands) != 0 {
		t.Fatalf("FetchSceneCandidates = (%v, %v), want (empty, nil)", cands, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.FetchSceneCandidates(ctx, nil, SceneFetchRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled FetchSceneCandidates err = %v, want context.Canceled", err)
	}
}
