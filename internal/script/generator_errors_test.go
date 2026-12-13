package script

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// countingServer starts an httptest server that always replies with body/statusCode.
// Pre-conditions: body is a raw payload; statusCode is the HTTP status to reply with.
// Post-conditions: every served request increments the returned counter; server closes on cleanup.
func countingServer(t *testing.T, statusCode int, body string) (*httptest.Server, *int64) {
	t.Helper()
	var count int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt64(&count, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &count
}

// validRequest builds a minimal well-formed request.
// Pre-conditions: none. Post-conditions: non-blank Topic/Summary and a supported Niche.
func validRequest() GenerateRequest {
	return GenerateRequest{Topic: "five facts about the ocean", Summary: "a short summary", Niche: genTestNiche}
}

// TestGeneratorUpstreamAndEmptyErrors asserts fail-fast behaviour for upstream faults.
// Pre-conditions: none; each case builds its own httptest server.
// Post-conditions: non-2xx, empty response and oversized payload each cost exactly one request.
func TestGeneratorUpstreamAndEmptyErrors(t *testing.T) {
	for _, status := range []int{http.StatusInternalServerError, http.StatusTooManyRequests} {
		srv, count := countingServer(t, status, `{"error":"upstream boom"}`)
		g, err := NewGenerator(config.VLLMConfig{URL: srv.URL, Model: "m"},
			WithAPIKey("super-secret-api-key"), WithMaxRepairAttempts(3))
		if err != nil {
			t.Fatalf("NewGenerator: %v", err)
		}
		_, err = g.Generate(context.Background(), validRequest())
		if !errors.Is(err, ErrUpstreamStatus) {
			t.Fatalf("status %d: want ErrUpstreamStatus, got %v", status, err)
		}
		var upErr *UpstreamError
		if !errors.As(err, &upErr) {
			t.Fatalf("status %d: want *UpstreamError, got %v", status, err)
		}
		if upErr.StatusCode != status {
			t.Fatalf("status %d: StatusCode = %d", status, upErr.StatusCode)
		}
		if strings.Contains(err.Error(), "super-secret-api-key") {
			t.Fatalf("status %d: error leaks api key: %v", status, err)
		}
		if got := atomic.LoadInt64(count); got != 1 {
			t.Fatalf("status %d: requests = %d, want 1 (no retries)", status, got)
		}
	}

	for _, tc := range []struct{ name, body string }{
		{"empty choices", `{"choices":[]}`},
		{"blank content", string(wrapVLLMContent(t, "   "))},
	} {
		srv, count := countingServer(t, http.StatusOK, tc.body)
		g, err := NewGenerator(config.VLLMConfig{URL: srv.URL, Model: "m"}, WithMaxRepairAttempts(3))
		if err != nil {
			t.Fatalf("NewGenerator: %v", err)
		}
		if _, err = g.Generate(context.Background(), validRequest()); !errors.Is(err, ErrEmptyResponse) {
			t.Fatalf("%s: want ErrEmptyResponse, got %v", tc.name, err)
		}
		if got := atomic.LoadInt64(count); got != 1 {
			t.Fatalf("%s: requests = %d, want 1 (no retries)", tc.name, got)
		}
	}

	srv, count := countingServer(t, http.StatusOK, string(wrapVLLMContent(t, strings.Repeat("x", 4096))))
	g, err := NewGenerator(config.VLLMConfig{URL: srv.URL, Model: "m"}, WithMaxResponseBytes(64))
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}
	if _, err = g.Generate(context.Background(), validRequest()); err == nil {
		t.Fatal("oversized response: expected error, got nil")
	}
	if got := atomic.LoadInt64(count); got != 1 {
		t.Fatalf("oversized response: requests = %d, want 1 (no retries)", got)
	}
}

// TestGeneratorInputValidationAndCancel asserts local checks precede any HTTP call.
// Pre-conditions: an httptest server is started but must never be reached.
// Post-conditions: bad inputs yield ErrInvalidInput/ErrUnsupportedNiche; cancellation yields context.Canceled.
func TestGeneratorInputValidationAndCancel(t *testing.T) {
	srv, count := countingServer(t, http.StatusOK, string(wrapVLLMContent(t, "irrelevant")))
	g, err := NewGenerator(config.VLLMConfig{URL: srv.URL, Model: "m"})
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}

	var nilGen *Generator
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"nil generator", run(t, nilGen, context.Background(), validRequest())},
		{"nil context", run(t, g, nil, validRequest())},
		{"blank topic", run(t, g, context.Background(), GenerateRequest{Topic: "   ", Summary: "a short summary", Niche: genTestNiche})},
		{"blank summary", run(t, g, context.Background(), GenerateRequest{Topic: "five facts about the ocean", Summary: " ", Niche: genTestNiche})},
	} {
		if tc.err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	unknown := validRequest()
	unknown.Niche = "niche-that-does-not-exist"
	if err := run(t, g, context.Background(), unknown); !errors.Is(err, ErrUnsupportedNiche) {
		t.Fatalf("unknown niche: want ErrUnsupportedNiche, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := run(t, g, ctx, validRequest()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled ctx: want context.Canceled, got %v", err)
	}

	if got := atomic.LoadInt64(count); got != 0 {
		t.Fatalf("validation and cancel cases: requests = %d, want 0", got)
	}
}

// run invokes Generate, converting a nil-receiver panic into an error.
// Pre-conditions: g may be nil; ctx and req are forwarded unchanged.
// Post-conditions: returns the generator error, or nil on success.
func run(t *testing.T, g *Generator, ctx context.Context, req GenerateRequest) (err error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	_, err = g.Generate(ctx, req)
	return err
}

// TestGeneratorConcurrent exercises concurrent Generate calls on one Generator.
// Pre-conditions: the server always returns a valid 5-scene / 6-second script.
// Post-conditions: all 8 goroutines succeed and every script totals 30 seconds.
func TestGeneratorConcurrent(t *testing.T) {
	raw, err := json.Marshal(newSchemaTestScript(5, 6))
	if err != nil {
		t.Fatalf("marshal script: %v", err)
	}
	srv, _ := countingServer(t, http.StatusOK, string(wrapVLLMContent(t, string(raw))))
	g, err := NewGenerator(config.VLLMConfig{URL: srv.URL, Model: "m"})
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}

	const workers = 8
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, gerr := g.Generate(context.Background(), validRequest())
			switch {
			case gerr != nil:
			case got == nil:
				gerr = errors.New("nil script")
			case got.TotalDurationSec() != 30:
				gerr = fmt.Errorf("TotalDurationSec() = %d, want 30", got.TotalDurationSec())
			}
			errs <- gerr
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Generate: %v", err)
		}
	}
}
