package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"

	"github.com/paulojauregui/youtube-factory/internal/discovery"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

// stubClock returns predetermined timestamps on consecutive calls so activity
// duration histograms are tested deterministically.
type stubClock struct {
	mu    sync.Mutex
	times []time.Time
	idx   int
}

func (c *stubClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.times) == 0 {
		return time.Unix(0, 0).UTC()
	}
	if c.idx >= len(c.times) {
		return c.times[len(c.times)-1]
	}
	t := c.times[c.idx]
	c.idx++
	return t
}

// TestNewMetricsWorkerInterceptorValidation asserts nil registries are rejected.
//
// Pre-conditions: none.
// Post-conditions: returns nil interceptor and ErrCPUWorkerInvalidConfig.
func TestNewMetricsWorkerInterceptorValidation(t *testing.T) {
	mi, err := NewMetricsWorkerInterceptor(nil)
	if !errors.Is(err, ErrCPUWorkerInvalidConfig) {
		t.Fatalf("NewMetricsWorkerInterceptor(nil) err = %v, want ErrCPUWorkerInvalidConfig", err)
	}
	if mi != nil {
		t.Fatalf("NewMetricsWorkerInterceptor(nil) = %v, want nil", mi)
	}
}

// TestMetricsWorkerInterceptorAndHealthServerMetrics exercises the Temporal
// WorkerInterceptor inside a real Temporal TestActivityEnvironment and verifies
// recorded stage durations and sanitized discovery error counters are served on
// GET /metrics from NewHealthServer.
//
// Pre-conditions: Temporal testsuite.WorkflowTestSuite is available in memory.
// Post-conditions:
//   - Activity execution durations appear in yt_factory_stage_duration_seconds.
//   - DiscoverTopicActivity failures increment yt_factory_discovery_errors_total
//     with sanitized channel/source labels and zero credential leakage.
//   - GET /metrics on NewHealthServer returns HTTP 200 with Content-Type
//     containing text/plain; version=0.0.4; POST returns 405.
func TestMetricsWorkerInterceptorAndHealthServerMetrics(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := &stubClock{
		times: []time.Time{
			// GenerateScriptActivity: 1.5s
			base, base.Add(1500 * time.Millisecond),
			// DiscoverTopicActivity #1 (URL with credentials): 2.0s
			base, base.Add(2 * time.Second),
			// DiscoverTopicActivity #2 (known provider NASA APOD): 0.5s
			base, base.Add(500 * time.Millisecond),
			// DiscoverTopicActivity #3 (arbitrary secret text): 0.25s
			base, base.Add(250 * time.Millisecond),
		},
	}

	reg := metrics.NewRegistry()
	mi, err := NewMetricsWorkerInterceptor(reg, WithMetricsClock(clock.Now))
	if err != nil {
		t.Fatalf("NewMetricsWorkerInterceptor: %v", err)
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.SetWorkerOptions(worker.Options{
		Interceptors: []interceptor.WorkerInterceptor{mi},
	})

	genScript := func(_ context.Context, topic string) (string, error) {
		return "script:" + topic, nil
	}
	discoverWithErr := func(_ context.Context, in workflows.DiscoverTopicInput) (workflows.DiscoverTopicOutput, error) {
		switch in.ChannelID {
		case 42:
			return workflows.DiscoverTopicOutput{}, fmt.Errorf(
				"workflows: discover topic for channel %d: %w: status 503 for https://secretuser:secretpass@feeds.example.com/private/rss?api_key=TOPSECRET123",
				in.ChannelID,
				discovery.ErrFeedUnavailable,
			)
		case 7:
			return workflows.DiscoverTopicOutput{}, fmt.Errorf(
				"workflows: discover topic for channel %d: %w: nasa apod returned no candidates",
				in.ChannelID,
				discovery.ErrFeedUnavailable,
			)
		default:
			return workflows.DiscoverTopicOutput{}, fmt.Errorf(
				"workflows: discover topic for channel %d: upstream rejected Authorization: Bearer sk-live-secret-999",
				in.ChannelID,
			)
		}
	}

	env.RegisterActivityWithOptions(genScript, activity.RegisterOptions{Name: "GenerateScriptActivity"})
	env.RegisterActivityWithOptions(discoverWithErr, activity.RegisterOptions{Name: "DiscoverTopicActivity"})

	if _, err := env.ExecuteActivity("GenerateScriptActivity", "rome"); err != nil {
		t.Fatalf("ExecuteActivity(GenerateScriptActivity) err = %v, want nil", err)
	}
	if _, err := env.ExecuteActivity("DiscoverTopicActivity", workflows.DiscoverTopicInput{ChannelID: 42, Niche: "tech-news"}); err == nil {
		t.Fatalf("ExecuteActivity(DiscoverTopicActivity, 42) err = nil, want non-nil")
	}
	if _, err := env.ExecuteActivity("DiscoverTopicActivity", workflows.DiscoverTopicInput{ChannelID: 7, Niche: "science"}); err == nil {
		t.Fatalf("ExecuteActivity(DiscoverTopicActivity, 7) err = nil, want non-nil")
	}
	if _, err := env.ExecuteActivity("DiscoverTopicActivity", workflows.DiscoverTopicInput{ChannelID: 9, Niche: "history"}); err == nil {
		t.Fatalf("ExecuteActivity(DiscoverTopicActivity, 9) err = nil, want non-nil")
	}

	srv, err := NewHealthServer("127.0.0.1:0", newTestProbe(t, false), reg)
	if err != nil {
		t.Fatalf("NewHealthServer: %v", err)
	}

	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", MetricsRoute, rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain; version=0.0.4") {
		t.Fatalf("GET %s Content-Type = %q, want text/plain; version=0.0.4", MetricsRoute, ct)
	}

	body := rec.Body.String()
	for _, want := range []string{
		"# HELP yt_factory_stage_duration_seconds ",
		"# TYPE yt_factory_stage_duration_seconds histogram",
		`yt_factory_stage_duration_seconds_count{stage="GenerateScriptActivity"} 1`,
		`yt_factory_stage_duration_seconds_sum{stage="GenerateScriptActivity"} 1.5`,
		`yt_factory_stage_duration_seconds_count{stage="DiscoverTopicActivity"} 3`,
		`yt_factory_stage_duration_seconds_sum{stage="DiscoverTopicActivity"} 2.75`,
		`yt_factory_discovery_errors_total{channel="channel-42",source="feeds.example.com"} 1`,
		`yt_factory_discovery_errors_total{channel="channel-7",source="nasa_apod"} 1`,
		`yt_factory_discovery_errors_total{channel="channel-9",source="unknown"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("GET %s missing %q in body:\n%s", MetricsRoute, want, body)
		}
	}

	for _, forbidden := range []string{
		"secretuser",
		"secretpass",
		"TOPSECRET123",
		"sk-live-secret-999",
		"/private/rss",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("GET %s leaked sensitive token %q in body:\n%s", MetricsRoute, forbidden, body)
		}
	}

	// Non-GET/HEAD must return 405 Method Not Allowed.
	postRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, MetricsRoute, nil))
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST %s status = %d, want 405", MetricsRoute, postRec.Code)
	}

	// Verify 2-arg NewHealthServer still serves GET /metrics with a default registry.
	defaultSrv, err := NewHealthServer("127.0.0.1:0", newTestProbe(t, false))
	if err != nil {
		t.Fatalf("NewHealthServer(default): %v", err)
	}
	defRec := httptest.NewRecorder()
	defaultSrv.Handler.ServeHTTP(defRec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if defRec.Code != http.StatusOK {
		t.Fatalf("GET %s (default registry) status = %d, want 200", MetricsRoute, defRec.Code)
	}
	if ct := defRec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain; version=0.0.4") {
		t.Fatalf("GET %s (default registry) Content-Type = %q, want text/plain; version=0.0.4", MetricsRoute, ct)
	}
}

// TestNewHealthServerMetricsOverTCP verifies GET /metrics over a real loopback
// listener alongside /healthz and /ready.
//
// Pre-conditions: loopback interface is available.
// Post-conditions: GET /metrics returns HTTP 200 with Prometheus 0.0.4 text.
func TestNewHealthServerMetricsOverTCP(t *testing.T) {
	ln := mustListen(t)
	reg := metrics.NewRegistry()
	reg.ObserveStageDuration("CompositeShortActivity", 12.5)

	srv, err := NewHealthServer(ln.Addr().String(), newTestProbe(t, false), reg)
	if err != nil {
		t.Fatalf("NewHealthServer: %v", err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	addr := ln.Addr().String()
	waitFor(t, testTimeout, func() bool { return portOpen(addr) }, "health server to accept connections")

	resp, err := http.Get("http://" + addr + MetricsRoute)
	if err != nil {
		t.Fatalf("GET %s: %v", MetricsRoute, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s body: %v", MetricsRoute, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", MetricsRoute, resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/plain; version=0.0.4") {
		t.Fatalf("GET %s Content-Type = %q, want text/plain; version=0.0.4", MetricsRoute, ct)
	}
	if !strings.Contains(string(raw), `yt_factory_stage_duration_seconds_count{stage="CompositeShortActivity"} 1`) {
		t.Fatalf("GET %s missing CompositeShortActivity duration:\n%s", MetricsRoute, string(raw))
	}

	_ = srv.Close()
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve err = %v, want nil or http.ErrServerClosed", err)
	}
}

// TestParseDiscoveryErrorEdgeCases verifies channel and source extraction across
// error shapes, sentinel errors, and input fallbacks.
//
// Pre-conditions: none.
// Post-conditions: every case returns the exact sanitized (channel, source) pair.
func TestParseDiscoveryErrorEdgeCases(t *testing.T) {
	cases := []struct {
		name        string
		in          *interceptor.ExecuteActivityInput
		err         error
		wantChannel string
		wantSource  string
	}{
		{
			name:        "channel_from_error_and_arxiv_source",
			err:         fmt.Errorf("workflows: discover topic for channel 15: %w: arxiv returned no candidates", discovery.ErrFeedUnavailable),
			wantChannel: "channel-15",
			wantSource:  "arxiv",
		},
		{
			name:        "channel_slug_from_error_and_decode_sentinel",
			err:         fmt.Errorf("channel=history: %w: malformed xml", discovery.ErrFeedDecode),
			wantChannel: "history",
			wantSource:  "feed_decode",
		},
		{
			name:        "pointer_input_and_no_topics_sentinel",
			in:          &interceptor.ExecuteActivityInput{Args: []any{&workflows.DiscoverTopicInput{ChannelID: 3, Niche: "science"}}},
			err:         discovery.ErrNoTopicsFound,
			wantChannel: "channel-3",
			wantSource:  "no_topics",
		},
		{
			name:        "zero_channel_id_falls_back_to_niche_and_payload_limit",
			in:          &interceptor.ExecuteActivityInput{Args: []any{workflows.DiscoverTopicInput{Niche: "true-crime"}}},
			err:         fmt.Errorf("%w: limit 4194304 bytes", discovery.ErrFeedPayloadTooLarge),
			wantChannel: "true-crime",
			wantSource:  "feed_payload_too_large",
		},
		{
			name:        "congress_source_with_no_channel_defaults_unknown",
			err:         fmt.Errorf("%w: congress api key not configured", discovery.ErrFeedUnavailable),
			wantChannel: "unknown",
			wantSource:  "congress",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotCh, gotSrc := parseDiscoveryError(tc.in, tc.err)
			if gotCh != tc.wantChannel || gotSrc != tc.wantSource {
				t.Fatalf("parseDiscoveryError = (%q, %q), want (%q, %q)", gotCh, gotSrc, tc.wantChannel, tc.wantSource)
			}
		})
	}
}
