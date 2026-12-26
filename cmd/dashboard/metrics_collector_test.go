package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// stubRunStateLister is a deterministic test double for RunStateLister.
type stubRunStateLister struct {
	mu     sync.Mutex
	counts map[db.RunState]int
	errs   map[db.RunState]error
	delay  time.Duration
	calls  atomic.Int64
}

func (s *stubRunStateLister) ListRunsByState(ctx context.Context, state db.RunState, limit int) ([]db.Run, error) {
	s.calls.Add(1)
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.errs[state]; err != nil {
		return nil, err
	}
	n := s.counts[state]
	if n > limit {
		n = limit
	}
	runs := make([]db.Run, n)
	for i := range runs {
		runs[i] = db.Run{WorkflowID: fmt.Sprintf("%s-%d", state, i), State: state}
	}
	return runs, nil
}

// stubGPUWorkerProber is a deterministic test double for GPUWorkerProber.
type stubGPUWorkerProber struct {
	mu    sync.Mutex
	up    bool
	err   error
	delay time.Duration
	calls atomic.Int64
}

func (s *stubGPUWorkerProber) IsGPUWorkerUp(ctx context.Context) (bool, error) {
	s.calls.Add(1)
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.up, s.err
}

// stubJSONFetcher serves in-memory JSON objects keyed by S3 object key.
type stubJSONFetcher struct {
	mu      sync.Mutex
	objects map[string][]byte
	calls   atomic.Int64
}

func (s *stubJSONFetcher) GetJSON(_ context.Context, key string, dst any) (s3store.ObjectMeta, error) {
	s.calls.Add(1)
	s.mu.Lock()
	raw, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		return s3store.ObjectMeta{}, s3store.ErrNotFound
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return s3store.ObjectMeta{}, err
	}
	return s3store.ObjectMeta{Key: key}, nil
}

// TestNewMetricsCollectorValidation verifies constructor contract enforcement
// and default timeout/limit fallbacks.
//
// Pre-conditions: none.
// Post-conditions: nil registry returns ErrDashboardInvalidConfig; zero timeout
// and run list limit resolve to documented package defaults.
func TestNewMetricsCollectorValidation(t *testing.T) {
	if _, err := NewMetricsCollector(MetricsCollectorConfig{}); !errors.Is(err, ErrDashboardInvalidConfig) {
		t.Fatalf("NewMetricsCollector(nil registry) err = %v, want ErrDashboardInvalidConfig", err)
	}

	c, err := NewMetricsCollector(MetricsCollectorConfig{Registry: metrics.NewRegistry()})
	if err != nil {
		t.Fatalf("NewMetricsCollector(valid) err = %v, want nil", err)
	}
	if c.timeout != DefaultMetricsRefreshTimeout {
		t.Fatalf("timeout = %v, want %v", c.timeout, DefaultMetricsRefreshTimeout)
	}
	if c.runListLimit != DefaultMetricsRunListLimit {
		t.Fatalf("runListLimit = %d, want %d", c.runListLimit, DefaultMetricsRunListLimit)
	}
}

// TestMetricsCollectorLiveScrape verifies GET /metrics refreshes live
// yt_factory_runs_by_state across all declared RunStates and
// yt_factory_gpu_worker_up via NewRouter, while skipping refresh on POST.
//
// Pre-conditions: stubRunStateLister and stubGPUWorkerProber are deterministic.
// Post-conditions: GET /metrics returns 200 with Prometheus 0.0.4 headers and
// updated live gauge series; POST returns 405 without querying backends.
func TestMetricsCollectorLiveScrape(t *testing.T) {
	reg := metrics.NewRegistry()
	runsStub := &stubRunStateLister{
		counts: map[db.RunState]int{
			db.RunStateAwaitingScriptGate:  2,
			db.RunStateReadyForVideoWindow: 4,
			db.RunStatePublished:           7,
			db.RunStateFailed:              1,
		},
	}
	gpuStub := &stubGPUWorkerProber{up: true}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	collector, err := NewMetricsCollector(MetricsCollectorConfig{
		Registry: reg,
		Runs:     runsStub,
		GPU:      gpuStub,
		Logger:   logger,
	})
	if err != nil {
		t.Fatalf("NewMetricsCollector: %v", err)
	}

	deps := newTestDeps(t, &stubDashboardBackend{}, nil)
	deps.Metrics = reg
	deps.MetricsHandler = collector.Handler()
	router, err := NewRouter(deps)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", MetricsRoute, rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain; version=0.0.4") {
		t.Fatalf("Content-Type = %q, want text/plain; version=0.0.4", ct)
	}

	body := rec.Body.String()
	for _, want := range []string{
		`yt_factory_runs_by_state{state="AWAITING_SCRIPT_GATE"} 2`,
		`yt_factory_runs_by_state{state="READY_FOR_VIDEO_WINDOW"} 4`,
		`yt_factory_runs_by_state{state="PUBLISHED"} 7`,
		`yt_factory_runs_by_state{state="FAILED"} 1`,
		`yt_factory_runs_by_state{state="DISCOVERING"} 0`,
		"yt_factory_gpu_worker_up 1\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("GET %s missing %q in body:\n%s", MetricsRoute, want, body)
		}
	}
	if got := runsStub.calls.Load(); got != int64(len(allRunStates)) {
		t.Fatalf("ListRunsByState calls = %d, want %d", got, len(allRunStates))
	}

	// Flip GPU worker down and update run counts; next scrape must reflect changes.
	gpuStub.mu.Lock()
	gpuStub.up = false
	gpuStub.mu.Unlock()
	runsStub.mu.Lock()
	runsStub.counts[db.RunStatePublished] = 9
	runsStub.mu.Unlock()

	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("second GET %s status = %d, want 200", MetricsRoute, rec2.Code)
	}
	body2 := rec2.Body.String()
	if !strings.Contains(body2, `yt_factory_runs_by_state{state="PUBLISHED"} 9`) {
		t.Fatalf("second scrape did not update PUBLISHED count:\n%s", body2)
	}
	if !strings.Contains(body2, "yt_factory_gpu_worker_up 0\n") {
		t.Fatalf("second scrape did not update gpu_worker_up to 0:\n%s", body2)
	}

	// POST must return 405 without triggering backend queries.
	callsBeforePost := runsStub.calls.Load() + gpuStub.calls.Load()
	postRec := httptest.NewRecorder()
	router.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, MetricsRoute, nil))
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST %s status = %d, want 405", MetricsRoute, postRec.Code)
	}
	if got := runsStub.calls.Load() + gpuStub.calls.Load(); got != callsBeforePost {
		t.Fatalf("POST %s triggered backend refresh (calls %d -> %d)", MetricsRoute, callsBeforePost, got)
	}
}

// TestMetricsCollectorBoundedTimeoutAndTransientErrors verifies /metrics stays
// fast and returns HTTP 200 when PostgreSQL or Temporal hangs or returns errors.
//
// Pre-conditions: timeout is set to 60ms while slow stubs delay 2s.
// Post-conditions: scrape finishes well under 1s with HTTP 200; transient
// Temporal failure sets gpu_worker_up to 0; partial DB failure preserves
// healthy state counts.
func TestMetricsCollectorBoundedTimeoutAndTransientErrors(t *testing.T) {
	t.Run("bounded_timeout", func(t *testing.T) {
		reg := metrics.NewRegistry()
		reg.SetGPUWorkerUp(true)
		collector, err := NewMetricsCollector(MetricsCollectorConfig{
			Registry: reg,
			Runs:     &stubRunStateLister{delay: 2 * time.Second},
			GPU:      &stubGPUWorkerProber{up: true, delay: 2 * time.Second},
			Timeout:  60 * time.Millisecond,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewMetricsCollector: %v", err)
		}

		start := time.Now()
		rec := httptest.NewRecorder()
		collector.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
		elapsed := time.Since(start)

		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s on timeout status = %d, want 200", MetricsRoute, rec.Code)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("GET %s took %v, want bounded near 60ms", MetricsRoute, elapsed)
		}
		if !strings.Contains(rec.Body.String(), "yt_factory_gpu_worker_up 0\n") {
			t.Fatalf("timed-out Temporal probe should set gpu_worker_up to 0:\n%s", rec.Body.String())
		}
	})

	t.Run("transient_backend_errors", func(t *testing.T) {
		reg := metrics.NewRegistry()
		reg.SetGPUWorkerUp(true)
		runsStub := &stubRunStateLister{
			counts: map[db.RunState]int{
				db.RunStatePublished: 5,
			},
			errs: map[db.RunState]error{
				db.RunStateFailed: errors.New("connection reset"),
			},
		}
		gpuStub := &stubGPUWorkerProber{err: errors.New("temporal unavailable")}

		collector, err := NewMetricsCollector(MetricsCollectorConfig{
			Registry: reg,
			Runs:     runsStub,
			GPU:      gpuStub,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewMetricsCollector: %v", err)
		}

		rec := httptest.NewRecorder()
		collector.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s on backend error status = %d, want 200", MetricsRoute, rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `yt_factory_runs_by_state{state="PUBLISHED"} 5`) {
			t.Fatalf("healthy state missing after partial DB error:\n%s", body)
		}
		if !strings.Contains(body, "yt_factory_gpu_worker_up 0\n") {
			t.Fatalf("Temporal error should set gpu_worker_up to 0:\n%s", body)
		}
	})
}

// TestDashboardBackendWERDeduplication verifies wer_report_v1.json parsing
// records yt_factory_aligner_wer_ratio exactly once per workflow ID even under
// concurrent page reloads.
//
// Pre-conditions: fake jsonFetcher serves valid WER JSON documents.
// Post-conditions: repeated/concurrent loads of wf-1 produce exactly 1
// observation (0.042); loading wf-2 increases count to 2; invalid/missing
// reports are ignored safely.
func TestDashboardBackendWERDeduplication(t *testing.T) {
	reg := metrics.NewRegistry()
	fetcher := &stubJSONFetcher{
		objects: map[string][]byte{
			"runs/wf-1/ml/aligner/wer_report_v1.json":   []byte(`{"wer": 0.042}`),
			"runs/wf-2/ml/aligner/wer_report_v1.json":   []byte(`{"wer": 0.12}`),
			"runs/wf-neg/ml/aligner/wer_report_v1.json": []byte(`{"wer": -0.5}`),
		},
	}

	backend := &dashboardBackend{
		s3:          fetcher,
		metrics:     reg,
		observedWER: make(map[string]struct{}),
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pct := backend.loadWERPercent(context.Background(), "wf-1")
			if pct == nil || *pct < 4.19 || *pct > 4.21 {
				t.Errorf("loadWERPercent(wf-1) = %v, want ~4.2", pct)
			}
		}()
	}
	wg.Wait()

	// Missing report and negative WER must not add observations.
	if pct := backend.loadWERPercent(context.Background(), "wf-missing"); pct != nil {
		t.Fatalf("loadWERPercent(wf-missing) = %v, want nil", pct)
	}
	_ = backend.loadWERPercent(context.Background(), "wf-neg")

	// Render via MetricsCollector handler to confirm end-to-end /metrics output.
	collector, err := NewMetricsCollector(MetricsCollectorConfig{Registry: reg})
	if err != nil {
		t.Fatalf("NewMetricsCollector: %v", err)
	}
	rec := httptest.NewRecorder()
	collector.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", MetricsRoute, rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "yt_factory_aligner_wer_ratio_count 1\n") {
		t.Fatalf("expected deduplicated WER count=1, got:\n%s", body)
	}
	if !strings.Contains(body, "yt_factory_aligner_wer_ratio_sum 0.042\n") {
		t.Fatalf("expected WER sum=0.042, got:\n%s", body)
	}

	// Second distinct workflow ID should increment observation count to 2.
	pct2 := backend.loadWERPercent(context.Background(), "wf-2")
	if pct2 == nil || *pct2 < 11.99 || *pct2 > 12.01 {
		t.Fatalf("loadWERPercent(wf-2) = %v, want ~12.0", pct2)
	}
	rec2 := httptest.NewRecorder()
	collector.Handler().ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if !strings.Contains(rec2.Body.String(), "yt_factory_aligner_wer_ratio_count 2\n") {
		t.Fatalf("expected WER count=2 after second workflow, got:\n%s", rec2.Body.String())
	}
}

// TestDashboardBackendIsGPUWorkerUpNilClient verifies IsGPUWorkerUp fails
// closed without panicking when the Temporal client is unconfigured.
//
// Pre-conditions: none.
// Post-conditions: returns (false, non-nil error).
func TestDashboardBackendIsGPUWorkerUpNilClient(t *testing.T) {
	b := &dashboardBackend{}
	up, err := b.IsGPUWorkerUp(context.Background())
	if up || err == nil {
		t.Fatalf("IsGPUWorkerUp(nil tc) = (%v, %v), want (false, non-nil error)", up, err)
	}
}
