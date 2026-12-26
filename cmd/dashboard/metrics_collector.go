package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
)

// Default refresh bounds for live dashboard Prometheus scraping.
//
// Pre-conditions: none; compile-time constants.
// Post-conditions:
//   - DefaultMetricsRefreshTimeout is strictly positive and bounds every
//     per-scrape refresh so /metrics never stalls Prometheus scrapes.
//   - DefaultMetricsRunListLimit is strictly positive and caps per-state run
//     enumeration via db.Store.ListRunsByState (db.Store does not expose a
//     COUNT(*) query).
const (
	DefaultMetricsRefreshTimeout = 2 * time.Second
	DefaultMetricsRunListLimit   = 10000
)

// allRunStates lists every declared db.RunState in deterministic order so
// yt_factory_runs_by_state exposes a complete lifecycle breakdown.
//
// Pre-conditions: none; read-only after package initialization.
// Post-conditions: contains all 15 RunState constants declared in internal/db.
var allRunStates = []db.RunState{
	db.RunStateDiscovering,
	db.RunStateScripting,
	db.RunStatePreProd,
	db.RunStateAwaitingScriptGate,
	db.RunStateReadyForVideoWindow,
	db.RunStateRenderingVideo,
	db.RunStateCompositing,
	db.RunStateAwaitingFinalReview,
	db.RunStateQuotaDeferred,
	db.RunStateUploading,
	db.RunStatePublished,
	db.RunStatePublishedManual,
	db.RunStateRejected,
	db.RunStateExpiredUnreviewed,
	db.RunStateFailed,
}

// RunStateLister enumerates persisted workflow runs in a single lifecycle state.
//
// Pre-conditions: implementations must honour ctx cancellation and deadlines
// and be safe for concurrent use by multiple goroutines.
// Post-conditions: returns up to limit runs currently in state, or a non-nil
// error on storage failure.
type RunStateLister interface {
	ListRunsByState(ctx context.Context, state db.RunState, limit int) ([]db.Run, error)
}

// GPUWorkerProber reports whether the GPU Temporal task queue has at least one
// active activity poller.
//
// Pre-conditions: implementations must honour ctx cancellation and deadlines
// and be safe for concurrent use by multiple goroutines.
// Post-conditions: returns (true, nil) when at least one GPU worker poller is
// active, (false, nil) when none are active, or (false, err) when Temporal
// cannot be queried.
type GPUWorkerProber interface {
	IsGPUWorkerUp(ctx context.Context) (bool, error)
}

// Compile-time assertions confirming dashboardBackend satisfies both live
// metrics collector collaborator contracts.
var (
	_ RunStateLister  = (*dashboardBackend)(nil)
	_ GPUWorkerProber = (*dashboardBackend)(nil)
)

// MetricsCollectorConfig configures a live Prometheus MetricsCollector.
//
// Pre-conditions: Registry must be non-nil; Runs, GPU, and Logger are optional
// (nil skips that refresh source or suppresses warning logs). Timeout <= 0
// defaults to DefaultMetricsRefreshTimeout; RunListLimit <= 0 defaults to
// DefaultMetricsRunListLimit.
// Post-conditions: value type safe to pass to NewMetricsCollector without
// transferring ownership of any referenced collaborator.
type MetricsCollectorConfig struct {
	Registry     *metrics.Registry
	Runs         RunStateLister
	GPU          GPUWorkerProber
	Timeout      time.Duration
	RunListLimit int
	Logger       *slog.Logger
}

// MetricsCollector refreshes live database and Temporal gauges into a
// metrics.Registry on each Prometheus scrape with a bounded timeout.
//
// Pre-conditions: construct with NewMetricsCollector; a zero-value instance is
// not valid for use.
// Post-conditions: safe for concurrent use across HTTP scrape requests;
// transient backend errors or timeouts are logged and never cause /metrics to
// hang or return a non-200 status on GET/HEAD.
type MetricsCollector struct {
	reg          *metrics.Registry
	runs         RunStateLister
	gpu          GPUWorkerProber
	timeout      time.Duration
	runListLimit int
	logger       *slog.Logger
}

// NewMetricsCollector constructs a validated MetricsCollector from cfg.
//
// Pre-conditions: cfg.Registry must be non-nil.
// Post-conditions: returns a non-nil *MetricsCollector with positive Timeout
// and RunListLimit, or a wrapped ErrDashboardInvalidConfig when cfg.Registry
// is nil.
func NewMetricsCollector(cfg MetricsCollectorConfig) (*MetricsCollector, error) {
	if cfg.Registry == nil {
		return nil, fmt.Errorf("%w: missing metrics registry", ErrDashboardInvalidConfig)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultMetricsRefreshTimeout
	}
	limit := cfg.RunListLimit
	if limit <= 0 {
		limit = DefaultMetricsRunListLimit
	}
	return &MetricsCollector{
		reg:          cfg.Registry,
		runs:         cfg.Runs,
		gpu:          cfg.GPU,
		timeout:      timeout,
		runListLimit: limit,
		logger:       cfg.Logger,
	}, nil
}

// Refresh updates yt_factory_runs_by_state across all declared db.RunState
// values and yt_factory_gpu_worker_up from Temporal within the collector's
// bounded timeout.
//
// Pre-conditions: c is non-nil; ctx may be nil (defaults to context.Background).
// Post-conditions:
//   - Both probes execute concurrently under a single timeout-bounded child
//     context so a slow database does not starve the Temporal GPU probe and vice
//     versa.
//   - Per-state counts are capped at c.runListLimit due to db.Store exposing
//     ListRunsByState rather than COUNT(*).
//   - Transient database errors are logged and leave that state's previous
//     gauge intact; Temporal probe errors are logged and set gpu_worker_up to 0
//     (fail-closed).
func (c *MetricsCollector) Refresh(ctx context.Context) {
	if c == nil || c.reg == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	refreshCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var wg sync.WaitGroup
	if c.runs != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.refreshRunsByState(refreshCtx)
		}()
	}
	if c.gpu != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.refreshGPUWorker(refreshCtx)
		}()
	}
	wg.Wait()
}

// refreshRunsByState enumerates each declared db.RunState up to c.runListLimit
// and writes its count into c.reg.
//
// Pre-conditions: c.runs and c.reg are non-nil; ctx carries the scrape deadline.
// Post-conditions: updates yt_factory_runs_by_state for every state whose query
// succeeded before ctx expired; stops early if ctx is cancelled or times out.
func (c *MetricsCollector) refreshRunsByState(ctx context.Context) {
	for _, st := range allRunStates {
		if ctx.Err() != nil {
			if c.logger != nil {
				c.logger.Warn("metrics refresh runs_by_state timed out", slog.String("state", string(st)), slog.String("err", ctx.Err().Error()))
			}
			return
		}
		runs, err := c.runs.ListRunsByState(ctx, st, c.runListLimit)
		if err != nil {
			if c.logger != nil {
				c.logger.Warn("metrics refresh runs_by_state failed", slog.String("state", string(st)), slog.String("err", err.Error()))
			}
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			continue
		}
		c.reg.SetRunsByState(string(st), int64(len(runs)))
	}
}

// refreshGPUWorker queries Temporal for active GPU task-queue pollers and
// updates yt_factory_gpu_worker_up.
//
// Pre-conditions: c.gpu and c.reg are non-nil; ctx carries the scrape deadline.
// Post-conditions: sets yt_factory_gpu_worker_up to 1 when active pollers are
// reported, or 0 when zero pollers exist or Temporal returns an error.
func (c *MetricsCollector) refreshGPUWorker(ctx context.Context) {
	up, err := c.gpu.IsGPUWorkerUp(ctx)
	if err != nil {
		if c.logger != nil {
			c.logger.Warn("metrics refresh gpu_worker_up failed", slog.String("err", err.Error()))
		}
		c.reg.SetGPUWorkerUp(false)
		return
	}
	c.reg.SetGPUWorkerUp(up)
}

// Handler returns an http.Handler that refreshes live gauges prior to rendering
// the underlying metrics.Registry on GET and HEAD requests.
//
// Pre-conditions: c is constructed via NewMetricsCollector.
// Post-conditions:
//   - GET and HEAD trigger Refresh(req.Context()) bounded by c.timeout and
//     always return HTTP 200 with Prometheus text format 0.0.4 even when
//     backends fail or time out.
//   - Non-GET/HEAD requests bypass Refresh and return 405 Method Not Allowed.
func (c *MetricsCollector) Handler() http.Handler {
	regHandler := c.reg.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet || req.Method == http.MethodHead {
			c.Refresh(req.Context())
		}
		regHandler.ServeHTTP(w, req)
	})
}
