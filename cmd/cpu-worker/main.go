// Command cpu-worker runs the Temporal CPU task-queue worker and health probe server.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"

	"github.com/paulojauregui/youtube-factory/internal/broll"
	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/discovery"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/script"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// Asset and environment configuration constants for the CPU worker: each
// Default* path is used when its Env* override is unset or whitespace-only.
//
// Pre-conditions: none.
// Post-conditions: every Default* is an absolute container path and every Env*
// names a variable whose value, when set, is an absolute filesystem path.
const (
	// DefaultLUTDir is the container path where color grade LUTs are mounted.
	DefaultLUTDir = "/app/assets/luts"
	// DefaultFontsDir is the container path where caption fonts are mounted.
	DefaultFontsDir = "/app/assets/fonts"
	// EnvLUTDir is the environment variable overriding DefaultLUTDir.
	EnvLUTDir = "LUT_DIR"
	// EnvFontsDir is the environment variable overriding DefaultFontsDir.
	EnvFontsDir = "FONTS_DIR"
	// EnvMusicPoolDir is the environment variable naming the licensed music pool.
	EnvMusicPoolDir = "MUSIC_POOL_DIR"
)

// HTTP server tuning constants for the health probe endpoint.
//
// Pre-conditions: none.
// Post-conditions: all are strictly positive durations with
// defaultReadHeaderTime <= defaultReadTime <= defaultIdleTime.
const (
	// MetricsRoute is the path on which Prometheus metrics are exposed.
	MetricsRoute = "/metrics"
	// defaultReadHeaderTime bounds the time spent reading request headers.
	defaultReadHeaderTime = 10 * time.Second
	// defaultReadTime bounds the time spent reading a full request body.
	defaultReadTime = 15 * time.Second
	// defaultIdleTime bounds how long an idle keep-alive connection is held.
	defaultIdleTime = 60 * time.Second
	// defaultShutdownGrace is the budget granted to graceful HTTP shutdown.
	defaultShutdownGrace = 15 * time.Second
)

// ErrCPUWorkerInvalidConfig is the sentinel returned when the worker config or
// dependency bundle fails validation.
//
// Pre-conditions: none.
// Post-conditions: non-nil, comparable via errors.Is, never mutated.
var ErrCPUWorkerInvalidConfig = errors.New("cpu-worker: invalid config")

// WorkerRegistrar abstracts the Temporal worker registration surface used by
// this command so registration can be exercised without a live client.
//
// Pre-conditions: implementations must be safe for sequential use from a single
// goroutine during startup.
// Post-conditions: every Register* call either records the definition or panics.
type WorkerRegistrar interface {
	// RegisterWorkflow records a non-nil workflow definition before Start.
	RegisterWorkflow(w interface{})
	// RegisterActivity records a non-nil activity definition before Start.
	RegisterActivity(a interface{})
}

// ManagedWorker extends WorkerRegistrar with the lifecycle hooks this command
// drives: start polling, then stop polling.
//
// Pre-conditions: implementations own their Temporal client and task queue.
// Post-conditions: Start precedes any polling; Stop is idempotent.
type ManagedWorker interface {
	WorkerRegistrar
	// Start begins polling the CPU task queue once every definition is registered.
	Start() error
	// Stop halts polling and releases worker resources; repeated calls are no-ops.
	Stop()
}

// CPUWorkerDeps is the dependency bundle injected into the CPU worker.
//
// Pre-conditions: callers populate every field from a validated configuration
// and pass only non-nil values to RegisterCPUWorker and NewHealthServer.
// Post-conditions: fields are read-only for the lifetime of the process and are
// mutated only by Temporal dispatch.
type CPUWorkerDeps struct {
	// CPUActivities holds the single-render CPU activities.
	CPUActivities *workflows.CPUActivities
	// BatchCPUActivities holds the batched-render CPU activities.
	BatchCPUActivities *workflows.BatchCPUActivities
	// DispatcherActivities holds the dispatch-side CPU activities.
	DispatcherActivities *workflows.DispatcherActivities
	// Probe backs the health check endpoints served by the health server.
	Probe *web.ProbeHandler
}

// worker.Worker is asserted against the lifecycle contract so a Temporal SDK
// signature change breaks the build instead of the runtime. worker.Worker is
// itself an interface, so the assertion value must not be pointer-indirected.
//
// Pre-conditions: none.
// Post-conditions: compile-time assertion only, no runtime effect.
var _ ManagedWorker = (worker.Worker)(nil)

// isNilInterface reports whether v holds a nil value behind an interface,
// covering the typed-nil cases a bare "v == nil" comparison misses.
//
// Pre-conditions: v may be any value, including an untyped nil interface.
// Post-conditions: returns true for an untyped nil and for a nil pointer,
// interface, func, slice, map or chan; false for every other value.
func isNilInterface(v any) bool {
	if v == nil {
		return true
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Slice, reflect.Map, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

// RegisterCPUWorker registers every CPU-queue workflow and activity on w.
//
// Pre-conditions: w is non-nil; every field of deps is non-nil.
// Post-conditions: returns nil once all definitions are registered, or
// ErrCPUWorkerInvalidConfig when the arguments are unusable and nothing is
// registered.
func RegisterCPUWorker(w WorkerRegistrar, deps CPUWorkerDeps) error {
	if isNilInterface(w) {
		return fmt.Errorf("%w: worker registrar is nil", ErrCPUWorkerInvalidConfig)
	}
	if deps.CPUActivities == nil {
		return fmt.Errorf("%w: cpu activities is nil", ErrCPUWorkerInvalidConfig)
	}
	if deps.BatchCPUActivities == nil {
		return fmt.Errorf("%w: batch cpu activities is nil", ErrCPUWorkerInvalidConfig)
	}
	if deps.DispatcherActivities == nil {
		return fmt.Errorf("%w: dispatcher activities is nil", ErrCPUWorkerInvalidConfig)
	}
	if deps.Probe == nil {
		return fmt.Errorf("%w: probe handler is nil", ErrCPUWorkerInvalidConfig)
	}

	w.RegisterWorkflow(workflows.ProduceShortWorkflow)
	w.RegisterWorkflow(workflows.GPUWindowBatchWorkflow)
	w.RegisterWorkflow(workflows.UploadDispatcherWorkflow)
	w.RegisterActivity(deps.CPUActivities)
	w.RegisterActivity(deps.BatchCPUActivities)
	w.RegisterActivity(deps.DispatcherActivities)

	return nil
}

// NewHealthServer builds the health probe and Prometheus metrics HTTP server
// bound to addr.
//
// Pre-conditions: addr is a host:port string; probe is non-nil; reg is an
// optional *metrics.Registry (when omitted or nil, an isolated default
// Registry is mounted on MetricsRoute).
// Post-conditions: returns a configured *http.Server serving /healthz, /ready,
// and MetricsRoute using the default read, header and idle timeouts, or
// ErrCPUWorkerInvalidConfig on bad input.
func NewHealthServer(addr string, probe *web.ProbeHandler, reg ...*metrics.Registry) (*http.Server, error) {
	if strings.TrimSpace(addr) == "" {
		return nil, fmt.Errorf("%w: health addr is blank", ErrCPUWorkerInvalidConfig)
	}
	if probe == nil {
		return nil, fmt.Errorf("%w: probe handler is nil", ErrCPUWorkerInvalidConfig)
	}

	var metricsReg *metrics.Registry
	if len(reg) > 0 {
		metricsReg = reg[0]
	}
	if metricsReg == nil {
		metricsReg = metrics.NewRegistry()
	}

	mux := http.NewServeMux()
	probe.RegisterRoutes(mux)
	mux.Handle(MetricsRoute, metricsReg.Handler())

	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: defaultReadHeaderTime,
		ReadTimeout:       defaultReadTime,
		IdleTimeout:       defaultIdleTime,
		MaxHeaderBytes:    1 << 20,
	}, nil
}

// ServeWorker starts the worker and health server, blocks until ctx is
// cancelled, and then shuts both down within defaultShutdownGrace.
//
// Pre-conditions: w, healthSrv, ln and logger are non-nil; ln is a listening
// socket; ctx is cancellable.
// Post-conditions: on return the worker is stopped and the health server is
// shut down; a non-nil error signals a failed start, serve or shutdown step.
func ServeWorker(ctx context.Context, w ManagedWorker, healthSrv *http.Server, ln net.Listener, logger *slog.Logger) error {
	if ctx == nil {
		return fmt.Errorf("%w: context is nil", ErrCPUWorkerInvalidConfig)
	}
	if isNilInterface(w) {
		return fmt.Errorf("%w: worker is nil", ErrCPUWorkerInvalidConfig)
	}
	if healthSrv == nil {
		return fmt.Errorf("%w: health server is nil", ErrCPUWorkerInvalidConfig)
	}
	if isNilInterface(ln) {
		return fmt.Errorf("%w: listener is nil", ErrCPUWorkerInvalidConfig)
	}

	if err := w.Start(); err != nil {
		_ = ln.Close()
		return err
	}

	errCh := make(chan error, 1)
	go func() {
		err := healthSrv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()

	select {
	case <-ctx.Done():
		if logger != nil {
			logger.Info("cpu-worker shutting down")
		}
		w.Stop()

		shutCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownGrace)
		defer cancel()

		return errors.Join(healthSrv.Shutdown(shutCtx), <-errCh)
	case err := <-errCh:
		w.Stop()
		_ = ln.Close()
		return err
	}
}

// envOrDefault resolves key from the process environment, falling back when it
// is unset or whitespace-only.
//
// Pre-conditions: key is a non-empty environment variable name.
// Post-conditions: returns the trimmed environment value when non-empty,
// otherwise fallback unchanged.
func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// run assembles configuration from the environment and drives the worker.
//
// Pre-conditions: ctx carries cancellation from the signal handler; logger is
// non-nil.
// Post-conditions: blocks until ctx is cancelled or a fatal step fails,
// returning ErrCPUWorkerInvalidConfig for unusable configuration.
func run(ctx context.Context, logger *slog.Logger) error {
	if ctx == nil {
		return fmt.Errorf("%w: context is nil", ErrCPUWorkerInvalidConfig)
	}
	if logger == nil {
		return fmt.Errorf("%w: logger is nil", ErrCPUWorkerInvalidConfig)
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("cpu-worker: load config: %w", err)
	}

	store, err := db.New(ctx, cfg.Database.DSN, cfg.Security.OAuthTokenKey)
	if err != nil {
		return fmt.Errorf("cpu-worker: connect db: %w", err)
	}
	defer store.Close()

	s3Client, err := s3store.New(cfg.S3)
	if err != nil {
		return fmt.Errorf("cpu-worker: init s3: %w", err)
	}

	tc, err := client.Dial(client.Options{HostPort: cfg.Temporal.Host, Namespace: cfg.Temporal.Namespace})
	if err != nil {
		return fmt.Errorf("cpu-worker: dial temporal: %w", err)
	}
	defer tc.Close()

	fetcher, err := discovery.NewFetcher(discovery.FetcherConfig{})
	if err != nil {
		return fmt.Errorf("cpu-worker: init discovery fetcher: %w", err)
	}

	discoverer, err := discovery.NewService(fetcher, store)
	if err != nil {
		return fmt.Errorf("cpu-worker: init discovery service: %w", err)
	}

	generator, err := script.NewGenerator(cfg.VLLM)
	if err != nil {
		return fmt.Errorf("cpu-worker: init script generator: %w", err)
	}

	var brollFetcher workflows.BRollFetcher
	if cfg.BRoll.Enabled() {
		brollClient, bErr := broll.NewClient(cfg.BRoll)
		if bErr != nil {
			return fmt.Errorf("cpu-worker: init broll client: %w", bErr)
		}
		brollFetcher = brollClient
	} else {
		logger.Info("stock b-roll providers disabled; running pure local GPU rendering")
		brollFetcher = broll.NewNoopFetcher()
	}

	var musicPicker workflows.MusicPicker
	if poolDir := strings.TrimSpace(os.Getenv(EnvMusicPoolDir)); poolDir != "" {
		musicSel, mErr := broll.LoadMusicPoolFromDir(poolDir)
		if mErr != nil {
			return fmt.Errorf("cpu-worker: init music selector: %w", mErr)
		}
		musicPicker = musicSel
	} else {
		logger.Info("music pool directory not configured; operating in narration-only audio mode")
	}

	compositor, err := composite.NewCompositor()
	if err != nil {
		return fmt.Errorf("cpu-worker: init compositor: %w", err)
	}

	var notifier workflows.ReviewNotifier
	if cfg.Telegram.Enabled() {
		tgNotifier, nErr := notify.NewClientFromConfig(cfg.Telegram, cfg.Dashboard, nil)
		if nErr != nil {
			return fmt.Errorf("cpu-worker: init notifier: %w", nErr)
		}
		notifier = tgNotifier
	} else {
		logger.Info("telegram notifications disabled; operating in web dashboard review mode")
		noopNotifier, nErr := notify.NewNoopNotifier(cfg.Dashboard.BaseURL)
		if nErr != nil {
			return fmt.Errorf("cpu-worker: init noop notifier: %w", nErr)
		}
		notifier = noopNotifier
	}

	quotaGuard, err := youtube.NewQuotaGuard(store, youtube.QuotaGuardConfigFromConfig(cfg.YouTube))
	if err != nil {
		return fmt.Errorf("cpu-worker: init quota guard: %w", err)
	}

	var uploader *youtube.Uploader
	if raw := strings.TrimSpace(cfg.YouTube.OAuthClientJSON); raw != "" {
		oc, parseErr := youtube.ParseOAuthClientConfig([]byte(raw))
		if parseErr != nil {
			return fmt.Errorf("cpu-worker: parse oauth client: %w", parseErr)
		}
		uploader, err = youtube.NewUploader(youtube.UploaderConfig{OAuthClient: oc, TokenStore: store, QuotaGuard: quotaGuard})
		if err != nil {
			return fmt.Errorf("cpu-worker: init uploader: %w", err)
		}
	}

	cpuActs, err := workflows.NewCPUActivities(workflows.CPUActivitiesConfig{
		Repo: store, Store: s3Client, Discoverer: discoverer, Generator: generator,
		BRoll: brollFetcher, Music: musicPicker, Compositor: compositor, Notifier: notifier,
		Quota: quotaGuard, Uploader: uploader,
		LUTDir:   envOrDefault(EnvLUTDir, DefaultLUTDir),
		FontsDir: envOrDefault(EnvFontsDir, DefaultFontsDir),
	})
	if err != nil {
		return fmt.Errorf("cpu-worker: init cpu activities: %w", err)
	}

	batchActs, err := workflows.NewBatchCPUActivities(store)
	if err != nil {
		return fmt.Errorf("cpu-worker: init batch cpu activities: %w", err)
	}

	dispActs, err := workflows.NewDispatcherActivities(store, quotaGuard)
	if err != nil {
		return fmt.Errorf("cpu-worker: init dispatcher activities: %w", err)
	}

	probeH, err := web.NewProbeHandler(web.ProbeHandlerConfig{
		CheckDB: store.Ping, CheckS3: s3Client.HealthCheck,
		CheckTemporal: func(c context.Context) error {
			_, hErr := tc.CheckHealth(c, &client.CheckHealthRequest{})
			return hErr
		},
	})
	if err != nil {
		return fmt.Errorf("cpu-worker: init probe handler: %w", err)
	}

	metricsReg := metrics.NewRegistry()
	metricsInterceptor, err := NewMetricsWorkerInterceptor(metricsReg)
	if err != nil {
		return fmt.Errorf("cpu-worker: init metrics interceptor: %w", err)
	}

	w := worker.New(tc, cfg.Temporal.CPUQueue, worker.Options{
		Interceptors: []interceptor.WorkerInterceptor{metricsInterceptor},
	})
	deps := CPUWorkerDeps{
		CPUActivities: cpuActs, BatchCPUActivities: batchActs,
		DispatcherActivities: dispActs, Probe: probeH,
	}
	if err := RegisterCPUWorker(w, deps); err != nil {
		return fmt.Errorf("cpu-worker: register worker: %w", err)
	}

	addr := fmt.Sprintf(":%d", cfg.Dashboard.HealthPort)
	healthSrv, err := NewHealthServer(addr, probeH, metricsReg)
	if err != nil {
		return fmt.Errorf("cpu-worker: build health server: %w", err)
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("cpu-worker: listen health addr: %w", err)
	}

	logger.Info("cpu-worker listening", slog.String("task_queue", cfg.Temporal.CPUQueue), slog.String("health_addr", addr))

	return ServeWorker(ctx, w, healthSrv, ln, logger)
}

// main wires signal-based cancellation and a JSON logger, then runs the worker.
//
// Pre-conditions: the process environment is available; stdout is writable.
// Post-conditions: exits with status 1 when run returns a non-nil error.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(ctx, logger); err != nil {
		logger.Error("cpu-worker exited", slog.String("err", err.Error()))
		os.Exit(1)
	}
}
