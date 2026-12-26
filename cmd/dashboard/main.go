// Command dashboard serves the operator web dashboard: probe status, queue
// views, signal feeds, channel listings, GPU SSE streams, analytics, and the
// Telegram webhook receiver.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"go.temporal.io/sdk/client"
)

// Route and timeout constants governing the dashboard HTTP surface.
//
// Pre-conditions: none; these are compile-time invariants of the binary.
// Post-conditions: every dashboard listener uses these values unless a caller
// overrides them explicitly through a later configuration pass.
const (
	// TelegramWebhookRoute is the path on which Telegram bot updates are
	// delivered to the dashboard.
	TelegramWebhookRoute = "/webhooks/telegram"
	// MetricsRoute is the path on which Prometheus metrics are exposed.
	MetricsRoute = "/metrics"
	// defaultReadHeaderTime bounds the time spent reading request headers.
	defaultReadHeaderTime = 10 * time.Second
	// defaultReadTime bounds the time spent reading a full request, including
	// bodies. Long-lived SSE streams must outlive this via handler-level
	// flush discipline.
	defaultReadTime = 30 * time.Second
	// defaultIdleTime bounds how long a keep-alive connection may remain
	// idle before the server reclaims it.
	defaultIdleTime = 120 * time.Second
	// defaultShutdownGrace bounds how long in-flight requests are given to
	// drain once cancellation is observed.
	defaultShutdownGrace = 15 * time.Second
)

// Sentinel errors reported by this package.
//
// Pre-conditions: callers must treat these as immutable comparison anchors
// and use errors.Is rather than string matching.
// Post-conditions: every configuration or lifecycle failure surfaced by this
// package wraps ErrDashboardInvalidConfig or is a propagated transport error.
var ErrDashboardInvalidConfig = errors.New("dashboard: invalid config")

// DashboardDeps is the dependency bundle required to assemble the dashboard
// HTTP surface.
//
// Pre-conditions: Probe, Queue, Detail, Signals, Channels, HealthSSE, and
// Analytics must be non-nil; Webhook must be non-nil to serve
// TelegramWebhookRoute. Each handler must already be bound to its own store
// and must be safe for concurrent use by multiple goroutines.
// Post-conditions: the bundle is read-only for the lifetime of the router and
// introduces no ownership transfer over the referenced handlers.
type DashboardDeps struct {
	// Probe reports live probe status.
	Probe *web.ProbeHandler
	// Queue lists queued work items.
	Queue *web.QueueHandler
	// Detail renders a single item's view.
	Detail *web.DetailHandler
	// Signals exposes the signal feed.
	Signals *web.SignalHandler
	// Channels lists monitored channels.
	Channels *web.ChannelsHandler
	// HealthSSE streams GPU health updates over server-sent events.
	HealthSSE *web.GPUSSEHandler
	// Analytics serves aggregate dashboard metrics.
	Analytics *web.AnalyticsHandler
	// Webhook handles Telegram updates posted to TelegramWebhookRoute.
	Webhook http.Handler
	// Metrics exposes Prometheus/OpenMetrics instrumentation on MetricsRoute.
	// Optional: when nil, NewRouter creates an isolated default Registry.
	Metrics *metrics.Registry
	// MetricsHandler optionally overrides the HTTP handler mounted on
	// MetricsRoute (for example, a live-refreshing MetricsCollector.Handler()).
	// Optional: when nil, NewRouter serves Metrics.Handler().
	MetricsHandler http.Handler
}

// NewRouter builds the multiplexing handler exposing every dashboard route.
//
// Pre-conditions: deps must satisfy the DashboardDeps contract; route names
// must not collide.
// Post-conditions: on success the returned handler serves every declared
// handler plus TelegramWebhookRoute and never mutates deps. On failure a
// wrapped ErrDashboardInvalidConfig is returned and the handler is nil.
func NewRouter(deps DashboardDeps) (http.Handler, error) {
	required := []struct {
		name string
		ok   bool
	}{
		{"Probe", deps.Probe != nil},
		{"Queue", deps.Queue != nil},
		{"Detail", deps.Detail != nil},
		{"Signals", deps.Signals != nil},
		{"Channels", deps.Channels != nil},
		{"HealthSSE", deps.HealthSSE != nil},
		{"Analytics", deps.Analytics != nil},
		{"Webhook", deps.Webhook != nil},
	}
	for _, req := range required {
		if !req.ok {
			return nil, fmt.Errorf("%w: missing %s", ErrDashboardInvalidConfig, req.name)
		}
	}

	mux := http.NewServeMux()
	mux.Handle(web.StaticURLPrefix, web.StaticHandler())
	deps.Probe.RegisterRoutes(mux)
	deps.Queue.RegisterRoutes(mux)
	deps.Detail.RegisterRoutes(mux)
	deps.Signals.RegisterRoutes(mux)
	deps.Channels.RegisterRoutes(mux)
	deps.HealthSSE.RegisterRoutes(mux)
	deps.Analytics.RegisterRoutes(mux)
	mux.Handle(TelegramWebhookRoute, web.SecurityHeadersMiddleware(deps.Webhook))

	metricsHandler := deps.MetricsHandler
	if metricsHandler == nil {
		metricsRegistry := deps.Metrics
		if metricsRegistry == nil {
			metricsRegistry = metrics.NewRegistry()
		}
		metricsHandler = metricsRegistry.Handler()
	}
	mux.Handle(MetricsRoute, metricsHandler)

	return web.SecurityHeadersMiddleware(mux), nil
}

// NewHTTPServer constructs the configured http.Server for the dashboard.
//
// Pre-conditions: addr must be a valid "host:port" listen address and
// handler must be non-nil.
// Post-conditions: on success the returned server carries the timeout and
// keep-alive values declared by this package's constants and is not yet
// listening. On failure a wrapped ErrDashboardInvalidConfig is returned.
func NewHTTPServer(addr string, handler http.Handler) (*http.Server, error) {
	if strings.TrimSpace(addr) == "" || handler == nil {
		return nil, ErrDashboardInvalidConfig
	}
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: defaultReadHeaderTime,
		ReadTimeout:       defaultReadTime,
		// WriteTimeout stays zero so SSE and HTTP 206 media streams are not
		// cut off mid-flight by a blanket write deadline.
		WriteTimeout:   0,
		IdleTimeout:    defaultIdleTime,
		MaxHeaderBytes: 1 << 20,
	}, nil
}

// ServeUntilCancel serves ln with srv until ctx is cancelled or serving fails.
//
// Pre-conditions: ctx, srv, and ln must be non-nil and mutually consistent;
// logger must be non-nil.
// Post-conditions: on ctx cancellation the server is shut down within
// defaultShutdownGrace and nil is returned; otherwise the serving error is
// returned after a bounded graceful drain. ln is always closed.
func ServeUntilCancel(ctx context.Context, srv *http.Server, ln net.Listener, logger *slog.Logger) error {
	if ctx == nil || srv == nil || ln == nil {
		return ErrDashboardInvalidConfig
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		if logger != nil {
			logger.Info("dashboard shutting down")
		}
		shutCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownGrace)
		defer cancel()
		shutErr := srv.Shutdown(shutCtx)
		serveErr := <-errCh
		return errors.Join(shutErr, serveErr)
	}
}

// resolveMediaSigningSecret returns the HMAC secret for short-lived S3 media
// proxy tokens, preferring TELEGRAM_WEBHOOK_SECRET when configured and
// otherwise deriving a domain-separated 32-byte key from OAUTH_TOKEN_ENCRYPTION_KEY.
//
// Pre-conditions: cfg is non-nil and passed Config.Validate.
// Post-conditions: returned slice is at least 16 bytes and never mutates cfg.
func resolveMediaSigningSecret(cfg *config.Config) []byte {
	if secret := strings.TrimSpace(cfg.Telegram.WebhookSecret); secret != "" {
		return []byte(secret)
	}
	sum := sha256.Sum256([]byte("youtube-factory:media-token-v1:" + cfg.Security.OAuthTokenKey))
	return sum[:]
}

// run wires the dashboard dependencies and drives the server lifecycle.
//
// Pre-conditions: ctx must be non-nil and cancellable; logger must be non-nil.
// Post-conditions: returns nil only after a clean shutdown, or a wrapped
// ErrDashboardInvalidConfig when configuration or dependency assembly fails.
func run(ctx context.Context, logger *slog.Logger) error {
	if ctx == nil || logger == nil {
		return ErrDashboardInvalidConfig
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("dashboard: load config: %w", err)
	}

	store, err := db.New(ctx, cfg.Database.DSN, cfg.Security.OAuthTokenKey)
	if err != nil {
		return fmt.Errorf("dashboard: connect database: %w", err)
	}
	defer store.Close()

	s3Client, err := s3store.New(cfg.S3)
	if err != nil {
		return fmt.Errorf("dashboard: create object store: %w", err)
	}

	tc, err := client.Dial(client.Options{HostPort: cfg.Temporal.Host, Namespace: cfg.Temporal.Namespace})
	if err != nil {
		return fmt.Errorf("dashboard: dial temporal: %w", err)
	}
	defer tc.Close()

	var tgClient *notify.Client
	if cfg.Telegram.Enabled() {
		tgClient, err = notify.NewClientFromConfig(cfg.Telegram, cfg.Dashboard, nil)
		if err != nil {
			return fmt.Errorf("dashboard: create telegram client: %w", err)
		}
	} else {
		logger.Info("telegram integration disabled; serving web dashboard without telegram webhook")
	}

	// The YouTube uploader is optional: without an OAuth client document the
	// dashboard still serves every read surface and only publish actions fail.
	var uploader *youtube.Uploader
	if strings.TrimSpace(cfg.YouTube.OAuthClientJSON) != "" {
		oc, ocErr := youtube.ParseOAuthClientConfig([]byte(cfg.YouTube.OAuthClientJSON))
		if ocErr != nil {
			return fmt.Errorf("dashboard: parse youtube oauth client: %w", ocErr)
		}
		quotaGuard, qgErr := youtube.NewQuotaGuard(store, youtube.QuotaGuardConfigFromConfig(cfg.YouTube))
		if qgErr != nil {
			return fmt.Errorf("dashboard: create youtube quota guard: %w", qgErr)
		}
		uploader, qgErr = youtube.NewUploader(youtube.UploaderConfig{OAuthClient: oc, TokenStore: store, QuotaGuard: quotaGuard})
		if qgErr != nil {
			return fmt.Errorf("dashboard: create youtube uploader: %w", qgErr)
		}
	}

	metricsReg := metrics.NewRegistry()
	backend := newDashboardBackend(store, s3Client, tc, cfg, uploader, metricsReg)
	metricsCollector, err := NewMetricsCollector(MetricsCollectorConfig{
		Registry: metricsReg,
		Runs:     backend,
		GPU:      backend,
		Logger:   logger,
	})
	if err != nil {
		return fmt.Errorf("dashboard: create metrics collector: %w", err)
	}

	signer, err := web.NewMediaTokenSigner(resolveMediaSigningSecret(cfg), web.DefaultMediaTokenTTL, nil)
	if err != nil {
		return fmt.Errorf("dashboard: create media token signer: %w", err)
	}
	rangeProxy, err := web.NewRangeProxy(web.RangeProxyConfig{Store: s3Client, Signer: signer, SessionAuth: backend})
	if err != nil {
		return fmt.Errorf("dashboard: create range proxy: %w", err)
	}

	probeCheckTemporal := func(c context.Context) error {
		_, hErr := tc.CheckHealth(c, &client.CheckHealthRequest{})
		return hErr
	}
	probeH, err := web.NewProbeHandler(web.ProbeHandlerConfig{CheckDB: store.Ping, CheckTemporal: probeCheckTemporal, CheckS3: s3Client.HealthCheck})
	if err != nil {
		return fmt.Errorf("dashboard: create probe handler: %w", err)
	}
	queueH, err := web.NewQueueHandler(web.QueueHandlerConfig{Provider: backend, PriorityUpdater: backend})
	if err != nil {
		return fmt.Errorf("dashboard: create queue handler: %w", err)
	}
	detailH, err := web.NewDetailHandler(web.DetailHandlerConfig{Provider: backend, RangeProxy: rangeProxy})
	if err != nil {
		return fmt.Errorf("dashboard: create detail handler: %w", err)
	}
	signalH, err := web.NewSignalHandler(web.SignalHandlerConfig{Store: store, Signaler: tc, Auth: backend})
	if err != nil {
		return fmt.Errorf("dashboard: create signal handler: %w", err)
	}
	channelsH, err := web.NewChannelsHandler(web.ChannelsHandlerConfig{Store: backend, Schedules: backend, Verifier: backend, Signaler: tc, Auth: backend})
	if err != nil {
		return fmt.Errorf("dashboard: create channels handler: %w", err)
	}
	healthSSEH, err := web.NewGPUSSEHandler(web.GPUSSEHandlerConfig{Provider: backend, UrgentStarter: backend, Auth: backend})
	if err != nil {
		return fmt.Errorf("dashboard: create gpu sse handler: %w", err)
	}
	analyticsH, err := web.NewAnalyticsHandler(web.AnalyticsHandlerConfig{Provider: backend, Auth: backend})
	if err != nil {
		return fmt.Errorf("dashboard: create analytics handler: %w", err)
	}
	var webhookH http.Handler
	if cfg.Telegram.Enabled() {
		webhookH, err = notify.NewWebhookHandler(notify.WebhookConfig{
			WebhookSecret: cfg.Telegram.WebhookSecret,
			AllowedChatID: cfg.Telegram.ChatID,
			Store:         store,
			Signals:       tc,
			Responder:     tgClient,
		})
		if err != nil {
			return fmt.Errorf("dashboard: create webhook handler: %w", err)
		}
	} else {
		webhookH = notify.NewDisabledWebhookHandler()
	}

	router, err := NewRouter(DashboardDeps{
		Probe:          probeH,
		Queue:          queueH,
		Detail:         detailH,
		Signals:        signalH,
		Channels:       channelsH,
		HealthSSE:      healthSSEH,
		Analytics:      analyticsH,
		Webhook:        webhookH,
		Metrics:        metricsReg,
		MetricsHandler: metricsCollector.Handler(),
	})
	if err != nil {
		return err
	}

	srv, err := NewHTTPServer(fmt.Sprintf(":%d", cfg.Dashboard.Port), router)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return fmt.Errorf("dashboard: listen %s: %w", srv.Addr, err)
	}

	logger.Info("dashboard listening", slog.String("addr", ln.Addr().String()))

	return ServeUntilCancel(ctx, srv, ln, logger)
}

// main builds the process context and JSON logger, then delegates to run.
//
// Pre-conditions: none; main owns process exit and is called only by the Go
// runtime.
// Post-conditions: the process exits 1 with a JSON error log whenever run
// returns a non-nil error, and signal registration is always released.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{}))

	if err := run(ctx, logger); err != nil {
		logger.Error("dashboard terminated", slog.String("err", err.Error()))
		os.Exit(1)
	}
}
