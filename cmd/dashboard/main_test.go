package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

const testSecret = "0123456789abcdef0123456789abcdef"

// stubDashboardBackend implements every dependency consumed by the dashboard
// handlers, each method returning a deterministic value so the tests exercise
// route wiring rather than business behaviour.
type stubDashboardBackend struct {
	readyFail atomic.Bool
}

func (s *stubDashboardBackend) IsAuthenticated(*http.Request) bool { return true }
func (s *stubDashboardBackend) LoadQueueSnapshot(context.Context) (web.QueueSnapshot, error) {
	return web.QueueSnapshot{}, nil
}
func (s *stubDashboardBackend) UpdateRunPriority(_ context.Context, req web.PriorityUpdateRequest) (web.PriorityUpdateResult, error) {
	return web.PriorityUpdateResult{WorkflowID: req.WorkflowID, PriorityRank: 100}, nil
}
func (s *stubDashboardBackend) LoadDetailSnapshot(context.Context, string) (web.DetailSnapshot, error) {
	return web.DetailSnapshot{}, db.ErrNotFound
}
func (s *stubDashboardBackend) OpenRange(context.Context, string, string) (*s3store.RangeObject, error) {
	return nil, s3store.ErrNotFound
}
func (s *stubDashboardBackend) HeadObject(context.Context, string) (s3store.ObjectMeta, error) {
	return s3store.ObjectMeta{}, s3store.ErrNotFound
}
func (s *stubDashboardBackend) GetRun(context.Context, string) (db.Run, error) {
	return db.Run{}, db.ErrNotFound
}
func (s *stubDashboardBackend) RecordReviewDecision(_ context.Context, d db.ReviewDecision) (db.ReviewDecision, error) {
	return d, nil
}
func (s *stubDashboardBackend) SignalWorkflow(context.Context, string, string, string, any) error {
	return nil
}
func (s *stubDashboardBackend) ListChannelsWithOAuth(context.Context) ([]web.ChannelOpsRecord, error) {
	return nil, nil
}
func (s *stubDashboardBackend) GetChannelBySlug(context.Context, string) (db.Channel, error) {
	return db.Channel{}, db.ErrNotFound
}
func (s *stubDashboardBackend) UpsertChannelOAuthToken(context.Context, int64, []byte, *time.Time) error {
	return nil
}
func (s *stubDashboardBackend) UpdateChannelOAuthStatus(context.Context, int64, db.OAuthStatus) error {
	return nil
}
func (s *stubDashboardBackend) RecordChannelOAuthError(context.Context, int64, db.OAuthStatus, string) error {
	return nil
}
func (s *stubDashboardBackend) ListOAuthBlockedWorkflows(context.Context, int64) ([]string, error) {
	return []string{}, nil
}
func (s *stubDashboardBackend) PauseChannelSchedule(context.Context, string) error  { return nil }
func (s *stubDashboardBackend) ResumeChannelSchedule(context.Context, string) error { return nil }
func (s *stubDashboardBackend) VerifyChannel(context.Context, int64) (*youtube.ChannelVerification, error) {
	return nil, youtube.ErrOAuthNotConfigured
}
func (s *stubDashboardBackend) LoadHealthSnapshot(context.Context) (web.GPUHealthSnapshot, error) {
	return web.GPUHealthSnapshot{}, nil
}
func (s *stubDashboardBackend) ProbeVLLM(context.Context) (web.VLLMStatusSnapshot, error) {
	return web.VLLMStatusSnapshot{}, nil
}
func (s *stubDashboardBackend) RetryRestoreLLM(context.Context, gpuexec.PauseMode) error { return nil }
func (s *stubDashboardBackend) StartUrgentBatch(context.Context, workflows.GPUWindowBatchInput) (string, error) {
	return "urgent-1", nil
}
func (s *stubDashboardBackend) LoadAnalyticsSnapshot(context.Context, web.AnalyticsQuery) (web.AnalyticsSnapshot, error) {
	return web.AnalyticsSnapshot{}, nil
}

// fixedClock freezes time for deterministic handler output.
// Pre-conditions: none.
// Post-conditions: the returned func always reports the same instant.
func fixedClock() func() time.Time {
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	return func() time.Time { return base }
}

// readyProbe builds the object-store readiness probe used by /ready.
// Pre-conditions: fail may be nil, which always reports ready.
// Post-conditions: the probe errors only while fail is set to true.
func readyProbe(fail *atomic.Bool) func(context.Context) error {
	return func(context.Context) error {
		if fail != nil && fail.Load() {
			return errors.New("object store unreachable")
		}
		return nil
	}
}

// newTestDeps builds a complete DashboardDeps backed by stub.
// Pre-conditions: stub is non-nil; readyFail may be nil to always report ready.
// Post-conditions: every DashboardDeps field holds a real constructed handler,
// and any constructor failure aborts the calling test.
func newTestDeps(t *testing.T, stub *stubDashboardBackend, readyFail *atomic.Bool) DashboardDeps {
	t.Helper()
	clock := fixedClock()
	ok := func(context.Context) error { return nil }
	signer, err := web.NewMediaTokenSigner([]byte(testSecret), 15*time.Minute, clock)
	if err != nil {
		t.Fatalf("new media token signer: %v", err)
	}
	proxy, err := web.NewRangeProxy(web.RangeProxyConfig{Store: stub, Signer: signer, SessionAuth: stub, Clock: clock})
	if err != nil {
		t.Fatalf("new range proxy: %v", err)
	}
	probe, err := web.NewProbeHandler(web.ProbeHandlerConfig{CheckDB: ok, CheckTemporal: ok, CheckS3: readyProbe(readyFail), Timeout: time.Second, Clock: clock})
	if err != nil {
		t.Fatalf("new probe handler: %v", err)
	}
	queue, err := web.NewQueueHandler(web.QueueHandlerConfig{Provider: stub, PriorityUpdater: stub, Clock: clock})
	if err != nil {
		t.Fatalf("new queue handler: %v", err)
	}
	detail, err := web.NewDetailHandler(web.DetailHandlerConfig{Provider: stub, RangeProxy: proxy, Clock: clock})
	if err != nil {
		t.Fatalf("new detail handler: %v", err)
	}
	signals, err := web.NewSignalHandler(web.SignalHandlerConfig{Store: stub, Signaler: stub, Auth: stub, Clock: clock})
	if err != nil {
		t.Fatalf("new signal handler: %v", err)
	}
	channels, err := web.NewChannelsHandler(web.ChannelsHandlerConfig{Store: stub, Schedules: stub, Verifier: stub, Signaler: stub, Auth: stub, Clock: clock})
	if err != nil {
		t.Fatalf("new channels handler: %v", err)
	}
	health, err := web.NewGPUSSEHandler(web.GPUSSEHandlerConfig{Provider: stub, UrgentStarter: stub, Auth: stub, Clock: clock, SSEInterval: 50 * time.Millisecond, MaxSSEEvents: 1})
	if err != nil {
		t.Fatalf("new gpu sse handler: %v", err)
	}
	analytics, err := web.NewAnalyticsHandler(web.AnalyticsHandlerConfig{Provider: stub, Auth: stub, Clock: clock})
	if err != nil {
		t.Fatalf("new analytics handler: %v", err)
	}
	hook, err := notify.NewWebhookHandler(notify.WebhookConfig{WebhookSecret: testSecret, Store: stub, Signals: stub, Now: clock})
	if err != nil {
		t.Fatalf("new webhook handler: %v", err)
	}
	return DashboardDeps{Probe: probe, Queue: queue, Detail: detail, Signals: signals, Channels: channels, HealthSSE: health, Analytics: analytics, Webhook: hook}
}

// TestNewRouterValidation asserts every DashboardDeps field is mandatory.
// Pre-conditions: NewRouter rejects incomplete dependency sets.
// Post-conditions: the fully populated set builds, and removing any single one
// of the eight fields yields errors.Is(err, ErrDashboardInvalidConfig) plus a
// nil handler.
func TestNewRouterValidation(t *testing.T) {
	full := newTestDeps(t, &stubDashboardBackend{}, nil)
	if _, err := NewRouter(full); err != nil {
		t.Fatalf("NewRouter(complete deps) err = %v, want nil", err)
	}
	cases := []struct {
		name string
		drop func(*DashboardDeps)
	}{
		{"probe", func(d *DashboardDeps) { d.Probe = nil }},
		{"queue", func(d *DashboardDeps) { d.Queue = nil }},
		{"detail", func(d *DashboardDeps) { d.Detail = nil }},
		{"signals", func(d *DashboardDeps) { d.Signals = nil }},
		{"channels", func(d *DashboardDeps) { d.Channels = nil }},
		{"health_sse", func(d *DashboardDeps) { d.HealthSSE = nil }},
		{"analytics", func(d *DashboardDeps) { d.Analytics = nil }},
		{"webhook", func(d *DashboardDeps) { d.Webhook = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			deps := full
			tc.drop(&deps)
			handler, err := NewRouter(deps)
			if !errors.Is(err, ErrDashboardInvalidConfig) {
				t.Fatalf("NewRouter(missing %s) err = %v, want ErrDashboardInvalidConfig", tc.name, err)
			}
			if handler != nil {
				t.Fatalf("NewRouter(missing %s) handler = %v, want nil", tc.name, handler)
			}
		})
	}
}

// newIntegrationServer mounts the dashboard router on an httptest server.
// Pre-conditions: t is a live testing.T; stub is non-nil.
// Post-conditions: the server is registered with t.Cleanup, the readiness probe
// is wired to stub.readyFail so tests can flip /ready to 503, and the returned
// client preserves 3xx responses instead of following redirects.
func newIntegrationServer(t *testing.T, stub *stubDashboardBackend) (*httptest.Server, *http.Client) {
	t.Helper()
	handler, err := NewRouter(newTestDeps(t, stub, &stub.readyFail))
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv, &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// doRequest performs one HTTP call and registers the body for closing.
// Pre-conditions: url is absolute; headers may be nil; body may be nil.
// Post-conditions: the response is returned with its body registered in
// t.Cleanup, or the test aborts on transport failure.
func doRequest(t *testing.T, client *http.Client, method, url string, body io.Reader, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, url, err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// expectStatus asserts the response code and returns the response.
// Pre-conditions: client and url are usable for a single request.
// Post-conditions: the response carries status want, else the test aborts
// dumping the body.
func expectStatus(t *testing.T, client *http.Client, method, url string, want int) *http.Response {
	t.Helper()
	resp := doRequest(t, client, method, url, nil, nil)
	if resp.StatusCode != want {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		t.Fatalf("%s %s status = %d, want %d (body=%s)", method, url, resp.StatusCode, want, data)
	}
	return resp
}

// TestNewRouterIntegration drives every route mounted by NewRouter.
// Pre-conditions: the stub backend satisfies all dependency interfaces and the
// static assets referenced by the router are embedded at build time.
// Post-conditions: each route returns its documented status code, security
// headers are present on static and 404 responses, and readiness flips to 503
// when the object-store probe fails.
func TestNewRouterIntegration(t *testing.T) {
	stub := &stubDashboardBackend{}
	srv, client := newIntegrationServer(t, stub)
	base := srv.URL

	t.Run("root_redirect", func(t *testing.T) {
		resp := expectStatus(t, client, http.MethodGet, base+"/", http.StatusFound)
		if got := resp.Header.Get("Location"); got != "/review" {
			t.Fatalf("GET / location = %q, want %q", got, "/review")
		}
	})

	t.Run("static_script", func(t *testing.T) {
		resp := expectStatus(t, client, http.MethodGet, base+"/static/js/triage-keys.js", http.StatusOK)
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "javascript") {
			t.Fatalf("static content-type = %q, want it to contain javascript", ct)
		}
		if csp := resp.Header.Get("Content-Security-Policy"); csp != web.StrictCSPHeader {
			t.Fatalf("static csp = %q, want %q", csp, web.StrictCSPHeader)
		}
	})

	t.Run("ready", func(t *testing.T) {
		expectStatus(t, client, http.MethodGet, base+"/ready", http.StatusOK)
		stub.readyFail.Store(true)
		defer stub.readyFail.Store(false)
		expectStatus(t, client, http.MethodGet, base+"/ready", http.StatusServiceUnavailable)
	})

	for _, path := range []string{"/healthz", "/review", "/channels", "/health", "/analytics"} {
		t.Run("page"+path, func(t *testing.T) {
			expectStatus(t, client, http.MethodGet, base+path, http.StatusOK)
		})
	}

	t.Run("telegram_webhook_rejects_bad_secret", func(t *testing.T) {
		headers := map[string]string{"Content-Type": "application/json", "X-Telegram-Bot-Api-Secret-Token": "wrong-secret"}
		resp := doRequest(t, client, http.MethodPost, base+TelegramWebhookRoute, strings.NewReader("{}"), headers)
		if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
			t.Fatalf("POST %s status = %d, want 401 or 403", TelegramWebhookRoute, resp.StatusCode)
		}
	})

	t.Run("unknown_path_hardened_404", func(t *testing.T) {
		resp := expectStatus(t, client, http.MethodGet, base+"/does-not-exist", http.StatusNotFound)
		if csp := resp.Header.Get("Content-Security-Policy"); csp != web.StrictCSPHeader {
			t.Fatalf("404 csp = %q, want %q", csp, web.StrictCSPHeader)
		}
		if frame := resp.Header.Get("X-Frame-Options"); frame != "DENY" {
			t.Fatalf("404 x-frame-options = %q, want DENY", frame)
		}
	})
}

// TestNewHTTPServerAndGracefulShutdown covers server construction guards and
// the graceful shutdown path while a request is still in flight.
// Pre-conditions: NewHTTPServer validates its arguments and ServeUntilCancel
// returns nil after draining connections when ctx is cancelled.
// Post-conditions: invalid inputs yield ErrDashboardInvalidConfig, the timeout
// profile matches the documented values, and the in-flight /slow request still
// completes with 200 while ServeUntilCancel returns nil.
func TestNewHTTPServerAndGracefulShutdown(t *testing.T) {
	handler, err := NewRouter(newTestDeps(t, &stubDashboardBackend{}, nil))
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := NewHTTPServer(":8080", handler)
	if err != nil {
		t.Fatalf("NewHTTPServer: %v", err)
	}

	invalid := []struct {
		name string
		call func() error
	}{
		{"empty_addr", func() error { _, err := NewHTTPServer("", handler); return err }},
		{"nil_handler", func() error { _, err := NewHTTPServer(":8080", nil); return err }},
		{"nil_context", func() error { return ServeUntilCancel(nil, srv, nil, logger) }},
		{"nil_server", func() error { return ServeUntilCancel(context.Background(), nil, nil, logger) }},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); !errors.Is(err, ErrDashboardInvalidConfig) {
				t.Fatalf("%s err = %v, want ErrDashboardInvalidConfig", tc.name, err)
			}
		})
	}

	if srv.Addr != ":8080" {
		t.Fatalf("srv.Addr = %q, want %q", srv.Addr, ":8080")
	}
	if srv.WriteTimeout != 0 {
		t.Fatalf("WriteTimeout = %v, want 0", srv.WriteTimeout)
	}
	for name, got := range map[string]time.Duration{"ReadHeaderTimeout": srv.ReadHeaderTimeout, "ReadTimeout": srv.ReadTimeout, "IdleTimeout": srv.IdleTimeout} {
		if got <= 0 {
			t.Fatalf("%s = %v, want > 0", name, got)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	started, release := make(chan struct{}, 1), make(chan struct{})
	router := http.NewServeMux()
	router.HandleFunc("/slow", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
		_, _ = w.Write([]byte("slow-ok"))
	})
	srv.Handler = router

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveErr := make(chan error, 1)
	go func() { serveErr <- ServeUntilCancel(ctx, srv, ln, logger) }()

	respCh, errCh := make(chan *http.Response, 1), make(chan error, 1)
	client := &http.Client{Timeout: 5 * time.Second}
	go func() {
		resp, err := client.Get("http://" + ln.Addr().String() + "/slow")
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp
	}()

	select {
	case <-started:
	case err := <-errCh:
		t.Fatalf("slow request failed before start: %v", err)
	case err := <-serveErr:
		t.Fatalf("ServeUntilCancel returned early: %v", err)
	}

	cancel()
	// Give ServeUntilCancel time to enter shutdown without draining serveErr, so
	// the in-flight request below still proves the drain.
	time.Sleep(25 * time.Millisecond)
	close(release)

	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-errCh:
		t.Fatalf("in-flight request aborted: %v", err)
	case err := <-serveErr:
		t.Fatalf("ServeUntilCancel returned %v before request completed", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /slow status = %d, want 200", resp.StatusCode)
	}
	if data, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("read slow body: %v", err)
	} else if string(data) != "slow-ok" {
		t.Fatalf("GET /slow body = %q, want slow-ok", data)
	}

	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("ServeUntilCancel err = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("ServeUntilCancel did not return after shutdown")
	}
}

// TestResolveMediaSigningSecretAndDisabledWebhook verifies Dashboard-Only mode
// derives a 32-byte media signing secret when Telegram is unconfigured and
// mounts the fail-closed 404 webhook handler cleanly.
//
// Pre-conditions: none.
// Post-conditions: derived secret is 32 bytes and deterministic; explicit
// webhook secret takes precedence; router serves 404 on /webhooks/telegram.
func TestResolveMediaSigningSecretAndDisabledWebhook(t *testing.T) {
	cfg := &config.Config{
		Security: config.SecurityConfig{OAuthTokenKey: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="},
	}
	derived := resolveMediaSigningSecret(cfg)
	if len(derived) != 32 {
		t.Fatalf("derived secret len = %d, want 32", len(derived))
	}

	cfg.Telegram.WebhookSecret = "explicit-webhook-secret-12345"
	explicit := resolveMediaSigningSecret(cfg)
	if string(explicit) != cfg.Telegram.WebhookSecret {
		t.Fatalf("explicit secret = %q, want %q", string(explicit), cfg.Telegram.WebhookSecret)
	}

	deps := newTestDeps(t, &stubDashboardBackend{}, nil)
	deps.Webhook = notify.NewDisabledWebhookHandler()
	router, err := NewRouter(deps)
	if err != nil {
		t.Fatalf("NewRouter(disabled webhook): %v", err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, TelegramWebhookRoute, strings.NewReader("{}"))
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST %s (disabled) status = %d, want 404", TelegramWebhookRoute, rec.Code)
	}
}

// TestMetricsRouteExposed verifies GET /metrics serves Prometheus 0.0.4 text
// output with # HELP and # TYPE lines for every exported metric family while
// preserving method safety and default fallback behavior.
//
// Pre-conditions: none.
// Post-conditions: GET /metrics returns 200 with Content-Type containing
// "text/plain; version=0.0.4" and all five metric headers; POST returns 405.
func TestMetricsRouteExposed(t *testing.T) {
	reg := metrics.NewRegistry()
	reg.ObserveStageDuration("video", 42.5)
	reg.ObserveAlignerWER(0.04)
	reg.IncDiscoveryError("history", "rss")
	reg.SetRunsByState("PUBLISHED", 3)
	reg.SetGPUWorkerUp(true)

	deps := newTestDeps(t, &stubDashboardBackend{}, nil)
	deps.Metrics = reg
	router, err := NewRouter(deps)
	if err != nil {
		t.Fatalf("NewRouter(with metrics): %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, MetricsRoute, nil)
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", MetricsRoute, rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain; version=0.0.4") {
		t.Fatalf("GET %s Content-Type = %q, want it to contain text/plain; version=0.0.4", MetricsRoute, ct)
	}
	body := rec.Body.String()
	for _, metricName := range []string{
		metrics.MetricStageDurationSeconds,
		metrics.MetricAlignerWERRatio,
		metrics.MetricDiscoveryErrorsTotal,
		metrics.MetricRunsByState,
		metrics.MetricGPUWorkerUp,
	} {
		if !strings.Contains(body, "# HELP "+metricName+" ") {
			t.Fatalf("GET %s missing # HELP for %s", MetricsRoute, metricName)
		}
		if !strings.Contains(body, "# TYPE "+metricName+" ") {
			t.Fatalf("GET %s missing # TYPE for %s", MetricsRoute, metricName)
		}
	}
	if !strings.Contains(body, `yt_factory_stage_duration_seconds_count{stage="video"} 1`) {
		t.Fatalf("GET %s missing recorded stage duration observation", MetricsRoute)
	}
	if !strings.Contains(body, "yt_factory_gpu_worker_up 1\n") {
		t.Fatalf("GET %s missing gpu_worker_up gauge value", MetricsRoute)
	}

	postRec := httptest.NewRecorder()
	postReq := httptest.NewRequest(http.MethodPost, MetricsRoute, nil)
	router.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST %s status = %d, want 405", MetricsRoute, postRec.Code)
	}

	// Verify nil deps.Metrics still mounts a default registry cleanly.
	defaultDeps := newTestDeps(t, &stubDashboardBackend{}, nil)
	defaultRouter, err := NewRouter(defaultDeps)
	if err != nil {
		t.Fatalf("NewRouter(default metrics): %v", err)
	}
	defRec := httptest.NewRecorder()
	defaultRouter.ServeHTTP(defRec, httptest.NewRequest(http.MethodGet, MetricsRoute, nil))
	if defRec.Code != http.StatusOK {
		t.Fatalf("GET %s (default registry) status = %d, want 200", MetricsRoute, defRec.Code)
	}
}
