package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// testTimeout bounds every blocking assertion in this file so a hanging
// ServeWorker fails its own test instead of the whole package.
//
// Pre-conditions: none.
// Post-conditions: strictly positive and generous enough for loopback traffic.
const testTimeout = 5 * time.Second

// testLog is the discard logger handed to ServeWorker.
//
// Pre-conditions: none.
// Post-conditions: writes to io.Discard, so worker logs never pollute results.
var testLog = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))

// fakeWorker implements ManagedWorker: it records registrations, counts
// lifecycle calls and returns a caller-controlled Start result.
//
// Pre-conditions: configure startErr before passing the worker to ServeWorker;
// registered is guarded by mu, the counters are atomic.
// Post-conditions: registered holds one entry per Register* call in call order,
// and starts/stops report the exact Start and Stop invocation counts.
type fakeWorker struct {
	mu         sync.Mutex
	registered []string
	startErr   error
	starts     atomic.Int64
	stops      atomic.Int64
}

// RegisterWorkflow records the identity of a workflow definition.
//
// Pre-conditions: w is a workflow function value, or nil (recorded as "<nil>").
// Post-conditions: registered grows by exactly one entry.
func (f *fakeWorker) RegisterWorkflow(w interface{}) { f.record(w) }

// RegisterActivity records the identity of an activity definition.
//
// Pre-conditions: a is an activity struct pointer, or nil (recorded as "<nil>").
// Post-conditions: registered grows by exactly one entry.
func (f *fakeWorker) RegisterActivity(a interface{}) { f.record(a) }

// record appends the identity of v to the recording buffer.
//
// Pre-conditions: none; safe to call from any goroutine.
// Post-conditions: registered grows by exactly one entry.
func (f *fakeWorker) record(v interface{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registered = append(f.registered, identity(v))
}

// snapshot copies every recorded definition identity.
//
// Pre-conditions: none.
// Post-conditions: the slice is safe to mutate and cannot alias internal state.
func (f *fakeWorker) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.registered...)
}

// Start records the call and returns the configured result.
//
// Pre-conditions: none; safe to call from any goroutine.
// Post-conditions: starts grows by one and startErr is returned unchanged.
func (f *fakeWorker) Start() error { f.starts.Add(1); return f.startErr }

// Stop records the call.
//
// Pre-conditions: none; safe to call from any goroutine any number of times.
// Post-conditions: stops grows by exactly one per invocation.
func (f *fakeWorker) Stop() { f.stops.Add(1) }

// identity projects a registration argument onto a stable comparison string.
//
// Pre-conditions: v is a workflow function, an activity struct pointer, or nil.
// Post-conditions: funcs map to the runtime function name, other non-nil values
// map to their reflect type string, and nil maps to "<nil>".
func identity(v interface{}) string {
	if v == nil {
		return "<nil>"
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Func {
		return rv.Type().String()
	}
	return runtime.FuncForPC(rv.Pointer()).Name()
}

// newTestProbe builds a ProbeHandler with deterministic dependency checks.
//
// Pre-conditions: none; s3Fails toggles the object-store check outcome only.
// Post-conditions: the handler is ready when s3Fails is false and not ready
// when it is true, and a construction failure aborts the caller.
func newTestProbe(t *testing.T, s3Fails bool) *web.ProbeHandler {
	t.Helper()
	pass := func(context.Context) error { return nil }
	fail := func(context.Context) error { return errors.New("object store unreachable") }
	s3 := pass
	if s3Fails {
		s3 = fail
	}
	probe, err := web.NewProbeHandler(web.ProbeHandlerConfig{CheckDB: pass, CheckTemporal: pass, CheckS3: s3, Timeout: time.Second})
	if err != nil {
		t.Fatalf("web.NewProbeHandler: %v", err)
	}
	return probe
}

// newTestDeps builds a fully populated CPUWorkerDeps from real constructors.
//
// Pre-conditions: none; the zero-value store and client pointers are accepted
// by the upstream constructors because they only require non-nil references.
// Post-conditions: every activity field and Probe is non-nil, and no network
// dial, database connection or S3 request is performed.
func newTestDeps(t *testing.T) CPUWorkerDeps {
	t.Helper()
	cpu, err := workflows.NewCPUActivities(workflows.CPUActivitiesConfig{Repo: new(db.Store), Store: new(s3store.Client)})
	if err != nil {
		t.Fatalf("workflows.NewCPUActivities: %v", err)
	}
	batch, err := workflows.NewBatchCPUActivities(new(db.Store))
	if err != nil {
		t.Fatalf("workflows.NewBatchCPUActivities: %v", err)
	}
	disp, err := workflows.NewDispatcherActivities(new(db.Store), new(youtube.QuotaGuard))
	if err != nil {
		t.Fatalf("workflows.NewDispatcherActivities: %v", err)
	}
	return CPUWorkerDeps{CPUActivities: cpu, BatchCPUActivities: batch, DispatcherActivities: disp, Probe: newTestProbe(t, false)}
}

// mustListen opens a loopback listener bound to an ephemeral port.
//
// Pre-conditions: t must be a live test and the loopback interface available.
// Post-conditions: the listener is accepting connections and is closed during
// test cleanup.
func mustListen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// mustHealthServer builds the health server under test for addr.
//
// Pre-conditions: addr is the host:port of the listener the server is served
// on; s3Fails selects the readiness outcome.
// Post-conditions: a non-nil *http.Server is returned, and a construction
// failure aborts the caller.
func mustHealthServer(t *testing.T, addr string, s3Fails bool) *http.Server {
	t.Helper()
	srv, err := NewHealthServer(addr, newTestProbe(t, s3Fails))
	if err != nil || srv == nil {
		t.Fatalf("NewHealthServer(%q) = (%v, %v), want a non-nil server and nil error", addr, srv, err)
	}
	return srv
}

// waitFor polls cond until it is true or the timeout elapses.
//
// Pre-conditions: cond must be side-effect free and safe to call from the test
// goroutine.
// Post-conditions: returns true once cond held, and fails the test with msg if
// the timeout expires first.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

// awaitRun runs fn on a helper goroutine and fails the test if it blocks.
//
// Pre-conditions: fn must be safe to run off the test goroutine and must not
// call t.Fatalf after the deadline has passed.
// Post-conditions: returns fn's error once fn returns, or fails the test with a
// hang report when testTimeout elapses first.
func awaitRun(t *testing.T, fn func() error) error {
	t.Helper()
	res := make(chan error, 1)
	go func() { res <- fn() }()
	select {
	case err := <-res:
		return err
	case <-time.After(testTimeout):
		t.Fatalf("call did not return within %s", testTimeout)
	}
	return nil
}

// portOpen reports whether a TCP connection to addr can be established.
//
// Pre-conditions: addr is a host:port string from a listener's Addr method.
// Post-conditions: true only after a successful handshake, which lets tests
// prove that a listener was closed.
func portOpen(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()
	return err == nil
}

// httpGet issues one GET, drains and closes the body, and reports the result.
//
// Pre-conditions: c is non-nil and url is an absolute http URL.
// Post-conditions: the body is always closed; err is the transport error and
// code is the response status, zero when err is non-nil.
func httpGet(c *http.Client, url string) (int, error) {
	resp, err := c.Get(url)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// TestRegisterCPUWorkerRejectsInvalidInput asserts every mandatory argument is
// enforced.
//
// Pre-conditions: RegisterCPUWorker must validate w and every field of
// CPUWorkerDeps before registering anything.
// Post-conditions: each unusable argument yields an error matching
// ErrCPUWorkerInvalidConfig and records no definitions.
func TestRegisterCPUWorkerRejectsInvalidInput(t *testing.T) {
	deps := newTestDeps(t)
	reject := func(name string, reg WorkerRegistrar, d CPUWorkerDeps) {
		t.Run(name, func(t *testing.T) {
			if err := RegisterCPUWorker(reg, d); !errors.Is(err, ErrCPUWorkerInvalidConfig) {
				t.Fatalf("%s: err = %v, want errors.Is(err, ErrCPUWorkerInvalidConfig)", name, err)
			}
			if fw, ok := reg.(*fakeWorker); ok && len(fw.snapshot()) != 0 {
				t.Fatalf("%s: rejected call registered %v", name, fw.snapshot())
			}
		})
	}
	drop := func(mutate func(*CPUWorkerDeps)) CPUWorkerDeps {
		d := deps
		mutate(&d)
		return d
	}
	reject("nil registrar", nil, deps)
	reject("nil cpu activities", &fakeWorker{}, drop(func(d *CPUWorkerDeps) { d.CPUActivities = nil }))
	reject("nil batch cpu activities", &fakeWorker{}, drop(func(d *CPUWorkerDeps) { d.BatchCPUActivities = nil }))
	reject("nil dispatcher activities", &fakeWorker{}, drop(func(d *CPUWorkerDeps) { d.DispatcherActivities = nil }))
	reject("nil probe", &fakeWorker{}, drop(func(d *CPUWorkerDeps) { d.Probe = nil }))
}

// TestRegisterCPUWorkerRecordsDefinitions asserts the exact registration set.
//
// Pre-conditions: every CPUWorkerDeps field is populated by real upstream
// constructors.
// Post-conditions: exactly three workflow functions and three activity structs
// are registered, with no extras, and RegisterCPUWorker returns nil.
func TestRegisterCPUWorkerRecordsDefinitions(t *testing.T) {
	reg := &fakeWorker{}
	if err := RegisterCPUWorker(reg, newTestDeps(t)); err != nil {
		t.Fatalf("RegisterCPUWorker(valid) err = %v, want nil", err)
	}
	want := []string{
		identity(workflows.ProduceShortWorkflow), identity(workflows.GPUWindowBatchWorkflow),
		identity(workflows.UploadDispatcherWorkflow), "*workflows.CPUActivities",
		"*workflows.BatchCPUActivities", "*workflows.DispatcherActivities",
	}
	got := reg.snapshot()
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("registered = %v, want exactly %v", got, want)
	}
}

// TestNewHealthServerRejectsInvalidInput asserts address and probe validation.
//
// Pre-conditions: NewHealthServer must validate addr and probe before building
// any mux or server.
// Post-conditions: blank addresses and a nil probe each yield a nil server and
// an error matching ErrCPUWorkerInvalidConfig.
func TestNewHealthServerRejectsInvalidInput(t *testing.T) {
	probe := newTestProbe(t, false)
	check := func(name string, srv *http.Server, err error) {
		if !errors.Is(err, ErrCPUWorkerInvalidConfig) {
			t.Fatalf("%s: err = %v, want errors.Is(err, ErrCPUWorkerInvalidConfig)", name, err)
		}
		if srv != nil {
			t.Fatalf("%s: server = %v with a rejected config, want nil", name, srv)
		}
	}
	for _, addr := range []string{"", "   ", "\t\n "} {
		srv, err := NewHealthServer(addr, probe)
		check("addr "+addr, srv, err)
	}
	srv, err := NewHealthServer("127.0.0.1:0", nil)
	check("nil probe", srv, err)
}

// TestNewHealthServerServesProbes asserts the HTTP contract and timeout bounds.
//
// Pre-conditions: a loopback listener is available and the probe checks are the
// deterministic ones built by newTestProbe.
// Post-conditions: /healthz answers 200 in both scenarios, /ready answers 200
// when every check passes and 503 when the object-store check fails, and all
// three read and idle timeouts are strictly positive.
func TestNewHealthServerServesProbes(t *testing.T) {
	cases := []struct {
		name      string
		s3Fails   bool
		wantReady int
	}{
		{"all checks pass", false, http.StatusOK},
		{"object store down", true, http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ln := mustListen(t)
			srv := mustHealthServer(t, ln.Addr().String(), tc.s3Fails)
			if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.IdleTimeout <= 0 {
				t.Fatalf("timeouts = (%s, %s, %s), want all > 0", srv.ReadHeaderTimeout, srv.ReadTimeout, srv.IdleTimeout)
			}
			serveErr := make(chan error, 1)
			go func() { serveErr <- srv.Serve(ln) }()
			t.Cleanup(func() { _ = srv.Close() })
			addr := ln.Addr().String()
			waitFor(t, testTimeout, func() bool { return portOpen(addr) }, "health server to accept connections")

			get := func(path string, want int) {
				code, err := httpGet(http.DefaultClient, "http://"+addr+path)
				if err != nil || code != want {
					t.Fatalf("GET %s = (%d, %v), want %d", path, code, err, want)
				}
			}
			get("/healthz", http.StatusOK)
			get("/ready", tc.wantReady)

			_ = srv.Close()
			if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.Fatalf("Serve err = %v, want nil or http.ErrServerClosed", err)
			}
		})
	}
}

// TestServeWorkerRejectsInvalidInput asserts ServeWorker validates every
// mandatory dependency before it touches the worker, the server or the socket.
//
// Pre-conditions: ServeWorker must reject a nil ctx, w, healthSrv or ln before
// calling Start or Serve.
// Post-conditions: each unusable argument yields an error matching
// ErrCPUWorkerInvalidConfig, returns within testTimeout, and never starts the
// worker.
func TestServeWorkerRejectsInvalidInput(t *testing.T) {
	addr := mustListen(t).Addr().String()
	health := func() *http.Server { return mustHealthServer(t, addr, false) }
	run := func(name string, ctx context.Context, w ManagedWorker, srv *http.Server, ln net.Listener) {
		t.Run(name, func(t *testing.T) {
			err := awaitRun(t, func() error { return ServeWorker(ctx, w, srv, ln, testLog) })
			if !errors.Is(err, ErrCPUWorkerInvalidConfig) {
				t.Fatalf("%s: err = %v, want errors.Is(err, ErrCPUWorkerInvalidConfig)", name, err)
			}
			if fw, ok := w.(*fakeWorker); ok && fw.starts.Load() != 0 {
				t.Fatalf("%s: Start calls = %d, want 0 for a rejected config", name, fw.starts.Load())
			}
		})
	}
	run("nil ctx", nil, &fakeWorker{}, health(), mustListen(t))
	run("nil worker", context.Background(), nil, health(), mustListen(t))
	run("nil health server", context.Background(), &fakeWorker{}, nil, mustListen(t))
	run("nil listener", context.Background(), &fakeWorker{}, health(), nil)
}

// TestServeWorkerStartFailure asserts a failed Start is surfaced and cleaned up.
//
// Pre-conditions: w.Start returns a sentinel error before any polling begins.
// Post-conditions: ServeWorker returns that same error quickly, without
// serving, and closes ln so its port stops accepting connections.
func TestServeWorkerStartFailure(t *testing.T) {
	startErr := errors.New("temporal task queue unavailable")
	ln := mustListen(t)
	addr := ln.Addr().String()
	srv := mustHealthServer(t, addr, false)
	w := &fakeWorker{startErr: startErr}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := awaitRun(t, func() error { return ServeWorker(ctx, w, srv, ln, testLog) })
	if !errors.Is(err, startErr) {
		t.Fatalf("ServeWorker err = %v, want errors.Is(err, %v)", err, startErr)
	}
	if w.starts.Load() != 1 {
		t.Fatalf("Start calls = %d, want 1", w.starts.Load())
	}
	waitFor(t, testTimeout, func() bool { return !portOpen(addr) }, "listener to be closed after a failed start")
}

// TestServeWorkerConcurrentRequestsAndCancellation is the -race lifecycle test.
//
// Pre-conditions: ServeWorker is started BEFORE any traffic or cancellation, so
// the concurrent clients have a live server answering /healthz and /ready.
// Post-conditions: ServeWorker returns nil once ctx is cancelled, Start ran and
// Stop ran exactly once, every pre-cancellation request completed with 200, the
// listener stops accepting, and all client goroutines have exited.
func TestServeWorkerConcurrentRequestsAndCancellation(t *testing.T) {
	ln := mustListen(t)
	addr := ln.Addr().String()
	srv := mustHealthServer(t, addr, false)
	w := &fakeWorker{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveErr := make(chan error, 1)
	go func() { serveErr <- ServeWorker(ctx, w, srv, ln, testLog) }()
	waitFor(t, testTimeout, func() bool { return portOpen(addr) }, "health server to accept connections")

	var ok, bad atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := &http.Client{Timeout: time.Second}
			for n := 0; n < 4; n++ {
				for _, path := range []string{"/healthz", "/ready"} {
					if code, err := httpGet(client, "http://"+addr+path); err != nil || code != http.StatusOK {
						bad.Add(1)
					} else {
						ok.Add(1)
					}
				}
			}
		}()
	}
	waitFor(t, testTimeout, func() bool { return ok.Load() >= 20 }, "concurrent probe traffic while serving")
	badBeforeCancel := bad.Load()
	cancel()

	err := awaitRun(t, func() error { return <-serveErr })
	wg.Wait()
	if err != nil {
		t.Fatalf("ServeWorker err = %v, want nil", err)
	}
	if w.starts.Load() != 1 || w.stops.Load() != 1 {
		t.Fatalf("Start/Stop calls = (%d, %d), want (1, 1)", w.starts.Load(), w.stops.Load())
	}
	if badBeforeCancel != 0 {
		t.Fatalf("%d probe requests failed before cancellation, want 0", badBeforeCancel)
	}
	waitFor(t, testTimeout, func() bool { return !portOpen(addr) }, "listener to be closed after ServeWorker returned")
}

// TestServeWorkerHealthServerFailure asserts a dead listener is fatal.
//
// Pre-conditions: healthSrv is valid but ln is already closed, so Serve fails
// immediately with an error other than http.ErrServerClosed.
// Post-conditions: ServeWorker returns a non-nil error quickly and calls
// w.Stop exactly once so no orphaned worker keeps polling.
func TestServeWorkerHealthServerFailure(t *testing.T) {
	ln := mustListen(t)
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("pre-close listener: %v", err)
	}
	srv := mustHealthServer(t, addr, false)
	w := &fakeWorker{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := awaitRun(t, func() error { return ServeWorker(ctx, w, srv, ln, testLog) })
	if err == nil {
		t.Fatalf("ServeWorker err = nil, want non-nil after the health server failed")
	}
	if errors.Is(err, ErrCPUWorkerInvalidConfig) {
		t.Fatalf("ServeWorker err = %v, want a serve failure rather than a config rejection", err)
	}
	if w.stops.Load() != 1 {
		t.Fatalf("Stop calls = %d, want exactly 1 after a serve failure", w.stops.Load())
	}
	if portOpen(addr) {
		t.Fatalf("closed listener became reachable")
	}
}
