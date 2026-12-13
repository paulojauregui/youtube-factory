package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Health probe route names and default probe tuning constants.
//
// Pre-conditions: none (compile-time constants only).
// Post-conditions: LivenessRoute and ReadinessRoute are stable, absolute URL
// paths suitable for direct registration on an *http.ServeMux, and
// DefaultProbeTimeout bounds a single dependency probe fan-out. The status
// strings are the exact wire values emitted by ProbeResponse.Status.
const (
	// LivenessRoute is the path serving the cheap liveness signal.
	LivenessRoute = "/healthz"
	// ReadinessRoute is the path serving the dependency-aware readiness signal.
	ReadinessRoute = "/ready"
	// DefaultProbeTimeout caps the total time allowed for a probe fan-out.
	DefaultProbeTimeout = 3 * time.Second
	// ProbeStatusOK is the liveness status emitted when the process is alive.
	ProbeStatusOK = "ok"
	// ProbeStatusReady is the readiness status emitted when all checks pass.
	ProbeStatusReady = "ready"
	// ProbeStatusNotReady is the readiness status emitted when any check fails.
	ProbeStatusNotReady = "not_ready"
)

// Readiness dependency report keys, fixed to keep the Checks array stable.
//
// Pre-conditions: none (compile-time constants only).
// Post-conditions: each constant is the wire value of DependencyProbeResult.Name
// for exactly one ProbeFunc and occupies the matching fixed index of the Checks
// slice: probeDependencyDB at 0, probeDependencyTemporal at 1 and
// probeDependencyS3 at 2.
const (
	// probeDependencyDB names the checkDB result.
	probeDependencyDB = "cnpg"
	// probeDependencyTemporal names the checkTemporal result.
	probeDependencyTemporal = "temporal"
	// probeDependencyS3 names the checkS3 result.
	probeDependencyS3 = "s3"
)

// ErrProbeInvalidConfig is the sentinel returned by NewProbeHandler when a
// required dependency probe is missing or otherwise unusable.
//
// Pre-conditions: none.
// Post-conditions: callers must compare with errors.Is; the message is
// treated as a stable identifier and must not be parsed for content.
var ErrProbeInvalidConfig = errors.New("web: invalid probe handler config")

// ProbeFunc reports the health of a single upstream dependency.
//
// Pre-conditions: ctx is non-nil and its deadline/cancellation is honoured
// cooperatively by the implementation. Implementations must not block
// indefinitely and must not mutate shared state visible to request handling.
// Post-conditions: a nil error means the dependency is considered healthy; a
// non-nil error means unhealthy, and its Error() text is surfaced verbatim in
// DependencyProbeResult.Error.
type ProbeFunc func(ctx context.Context) error

// ProbeHandlerConfig is the caller-supplied input for NewProbeHandler.
//
// Pre-conditions: CheckDB, CheckTemporal and CheckS3 must all be non-nil.
// Timeout, when non-zero, must be strictly positive. Clock, when non-nil,
// must be side-effect free and must return values from a source suitable for
// latency measurement.
// Post-conditions: the zero values of Timeout and Clock are resolved to
// DefaultProbeTimeout and time.Now respectively by NewProbeHandler; the
// struct itself is treated as read-only input and is never mutated.
type ProbeHandlerConfig struct {
	// CheckDB probes the primary database.
	CheckDB ProbeFunc
	// CheckTemporal probes the Temporal control plane.
	CheckTemporal ProbeFunc
	// CheckS3 probes the object storage endpoint.
	CheckS3 ProbeFunc
	// Timeout bounds the whole probe fan-out; zero selects DefaultProbeTimeout.
	Timeout time.Duration
	// Clock returns the current time; nil selects time.Now.
	Clock func() time.Time
}

// DependencyProbeResult is the per-dependency outcome emitted by the
// readiness endpoint.
//
// Pre-conditions: none (value is produced by this package only).
// Post-conditions: Name is non-empty and stable; LatencyMS is never negative;
// Error is empty exactly when Healthy is true.
type DependencyProbeResult struct {
	Name      string `json:"name"`
	Healthy   bool   `json:"healthy"`
	LatencyMS int64  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

// ProbeResponse is the JSON body returned by the probe endpoints.
//
// Pre-conditions: none (value is produced by this package only).
// Post-conditions: Status is one of ProbeStatusOK, ProbeStatusReady or
// ProbeStatusNotReady. CheckedAt is stamped with the handler clock. Checks is
// populated only for readiness responses and is omitted when empty.
type ProbeResponse struct {
	Status    string                  `json:"status"`
	CheckedAt time.Time               `json:"checked_at"`
	Checks    []DependencyProbeResult `json:"checks,omitempty"`
}

// ProbeHandler serves liveness and readiness probes for the HTTP surface.
//
// Pre-conditions: instances must be built by NewProbeHandler so that every
// field is normalised; a zero-value ProbeHandler is not valid for serving.
// Post-conditions: the struct is immutable after construction and is safe
// for concurrent use by multiple goroutines.
type ProbeHandler struct {
	checkDB       ProbeFunc
	checkTemporal ProbeFunc
	checkS3       ProbeFunc
	timeout       time.Duration
	clock         func() time.Time
}

// NewProbeHandler validates cfg and builds a ready-to-serve ProbeHandler.
//
// Pre-conditions: cfg.CheckDB, cfg.CheckTemporal and cfg.CheckS3 must be
// non-nil. cfg.Timeout must be zero or strictly positive. cfg.Clock must be
// nil or a pure time source.
// Post-conditions: on success a non-nil *ProbeHandler is returned with a
// normalised timeout (DefaultProbeTimeout when cfg.Timeout is zero) and clock
// (time.Now when cfg.Clock is nil), and err is nil. On failure a nil handler
// is returned together with an error satisfying errors.Is(err,
// ErrProbeInvalidConfig). cfg is never mutated.
func NewProbeHandler(cfg ProbeHandlerConfig) (*ProbeHandler, error) {
	if cfg.CheckDB == nil || cfg.CheckTemporal == nil || cfg.CheckS3 == nil {
		return nil, ErrProbeInvalidConfig
	}
	if cfg.Timeout < 0 {
		return nil, ErrProbeInvalidConfig
	}

	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = DefaultProbeTimeout
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	return &ProbeHandler{
		checkDB:       cfg.CheckDB,
		checkTemporal: cfg.CheckTemporal,
		checkS3:       cfg.CheckS3,
		timeout:       timeout,
		clock:         clock,
	}, nil
}

// RegisterRoutes attaches the liveness and readiness handlers to mux.
//
// Pre-conditions: mux must be a *http.ServeMux that has not already been
// handed to a listening server, since registration after Serve panics. Each
// route may be registered at most once per mux.
// Post-conditions: LivenessRoute is bound to h.HandleHealthz and
// ReadinessRoute is bound to h.HandleReady. If h or mux is nil the call is a
// no-op and does not panic.
func (h *ProbeHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mux.HandleFunc(LivenessRoute, h.HandleHealthz)
	mux.HandleFunc(ReadinessRoute, h.HandleReady)
}

// prepareProbe applies the header and method policy shared by every probe route.
//
// Pre-conditions: w and r must be non-nil. w.Header() must still be mutable, so
// prepareProbe must run before any WriteHeader call on the response.
// Post-conditions: writeQueueSecurityHeaders has run and
// "Cache-Control: no-store" is set for accepted and rejected requests alike.
// For GET and HEAD the return value is true and no body was written. For any
// other method the return value is false, "Allow: GET, HEAD" is set and a 405
// was written via http.Error; callers must return immediately.
func (h *ProbeHandler) prepareProbe(w http.ResponseWriter, r *http.Request) bool {
	writeQueueSecurityHeaders(w)
	w.Header().Set("Cache-Control", "no-store")

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	return true
}

// writeProbeJSON serialises payload as the JSON body of a probe response.
//
// Pre-conditions: w and r must be non-nil; w.Header() must still be mutable so
// the media type can be set before the status line is flushed; statusCode must
// be a valid HTTP status code.
// Post-conditions: "Content-Type: application/json; charset=utf-8" is set,
// statusCode is sent via w.WriteHeader and, for methods other than HEAD, the
// marshalled payload plus a trailing newline is written as the body; HEAD
// carries the headers and status with an empty body. A marshalling failure
// degrades to a 500 rather than emitting a partial body.
func (h *ProbeHandler) writeProbeJSON(w http.ResponseWriter, r *http.Request, statusCode int, payload ProbeResponse) {
	body, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	body = append(body, '\n')

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

// runDependencyProbe executes one ProbeFunc and projects its outcome.
//
// Pre-conditions: ctx must be non-nil and must carry the probe deadline; name
// must be the stable report key for fn; fn must be non-nil.
// Post-conditions: fn is invoked exactly once and a panic escaping fn is
// recovered and reported as a "probe panic: ..." error instead of unwinding into
// the server. LatencyMS is the wall time spent inside fn and is never negative.
// Healthy is true exactly when fn returned nil and ctx was still live
// afterwards, so a probe that ignores its deadline and returns nil is still
// reported unhealthy; Error holds the failure text in that case and is empty
// otherwise.
func (h *ProbeHandler) runDependencyProbe(ctx context.Context, name string, fn ProbeFunc) DependencyProbeResult {
	result := DependencyProbeResult{Name: name}

	start := time.Now()
	err := func() (err error) {
		defer func() {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("probe panic: %v", rec)
			}
		}()
		return fn(ctx)
	}()
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}

	result.Healthy = err == nil
	result.LatencyMS = time.Since(start).Milliseconds()
	if err != nil {
		result.Error = err.Error()
	}
	return result
}

// allChecksHealthy reports whether every dependency in the report passed.
//
// Pre-conditions: checks must be the complete report produced by HandleReady; an
// empty slice is not considered healthy since no dependency was verified.
// Post-conditions: returns true only when checks is non-empty and every entry
// has Healthy true; checks is not mutated.
func allChecksHealthy(checks []DependencyProbeResult) bool {
	if len(checks) == 0 {
		return false
	}
	for _, c := range checks {
		if !c.Healthy {
			return false
		}
	}
	return true
}

// HandleHealthz answers the liveness probe on LivenessRoute.
//
// Pre-conditions: w and r must be non-nil; the request may carry no body.
// Post-conditions: the shared policy of prepareProbe has been applied, so the
// queue security headers and "Cache-Control: no-store" are present and any
// method outside GET/HEAD answered 405 with "Allow: GET, HEAD". An accepted
// request answers 200 with a ProbeResponse whose Status is ProbeStatusOK and
// whose CheckedAt is h.clock() in UTC. checkDB, checkTemporal and checkS3 are
// never called and Checks stays empty, so liveness stays independent of
// upstream health. HEAD responses carry the headers without a body.
func (h *ProbeHandler) HandleHealthz(w http.ResponseWriter, r *http.Request) {
	if !h.prepareProbe(w, r) {
		return
	}

	h.writeProbeJSON(w, r, http.StatusOK, ProbeResponse{
		Status:    ProbeStatusOK,
		CheckedAt: h.clock().UTC(),
	})
}

// HandleReady answers the readiness probe on ReadinessRoute.
//
// Pre-conditions: w and r must be non-nil; r.Context() must be honoured so a
// cancelled request stops the probe fan-out early; h must be built by
// NewProbeHandler so every ProbeFunc is non-nil.
// Post-conditions: the shared policy of prepareProbe has been applied. The three
// dependency probes run concurrently under a context derived from r.Context()
// with h.timeout, and are stored at the fixed indices 0, 1 and 2 of Checks so
// the report order is always cnpg, temporal, s3 regardless of completion order.
// Every dependency is reported exactly once. When all three are healthy the
// response is 200 with Status ProbeStatusReady, otherwise it is 503 with Status
// ProbeStatusNotReady; CheckedAt is h.clock() in UTC. A panic or a timeout in
// one probe degrades only that entry.
func (h *ProbeHandler) HandleReady(w http.ResponseWriter, r *http.Request) {
	if !h.prepareProbe(w, r) {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	specs := []struct {
		name string
		fn   ProbeFunc
	}{
		{probeDependencyDB, h.checkDB},
		{probeDependencyTemporal, h.checkTemporal},
		{probeDependencyS3, h.checkS3},
	}

	checks := make([]DependencyProbeResult, len(specs))
	var wg sync.WaitGroup
	wg.Add(len(specs))
	for i, spec := range specs {
		go func(i int, name string, fn ProbeFunc) {
			defer wg.Done()
			checks[i] = h.runDependencyProbe(ctx, name, fn)
		}(i, spec.name, spec.fn)
	}
	wg.Wait()

	statusCode, status := http.StatusServiceUnavailable, ProbeStatusNotReady
	if allChecksHealthy(checks) {
		statusCode, status = http.StatusOK, ProbeStatusReady
	}

	h.writeProbeJSON(w, r, statusCode, ProbeResponse{
		Status:    status,
		CheckedAt: h.clock().UTC(),
		Checks:    checks,
	})
}
