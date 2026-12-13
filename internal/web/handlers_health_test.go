package web

// Probe handler contract tests: configuration validation, liveness, readiness
// ordering, timeout, cancellation and panic recovery, parallel probe execution
// and the triage keyboard asset served through the hardened static handler.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// probeFrozenTime is the single instant reported by probeClock.
var probeFrozenTime = time.Date(2026, time.March, 14, 9, 26, 53, 0, time.UTC)

// probeDependencyNames is the deterministic report order emitted by /ready.
var probeDependencyNames = []string{"cnpg", "temporal", "s3"}

// probeSecurityHeaders are the headers every probe response must carry.
var probeSecurityHeaders = [][2]string{
	{"Content-Security-Policy", StrictCSPHeader},
	{"X-Content-Type-Options", "nosniff"},
	{"X-Frame-Options", "DENY"},
	{"Referrer-Policy", "no-referrer"},
}

// probeJSONHeaders are the cache and media headers a JSON probe body needs.
var probeJSONHeaders = [][2]string{
	{"Content-Type", "application/json; charset=utf-8"},
	{"Cache-Control", "no-store"},
}

// probeAllowMethods is the exact Allow value required on a rejected method.
const probeAllowMethods = "GET, HEAD"

// probeClock is the deterministic clock shared by all probe assertions.
// Pre-conditions: none. Post-conditions: returns probeFrozenTime, never the wall clock.
func probeClock() time.Time { return probeFrozenTime }

// probeInstant builds a ProbeFunc that always reports healthy.
// Pre-conditions: calls is a counter dedicated to this probe.
// Post-conditions: the returned func returns nil and increments calls once.
func probeInstant(calls *atomic.Int32) ProbeFunc {
	return func(ctx context.Context) error {
		calls.Add(1)
		return nil
	}
}

// probeFailing builds a ProbeFunc that always reports unhealthy.
// Pre-conditions: calls is a counter; msg is a non-empty diagnostic.
// Post-conditions: the returned func increments calls and returns errors.New(msg).
func probeFailing(calls *atomic.Int32, msg string) ProbeFunc {
	return func(ctx context.Context) error {
		calls.Add(1)
		return errors.New(msg)
	}
}

// probeSleeping builds a ProbeFunc that blocks for d unless ctx ends first.
// Pre-conditions: calls is a counter; d is greater than zero.
// Post-conditions: the returned func returns nil after d or ctx.Err() on cancellation.
func probeSleeping(calls *atomic.Int32, d time.Duration) ProbeFunc {
	return func(ctx context.Context) error {
		calls.Add(1)
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
}

// probeCfg assembles a valid, fast and deterministic handler config.
// Pre-conditions: t is live; db, temporal and s3 are non-nil probes.
// Post-conditions: returns a config accepted by NewProbeHandler using probeClock.
func probeCfg(t *testing.T, db, temporal, s3 ProbeFunc) ProbeHandlerConfig {
	t.Helper()
	return ProbeHandlerConfig{
		CheckDB: db, CheckTemporal: temporal, CheckS3: s3,
		Timeout: time.Second, Clock: probeClock,
	}
}

// probeBuild builds a handler or fails the test.
// Pre-conditions: t is live; cfg is a config produced by probeCfg.
// Post-conditions: returns a non-nil *ProbeHandler with a normalised timeout.
func probeBuild(t *testing.T, cfg ProbeHandlerConfig) *ProbeHandler {
	t.Helper()
	h, err := NewProbeHandler(cfg)
	if err != nil || h == nil {
		t.Fatalf("NewProbeHandler: handler=%v err=%v", h, err)
	}
	return h
}

// probeMux wires cfg into a fresh ServeMux through RegisterRoutes.
// Pre-conditions: t is live; cfg is a config produced by probeCfg.
// Post-conditions: returns a mux serving LivenessRoute and ReadinessRoute.
func probeMux(t *testing.T, cfg ProbeHandlerConfig) *http.ServeMux {
	t.Helper()
	mux := http.NewServeMux()
	probeBuild(t, cfg).RegisterRoutes(mux)
	return mux
}

// probeDo issues one request against handler and returns the flushed recorder.
// Pre-conditions: t is live; handler is non-nil; path is absolute.
// Post-conditions: returns the recorder populated by ServeHTTP.
func probeDo(t *testing.T, handler http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	rec.Flush()
	return rec
}

// probeDecode unmarshals the ProbeResponse carried by rec.
// Pre-conditions: t is live; rec holds a completed JSON body.
// Post-conditions: returns the decoded payload or fails the test.
func probeDecode(t *testing.T, rec *httptest.ResponseRecorder) ProbeResponse {
	t.Helper()
	var got ProbeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode probe body %q: %v", rec.Body.String(), err)
	}
	return got
}

// probeByName indexes a readiness report by dependency name.
// Pre-conditions: t is live; checks carries at most one entry per name.
// Post-conditions: returns a lookup map or fails the test on duplicates.
func probeByName(t *testing.T, checks []DependencyProbeResult) map[string]DependencyProbeResult {
	t.Helper()
	byName := make(map[string]DependencyProbeResult, len(checks))
	for _, c := range checks {
		if _, dup := byName[c.Name]; dup {
			t.Fatalf("duplicate dependency %q in %v", c.Name, checks)
		}
		byName[c.Name] = c
	}
	return byName
}

// probeStatus verifies the recorded status code.
// Pre-conditions: t is live; label identifies the request under test.
// Post-conditions: fails the test unless rec.Code equals want.
func probeStatus(t *testing.T, rec *httptest.ResponseRecorder, want int, label string) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("%s status = %d, want %d (body %q)", label, rec.Code, want, rec.Body.String())
	}
}

// probeHeaders verifies the security baseline plus any exact extra headers.
// Pre-conditions: t is live; rec holds a completed response; extra lists exact pairs.
// Post-conditions: fails the test for each header that deviates from policy.
func probeHeaders(t *testing.T, rec *httptest.ResponseRecorder, extra ...[2]string) {
	t.Helper()
	for _, h := range append(append([][2]string{}, probeSecurityHeaders...), extra...) {
		if got := rec.Header().Get(h[0]); got != h[1] {
			t.Errorf("header %s = %q, want %q", h[0], got, h[1])
		}
	}
}

// probeCalls verifies how many times each probe ran, in report order.
// Pre-conditions: t is live; counters holds one counter per probeDependencyNames entry.
// Post-conditions: fails the test for every counter that differs from want.
func probeCalls(t *testing.T, counters []atomic.Int32, want int32) {
	t.Helper()
	for i, name := range probeDependencyNames {
		if got := counters[i].Load(); got != want {
			t.Errorf("%s probe called %d times, want %d", name, got, want)
		}
	}
}

// probeMustNotPanic runs fn once and reports an escaped panic as a failure.
// Pre-conditions: t is live; fn is non-nil; label describes the call under test.
// Post-conditions: fn has run and no panic reached the test runner.
func probeMustNotPanic(t *testing.T, label string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("%s panicked: %v", label, r)
		}
	}()
	fn()
}

// TestProbeHandler pins the ProbeHandler contract: config validation, liveness
// independence, deterministic readiness reporting, timeout, cancellation and
// panic enforcement, and parallel probe execution.
// Pre-conditions: handlers_health.go exposes the documented probe symbols.
// Post-conditions: every documented invariant is asserted or the test fails.
func TestProbeHandler(t *testing.T) {
	t.Parallel()

	// (a) Configuration validation.
	t.Run("rejects_invalid_config", func(t *testing.T) {
		t.Parallel()
		var unused atomic.Int32
		for _, tc := range []struct {
			name   string
			mutate func(*ProbeHandlerConfig)
		}{
			{"nil_check_db", func(c *ProbeHandlerConfig) { c.CheckDB = nil }},
			{"nil_check_temporal", func(c *ProbeHandlerConfig) { c.CheckTemporal = nil }},
			{"nil_check_s3", func(c *ProbeHandlerConfig) { c.CheckS3 = nil }},
			{"negative_timeout", func(c *ProbeHandlerConfig) { c.Timeout = -time.Millisecond }},
		} {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cfg := probeCfg(t, probeInstant(&unused), probeInstant(&unused), probeInstant(&unused))
				tc.mutate(&cfg)
				if h, err := NewProbeHandler(cfg); !errors.Is(err, ErrProbeInvalidConfig) || h != nil {
					t.Fatalf("NewProbeHandler = (%v, %v), want (nil, ErrProbeInvalidConfig)", h, err)
				}
			})
		}
	})

	t.Run("zero_timeout_falls_back_to_default", func(t *testing.T) {
		t.Parallel()
		var counters [3]atomic.Int32
		cfg := probeCfg(t, probeInstant(&counters[0]), probeInstant(&counters[1]), probeInstant(&counters[2]))
		cfg.Timeout = 0
		if got := probeBuild(t, cfg).timeout; got != DefaultProbeTimeout {
			t.Fatalf("timeout = %v, want DefaultProbeTimeout %v", got, DefaultProbeTimeout)
		}
	})

	t.Run("register_routes_tolerates_nil_inputs", func(t *testing.T) {
		t.Parallel()
		var counters [3]atomic.Int32
		h := probeBuild(t, probeCfg(t, probeInstant(&counters[0]), probeInstant(&counters[1]), probeInstant(&counters[2])))
		probeMustNotPanic(t, "RegisterRoutes(nil mux)", func() { h.RegisterRoutes(nil) })
		var absent *ProbeHandler
		probeMustNotPanic(t, "RegisterRoutes(nil handler)", func() { absent.RegisterRoutes(http.NewServeMux()) })
	})

	// (b) Liveness answers without ever consulting a dependency.
	t.Run("healthz", func(t *testing.T) {
		t.Parallel()
		var counters [3]atomic.Int32
		mux := probeMux(t, probeCfg(t, probeInstant(&counters[0]), probeInstant(&counters[1]), probeInstant(&counters[2])))

		get := probeDo(t, mux, http.MethodGet, LivenessRoute)
		probeStatus(t, get, http.StatusOK, "GET "+LivenessRoute)
		probeHeaders(t, get, probeJSONHeaders...)
		body := probeDecode(t, get)
		if body.Status != ProbeStatusOK || len(body.Checks) != 0 || !body.CheckedAt.Equal(probeFrozenTime) {
			t.Fatalf("liveness body = %+v, want status %q, no checks, checked_at %v", body, ProbeStatusOK, probeFrozenTime)
		}

		head := probeDo(t, mux, http.MethodHead, LivenessRoute)
		probeStatus(t, head, http.StatusOK, "HEAD "+LivenessRoute)
		probeHeaders(t, head, probeJSONHeaders...)
		if head.Body.Len() != 0 {
			t.Errorf("HEAD %s body = %q, want empty", LivenessRoute, head.Body.String())
		}

		post := probeDo(t, mux, http.MethodPost, LivenessRoute)
		probeStatus(t, post, http.StatusMethodNotAllowed, "POST "+LivenessRoute)
		probeHeaders(t, post)
		if got := post.Header().Get("Allow"); got != probeAllowMethods {
			t.Errorf("POST %s Allow = %q, want %q", LivenessRoute, got, probeAllowMethods)
		}
		probeCalls(t, counters[:], 0)
	})

	// (c) Readiness reports every dependency in a fixed order.
	t.Run("ready", func(t *testing.T) {
		t.Parallel()

		t.Run("all_healthy", func(t *testing.T) {
			t.Parallel()
			var counters [3]atomic.Int32
			mux := probeMux(t, probeCfg(t,
				probeInstant(&counters[0]), probeInstant(&counters[1]), probeInstant(&counters[2])))
			rec := probeDo(t, mux, http.MethodGet, ReadinessRoute)
			probeStatus(t, rec, http.StatusOK, "GET "+ReadinessRoute)
			probeHeaders(t, rec, probeJSONHeaders...)

			body := probeDecode(t, rec)
			if body.Status != ProbeStatusReady || !body.CheckedAt.Equal(probeFrozenTime) {
				t.Fatalf("readiness body = %+v, want status %q, checked_at %v", body, ProbeStatusReady, probeFrozenTime)
			}
			if len(body.Checks) != len(probeDependencyNames) {
				t.Fatalf("checks = %v, want %d entries", body.Checks, len(probeDependencyNames))
			}
			for i, c := range body.Checks {
				if c.Name != probeDependencyNames[i] {
					t.Errorf("checks[%d].Name = %q, want %q", i, c.Name, probeDependencyNames[i])
				}
				if !c.Healthy || c.Error != "" || c.LatencyMS < 0 {
					t.Errorf("check %s = %+v, want healthy, empty error, latency >= 0", c.Name, c)
				}
			}
			probeCalls(t, counters[:], 1)
		})

		t.Run("method_matrix", func(t *testing.T) {
			t.Parallel()
			var counters [3]atomic.Int32
			mux := probeMux(t, probeCfg(t,
				probeInstant(&counters[0]), probeInstant(&counters[1]), probeInstant(&counters[2])))

			head := probeDo(t, mux, http.MethodHead, ReadinessRoute)
			probeStatus(t, head, http.StatusOK, "HEAD "+ReadinessRoute)
			probeHeaders(t, head, probeJSONHeaders...)
			if head.Body.Len() != 0 {
				t.Errorf("HEAD %s body = %q, want empty", ReadinessRoute, head.Body.String())
			}

			post := probeDo(t, mux, http.MethodPost, ReadinessRoute)
			probeStatus(t, post, http.StatusMethodNotAllowed, "POST "+ReadinessRoute)
			probeHeaders(t, post)
			if got := post.Header().Get("Allow"); got != probeAllowMethods {
				t.Errorf("POST %s Allow = %q, want %q", ReadinessRoute, got, probeAllowMethods)
			}
		})

		// Sequential so each case owns its counters and wire name.
		t.Run("single_dependency_failure_yields_503", func(t *testing.T) {
			for _, tc := range []struct {
				name, failure string
				index         int
			}{
				{"cnpg", "cnpg: connection refused", 0},
				{"temporal", "temporal: namespace unavailable", 1},
				{"s3", "s3: head bucket denied", 2},
			} {
				var counters [3]atomic.Int32
				probes := []ProbeFunc{
					probeInstant(&counters[0]), probeInstant(&counters[1]), probeInstant(&counters[2]),
				}
				probes[tc.index] = probeFailing(&counters[tc.index], tc.failure)
				rec := probeDo(t, probeMux(t, probeCfg(t, probes[0], probes[1], probes[2])),
					http.MethodGet, ReadinessRoute)
				probeStatus(t, rec, http.StatusServiceUnavailable, "GET "+ReadinessRoute+"/"+tc.name)
				probeHeaders(t, rec, probeJSONHeaders...)

				body := probeDecode(t, rec)
				if body.Status != ProbeStatusNotReady {
					t.Fatalf("status = %q, want %q", body.Status, ProbeStatusNotReady)
				}
				if len(body.Checks) != len(probeDependencyNames) {
					t.Fatalf("checks = %v, want %d entries", body.Checks, len(probeDependencyNames))
				}
				byName := probeByName(t, body.Checks)
				if bad := byName[tc.name]; bad.Healthy || !strings.Contains(bad.Error, tc.failure) {
					t.Errorf("check %s = %+v, want unhealthy with error %q", tc.name, bad, tc.failure)
				}
				for _, other := range probeDependencyNames {
					if c := byName[other]; other != tc.name && (!c.Healthy || c.Error != "") {
						t.Errorf("dependency %s = %+v, want healthy while %s fails", other, c, tc.name)
					}
				}
				probeCalls(t, counters[:], 1)
			}
		})

		t.Run("slow_probe_times_out", func(t *testing.T) {
			t.Parallel()
			var counters [3]atomic.Int32
			cfg := probeCfg(t, probeInstant(&counters[0]),
				probeSleeping(&counters[1], 2*time.Second), probeInstant(&counters[2]))
			cfg.Timeout = 25 * time.Millisecond
			start := time.Now()
			rec := probeDo(t, probeMux(t, cfg), http.MethodGet, ReadinessRoute)
			if elapsed := time.Since(start); elapsed >= 800*time.Millisecond {
				t.Fatalf("probe timeout not enforced: %v elapsed for Timeout=%v", elapsed, cfg.Timeout)
			}
			probeStatus(t, rec, http.StatusServiceUnavailable, "slow "+ReadinessRoute)

			body := probeDecode(t, rec)
			if body.Status != ProbeStatusNotReady || len(body.Checks) != len(probeDependencyNames) {
				t.Fatalf("body = %+v, want status %q and %d checks", body, ProbeStatusNotReady, len(probeDependencyNames))
			}
			byName := probeByName(t, body.Checks)
			if byName["temporal"].Healthy {
				t.Errorf("timed out dependency reported healthy: %+v", byName["temporal"])
			}
			for _, name := range []string{"cnpg", "s3"} {
				if c := byName[name]; !c.Healthy || c.Error != "" {
					t.Errorf("dependency %s = %+v, want healthy", name, c)
				}
			}
		})

		t.Run("canceled_request_context_yields_503", func(t *testing.T) {
			t.Parallel()
			var counters [3]atomic.Int32
			ctxProbe := func(ctx context.Context) error {
				counters[0].Add(1)
				return ctx.Err()
			}
			mux := probeMux(t, probeCfg(t, ctxProbe,
				probeInstant(&counters[1]), probeInstant(&counters[2])))

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, ReadinessRoute, nil).WithContext(ctx))
			probeStatus(t, rec, http.StatusServiceUnavailable, "canceled "+ReadinessRoute)
			body := probeDecode(t, rec)
			if body.Status != ProbeStatusNotReady {
				t.Fatalf("status = %q, want %q", body.Status, ProbeStatusNotReady)
			}
			if c := probeByName(t, body.Checks)["cnpg"]; c.Healthy || c.Error == "" {
				t.Errorf("canceled dependency = %+v, want unhealthy with a cancellation error", c)
			}
		})

		t.Run("panicking_probe_yields_503", func(t *testing.T) {
			t.Parallel()
			var counters [3]atomic.Int32
			panicking := func(ctx context.Context) error { panic("probe exploded") }
			mux := probeMux(t, probeCfg(t, probeInstant(&counters[0]),
				panicking, probeInstant(&counters[2])))

			var rec *httptest.ResponseRecorder
			probeMustNotPanic(t, "HandleReady with a panicking probe", func() {
				rec = probeDo(t, mux, http.MethodGet, ReadinessRoute)
			})
			probeStatus(t, rec, http.StatusServiceUnavailable, "panicking "+ReadinessRoute)
			probeHeaders(t, rec, probeJSONHeaders...)

			body := probeDecode(t, rec)
			if body.Status != ProbeStatusNotReady {
				t.Fatalf("status = %q, want %q", body.Status, ProbeStatusNotReady)
			}
			byName := probeByName(t, body.Checks)
			if bad := byName["temporal"]; bad.Healthy || bad.Error == "" {
				t.Errorf("panicking dependency = %+v, want unhealthy with a non-empty error", bad)
			}
			for _, name := range []string{"cnpg", "s3"} {
				if c := byName[name]; !c.Healthy || c.Error != "" {
					t.Errorf("dependency %s = %+v, want healthy while temporal panics", name, c)
				}
			}
		})
	})

	// (d) Probes must overlap: the barrier only releases once three are inside.
	t.Run("probes_run_in_parallel", func(t *testing.T) {
		t.Parallel()
		var inside, peak atomic.Int32
		release := make(chan struct{})
		gated := func(ctx context.Context) error {
			depth := inside.Add(1)
			for {
				old := peak.Load()
				if depth <= old || peak.CompareAndSwap(old, depth) {
					break
				}
			}
			defer inside.Add(-1)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		cfg := probeCfg(t, gated, gated, gated)
		cfg.Timeout = 2 * time.Second
		mux := probeMux(t, cfg)

		const requests = 6
		codes := make(chan int, requests)
		var wg sync.WaitGroup
		for i := 0; i < requests; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, ReadinessRoute, nil))
				codes <- rec.Code
			}()
		}
		deadline := time.Now().Add(2 * time.Second)
		for peak.Load() < 3 && time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
		}
		close(release)
		wg.Wait()
		close(codes)

		if got := peak.Load(); got < 3 {
			t.Fatalf("peak concurrent probes = %d, want >= 3", got)
		}
		for code := range codes {
			if code != http.StatusOK {
				t.Fatalf("parallel %s status = %d, want %d", ReadinessRoute, code, http.StatusOK)
			}
		}
	})
}

// probeAssetMarkers are the tokens the triage keyboard layer must ship with.
var probeAssetMarkers = []string{
	`"use strict"`, "command-palette", "shortcut-dialog", "palette-search",
	"safezone-overlay", "toast-region", "beforeunload", "Escape", "MEDIA_403_EXPIRED",
}

// TestTriageKeysAsset pins the triage keyboard asset: the embedded source is
// free of remote URLs and carries every required token, and the hardened
// static handler serves it with ETag negotiation, HEAD support and 405s.
// Pre-conditions: static/js/triage-keys.js is embedded through go:embed.
// Post-conditions: source and served bytes satisfy the asset contract or the test fails.
func TestTriageKeysAsset(t *testing.T) {
	t.Parallel()

	const assetPath = "js/triage-keys.js"

	src, err := ReadStaticAsset(assetPath)
	if err != nil || len(src) == 0 {
		t.Fatalf("ReadStaticAsset(%q) = (%d bytes, %v), want non-empty", assetPath, len(src), err)
	}
	text := string(src)
	for _, scheme := range []string{"http://", "https://"} {
		if n := strings.Count(text, scheme); n != 0 {
			t.Errorf("%s contains %d references to %s, want none", assetPath, n, scheme)
		}
	}
	for _, marker := range probeAssetMarkers {
		if !strings.Contains(text, marker) {
			t.Errorf("%s missing required token %q", assetPath, marker)
		}
	}

	t.Run("served_by_static_handler", func(t *testing.T) {
		t.Parallel()
		handler := StaticHandler()
		if handler == nil {
			t.Fatal("StaticHandler returned nil")
		}
		url := StaticURLPrefix + assetPath
		get := probeDo(t, handler, http.MethodGet, url)
		probeStatus(t, get, http.StatusOK, "GET "+url)
		probeHeaders(t, get,
			[2]string{"Cache-Control", CacheControlStatic},
			[2]string{"Content-Type", "text/javascript; charset=utf-8"},
		)
		if !bytes.Equal(get.Body.Bytes(), src) {
			t.Errorf("GET %s body differs from the embedded asset", url)
		}
		etag := get.Header().Get("ETag")
		if !strings.HasPrefix(etag, `"`) || !strings.HasSuffix(etag, `"`) {
			t.Fatalf("GET %s ETag = %q, want a quoted validator", url, etag)
		}

		ifNone := httptest.NewRequest(http.MethodGet, url, nil)
		ifNone.Header.Set("If-None-Match", etag)
		notModified := httptest.NewRecorder()
		handler.ServeHTTP(notModified, ifNone)
		probeStatus(t, notModified, http.StatusNotModified, "conditional GET "+url)
		if notModified.Body.Len() != 0 {
			t.Errorf("304 body = %q, want empty", notModified.Body.String())
		}

		head := probeDo(t, handler, http.MethodHead, url)
		probeStatus(t, head, http.StatusOK, "HEAD "+url)
		if head.Body.Len() != 0 || head.Header().Get("ETag") != etag {
			t.Errorf("HEAD %s body = %q, ETag = %q, want empty body and %q", url, head.Body.String(), head.Header().Get("ETag"), etag)
		}

		post := probeDo(t, handler, http.MethodPost, url)
		probeStatus(t, post, http.StatusMethodNotAllowed, "POST "+url)
		if got := post.Header().Get("Allow"); got != probeAllowMethods {
			t.Errorf("POST %s Allow = %q, want %q", url, got, probeAllowMethods)
		}
	})
}
