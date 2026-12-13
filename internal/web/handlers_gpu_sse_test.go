package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

// testHealthNow is the pinned clock instant used by every health fixture.
// Pre-conditions: none. Post-conditions: fixture Clock implementations return it unchanged.
var testHealthNow = time.Date(2026, time.March, 14, 14, 0, 0, 0, time.UTC)

// fakeHealthAuth is a mutex-guarded SessionAuthenticator double.
// Pre-conditions: the zero value authenticates nothing. Post-conditions: IsAuthenticated mirrors ok and never mutates the request.
type fakeHealthAuth struct {
	mu sync.Mutex
	ok bool
}

// IsAuthenticated reports the currently scripted session verdict.
// Pre-conditions: none. Post-conditions: returns the scripted verdict without mutating the request or the double.
func (f *fakeHealthAuth) IsAuthenticated(r *http.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ok
}

// fakeHealthProvider is a mutex-guarded GPUHealthProvider double.
// Pre-conditions: the zero value serves an empty snapshot with no errors. Post-conditions: each method counts its invocations and never blocks.
type fakeHealthProvider struct {
	mu           sync.Mutex
	snap         GPUHealthSnapshot
	loadErr      error
	probeErr     error
	restoreErr   error
	probeRes     VLLMStatusSnapshot
	loadCalls    int
	probeCalls   int
	restoreCalls int
	lastMode     gpuexec.PauseMode
}

// LoadHealthSnapshot returns the scripted snapshot, or the scripted load error.
func (f *fakeHealthProvider) LoadHealthSnapshot(ctx context.Context) (GPUHealthSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loadCalls++
	return f.snap, f.loadErr
}

// ProbeVLLM returns the scripted VLLM probe result, or the scripted probe error.
// Pre-conditions: none. Post-conditions: probeCalls increments by one and the returned snapshot is f.probeRes.
func (f *fakeHealthProvider) ProbeVLLM(ctx context.Context) (VLLMStatusSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.probeCalls++
	if f.probeErr != nil {
		return VLLMStatusSnapshot{}, f.probeErr
	}
	return f.probeRes, nil
}

// RetryRestoreLLM records the requested pause mode and returns the scripted restore error.
// Pre-conditions: mode is the pause mode previously reported by PauseLLM. Post-conditions: restoreCalls increments and lastMode equals mode.
func (f *fakeHealthProvider) RetryRestoreLLM(ctx context.Context, mode gpuexec.PauseMode) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.restoreCalls++
	f.lastMode = mode
	return f.restoreErr
}

// fakeUrgentStarter is a mutex-guarded UrgentRenderStarter double.
// Pre-conditions: calls preserves dispatch order. Post-conditions: StartUrgentBatch returns the scripted batch ID, or the scripted error.
type fakeUrgentStarter struct {
	mu      sync.Mutex
	calls   []workflows.GPUWindowBatchInput
	batchID string
	err     error
}

// StartUrgentBatch records input and returns the scripted batch workflow ID.
func (f *fakeUrgentStarter) StartUrgentBatch(ctx context.Context, input workflows.GPUWindowBatchInput) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, input)
	if f.err != nil {
		return "", f.err
	}
	return f.batchID, nil
}

// newHealthFixture builds a handler with all five routes registered on a fresh mux.
// Pre-conditions: t must not be used after this call returns; sseInterval and maxEvents pass through to GPUSSEHandlerConfig.
// Post-conditions: the provider serves nominalHealthSnap, the starter issues "batch-urgent-1", auth is enabled, Clock is pinned to testHealthNow.
func newHealthFixture(t *testing.T, sseInterval time.Duration, maxEvents int) (*http.ServeMux, *fakeHealthProvider, *fakeUrgentStarter, *fakeHealthAuth) {
	t.Helper()

	provider := &fakeHealthProvider{snap: nominalHealthSnap()}
	starter := &fakeUrgentStarter{batchID: "batch-urgent-1"}
	auth := &fakeHealthAuth{ok: true}

	handler, err := NewGPUSSEHandler(GPUSSEHandlerConfig{
		Provider:      provider,
		UrgentStarter: starter,
		Auth:          auth,
		Clock:         func() time.Time { return testHealthNow },
		SSEInterval:   sseInterval,
		MaxSSEEvents:  maxEvents,
	})
	if err != nil {
		t.Fatalf("NewGPUSSEHandler: %v", err)
	}

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)
	return mux, provider, starter, auth
}

// doHealthReq issues one request against mux and captures the response.
// Pre-conditions: target is an absolute path, body may be nil, hdrs entries are copied into the request headers.
// Post-conditions: the recorder carries the status, headers, and fully buffered body.
func doHealthReq(t *testing.T, mux *http.ServeMux, method, target string, body io.Reader, hdrs map[string]string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, target, body)
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

// nominalHealthSnap builds the fully healthy snapshot served by default fixtures.
// Pre-conditions: none. Post-conditions: workers, active stage, history, and ready run IDs are all populated.
func nominalHealthSnap() GPUHealthSnapshot {
	heartbeat := testHealthNow.Add(-90 * time.Second)
	return GPUHealthSnapshot{
		VLLM: VLLMStatusSnapshot{
			Online: true, MemAvailableGiB: 21.5,
			LockPath: "/run/youtube-factory/vllm.lock", Endpoint: "http://127.0.0.1:8000",
		},
		QueuedReadyCount: 3,
		Workers:          []WorkerQueueStatus{{QueueName: "gpu-render", Online: true, ActivePollers: 2, PendingTasks: 1, LastHeartbeat: &heartbeat}},
		ActiveStage: &gpuexec.ProgressEvent{
			Type: "progress", Stage: "tts", Scene: 2, Step: 3, TotalSteps: 8, MemGiB: 6.25, ElapsedSec: 42.5, Message: "synthesising scene",
		},
		ActiveRunID: "run-active",
		History: []BatchHistoryEntry{{
			BatchWorkflowID: "batch-overnight-1", Phase: "completed", StoppedReason: "window_close",
			DispatchedCount: 4, CompletedCount: 4, StartedAt: testHealthNow.Add(-8 * time.Hour),
		}},
		ReadyRunIDs: []string{"run-ready-1", "run-ready-2"},
		UpdatedAt:   testHealthNow,
	}
}

// TestGPUSSEHandlers covers config validation, route guards, and the five health page states.
// Pre-conditions: templates/base.html and templates/ops.html are embedded. Post-conditions: every response carries StrictCSPHeader.
func TestGPUSSEHandlers(t *testing.T) {
	t.Parallel()

	requireStatus := func(t *testing.T, rec *httptest.ResponseRecorder, want int) {
		t.Helper()
		if rec.Code != want {
			t.Fatalf("status = %d, want %d, body = %q", rec.Code, want, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != StrictCSPHeader {
			t.Fatalf("Content-Security-Policy = %q, want %q", got, StrictCSPHeader)
		}
	}

	requireBody := func(t *testing.T, rec *httptest.ResponseRecorder, want ...string) {
		t.Helper()
		body := rec.Body.String()
		for _, wantStr := range want {
			if !strings.Contains(body, wantStr) {
				t.Fatalf("body missing %q, got %q", wantStr, body)
			}
		}
	}

	t.Run("ConfigAndGuards", func(t *testing.T) {
		provider := &fakeHealthProvider{snap: nominalHealthSnap()}
		starter := &fakeUrgentStarter{batchID: "batch-urgent-1"}
		auth := &fakeHealthAuth{ok: true}
		for name, cfg := range map[string]GPUSSEHandlerConfig{
			"nil provider":       {UrgentStarter: starter, Auth: auth},
			"nil urgent starter": {Provider: provider, Auth: auth},
			"nil auth":           {Provider: provider, UrgentStarter: starter},
		} {
			if _, err := NewGPUSSEHandler(cfg); !errors.Is(err, ErrHealthInvalidConfig) {
				t.Fatalf("%s: NewGPUSSEHandler err = %v, want ErrHealthInvalidConfig", name, err)
			}
		}

		mux, _, fxStarter, fxAuth := newHealthFixture(t, time.Minute, 8)

		fxAuth.ok = false
		requireStatus(t, doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, nil), http.StatusUnauthorized)

		fxAuth.ok = true
		rec := doHealthReq(t, mux, http.MethodPost, HealthRoute, nil, nil)
		requireStatus(t, rec, http.StatusMethodNotAllowed)
		if allow := rec.Header().Get("Allow"); !strings.Contains(allow, "GET") {
			t.Fatalf("Allow = %q, want it to contain GET", allow)
		}
		requireStatus(t, doHealthReq(t, mux, http.MethodGet, HealthUrgentRenderRoute, nil, nil), http.StatusMethodNotAllowed)

		rejected := func(t *testing.T, name string, payload UrgentRenderRequest) {
			t.Helper()
			raw, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("%s: marshal urgent render payload: %v", name, err)
			}
			rec := doHealthReq(t, mux, http.MethodPost, HealthUrgentRenderRoute, strings.NewReader(string(raw)),
				map[string]string{"Content-Type": "application/json"})
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400, body = %q", name, rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Content-Security-Policy"); got != StrictCSPHeader {
				t.Fatalf("%s: Content-Security-Policy = %q, want %q", name, got, StrictCSPHeader)
			}
		}
		for name, payload := range map[string]UrgentRenderRequest{
			"missing confirm":  {TargetWorkflows: []string{"run-1"}},
			"confirm false":    {ConfirmDaytimePause: false, TargetWorkflows: []string{"run-1"}},
			"too many targets": {ConfirmDaytimePause: true, TargetWorkflows: []string{"r1", "r2", "r3", "r4", "r5", "r6", "r7"}},
			"invalid target":   {ConfirmDaytimePause: true, TargetWorkflows: []string{"../bad"}},
		} {
			rejected(t, name, payload)
		}
		if got := len(fxStarter.calls); got != 0 {
			t.Fatalf("urgent starter calls = %d, want 0 rejected dispatches", got)
		}
	})

	t.Run("FiveStateHealthPage", func(t *testing.T) {
		mux, provider, _, _ := newHealthFixture(t, time.Minute, 8)
		nominal := nominalHealthSnap()

		rec := doHealthReq(t, mux, http.MethodGet, HealthRoute+"?loading=1", nil, nil)
		requireStatus(t, rec, http.StatusOK)
		requireBody(t, rec, `data-state="loading"`, `aria-busy="true"`)
		if provider.loadCalls != 0 {
			t.Fatalf("loadCalls = %d, want 0 while the loading placeholder renders", provider.loadCalls)
		}

		provider.loadErr = errors.New("provider down")
		rec = doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, nil)
		requireStatus(t, rec, http.StatusServiceUnavailable)
		requireBody(t, rec, `data-state="error"`, "HEALTH_PROVIDER_UNAVAILABLE")
		provider.loadErr = nil

		broken := nominal
		broken.VLLM.RestoreFailed = true
		broken.VLLM.RestoreError = "restore timed out"
		provider.snap = broken
		rec = doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, nil)
		requireStatus(t, rec, http.StatusOK)
		requireBody(t, rec, `data-state="error"`, "VLLM_RESTORE_FAILED", `role="alert"`,
			broken.VLLM.LockPath, "Re-Probe vLLM (:8000)", "Retry RestoreLLM")

		degraded := nominal
		degraded.VLLM.Online = false
		degraded.VLLM.PausedForWindow = false
		provider.snap = degraded
		rec = doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, nil)
		requireStatus(t, rec, http.StatusOK)
		requireBody(t, rec, `data-state="degraded"`, "daytime CPU fallback", "Force Poll Now")

		empty := nominal
		empty.History = nil
		provider.snap = empty
		rec = doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, nil)
		requireStatus(t, rec, http.StatusOK)
		requireBody(t, rec, `data-state="empty"`, "No overnight batch history yet")

		provider.snap = nominal
		rec = doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, nil)
		requireStatus(t, rec, http.StatusOK)
		requireBody(t, rec, `data-state="nominal"`, `<dialog id="urgent-render-dialog"`,
			"Daytime vLLM Interference Warning", `name="confirm_daytime_pause"`, "Trigger Urgent Render")

		rec = doHealthReq(t, mux, http.MethodGet, HealthRoute, nil, map[string]string{"HX-Request": "true"})
		requireStatus(t, rec, http.StatusOK)
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", cc)
		}
		requireBody(t, rec, "ops-health-workspace")
		if strings.Contains(rec.Body.String(), "<!DOCTYPE html>") {
			t.Fatal("HTMX fragment must not render the full document shell")
		}
	})

	t.Run("SSEStreamAndCancellation", func(t *testing.T) {
		mux, _, _, auth := newHealthFixture(t, 10*time.Millisecond, 2)
		auth.ok = false
		requireStatus(t, doHealthReq(t, mux, http.MethodGet, HealthStreamRoute, nil, nil), http.StatusUnauthorized)
		auth.ok = true
		requireStatus(t, doHealthReq(t, mux, http.MethodPost, HealthStreamRoute, nil, nil), http.StatusMethodNotAllowed)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, HealthStreamRoute, nil).WithContext(ctx))
		requireStatus(t, rec, http.StatusOK)
		if ct, cc := rec.Header().Get("Content-Type"), rec.Header().Get("Cache-Control"); !strings.Contains(ct, "text/event-stream") || cc != "no-cache" {
			t.Fatalf("Content-Type = %q, Cache-Control = %q, want text/event-stream and no-cache", ct, cc)
		}
		if !rec.Flushed {
			t.Fatal("SSE response must be flushed")
		}
		requireBody(t, rec, "event: "+SSEEventHealthSnapshot, "event: "+SSEEventStageProgress, "data: ")
		if n := strings.Count(rec.Body.String(), "event: "+SSEEventHealthSnapshot); n < 2 {
			t.Fatalf("snapshot frames = %d, want at least 2", n)
		}
		mux2, _, _, _ := newHealthFixture(t, 5*time.Millisecond, 0)
		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		time.AfterFunc(25*time.Millisecond, cancel2)
		rec2 := httptest.NewRecorder()
		mux2.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, HealthStreamRoute, nil).WithContext(ctx2))
		if !strings.Contains(rec2.Body.String(), "event: "+SSEEventHealthSnapshot) {
			t.Fatalf("cancelled stream body = %q, want a snapshot frame", rec2.Body.String())
		}
	})

	t.Run("UrgentRenderAndRecoveryActions", func(t *testing.T) {
		mux, provider, starter, _ := newHealthFixture(t, time.Minute, 2)
		jsonHdrs := map[string]string{"Content-Type": "application/json"}
		rec := doHealthReq(t, mux, http.MethodPost, HealthUrgentRenderRoute,
			strings.NewReader(`{"confirm_daytime_pause":true,"target_workflows":["wf-a","wf-b","wf-a"]}`), jsonHdrs)
		requireStatus(t, rec, http.StatusAccepted)
		var result GPUHealthActionResult
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatalf("urgent render payload = %q: %v", rec.Body.String(), err)
		}
		if !result.OK || result.BatchWorkflowID != "batch-urgent-1" {
			t.Fatalf("urgent render result = %+v, want OK with batch-urgent-1", result)
		}
		if calls := starter.calls; len(calls) != 1 || !calls[0].UrgentOverride || len(calls[0].TargetWorkflows) != 2 {
			t.Fatalf("starter calls = %+v, want one urgent dispatch over two deduplicated targets", calls)
		}
		rec = doHealthReq(t, mux, http.MethodPost, HealthUrgentRenderRoute,
			strings.NewReader("confirm_daytime_pause=true&target_workflows=wf-c"),
			map[string]string{"Content-Type": "application/x-www-form-urlencoded", "HX-Request": "true"})
		requireStatus(t, rec, http.StatusAccepted)
		requireBody(t, rec, "ops-health-feedback", "batch-urgent-1")

		rec = doHealthReq(t, mux, http.MethodPost, HealthReprobeVLLMRoute, nil, nil)
		requireStatus(t, rec, http.StatusOK)
		if provider.probeCalls != 1 || !strings.Contains(rec.Body.String(), `"ok":true`) {
			t.Fatalf("reprobe: probeCalls = %d, body = %q, want one probe and ok true", provider.probeCalls, rec.Body.String())
		}

		rec = doHealthReq(t, mux, http.MethodPost, HealthRetryRestoreRoute, strings.NewReader(`{"pause_mode":"sleep_l2"}`), jsonHdrs)
		requireStatus(t, rec, http.StatusOK)
		if provider.restoreCalls != 1 || provider.lastMode != gpuexec.PauseModeSleepL2 {
			t.Fatalf("restoreCalls = %d, lastMode = %q, want 1 and %q", provider.restoreCalls, provider.lastMode, gpuexec.PauseModeSleepL2)
		}
		requireStatus(t, doHealthReq(t, mux, http.MethodPost, HealthRetryRestoreRoute, strings.NewReader(`{"pause_mode":"bogus"}`), jsonHdrs), http.StatusBadRequest)
	})

	t.Run("Concurrency", func(t *testing.T) {
		mux, _, _, _ := newHealthFixture(t, 5*time.Millisecond, 1)
		ctx := t.Context()
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, rt := range [][2]string{{http.MethodGet, HealthRoute}, {http.MethodGet, HealthStreamRoute}, {http.MethodPost, HealthReprobeVLLMRoute}} {
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, httptest.NewRequest(rt[0], rt[1], nil).WithContext(ctx))
					if rec.Code != http.StatusOK {
						t.Errorf("%s %s status = %d, want 200", rt[0], rt[1], rec.Code)
					}
				}
			}()
		}
		wg.Wait()
	})
}
