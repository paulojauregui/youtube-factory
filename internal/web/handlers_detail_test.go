package web

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// fakeDetailProvider is a mutex-guarded DetailDataProvider double.
// Pre-conditions: safe for concurrent use by many handler goroutines.
// Post-conditions: LoadDetailSnapshot reports ctx.Err() first, else err, else snap.
type fakeDetailProvider struct {
	mu    sync.Mutex
	snap  DetailSnapshot
	err   error
	calls int
}

// LoadDetailSnapshot replays the scripted snapshot or error for wfID.
// Pre-conditions: wfID is unvalidated here; the handler owns request validation.
// Post-conditions: calls is incremented exactly once per invocation.
func (f *fakeDetailProvider) LoadDetailSnapshot(ctx context.Context, wfID string) (DetailSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DetailSnapshot{}, err
		}
	}
	if f.err != nil {
		return DetailSnapshot{}, f.err
	}
	return f.snap, nil
}

// count reports the number of LoadDetailSnapshot invocations.
// Pre-conditions: none.
// Post-conditions: the value is a consistent point-in-time count.
func (f *fakeDetailProvider) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// reset zeroes the invocation counter so a case can assert laziness.
// Pre-conditions: none.
// Post-conditions: a following count starts from zero.
func (f *fakeDetailProvider) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = 0
}

func detailNow() time.Time { return time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC) }

// detailProxy builds a range proxy over the fake media store.
// Pre-conditions: t is a live *testing.T.
// Post-conditions: the proxy is authenticated and clock-frozen.
func detailProxy(t *testing.T) *RangeProxy {
	t.Helper()
	return mustMediaProxy(t, newMediaClock(), newFakeMediaStore(), staticAuth(true))
}

// mustDetailHandler mounts HandleDetail for prov/proxy on a fresh mux.
// Pre-conditions: prov is non-nil; proxy may be nil when media is unused.
// Post-conditions: the returned handler runs on the fixed detailNow clock.
func mustDetailHandler(t *testing.T, prov DetailDataProvider, proxy *RangeProxy) http.Handler {
	t.Helper()
	h, err := NewDetailHandler(DetailHandlerConfig{Provider: prov, RangeProxy: proxy, Clock: detailNow})
	if err != nil {
		t.Fatalf("NewDetailHandler: %v", err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux
}

// detailDo issues one request and buffers the response.
// Pre-conditions: target is origin-relative; header may be nil.
// Post-conditions: status, headers and body describe exactly one exchange.
func detailDo(t *testing.T, h http.Handler, method, target string, header http.Header) (int, http.Header, string) {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	for k, vs := range header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Header(), rec.Body.String()
}

// requireBody asserts every needle appears in body.
// Pre-conditions: label names the case; wants is non-empty.
// Post-conditions: the test fails on the first absent needle.
func requireBody(t *testing.T, label, body string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(body, w) {
			t.Fatalf("%s: body missing %q", label, w)
		}
	}
}

func TestDetailHandlerConfigAndValidation(t *testing.T) {
	// Pre-conditions: an empty config lacks the mandatory provider.
	// Post-conditions: construction is rejected with ErrDetailInvalidInput.
	if _, err := NewDetailHandler(DetailHandlerConfig{}); !errors.Is(err, ErrDetailInvalidInput) {
		t.Fatalf("empty config: err = %v, want ErrDetailInvalidInput", err)
	}

	prov := &fakeDetailProvider{snap: detailBaseSnapshot(db.RunStateScripting, detailNow().Add(time.Hour))}
	// Pre-conditions: handler built from a valid provider.
	// Post-conditions: method and wf_id validation run before any provider call.
	h := mustDetailHandler(t, prov, detailProxy(t))
	dh, err := NewDetailHandler(DetailHandlerConfig{Provider: prov, RangeProxy: detailProxy(t), Clock: detailNow})
	if err != nil {
		t.Fatalf("NewDetailHandler: %v", err)
	}

	code, hdr, _ := detailDo(t, h, http.MethodPost, "/review/"+detailTestWorkflow, nil)
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want %d", code, http.StatusMethodNotAllowed)
	}
	for _, want := range [][2]string{{"Allow", "GET, HEAD"}, {"Content-Security-Policy", StrictCSPHeader}} {
		if got := hdr.Get(want[0]); got != want[1] {
			t.Fatalf("POST %s = %q, want %q", want[0], got, want[1])
		}
	}

	// Pre-conditions: ServeMux answers "/review/.." with its own 307 canonical
	// redirect before routing, so that case is asserted on the bare handler.
	// Post-conditions: each invalid id yields 400 with zero provider calls.
	for _, tc := range []struct {
		path   string
		target http.Handler
	}{
		{"/review/wf.bad", h},
		{"/review/%2e%2e", h},
		{"/review/..", http.HandlerFunc(dh.HandleDetail)},
	} {
		prov.reset()
		code, _, _ := detailDo(t, tc.target, http.MethodGet, tc.path, nil)
		if code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want %d", tc.path, code, http.StatusBadRequest)
		}
		if n := prov.count(); n != 0 {
			t.Fatalf("GET %s hit provider %d times, want 0", tc.path, n)
		}
	}
}

func TestDetailHandlerFiveStatesAndHTML(t *testing.T) {
	expiry := detailNow().Add(2 * time.Hour)
	wf := "/review/" + detailTestWorkflow

	t.Run("loading", func(t *testing.T) {
		prov := &fakeDetailProvider{snap: detailBaseSnapshot(db.RunStateScripting, expiry)}
		// Pre-conditions: ?state=loading forces the skeleton state.
		// Post-conditions: a skeleton is served without touching the provider.
		code, _, body := detailDo(t, mustDetailHandler(t, prov, detailProxy(t)), http.MethodGet, wf+"?state=loading", nil)
		if code != http.StatusOK || prov.count() != 0 {
			t.Fatalf("loading: code=%d calls=%d, want %d/0", code, prov.count(), http.StatusOK)
		}
		requireBody(t, "loading", body, `data-state="loading"`, "skeleton-stage", `aria-busy="true"`)
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"run_not_found", ErrDetailRunNotFound},
		{"db_not_found", db.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prov := &fakeDetailProvider{err: tc.err}
			// Pre-conditions: the provider reports a missing run.
			// Post-conditions: 404 renders the empty state with a back link.
			code, _, body := detailDo(t, mustDetailHandler(t, prov, detailProxy(t)), http.MethodGet, wf, nil)
			if code != http.StatusNotFound {
				t.Fatalf("%s: code = %d, want %d", tc.name, code, http.StatusNotFound)
			}
			requireBody(t, tc.name, body, `data-state="empty"`, "Run Not Found", "/review")
		})
	}

	t.Run("db_unavailable", func(t *testing.T) {
		prov := &fakeDetailProvider{err: ErrDetailDBUnavailable}
		// Pre-conditions: the backing store is unreachable.
		// Post-conditions: 503 announces DB_UNAVAILABLE to assistive tech.
		code, _, body := detailDo(t, mustDetailHandler(t, prov, detailProxy(t)), http.MethodGet, wf, nil)
		if code != http.StatusServiceUnavailable {
			t.Fatalf("code = %d, want %d", code, http.StatusServiceUnavailable)
		}
		requireBody(t, "db_unavailable", body, `data-state="error"`, "DB_UNAVAILABLE", `aria-live="assertive"`)
	})

	t.Run("final_review", func(t *testing.T) {
		snap := detailBaseSnapshot(db.RunStateAwaitingFinalReview, expiry)
		snap.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
		snap.Script = detailValidScript()
		snap.WordTimingsAvailable = true
		// Pre-conditions: final gate with a rendered master and word timings.
		// Post-conditions: the player, safe-zone overlay and dialogs render offline.
		code, hdr, body := detailDo(t, mustDetailHandler(t, &fakeDetailProvider{snap: snap}, detailProxy(t)), http.MethodGet, wf+"?safezone=dead_zones&src=tg", nil)
		if code != http.StatusOK {
			t.Fatalf("code = %d, want %d", code, http.StatusOK)
		}
		if got := hdr.Get("Content-Security-Policy"); got != StrictCSPHeader {
			t.Fatalf("CSP = %q, want %q", got, StrictCSPHeader)
		}
		requireBody(t, "final_review", body,
			"<video", "/api/runs/wf-1/media/final_v1.mp4", `viewBox="0 0 1080 1920"`,
			"sz-dead", "sz-thumb", "sz-ass", "mobile-thumbbar", "btn--touch", "manual-export-dialog")
		for _, banned := range []string{"http://", "https://", "style="} {
			if strings.Contains(body, banned) {
				t.Fatalf("final_review: body contains forbidden %q", banned)
			}
		}
		for _, r := range body {
			if r >= 0x1F300 {
				t.Fatalf("final_review: body contains emoji rune %q", r)
			}
		}
	})

	t.Run("script_gate", func(t *testing.T) {
		snap := detailBaseSnapshot(db.RunStateAwaitingScriptGate, expiry)
		snap.Run.ContactSheetS3Key = detailStrPtr("runs/wf-1/contact_sheet_v1.png")
		snap.Script = detailValidScript()
		// Pre-conditions: the run awaits script approval with a contact sheet.
		// Post-conditions: narration audio and the approve endpoint are offered.
		code, _, body := detailDo(t, mustDetailHandler(t, &fakeDetailProvider{snap: snap}, detailProxy(t)), http.MethodGet, wf, nil)
		if code != http.StatusOK {
			t.Fatalf("code = %d, want %d", code, http.StatusOK)
		}
		requireBody(t, "script_gate", body, "<audio", "/api/runs/wf-1/approve-script")
	})

	t.Run("degraded", func(t *testing.T) {
		snap := detailBaseSnapshot(db.RunStateAwaitingFinalReview, expiry)
		snap.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
		snap.Run.RenderProvenance = "stock_fallback"
		// Pre-conditions: the master was rendered from stock fallback footage.
		// Post-conditions: the page stays 200 but is flagged degraded.
		code, _, body := detailDo(t, mustDetailHandler(t, &fakeDetailProvider{snap: snap}, detailProxy(t)), http.MethodGet, wf, nil)
		if code != http.StatusOK {
			t.Fatalf("code = %d, want %d", code, http.StatusOK)
		}
		requireBody(t, "degraded", body, `data-state="degraded"`, "state-banner--degraded")
	})

	t.Run("hx_request", func(t *testing.T) {
		snap := detailBaseSnapshot(db.RunStateAwaitingFinalReview, expiry)
		snap.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
		snap.Script = detailValidScript()
		// Pre-conditions: Htmx asks for the workspace fragment only.
		// Post-conditions: a bare no-store fragment is returned, not a document.
		code, hdr, body := detailDo(t, mustDetailHandler(t, &fakeDetailProvider{snap: snap}, detailProxy(t)), http.MethodGet, wf, http.Header{"Hx-Request": []string{"true"}})
		if code != http.StatusOK {
			t.Fatalf("code = %d, want %d", code, http.StatusOK)
		}
		if got := hdr.Get("Cache-Control"); got != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", got)
		}
		if !strings.Contains(body, `id="detail-workspace"`) {
			t.Fatalf("hx_request: body missing fragment root")
		}
		if strings.Contains(body, "<!DOCTYPE html>") {
			t.Fatalf("hx_request: fragment must not render a full document")
		}
	})

	t.Run("head", func(t *testing.T) {
		snap := detailBaseSnapshot(db.RunStateAwaitingFinalReview, expiry)
		snap.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
		// Pre-conditions: HEAD targets an existing run.
		// Post-conditions: headers are complete and the body is empty.
		code, _, body := detailDo(t, mustDetailHandler(t, &fakeDetailProvider{snap: snap}, detailProxy(t)), http.MethodHead, wf, nil)
		if code != http.StatusOK {
			t.Fatalf("HEAD code = %d, want %d", code, http.StatusOK)
		}
		if body != "" {
			t.Fatalf("HEAD body = %q, want empty", body)
		}
	})
}

// fakeQueueProviderForDetail is a stateless QueueDataProvider double.
// Pre-conditions: none; the zero QueueSnapshot is a valid snapshot.
// Post-conditions: LoadQueueSnapshot always returns an empty snapshot and nil error.
type fakeQueueProviderForDetail struct{}

func (fakeQueueProviderForDetail) LoadQueueSnapshot(context.Context) (QueueSnapshot, error) {
	return QueueSnapshot{}, nil
}

// TestDetailHandlerMuxIntegrationAndConcurrency mounts queue and detail handlers
// on one mux and exercises routing, media tokens, cancellation and concurrency.
// Pre-conditions: the fake media store serves the scripted final asset.
// Post-conditions: every route behaves as specified and concurrent renders all succeed.
func TestDetailHandlerMuxIntegrationAndConcurrency(t *testing.T) {
	mux := http.NewServeMux()

	qh, err := NewQueueHandler(QueueHandlerConfig{Provider: fakeQueueProviderForDetail{}, Clock: detailNow})
	if err != nil {
		t.Fatalf("NewQueueHandler: %v", err)
	}
	qh.RegisterRoutes(mux)

	snap := detailBaseSnapshot(db.RunStateAwaitingFinalReview, detailNow().Add(2*time.Hour))
	snap.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
	snap.Script = detailValidScript()
	snap.WordTimingsAvailable = true

	dh, err := NewDetailHandler(DetailHandlerConfig{Provider: &fakeDetailProvider{snap: snap}, RangeProxy: detailProxy(t), Clock: detailNow})
	if err != nil {
		t.Fatalf("NewDetailHandler: %v", err)
	}
	dh.RegisterRoutes(mux)

	// Queue fragment served through the shared mux.
	code, _, body := detailDo(t, mux, http.MethodGet, "/review/fragment", nil)
	if code != http.StatusOK {
		t.Fatalf("queue fragment code = %d, want %d", code, http.StatusOK)
	}
	if !strings.Contains(body, "queue-workspace") {
		t.Fatalf("queue fragment: body missing queue-workspace")
	}

	// Detail page exposes the signed media token used by the range proxy.
	code, _, body = detailDo(t, mux, http.MethodGet, "/review/wf-1", nil)
	if code != http.StatusOK {
		t.Fatalf("detail code = %d, want %d", code, http.StatusOK)
	}
	const tokenAttr = `data-media-token="`
	i := strings.Index(body, tokenAttr)
	if i < 0 {
		t.Fatalf("detail: body missing %s", tokenAttr)
	}
	rest := body[i+len(tokenAttr):]
	tok := rest[:strings.Index(rest, `"`)]
	if tok == "" {
		t.Fatalf("detail: media token is empty")
	}

	// The same mux routes the media range request to the range proxy.
	req := httptest.NewRequest(http.MethodGet, "/api/runs/wf-1/media/final_v1.mp4?token="+tok, nil)
	req.Header.Set("Range", "bytes=0-3")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("media code = %d, want %d", rec.Code, http.StatusPartialContent)
	}
	if got := rec.Body.String(); got != "abcd" {
		t.Fatalf("media body = %q, want %q", got, "abcd")
	}

	// A canceled context must surface as a service failure, not a partial page.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req = httptest.NewRequest(http.MethodGet, "/review/wf-1", nil).WithContext(ctx)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled code = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}

	// Concurrent renders through the shared mux must all succeed independently.
	// Pre-conditions: workers goroutines share one mux and one frozen-clock handler.
	// Post-conditions: each worker that misses 200 or its own body reports via t.Errorf.
	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(worker int) {
			defer wg.Done()
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/review/wf-1", nil))
			if rec.Code != http.StatusOK {
				t.Errorf("concurrent worker %d: code = %d, want %d", worker, rec.Code, http.StatusOK)
			}
			if !strings.Contains(rec.Body.String(), "wf-1") {
				t.Errorf("concurrent worker %d: body missing wf-1", worker)
			}
		}(i)
	}
	wg.Wait()
}
