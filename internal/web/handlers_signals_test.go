package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

const testReviewer = "test-reviewer"

// sentSignal records one SignalWorkflow invocation made by a handler.
type sentSignal struct {
	wfID string
	name string
	arg  any
}

// stubSignalStore is an in-memory db.SignalStore double.
//
// Pre-conditions: used only from a single test (plus its parallel subtests).
// Post-conditions: successful decisions are appended to decisions in order.
type stubSignalStore struct {
	mu        sync.Mutex
	runs      map[string]db.Run
	getErr    error
	recErr    error
	decisions []db.ReviewDecision
}

// GetRun returns the seeded run or the configured error.
//
// Pre-conditions: ctx is non-nil; workflowID may be unknown.
// Post-conditions: unknown ids yield db.ErrNotFound without mutating state.
func (s *stubSignalStore) GetRun(_ context.Context, workflowID string) (db.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.getErr != nil {
		return db.Run{}, s.getErr
	}
	run, ok := s.runs[workflowID]
	if !ok {
		return db.Run{}, fmt.Errorf("get run %s: %w", workflowID, db.ErrNotFound)
	}
	return run, nil
}

// RecordReviewDecision appends a decision unless recErr is configured.
//
// Pre-conditions: decision carries the workflow id under test.
// Post-conditions: appended decisions are observable via decisions.
func (s *stubSignalStore) RecordReviewDecision(_ context.Context, decision db.ReviewDecision) (db.ReviewDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recErr != nil {
		return db.ReviewDecision{}, s.recErr
	}
	s.decisions = append(s.decisions, decision)
	return decision, nil
}

// count returns the number of recorded decisions.
//
// Pre-conditions: none.
// Post-conditions: the result is a consistent read of decisions.
func (s *stubSignalStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.decisions)
}

// stubSignaler is an in-memory TemporalSignaler double.
//
// Pre-conditions: used only from a single test (plus its parallel subtests).
// Post-conditions: every accepted signal is appended to calls in order.
type stubSignaler struct {
	mu    sync.Mutex
	err   error
	calls []sentSignal
}

// SignalWorkflow records the call or fails with the configured error.
//
// Pre-conditions: workflowID and signalName come from the handler under test.
// Post-conditions: runID is not validated; calls grows by exactly one on success.
func (s *stubSignaler) SignalWorkflow(_ context.Context, workflowID, _, signalName string, arg any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.calls = append(s.calls, sentSignal{wfID: workflowID, name: signalName, arg: arg})
	return nil
}

// snapshot copies the recorded calls.
//
// Pre-conditions: none.
// Post-conditions: the copy is safe to read after the request completed.
func (s *stubSignaler) snapshot() []sentSignal {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]sentSignal(nil), s.calls...)
}

// last returns the most recent call, failing the test when none exists.
//
// Pre-conditions: at least one successful signal was recorded.
// Post-conditions: the returned entry is the newest recorded call.
func (s *stubSignaler) last(t *testing.T) sentSignal {
	t.Helper()
	calls := s.snapshot()
	if len(calls) == 0 {
		t.Fatal("expected at least one signal to be sent")
	}
	return calls[len(calls)-1]
}

// stubAuth is a fixed-response web.Authenticator.
//
// Pre-conditions: none.
// Post-conditions: every request is answered with the configured verdict.
type stubAuth struct{ ok bool }

// IsAuthenticated reports the canned authentication verdict.
//
// Pre-conditions: r may be nil.
// Post-conditions: no request state is read or mutated.
func (a stubAuth) IsAuthenticated(*http.Request) bool { return a.ok }

// fixedClock is the deterministic handler clock used by every subtest.
func fixedClock() time.Time { return time.Date(2026, 5, 4, 3, 2, 1, 0, time.UTC) }

// newSignalMux builds a handler under test mounted on a fresh mux.
//
// Pre-conditions: st and sg are non-nil; run state must be seeded on st.
// Post-conditions: the mux serves the eight registered signal endpoints.
func newSignalMux(t *testing.T, st *stubSignalStore, sg *stubSignaler, authOK bool) *http.ServeMux {
	t.Helper()
	h, err := NewSignalHandler(SignalHandlerConfig{Store: st, Signaler: sg, Auth: stubAuth{ok: authOK}, Clock: fixedClock})
	if err != nil {
		t.Fatalf("NewSignalHandler: %v", err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux
}

// postSignal issues one form-encoded request against a signal route constant.
//
// Pre-conditions: route must be a SignalRoute* constant containing "{wf_id}".
// Post-conditions: the recorder holds the handler's full response.
func postSignal(t *testing.T, mux *http.ServeMux, method, route, wfID string, form url.Values, hdr http.Header) *httptest.ResponseRecorder {
	t.Helper()
	target := strings.ReplaceAll(route, "{wf_id}", wfID)
	req := httptest.NewRequest(method, target, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for k, vs := range hdr {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

// decodeAction parses a SignalActionResult JSON response body.
//
// Pre-conditions: the body must be a complete JSON object.
// Post-conditions: parsing failures fail the calling test.
func decodeAction(t *testing.T, rec *httptest.ResponseRecorder) SignalActionResult {
	t.Helper()
	var res SignalActionResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode action result body=%q: %v", rec.Body.String(), err)
	}
	return res
}

// safeASS is a structurally valid 1080x1920 subtitle document.
//
// Pre-conditions: none.
// Post-conditions: composite.ValidateASS accepts every line it contains.
const safeASS = "" +
	"[Script Info]\n" +
	"Title: Reburn Fixture\n" +
	"ScriptType: v4.00+\n" +
	"PlayResX: 1080\n" +
	"PlayResY: 1920\n" +
	"WrapStyle: 0\n" +
	"ScaledBorderAndShadow: yes\n" +
	"\n" +
	"[V4+ Styles]\n" +
	"Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n" +
	"Style: Sub,Outfit,64,&H00FFFFFF,&H000000FF,&H00000000,&H80000000,0,0,0,0,100,100,0,0,3,3,0,2,180,180,480,1\n" +
	"\n" +
	"[Events]\n" +
	"Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n" +
	"Dialogue: 0,0:00:00.00,0:00:02.00,Sub,,0,0,0,,HELLO world\n"

// unsafeASS differs from safeASS only in its horizontal resolution.
//
// Pre-conditions: none.
// Post-conditions: composite.ValidateASS rejects the 1920px canvas.
const unsafeASS = "" +
	"[Script Info]\n" +
	"Title: Reburn Fixture\n" +
	"ScriptType: v4.00+\n" +
	"PlayResX: 1920\n" +
	"PlayResY: 1920\n" +
	"\n" +
	"[V4+ Styles]\n" +
	"Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n" +
	"Style: Sub,Outfit,64,&H00FFFFFF,&H000000FF,&H00000000,&H80000000,0,0,0,0,100,100,0,0,3,3,0,2,180,180,480,1\n" +
	"\n" +
	"[Events]\n" +
	"Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n" +
	"Dialogue: 0,0:00:00.00,0:00:02.00,Sub,,0,0,0,,HELLO world\n"

// safeWordTimings is a schema-valid WordTimingDocument payload.
//
// Pre-conditions: none.
// Post-conditions: every word declares the canonical schema_version 1 fields with 0-based indexes.
const safeWordTimings = `{"schema_version":1,"language":"en","audio_duration_sec":1.0,"model":"m","words":[{"index":0,"scene_number":1,"word":"hello","start":0,"end":0.25,"score":0.9},{"index":1,"scene_number":1,"word":"world","start":0.26,"end":0.6,"score":0.9}]}`

// TestSignalHandlers exercises the signal handler contracts end to end.
//
// Pre-conditions: production handlers are registered via newSignalMux only.
// Post-conditions: every assertion below is scoped to this test tree.
func TestSignalHandlers(t *testing.T) {
	t.Parallel()

	t.Run("GuardsAndErrors", func(t *testing.T) {
		newStore := func(runs map[string]db.Run) *stubSignalStore {
			return &stubSignalStore{runs: runs}
		}
		if _, err := NewSignalHandler(SignalHandlerConfig{Signaler: &stubSignaler{}, Auth: stubAuth{ok: true}, Clock: fixedClock}); !errors.Is(err, ErrSignalInvalidConfig) {
			t.Fatalf("nil store: err=%v want ErrSignalInvalidConfig", err)
		}
		if _, err := NewSignalHandler(SignalHandlerConfig{Store: newStore(nil), Auth: stubAuth{ok: true}, Clock: fixedClock}); !errors.Is(err, ErrSignalInvalidConfig) {
			t.Fatalf("nil signaler: err=%v want ErrSignalInvalidConfig", err)
		}

		sg := &stubSignaler{}
		mux := newSignalMux(t, newStore(map[string]db.Run{"wf-1": {WorkflowID: "wf-1", State: db.RunStateAwaitingScriptGate, GateVersion: 2}}), sg, true)

		rec := postSignal(t, mux, http.MethodGet, SignalRouteApproveScript, "wf-1", nil, nil)
		if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost || rec.Header().Get("Content-Security-Policy") != StrictCSPHeader {
			t.Fatalf("GET: code=%d allow=%q csp=%q", rec.Code, rec.Header().Get("Allow"), rec.Header().Get("Content-Security-Policy"))
		}

		unauthMux := newSignalMux(t, newStore(map[string]db.Run{"wf-1": {WorkflowID: "wf-1", State: db.RunStateAwaitingScriptGate, GateVersion: 2}}), sg, false)
		if rec := postSignal(t, unauthMux, http.MethodPost, SignalRouteApproveScript, "wf-1", url.Values{"reviewer": {testReviewer}}, nil); rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth: code=%d want 401", rec.Code)
		}
		if rec := postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf.bad", url.Values{"reviewer": {testReviewer}}, nil); rec.Code != http.StatusBadRequest {
			t.Fatalf("bad wf_id: code=%d want 400", rec.Code)
		}
		// Pre-conditions: ServeMux answers "/api/runs/../approve-script" with its own
		// 307 canonical redirect before routing, so the traversal case is asserted on
		// the bare handler, mirroring the detail handler test.
		// Post-conditions: both invalid ids yield 400 and emit no signal.
		bare, err := NewSignalHandler(SignalHandlerConfig{
			Store:    newStore(map[string]db.Run{"wf-1": {WorkflowID: "wf-1", State: db.RunStateAwaitingScriptGate, GateVersion: 2}}),
			Signaler: sg, Auth: stubAuth{ok: true}, Clock: fixedClock,
		})
		if err != nil {
			t.Fatalf("NewSignalHandler bare: %v", err)
		}
		traversalReq := httptest.NewRequest(http.MethodPost, "/api/runs/../approve-script",
			strings.NewReader(url.Values{"reviewer": {testReviewer}}.Encode()))
		traversalReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		traversalRec := httptest.NewRecorder()
		signalsBefore := len(sg.snapshot())
		bare.HandleApproveScript(traversalRec, traversalReq)
		if traversalRec.Code != http.StatusBadRequest {
			t.Fatalf("traversal wf_id on bare handler: code=%d want 400", traversalRec.Code)
		}
		if n := len(sg.snapshot()); n != signalsBefore {
			t.Fatalf("traversal wf_id emitted %d signals, want %d", n, signalsBefore)
		}
		if rec := postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-missing", url.Values{"reviewer": {testReviewer}}, nil); rec.Code != http.StatusNotFound {
			t.Fatalf("missing run: code=%d want 404", rec.Code)
		}

		runs1 := map[string]db.Run{"wf-1": {WorkflowID: "wf-1", State: db.RunStateAwaitingScriptGate, GateVersion: 2}}
		stStoreDown := newStore(runs1)
		stStoreDown.getErr = errors.New("db down")
		downMux := newSignalMux(t, stStoreDown, sg, true)
		if rec := postSignal(t, downMux, http.MethodPost, SignalRouteApproveScript, "wf-1", url.Values{"reviewer": {testReviewer}}, nil); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("store down: code=%d want 503", rec.Code)
		}
		stDeadline := newStore(runs1)
		stDeadline.getErr = context.DeadlineExceeded
		ctxMux := newSignalMux(t, stDeadline, sg, true)
		if rec := postSignal(t, ctxMux, http.MethodPost, SignalRouteApproveScript, "wf-1", url.Values{"reviewer": {testReviewer}}, nil); rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("deadline: code=%d want 504", rec.Code)
		}
		sgDown := &stubSignaler{err: errors.New("temporal down")}
		stDown := newStore(runs1)
		raceMux := newSignalMux(t, stDown, sgDown, true)
		if rec := postSignal(t, raceMux, http.MethodPost, SignalRouteApproveScript, "wf-1", url.Values{"reviewer": {testReviewer}}, nil); rec.Code != http.StatusBadGateway {
			t.Fatalf("signaler down: code=%d want 502", rec.Code)
		}
		if n := stDown.count(); n != 0 {
			t.Fatalf("signaler down decisions=%d want 0", n)
		}
	})

	t.Run("ApproveAnd5sUndo", func(t *testing.T) {
		sg := &stubSignaler{}
		st := &stubSignalStore{runs: map[string]db.Run{
			"wf-script": {WorkflowID: "wf-script", State: db.RunStateAwaitingScriptGate, GateVersion: 2},
			"wf-final":  {WorkflowID: "wf-final", State: db.RunStateAwaitingFinalReview, GateVersion: 2},
		}}
		mux := newSignalMux(t, st, sg, true)

		rec := postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-script", url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("approve script: code=%d body=%s", rec.Code, rec.Body.String())
		}
		res := decodeAction(t, rec)
		if res.SignalName != workflows.SignalApproveScript || res.NextState != db.RunStateReadyForVideoWindow {
			t.Fatalf("approve script: signal=%q next=%q", res.SignalName, res.NextState)
		}
		if got := st.decisions[len(st.decisions)-1]; got.Decision != notify.DecisionApproved || got.Gate != "script" {
			t.Fatalf("approve script decision=%+v", got)
		}

		rec = postSignal(t, mux, http.MethodPost, SignalRouteApprovePublish, "wf-final", url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("approve publish: code=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := decodeAction(t, rec); got.SignalName != workflows.SignalApprovePublish {
			t.Fatalf("approve publish: signal=%q", got.SignalName)
		}

		before := len(sg.snapshot())
		rec = postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-script", url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}, "defer_undo": {"true"}}, nil)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("defer_undo: code=%d want 202 body=%s", rec.Code, rec.Body.String())
		}
		res = decodeAction(t, rec)
		if !res.UndoPending || res.UndoWindowSec != DefaultUndoWindowSec {
			t.Fatalf("defer_undo: pending=%v window=%d want true/%d", res.UndoPending, res.UndoWindowSec, DefaultUndoWindowSec)
		}
		if len(sg.snapshot()) != before || st.count() != 2 {
			t.Fatalf("defer_undo must emit nothing: signals=%d decisions=%d", len(sg.snapshot()), st.count())
		}

		rec = postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-script", url.Values{"reviewer": {testReviewer}, "undo_window_sec": {"31"}}, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("undo window 31: code=%d want 400", rec.Code)
		}
		rec = postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-final", url.Values{"reviewer": {testReviewer}}, nil)
		if rec.Code != http.StatusConflict {
			t.Fatalf("wrong state: code=%d want 409", rec.Code)
		}
		rec = postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-script", url.Values{"reviewer": {testReviewer}, "gate_version": {"1"}}, nil)
		if rec.Code != http.StatusConflict {
			t.Fatalf("stale gate: code=%d want 409", rec.Code)
		}
	})

	t.Run("RejectShort", func(t *testing.T) {
		sg := &stubSignaler{}
		st := &stubSignalStore{runs: map[string]db.Run{
			"wf-script": {WorkflowID: "wf-script", State: db.RunStateAwaitingScriptGate, GateVersion: 2},
			"wf-final":  {WorkflowID: "wf-final", State: db.RunStateAwaitingFinalReview, GateVersion: 3},
		}}
		mux := newSignalMux(t, st, sg, true)

		rec := postSignal(t, mux, http.MethodPost, SignalRouteReject, "wf-final", url.Values{"reviewer": {testReviewer}, "gate_version": {"3"}, "reason_code": {"hallucination"}}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("reject: code=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := decodeAction(t, rec); got.SignalName != workflows.SignalRejectShort {
			t.Fatalf("reject: signal=%q", got.SignalName)
		}
		got := st.decisions[len(st.decisions)-1]
		if got.Decision != notify.DecisionRejected || got.ReasonCode == nil || *got.ReasonCode != db.ReasonHallucination {
			t.Fatalf("reject decision=%+v", got)
		}

		rec = postSignal(t, mux, http.MethodPost, SignalRouteReject, "wf-final", url.Values{"reviewer": {testReviewer}, "gate_version": {"3"}, "reason_code": {"other"}, "notes": {"  "}}, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("other without notes: code=%d want 400", rec.Code)
		}
		rec = postSignal(t, mux, http.MethodPost, SignalRouteReject, "wf-final", url.Values{"reviewer": {testReviewer}, "gate_version": {"3"}, "reason_code": {"other"}, "notes": {"audio is clipped"}}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("other with notes: code=%d want 200 body=%s", rec.Code, rec.Body.String())
		}
		rec = postSignal(t, mux, http.MethodPost, SignalRouteReject, "wf-final", url.Values{"reviewer": {testReviewer}, "gate_version": {"3"}, "reason_code": {"not-a-code"}}, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad reason: code=%d want 400", rec.Code)
		}

		before := len(sg.snapshot())
		rec = postSignal(t, mux, http.MethodPost, SignalRouteReject, "wf-script", url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}, "reason_code": {"audio_issue"}, "defer_undo": {"true"}}, nil)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("reject defer_undo: code=%d want 202", rec.Code)
		}
		if len(sg.snapshot()) != before {
			t.Fatalf("reject defer_undo emitted signals=%d want 0", len(sg.snapshot()))
		}
	})

	t.Run("RegenSceneAndScopeLock", func(t *testing.T) {
		sg := &stubSignaler{}
		st := &stubSignalStore{runs: map[string]db.Run{
			"wf-script": {WorkflowID: "wf-script", State: db.RunStateAwaitingScriptGate, GateVersion: 2},
			"wf-final":  {WorkflowID: "wf-final", State: db.RunStateAwaitingFinalReview, GateVersion: 3},
		}}
		mux := newSignalMux(t, st, sg, true)

		regen := func(route, wf string, extra url.Values) *httptest.ResponseRecorder {
			form := url.Values{"reviewer": {testReviewer}, "scene_number": {"1"}}
			for k, vs := range extra {
				form[k] = vs
			}
			return postSignal(t, mux, http.MethodPost, route, wf, form, nil)
		}

		if rec := regen(SignalRouteRegenScene, "wf-script", url.Values{"scope": {string(workflows.RegenScopeKeyframeOnly)}}); rec.Code != http.StatusOK {
			t.Fatalf("script keyframe_only: code=%d body=%s", rec.Code, rec.Body.String())
		}
		for _, scope := range []workflows.RegenScope{workflows.RegenScopeSwapStock, workflows.RegenScopeClipOnly, workflows.RegenScopeKeyframeAndClip} {
			if rec := regen(SignalRouteRegenScene, "wf-script", url.Values{"scope": {string(scope)}}); rec.Code != http.StatusConflict {
				t.Fatalf("script %s: code=%d want 409", scope, rec.Code)
			}
		}
		opts := BuildRegenScopeOptions(db.RunStateAwaitingScriptGate)
		if len(opts) != 4 {
			t.Fatalf("script scope options=%d want 4", len(opts))
		}
		for _, o := range opts {
			if want := o.Scope == workflows.RegenScopeKeyframeOnly; o.Allowed != want {
				t.Fatalf("script scope %s allowed=%v want %v", o.Scope, o.Allowed, want)
			}
		}

		for _, scope := range []workflows.RegenScope{workflows.RegenScopeKeyframeOnly, workflows.RegenScopeSwapStock, workflows.RegenScopeClipOnly, workflows.RegenScopeKeyframeAndClip} {
			extra := url.Values{"scope": {string(scope)}}
			if scope == workflows.RegenScopeSwapStock {
				extra.Set("stock_candidate_index", "2")
			}
			if rec := regen(SignalRouteRegenScene, "wf-final", extra); rec.Code != http.StatusOK {
				t.Fatalf("final %s: code=%d body=%s", scope, rec.Code, rec.Body.String())
			}
		}
		for _, idx := range []string{"0", "4"} {
			rec := regen(SignalRouteRegenScene, "wf-final", url.Values{"scope": {string(workflows.RegenScopeSwapStock)}, "stock_candidate_index": {idx}})
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("swap_stock index %s: code=%d want 400", idx, rec.Code)
			}
		}
		for _, idx := range []string{"1", "3"} {
			rec := regen(SignalRouteRegenScene, "wf-final", url.Values{"scope": {string(workflows.RegenScopeSwapStock)}, "stock_candidate_index": {idx}})
			if rec.Code != http.StatusOK {
				t.Fatalf("swap_stock index %s: code=%d want 200", idx, rec.Code)
			}
		}
		if rec := regen(SignalRouteRegenSceneAlias, "wf-final", url.Values{"scope": {string(workflows.RegenScopeClipOnly)}}); rec.Code != http.StatusOK {
			t.Fatalf("alias: code=%d want 200", rec.Code)
		}
	})

	t.Run("ReburnAndManualUpload", func(t *testing.T) {
		sg := &stubSignaler{}
		st := &stubSignalStore{runs: map[string]db.Run{
			"wf-final":  {WorkflowID: "wf-final", State: db.RunStateAwaitingFinalReview, GateVersion: 3},
			"wf-quota":  {WorkflowID: "wf-quota", State: db.RunStateQuotaDeferred, GateVersion: 1},
			"wf-manual": {WorkflowID: "wf-manual", State: db.RunStateAwaitingFinalReview, GateVersion: 1},
		}}
		mux := newSignalMux(t, st, sg, true)

		rec := postSignal(t, mux, http.MethodPost, SignalRouteReburnSubtitles, "wf-final", url.Values{
			"reviewer":          {testReviewer},
			"gate_version":      {"3"},
			"word_timings_json": {safeWordTimings},
			"subtitles_ass":     {safeASS},
			"edits":             {`[{"index":0,"word":"HELLO"}]`},
		}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("reburn: code=%d body=%s", rec.Code, rec.Body.String())
		}
		sent := sg.last(t)
		if sent.name != workflows.SignalReburnSubtitles {
			t.Fatalf("reburn signal=%q", sent.name)
		}
		payload, ok := sent.arg.(workflows.ReburnSubtitlesSignalPayload)
		if !ok {
			t.Fatalf("reburn arg type=%T", sent.arg)
		}
		if _, err := composite.ValidateASS(payload.UpdatedSubtitlesASS); err != nil {
			t.Fatalf("updated ass invalid: %v", err)
		}

		rec = postSignal(t, mux, http.MethodPost, SignalRouteReburnSubtitles, "wf-final", url.Values{
			"reviewer":          {testReviewer},
			"gate_version":      {"3"},
			"word_timings_json": {safeWordTimings},
			"subtitles_ass":     {unsafeASS},
		}, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("unsafe ass: code=%d want 400", rec.Code)
		}

		for _, raw := range []string{"dQw4w9WgXcQ", "https://youtube.com/shorts/dQw4w9WgXcQ", "https://youtu.be/dQw4w9WgXcQ", "https://www.youtube.com/watch?v=dQw4w9WgXcQ"} {
			got, err := ParseYouTubeVideoID(raw)
			if err != nil || got != "dQw4w9WgXcQ" {
				t.Fatalf("ParseYouTubeVideoID(%q)=%q,%v", raw, got, err)
			}
		}
		for _, raw := range []string{"https://evil.example/dQw4w9WgXcQ", "dQw4w9WgX", "", "https://youtube.com/shorts/abc"} {
			if _, err := ParseYouTubeVideoID(raw); err == nil {
				t.Fatalf("ParseYouTubeVideoID(%q) must fail", raw)
			}
		}

		for _, route := range []string{SignalRouteMarkManualUpload, SignalRouteMarkManualUploadAlias} {
			for _, wf := range []string{"wf-final", "wf-quota"} {
				form := url.Values{"reviewer": {testReviewer}, "video_url": {"https://youtube.com/watch?v=dQw4w9WgXcQ"}}
				if wf == "wf-quota" {
					form.Set("gate_version", "1")
				}
				rec := postSignal(t, mux, http.MethodPost, route, wf, form, nil)
				if rec.Code != http.StatusOK {
					t.Fatalf("%s on %s: code=%d body=%s", route, wf, rec.Code, rec.Body.String())
				}
				res := decodeAction(t, rec)
				if res.NextState != db.RunStatePublishedManual || res.VideoID != "dQw4w9WgXcQ" {
					t.Fatalf("%s on %s: next=%q video=%q", route, wf, res.NextState, res.VideoID)
				}
			}
		}
	})

	t.Run("HTMXTemplateAndRace", func(t *testing.T) {
		sg := &stubSignaler{}
		st := &stubSignalStore{runs: map[string]db.Run{
			"wf-script": {WorkflowID: "wf-script", State: db.RunStateAwaitingScriptGate, GateVersion: 2},
			"wf-final":  {WorkflowID: "wf-final", State: db.RunStateAwaitingFinalReview, GateVersion: 3},
		}}
		mux := newSignalMux(t, st, sg, true)
		hx := http.Header{"HX-Request": {"true"}}

		rec := postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-script", url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}}, hx)
		if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
			t.Fatalf("htmx content-type=%q", ct)
		}
		if !strings.Contains(rec.Body.String(), `id="signal-feedback"`) {
			t.Fatalf("htmx body missing feedback fragment: %q", rec.Body.String())
		}
		if trig := rec.Header().Get("HX-Trigger"); !strings.Contains(trig, "signalDispatched") {
			t.Fatalf("htmx HX-Trigger=%q", trig)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("htmx cache-control=%q want no-store", cc)
		}
		if csp := rec.Header().Get("Content-Security-Policy"); csp != StrictCSPHeader {
			t.Fatalf("htmx csp=%q", csp)
		}

		rec = postSignal(t, mux, http.MethodPost, SignalRouteApproveScript, "wf-script", url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}, "defer_undo": {"true"}}, hx)
		if trig := rec.Header().Get("HX-Trigger"); !strings.Contains(trig, "undoQueued") {
			t.Fatalf("undo HX-Trigger=%q want undoQueued", trig)
		}

		fsys, err := TemplatesFS()
		if err != nil {
			t.Fatalf("TemplatesFS: %v", err)
		}
		tpl, err := template.ParseFS(fsys, "base.html", "inspector_panels.html")
		if err != nil {
			t.Fatalf("ParseFS: %v", err)
		}
		scenes := []DetailSceneView{{Number: 1, Selected: true, Narration: "hook", DurationSec: 6}}
		base := InspectorPanelsData{
			WorkflowID: "wf-1", ChannelSlug: "alpha", GateVersion: 2, SceneCount: 1, Scenes: scenes,
			StockCandidateCount: 3, RegenScopes: BuildRegenScopeOptions(db.RunStateAwaitingScriptGate),
			ReasonCodes: DefaultReasonCodeOptions(), WordTimingsJSON: safeWordTimings,
			ApproveScriptEndpoint: SignalRouteApproveScript, ApprovePublishEndpoint: SignalRouteApprovePublish,
			RejectEndpoint: SignalRouteReject, RegenSceneEndpoint: SignalRouteRegenScene,
			ReburnSubtitlesEndpoint: SignalRouteReburnSubtitles, MarkManualUploadEndpoint: SignalRouteMarkManualUpload,
		}
		variants := map[string]InspectorPanelsData{
			"script-gate":    base,
			"final-gate":     withGate(base, db.RunStateAwaitingFinalReview),
			"degraded-ass":   withDegradedASS(base),
			"read-only":      withReadOnly(base),
			"error-feedback": withFailure(base, ErrSignalInvalidState),
		}
		for name, data := range variants {
			var buf strings.Builder
			if err := tpl.ExecuteTemplate(&buf, "inspector_panels", data); err != nil {
				t.Fatalf("%s: execute: %v", name, err)
			}
			if buf.Len() == 0 {
				t.Fatalf("%s: empty render", name)
			}
		}

		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				wf, route, form := "wf-script", SignalRouteApproveScript, url.Values{"reviewer": {testReviewer}, "gate_version": {"2"}}
				if i%2 == 0 {
					wf, route = "wf-final", SignalRouteApprovePublish
					form.Set("gate_version", "3")
				}
				if i%3 == 0 {
					form.Set("defer_undo", "true")
				}
				postSignal(t, mux, http.MethodPost, route, wf, form, hx)
			}(i)
		}
		wg.Wait()
		if n := len(sg.snapshot()); n == 0 {
			t.Fatalf("concurrent sweep emitted no signals")
		}
	})
}

// withGate retargets a panel payload at another run state.
//
// Pre-conditions: base is a fully populated panel payload.
// Post-conditions: the returned copy carries state and a matching gate stage.
func withGate(base InspectorPanelsData, state db.RunState) InspectorPanelsData {
	out := base
	out.RunState = state
	out.GateStage = string(state)
	return out
}

// withDegradedASS marks a panel payload's ASS tape as degraded.
//
// Pre-conditions: base is a fully populated panel payload.
// Post-conditions: the tape is unavailable, editable, and carries a reason.
func withDegradedASS(base InspectorPanelsData) InspectorPanelsData {
	out := base
	out.RunState = db.RunStateAwaitingFinalReview
	out.GateStage = string(db.RunStateAwaitingFinalReview)
	out.ASSTape = ASSTapeView{Available: false, Editable: true, DegradedMessage: "timing drift detected", WordCount: 2, DurationFormatted: "0:00.6"}
	return out
}

// withReadOnly marks a panel payload as reviewer read-only.
//
// Pre-conditions: base is a fully populated panel payload.
// Post-conditions: forms must render without actionable controls.
func withReadOnly(base InspectorPanelsData) InspectorPanelsData {
	out := base
	out.IsReadOnly = true
	return out
}

// withFailure attaches a failed signal action to a panel payload.
//
// Pre-conditions: base is a fully populated panel payload; err is non-nil.
// Post-conditions: the payload carries an error feedback fragment and INVALID_STATE.
func withFailure(base InspectorPanelsData, err error) InspectorPanelsData {
	out := base
	out.Feedback = &SignalActionResult{Status: "error", Message: err.Error()}
	out.ErrorCode = "INVALID_STATE"
	out.ErrorMessage = err.Error()
	return out
}

var _ = fmt.Sprintf
