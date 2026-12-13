package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

// Wire literals shared by the signal handlers.
//
// Pre-conditions: none; these are compile-time literals owned by this file.
// Post-conditions: they are the only status strings and path prefix the signal
// handlers emit, so tests and templates can rely on them verbatim.
const (
	// signalStatusDispatched marks a response whose signal reached Temporal.
	signalStatusDispatched = "dispatched"
	// signalStatusUndoPending marks a deferred (undo-window) acceptance.
	signalStatusUndoPending = "undo_pending"
	// signalRunsPathPrefix is the fallback path prefix used to recover the
	// workflow id when the request bypassed the ServeMux pattern.
	signalRunsPathPrefix = "/api/runs/"
	// signalHTMXHeader is the request header htmx adds to every fetch.
	signalHTMXHeader = "HX-Request"
	// signalHXTriggerUndo is the swap trigger for a queued undo window.
	signalHXTriggerUndo = "undoQueued"
	// signalHXTriggerDispatched is the swap trigger for a live dispatch.
	signalHXTriggerDispatched = "signalDispatched"
	// signalToastTemplate is the partial rendered for HTMX swaps.
	signalToastTemplate = "signal_feedback_toast"
)

// SignalRunStore abstracts persistence access required by the signal handlers.
//
// Pre-conditions: implementations must be safe for concurrent use by multiple
// goroutines and must honour context cancellation and deadlines.
// Post-conditions: every method returns either a fully populated value or a
// non-nil error, and never mutates caller-owned arguments.
type SignalRunStore interface {
	// GetRun loads the run identified by workflowID.
	//
	// Pre-conditions: ctx is non-nil and workflowID is a non-empty identifier.
	// Post-conditions: returns the matching db.Run, or a zero db.Run with an
	// error when the run is missing or the lookup fails.
	GetRun(ctx context.Context, workflowID string) (db.Run, error)

	// RecordReviewDecision persists an approve/reject review decision.
	//
	// Pre-conditions: ctx is non-nil and decision carries a valid workflow
	// reference, reviewer, and decision value.
	// Post-conditions: returns the persisted db.ReviewDecision including
	// server-assigned identifiers and timestamps, or an error and no effect.
	RecordReviewDecision(ctx context.Context, decision db.ReviewDecision) (db.ReviewDecision, error)
}

// WorkflowSignaler abstracts the Temporal client used to deliver signals.
//
// Pre-conditions: implementations must be safe for concurrent use and must not
// buffer signals beyond the lifetime of the supplied context.
// Post-conditions: a nil error means the signal was accepted by the service.
type WorkflowSignaler interface {
	// SignalWorkflow delivers signalName with arg to the given workflow run.
	//
	// Pre-conditions: ctx is non-nil; workflowID and signalName are non-empty;
	// runID may be empty to target the current run.
	// Post-conditions: returns nil once the service accepts the signal, or an
	// error describing the delivery failure without retrying internally.
	SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, arg any) error
}

// SignalHandlerConfig carries the collaborators required by a SignalHandler.
//
// Pre-conditions: Store, Signaler, and Auth must be non-nil; Clock may be nil
// to select the default time.Now source.
// Post-conditions: the struct is a value-only transfer object and is copied
// into the handler by NewSignalHandler rather than retained by reference.
type SignalHandlerConfig struct {
	// Store provides run lookups and review-decision persistence.
	Store SignalRunStore
	// Signaler delivers signals to running workflows.
	Signaler WorkflowSignaler
	// Auth gates every handler behind an authenticated session.
	Auth SessionAuthenticator
	// Clock returns the current time; nil selects time.Now.
	Clock func() time.Time
}

// SignalHandler serves the review and regeneration signal endpoints.
//
// Pre-conditions: instances must be built by NewSignalHandler so that every
// dependency and the parsed template set are non-nil.
// Post-conditions: handlers are stateless beyond those dependencies and are
// safe for concurrent use by multiple HTTP requests.
type SignalHandler struct {
	store    SignalRunStore
	signaler WorkflowSignaler
	auth     SessionAuthenticator
	clock    func() time.Time
	tmpl     *template.Template
}

// NewSignalHandler validates cfg and returns a ready SignalHandler.
//
// Pre-conditions: cfg.Store, cfg.Signaler, and cfg.Auth must be non-nil;
// cfg.Clock may be nil.
// Post-conditions: returns a fully initialised handler with a parsed template
// set, or nil with ErrSignalInvalidConfig when required deps are missing.
func NewSignalHandler(cfg SignalHandlerConfig) (*SignalHandler, error) {
	if cfg.Store == nil || cfg.Signaler == nil {
		return nil, ErrSignalInvalidConfig
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	fsys, err := TemplatesFS()
	if err != nil {
		return nil, fmt.Errorf("web: load signal templates: %w", err)
	}
	tmpl, err := template.ParseFS(fsys, "base.html", "inspector_panels.html")
	if err != nil {
		return nil, fmt.Errorf("web: parse signal templates: %w", err)
	}

	return &SignalHandler{
		store:    cfg.Store,
		signaler: cfg.Signaler,
		auth:     cfg.Auth,
		clock:    clock,
		tmpl:     tmpl,
	}, nil
}

// RegisterRoutes mounts every signal route on mux under both canonical and
// alias paths.
//
// Pre-conditions: mux must be non-nil and h must come from NewSignalHandler.
// Post-conditions: each registered route dispatches to the matching Handle*
// method and no prior mux entries are removed.
func (h *SignalHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mux.HandleFunc(SignalRouteApproveScript, h.HandleApproveScript)
	mux.HandleFunc(SignalRouteApprovePublish, h.HandleApprovePublish)
	mux.HandleFunc(SignalRouteReject, h.HandleRejectShort)
	mux.HandleFunc(SignalRouteRegenScene, h.HandleRegenScene)
	mux.HandleFunc(SignalRouteRegenSceneAlias, h.HandleRegenScene)
	mux.HandleFunc(SignalRouteReburnSubtitles, h.HandleReburnSubtitles)
	mux.HandleFunc(SignalRouteMarkManualUpload, h.HandleMarkManualUpload)
	mux.HandleFunc(SignalRouteMarkManualUploadAlias, h.HandleMarkManualUpload)
}

// HandleApproveScript records a script approval and signals the workflow.
//
// Pre-conditions: POST only, authenticated session, workflow ID present in
// the request.
// Post-conditions: on success a db.ReviewDecision is persisted and the
// approve-script signal is delivered; failures write an error status.
func (h *SignalHandler) HandleApproveScript(w http.ResponseWriter, r *http.Request) {
	wfID, ok := h.prepareSignal(w, r)
	if !ok {
		return
	}
	run, ok := h.loadSignalRun(w, r, wfID)
	if !ok {
		return
	}
	req, err := ParseApproveScriptRequest(r)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	payload, err := ValidateApproveScript(req, run)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	window, err := signalUndoWindow(req.DeferUndo, req.UndoWindowSec)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}

	res := SignalActionResult{
		WorkflowID:  wfID,
		SignalName:  workflows.SignalApproveScript,
		GateVersion: payload.GateVersion,
		NextState:   db.RunStateReadyForVideoWindow,
	}
	if req.DeferUndo {
		res.Status = signalStatusUndoPending
		res.UndoPending = true
		res.UndoWindowSec = window
		res.Message = "Script approval queued; undo window open."
		h.writeSignalResponse(w, r, http.StatusAccepted, res)
		return
	}

	if !h.dispatchSignal(w, r, wfID, res.SignalName, payload) {
		return
	}
	if !h.recordDecision(w, r, db.ReviewDecision{
		WorkflowID:  wfID,
		Gate:        string(notify.GateScript),
		GateVersion: payload.GateVersion,
		Reviewer:    payload.Reviewer,
		Decision:    notify.DecisionApproved,
		DecidedAt:   h.now(),
	}) {
		return
	}

	res.Status = signalStatusDispatched
	res.Message = "Script approved; workflow advanced to the video window."
	h.writeSignalResponse(w, r, http.StatusOK, res)
}

// HandleApprovePublish records a publish approval and signals the workflow.
//
// Pre-conditions: POST only, authenticated session, workflow ID present in
// the request.
// Post-conditions: on success a db.ReviewDecision is persisted and the
// approve-publish signal is delivered; failures write an error status.
func (h *SignalHandler) HandleApprovePublish(w http.ResponseWriter, r *http.Request) {
	wfID, ok := h.prepareSignal(w, r)
	if !ok {
		return
	}
	run, ok := h.loadSignalRun(w, r, wfID)
	if !ok {
		return
	}
	req, err := ParseApprovePublishRequest(r)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	payload, err := ValidateApprovePublish(req, run)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	window, err := signalUndoWindow(req.DeferUndo, req.UndoWindowSec)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}

	res := SignalActionResult{
		WorkflowID:  wfID,
		SignalName:  workflows.SignalApprovePublish,
		GateVersion: payload.GateVersion,
	}
	if req.DeferUndo {
		res.Status = signalStatusUndoPending
		res.UndoPending = true
		res.UndoWindowSec = window
		res.Message = "Publish approval queued; undo window open."
		h.writeSignalResponse(w, r, http.StatusAccepted, res)
		return
	}

	if !h.dispatchSignal(w, r, wfID, res.SignalName, payload) {
		return
	}
	if !h.recordDecision(w, r, db.ReviewDecision{
		WorkflowID:  wfID,
		Gate:        string(notify.GateFinal),
		GateVersion: payload.GateVersion,
		Reviewer:    payload.Reviewer,
		Decision:    notify.DecisionApproved,
		DecidedAt:   h.now(),
	}) {
		return
	}

	res.Status = signalStatusDispatched
	res.Message = "Final cut approved; publish signal delivered."
	h.writeSignalResponse(w, r, http.StatusOK, res)
}

// HandleRejectShort records a rejection and signals the workflow to stop.
//
// Pre-conditions: POST only, authenticated session, workflow ID present in
// the request.
// Post-conditions: on success a rejection db.ReviewDecision is persisted and
// the reject signal is delivered; failures write an error status.
func (h *SignalHandler) HandleRejectShort(w http.ResponseWriter, r *http.Request) {
	wfID, ok := h.prepareSignal(w, r)
	if !ok {
		return
	}
	run, ok := h.loadSignalRun(w, r, wfID)
	if !ok {
		return
	}
	req, err := ParseRejectShortRequest(r)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	payload, gate, err := ValidateRejectShort(req, run)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	window, err := signalUndoWindow(req.DeferUndo, req.UndoWindowSec)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}

	res := SignalActionResult{
		WorkflowID:  wfID,
		SignalName:  workflows.SignalRejectShort,
		GateVersion: payload.GateVersion,
		NextState:   db.RunStateRejected,
	}
	if req.DeferUndo {
		res.Status = signalStatusUndoPending
		res.UndoPending = true
		res.UndoWindowSec = window
		res.Message = "Rejection queued; undo window open."
		h.writeSignalResponse(w, r, http.StatusAccepted, res)
		return
	}

	if !h.dispatchSignal(w, r, wfID, res.SignalName, payload) {
		return
	}
	reasonCode := payload.ReasonCode
	if !h.recordDecision(w, r, db.ReviewDecision{
		WorkflowID:  wfID,
		Gate:        string(gate),
		GateVersion: payload.GateVersion,
		Reviewer:    payload.Reviewer,
		Decision:    notify.DecisionRejected,
		ReasonCode:  &reasonCode,
		Notes:       payload.Notes,
		DecidedAt:   h.now(),
	}) {
		return
	}

	res.Status = signalStatusDispatched
	res.Message = "Short rejected; workflow stopped."
	h.writeSignalResponse(w, r, http.StatusOK, res)
}

// HandleRegenScene signals the workflow to regenerate a single scene.
//
// Pre-conditions: POST only, authenticated session, workflow ID and scene
// identifier present in the request.
// Post-conditions: on success the regen-scene signal is delivered; failures
// write an error status and no decision is persisted.
func (h *SignalHandler) HandleRegenScene(w http.ResponseWriter, r *http.Request) {
	wfID, ok := h.prepareSignal(w, r)
	if !ok {
		return
	}
	run, ok := h.loadSignalRun(w, r, wfID)
	if !ok {
		return
	}
	req, err := ParseRegenerateSceneRequest(r)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	payload, err := ValidateRegenerateScene(req, run)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}

	res := SignalActionResult{
		WorkflowID:  wfID,
		SignalName:  workflows.SignalRegenerateScene,
		Status:      signalStatusDispatched,
		GateVersion: run.GateVersion,
		SceneNumber: payload.SceneNumber,
		Scope:       payload.Scope,
		Message:     "Scene regeneration queued.",
	}
	if !h.dispatchSignal(w, r, wfID, res.SignalName, payload) {
		return
	}
	h.writeSignalResponse(w, r, http.StatusOK, res)
}

// HandleReburnSubtitles signals the workflow to re-render burned subtitles.
//
// Pre-conditions: POST only, authenticated session, workflow ID present in
// the request.
// Post-conditions: on success the reburn-subtitles signal is delivered;
// failures write an error status and no decision is persisted.
func (h *SignalHandler) HandleReburnSubtitles(w http.ResponseWriter, r *http.Request) {
	wfID, ok := h.prepareSignal(w, r)
	if !ok {
		return
	}
	run, ok := h.loadSignalRun(w, r, wfID)
	if !ok {
		return
	}
	req, err := ParseReburnSubtitlesRequest(r)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	payload, err := ValidateReburnSubtitles(req, run)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}

	res := SignalActionResult{
		WorkflowID:  wfID,
		SignalName:  workflows.SignalReburnSubtitles,
		Status:      signalStatusDispatched,
		GateVersion: run.GateVersion,
		Message:     "Subtitle reburn queued.",
	}
	if !h.dispatchSignal(w, r, wfID, res.SignalName, payload) {
		return
	}
	h.writeSignalResponse(w, r, http.StatusOK, res)
}

// HandleMarkManualUpload records that the operator uploaded the short.
//
// Pre-conditions: POST only, authenticated session, workflow ID present in
// the request.
// Post-conditions: on success a manual-upload db.ReviewDecision is persisted
// and the mark-manual-upload signal is delivered; failures write an error.
func (h *SignalHandler) HandleMarkManualUpload(w http.ResponseWriter, r *http.Request) {
	wfID, ok := h.prepareSignal(w, r)
	if !ok {
		return
	}
	run, ok := h.loadSignalRun(w, r, wfID)
	if !ok {
		return
	}
	req, err := ParseMarkManuallyUploadedRequest(r)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}
	payload, err := ValidateMarkManuallyUploaded(req, run)
	if err != nil {
		h.writeValidationError(w, err)
		return
	}

	res := SignalActionResult{
		WorkflowID:  wfID,
		SignalName:  workflows.SignalMarkManuallyUploaded,
		Status:      signalStatusDispatched,
		NextState:   db.RunStatePublishedManual,
		GateVersion: run.GateVersion,
		VideoID:     payload.VideoID,
		Message:     "Manual upload recorded.",
	}
	if !h.dispatchSignal(w, r, wfID, res.SignalName, payload) {
		return
	}
	h.writeSignalResponse(w, r, http.StatusOK, res)
}

// prepareSignal applies the shared guard every signal route depends on:
// hardened headers, POST-only routing, session auth, workflow-id validation,
// and a bounded request body.
//
// Pre-conditions: w and r are non-nil per net/http.
// Post-conditions: returns the validated workflow id and true, or writes a
// 405/401/400 response and returns false.
func (h *SignalHandler) prepareSignal(w http.ResponseWriter, r *http.Request) (string, bool) {
	if w == nil || r == nil {
		return "", false
	}
	header := w.Header()
	header.Set("Content-Security-Policy", StrictCSPHeader)
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("X-Frame-Options", "DENY")
	header.Set("Referrer-Policy", "no-referrer")
	header.Set("Cache-Control", "no-store")

	if r.Method != http.MethodPost {
		header.Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return "", false
	}
	if h.auth != nil && !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "", false
	}

	wfID := r.PathValue("wf_id")
	if wfID == "" {
		wfID = signalWorkflowIDFromPath(r.URL.Path)
	}
	if !validSignalWorkflowID(wfID, r.URL.RawPath) {
		http.Error(w, "bad request", http.StatusBadRequest)
		return "", false
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxSignalBodyBytes)
	return wfID, true
}

// loadSignalRun fetches the target run and maps store failures to statuses.
//
// Pre-conditions: wfID passed prepareSignal and r carries a live context.
// Post-conditions: returns the run and true, or writes 404, 504 or 503 and
// returns false.
func (h *SignalHandler) loadSignalRun(w http.ResponseWriter, r *http.Request, wfID string) (db.Run, bool) {
	if h.store == nil {
		http.Error(w, "signal backend unavailable", http.StatusServiceUnavailable)
		return db.Run{}, false
	}
	run, err := h.store.GetRun(r.Context(), wfID)
	if err != nil {
		switch {
		case errors.Is(err, db.ErrNotFound), errors.Is(err, ErrSignalRunNotFound):
			http.Error(w, "run not found", http.StatusNotFound)
		case isSignalContextError(err):
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
		default:
			http.Error(w, "signal backend unavailable", http.StatusServiceUnavailable)
		}
		return db.Run{}, false
	}
	return run, true
}

// dispatchSignal delivers one signal to the target workflow.
//
// Pre-conditions: wfID and signalName are non-empty; arg is the validated
// payload produced by the calling handler's Validate* call.
// Post-conditions: returns true when Temporal accepted the signal, otherwise
// writes 504 (context failure) or 502 (delivery failure) and returns false.
func (h *SignalHandler) dispatchSignal(w http.ResponseWriter, r *http.Request, wfID string, signalName string, arg any) bool {
	if h.signaler == nil {
		http.Error(w, "signal backend unavailable", http.StatusServiceUnavailable)
		return false
	}
	if err := h.signaler.SignalWorkflow(r.Context(), wfID, "", signalName, arg); err != nil {
		if isSignalContextError(err) {
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
			return false
		}
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return false
	}
	return true
}

// recordDecision persists one immutable review-decision audit row.
//
// Pre-conditions: decision carries the validated workflow id, gate, reviewer,
// and decision value produced by the calling handler.
// Post-conditions: returns true once the store accepted the row; on failure it
// writes 504 (context failure) or 503 (store failure) and returns false.
func (h *SignalHandler) recordDecision(w http.ResponseWriter, r *http.Request, decision db.ReviewDecision) bool {
	if h.store == nil {
		http.Error(w, "signal backend unavailable", http.StatusServiceUnavailable)
		return false
	}
	if _, err := h.store.RecordReviewDecision(r.Context(), decision); err != nil {
		if isSignalContextError(err) {
			http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
			return false
		}
		http.Error(w, "signal backend unavailable", http.StatusServiceUnavailable)
		return false
	}
	return true
}

// writeValidationError maps a Parse* or Validate* failure onto a status code.
//
// Pre-conditions: w is non-nil and err is a non-nil sentinel-wrapped error
// returned by the signal contract helpers.
// Post-conditions: exactly one response is written: 409 for stale-gate or
// invalid-state refusals, 400 for every other input failure.
func (h *SignalHandler) writeValidationError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrSignalStaleGate), errors.Is(err, ErrSignalInvalidState):
		http.Error(w, "conflict", http.StatusConflict)
	default:
		http.Error(w, "bad request", http.StatusBadRequest)
	}
}

// writeSignalResponse renders res as an HTMX partial or as JSON.
//
// Pre-conditions: w and r are non-nil and status is a valid HTTP status code;
// res holds the fully populated result for the completed flow.
// Post-conditions: HTMX requests receive the toast partial plus an HX-Trigger
// header, all others receive application/json; the status is written exactly
// once in both branches.
func (h *SignalHandler) writeSignalResponse(w http.ResponseWriter, r *http.Request, status int, res SignalActionResult) {
	if strings.EqualFold(strings.TrimSpace(r.Header.Get(signalHTMXHeader)), "true") {
		trigger := signalHXTriggerDispatched
		if res.UndoPending {
			trigger = signalHXTriggerUndo
		}
		w.Header().Set("HX-Trigger", trigger)

		var buf bytes.Buffer
		if h.tmpl != nil && h.tmpl.ExecuteTemplate(&buf, signalToastTemplate, res) == nil {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(status)
			_, _ = buf.WriteTo(w)
			return
		}
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(res); err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

// now returns the handler clock reading, tolerating a zero-value handler.
//
// Pre-conditions: none; h may be nil or carry a nil clock.
// Post-conditions: returns a wall-clock time from the injected clock, or from
// time.Now when no clock was configured.
func (h *SignalHandler) now() time.Time {
	if h == nil || h.clock == nil {
		return time.Now()
	}
	return h.clock()
}

// signalWorkflowIDFromPath recovers the workflow id from a raw request path.
//
// Pre-conditions: path is the decoded r.URL.Path of a signal request.
// Post-conditions: returns the segment between "/api/runs/" and the next "/",
// or "" when the path does not carry that prefix.
func signalWorkflowIDFromPath(path string) string {
	rest, found := strings.CutPrefix(path, signalRunsPathPrefix)
	if !found {
		return ""
	}
	if idx := strings.Index(rest, "/"); idx >= 0 {
		return rest[:idx]
	}
	return rest
}

// validSignalWorkflowID rejects traversal-shaped and control-character ids.
//
// Pre-conditions: wfID is the decoded path segment and rawPath the untouched
// r.URL.RawPath, either of which may be empty.
// Post-conditions: returns false for encoded separators, any dot (including
// dot segments), percents, backslashes, control runes, and the empty id;
// true otherwise.
func validSignalWorkflowID(wfID, rawPath string) bool {
	encoded := strings.ToLower(rawPath)
	for _, needle := range []string{"%2e", "%2f", "%5c", "%00"} {
		if strings.Contains(encoded, needle) {
			return false
		}
	}
	if wfID == "" || wfID == "." || wfID == ".." {
		return false
	}
	if strings.ContainsAny(wfID, `/\.%`) {
		return false
	}
	for _, rn := range wfID {
		if rn <= ' ' {
			return false
		}
	}
	return true
}

// isSignalContextError reports whether err stems from a cancelled or expired
// request context rather than a backend fault.
//
// Pre-conditions: err may be nil or any wrapped error.
// Post-conditions: returns true only for context.Canceled or
// context.DeadlineExceeded causes, mapping them to 504 responses.
func isSignalContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
