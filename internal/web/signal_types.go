package web

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

// Signal route paths plus the tuning limits for operator dashboard signals.
// Pre-conditions: route strings stay registered verbatim by the HTTP layer.
// Post-conditions: values are immutable and safe for concurrent use.
const (
	SignalRouteApproveScript         = "/api/runs/{wf_id}/approve-script"
	SignalRouteApprovePublish        = "/api/runs/{wf_id}/approve-publish"
	SignalRouteReject                = "/api/runs/{wf_id}/reject"
	SignalRouteRegenScene            = "/api/runs/{wf_id}/regen-scene"
	SignalRouteRegenSceneAlias       = "/api/runs/{wf_id}/regenerate"
	SignalRouteReburnSubtitles       = "/api/runs/{wf_id}/reburn-subtitles"
	SignalRouteMarkManualUpload      = "/api/runs/{wf_id}/mark-manual-upload"
	SignalRouteMarkManualUploadAlias = "/api/runs/{wf_id}/manual-upload"

	DefaultUndoWindowSec   = 5
	MaxUndoWindowSec       = 30
	DefaultSignalReviewer  = "operator"
	DefaultSignalSource    = "dashboard"
	MaxSignalBodyBytes     = 1 << 20
	MaxSignalNotesRunes    = 1000
	MaxPromptOverrideRunes = 1000
	MinStockCandidateIndex = 1
	MaxStockCandidateIndex = 3
	YouTubeVideoIDLen      = 11
)

// Sentinel errors that separate signal failure causes for HTTP status mapping.
// Pre-conditions: callers compare with errors.Is, never with error strings.
// Post-conditions: wrappers keep identity when built with %w formatting.
var (
	ErrSignalInvalidInput  = errors.New("web: invalid signal input")
	ErrSignalInvalidState  = errors.New("web: run state does not accept signal")
	ErrSignalStaleGate     = errors.New("web: stale gate version")
	ErrSignalRunNotFound   = errors.New("web: signal target run not found")
	ErrSignalUnavailable   = errors.New("web: signal backend unavailable")
	ErrSignalInvalidConfig = errors.New("web: invalid signal handler config")
)

// ApproveScriptRequest is the JSON body accepted by the approve-script route.
// Pre-conditions: none; the struct carries untrusted client input.
// Post-conditions: validate with ValidateApproveScript before dispatching.
type ApproveScriptRequest struct {
	Reviewer      string `json:"reviewer"`
	GateVersion   int    `json:"gate_version"`
	Source        string `json:"source"`
	DeferUndo     bool   `json:"defer_undo"`
	UndoWindowSec int    `json:"undo_window_sec"`
}

// ApprovePublishRequest is the JSON body accepted by the approve-publish route.
// Pre-conditions: none; the struct carries untrusted client input.
// Post-conditions: validate with ValidateApprovePublish before dispatching.
type ApprovePublishRequest struct {
	Reviewer      string `json:"reviewer"`
	GateVersion   int    `json:"gate_version"`
	Source        string `json:"source"`
	DeferUndo     bool   `json:"defer_undo"`
	UndoWindowSec int    `json:"undo_window_sec"`
}

// RejectShortRequest is the JSON body accepted by the reject route.
// Pre-conditions: none; ReasonCode and Notes are still untrusted values.
// Post-conditions: validate with ValidateRejectShort before dispatching.
type RejectShortRequest struct {
	Reviewer      string        `json:"reviewer"`
	GateVersion   int           `json:"gate_version"`
	Source        string        `json:"source"`
	ReasonCode    db.ReasonCode `json:"reason_code"`
	Notes         string        `json:"notes"`
	DeferUndo     bool          `json:"defer_undo"`
	UndoWindowSec int           `json:"undo_window_sec"`
}

// RegenerateSceneRequest is the JSON body accepted by the regen-scene routes.
// Pre-conditions: none; SceneNumber and Scope are still untrusted values.
// Post-conditions: validate with ValidateRegenerateScene before dispatching.
type RegenerateSceneRequest struct {
	SceneNumber         int                  `json:"scene_number"`
	Scope               workflows.RegenScope `json:"scope"`
	PromptOverride      string               `json:"prompt_override"`
	StockCandidateIndex int                  `json:"stock_candidate_index"`
	Reviewer            string               `json:"reviewer"`
	GateVersion         int                  `json:"gate_version"`
	Notes               string               `json:"notes"`
}

// ReburnSubtitlesRequest is the JSON body accepted by the reburn-subtitles route.
// Pre-conditions: none; Edits and WordTimingsJSON are still untrusted values.
// Post-conditions: validate with ValidateReburnSubtitles before dispatching.
type ReburnSubtitlesRequest struct {
	WordTimingsJSON json.RawMessage   `json:"word_timings_json"`
	SubtitlesASS    string            `json:"subtitles_ass"`
	Edits           []WordLexicalEdit `json:"edits"`
	FontFamily      string            `json:"font_family"`
	FontSize        int               `json:"font_size"`
	Reviewer        string            `json:"reviewer"`
	GateVersion     int               `json:"gate_version"`
	Notes           string            `json:"notes"`
}

// MarkManuallyUploadedRequest is the JSON body accepted by the manual-upload route.
// Pre-conditions: none; VideoID is still an untrusted operator-supplied value.
// Post-conditions: validate with ValidateMarkManuallyUploaded before dispatching.
type MarkManuallyUploadedRequest struct {
	VideoID     string `json:"video_id"`
	Reviewer    string `json:"reviewer"`
	GateVersion int    `json:"gate_version"`
	Notes       string `json:"notes"`
}

// SignalActionResult is the JSON response emitted after a signal is accepted.
// Pre-conditions: the signal already passed validation and backend dispatch.
// Post-conditions: the struct is read-only presentation data for the client.
type SignalActionResult struct {
	WorkflowID    string               `json:"workflow_id"`
	SignalName    string               `json:"signal_name"`
	Status        string               `json:"status"`
	NextState     db.RunState          `json:"next_state,omitempty"`
	GateVersion   int                  `json:"gate_version"`
	UndoPending   bool                 `json:"undo_pending"`
	UndoWindowSec int                  `json:"undo_window_sec,omitempty"`
	Message       string               `json:"message"`
	Detail        string               `json:"detail,omitempty"`
	VideoID       string               `json:"video_id,omitempty"`
	SceneNumber   int                  `json:"scene_number,omitempty"`
	Scope         workflows.RegenScope `json:"scope,omitempty"`
}

// RegenScopeOption renders one selectable regeneration scope in the inspector.
// Pre-conditions: Scope is a known workflows.RegenScope value.
// Post-conditions: Allowed=false options render disabled and never dispatch.
type RegenScopeOption struct {
	Scope       workflows.RegenScope
	Label       string
	LatencyHint string
	ComputeHint string
	Allowed     bool
}

// InspectorPanelsData is the view model powering the run detail inspector panels.
// Pre-conditions: WorkflowID, RunState and GateVersion come from a loaded run.
// Post-conditions: endpoints and Feedback drive the signal forms without further IO.
type InspectorPanelsData struct {
	WorkflowID               string
	ChannelSlug              string
	RunState                 db.RunState
	GateStage                string
	GateVersion              int
	IsReadOnly               bool
	UndoWindowSec            int
	SelectedScene            int
	SceneCount               int
	Scenes                   []DetailSceneView
	StockCandidateCount      int
	RegenScopes              []RegenScopeOption
	ReasonCodes              []ReasonCodeOption
	ASSTape                  ASSTapeView
	WordTimingsJSON          string
	ApproveScriptEndpoint    string
	ApprovePublishEndpoint   string
	RejectEndpoint           string
	RegenSceneEndpoint       string
	ReburnSubtitlesEndpoint  string
	MarkManualUploadEndpoint string
	Feedback                 *SignalActionResult
	ErrorCode                string
	ErrorMessage             string
}

// signalFormValues is the union of scalar fields shared by every signal form body.
// Pre-conditions: populated only by the decode helpers below from trusted keys.
// Post-conditions: absent keys stay zero so callers can apply their own defaults.
type signalFormValues struct {
	Reviewer            string
	Source              string
	ReasonCode          string
	Notes               string
	PromptOverride      string
	FontFamily          string
	SceneNumber         int
	HasSceneNumber      bool
	StockCandidateIndex int
	FontSize            int
	GateVersion         int
	DeferUndo           bool
	UndoWindowSec       int
}

// signalBodyPayload carries the non-scalar fields that forms and JSON encode unevenly.
// Pre-conditions: raw JSON members may be null; the decode helpers normalise them.
// Post-conditions: Edits and WordTimingsJSON stay unvalidated for later validation.
type signalBodyPayload struct {
	VideoID         string            `json:"video_id"`
	VideoURL        string            `json:"video_url"`
	Scope           string            `json:"scope"`
	SubtitlesASS    string            `json:"subtitles_ass"`
	WordTimingsJSON json.RawMessage   `json:"word_timings_json"`
	Edits           []WordLexicalEdit `json:"edits"`
}

// signalRequestBody reads at most MaxSignalBodyBytes from r without erroring on EOF.
// Pre-conditions: r is non-nil; the body may be absent, empty, or oversized.
// Post-conditions: returns the captured bytes, or an ErrSignalInvalidInput wrapper
// when the body exceeds the cap or the transport fails mid-read.
func signalRequestBody(r *http.Request) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxSignalBodyBytes+1))
	if err != nil {
		var maxBytes *http.MaxBytesError
		if errors.As(err, &maxBytes) {
			return nil, fmt.Errorf("%w: request body too large", ErrSignalInvalidInput)
		}
		return nil, fmt.Errorf("%w: read request body: %v", ErrSignalInvalidInput, err)
	}
	if len(body) > MaxSignalBodyBytes {
		return nil, fmt.Errorf("%w: request body exceeds %d bytes", ErrSignalInvalidInput, MaxSignalBodyBytes)
	}
	return body, nil
}

// signalPrefersJSON reports whether the body should be decoded as JSON.
// Pre-conditions: body is the raw, possibly empty, request body already read.
// Post-conditions: true when Content-Type names JSON or the first non-blank
// byte is '{'; blank bodies fall back to form decoding.
func signalPrefersJSON(r *http.Request, body []byte) bool {
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/json") {
		return true
	}
	return bytes.HasPrefix(bytes.TrimLeft(body, " \t\r\n"), []byte("{"))
}

// signalDecodeBody decodes one request into its scalar and non-scalar halves.
// Pre-conditions: r is non-nil; the body is JSON or an urlencoded/multipart form.
// Post-conditions: the request body is always restored so later handlers can reread
// it; returns ErrSignalInvalidInput wrappers for oversized, malformed JSON, failed
// ParseForm calls, or non-integer values in integer fields, with zero-valued results.
func signalDecodeBody(r *http.Request) (signalFormValues, signalBodyPayload, error) {
	if r == nil {
		return signalFormValues{}, signalBodyPayload{}, ErrSignalInvalidInput
	}
	body, err := signalRequestBody(r)
	if err != nil {
		return signalFormValues{}, signalBodyPayload{}, err
	}
	// The body reader is already drained; hand the bytes back so r.ParseForm and
	// r.FormValue still see form-encoded payloads.
	r.Body = io.NopCloser(bytes.NewReader(body))
	if signalPrefersJSON(r, body) {
		var scalar struct {
			Reviewer            string `json:"reviewer"`
			Source              string `json:"source"`
			ReasonCode          string `json:"reason_code"`
			Notes               string `json:"notes"`
			PromptOverride      string `json:"prompt_override"`
			FontFamily          string `json:"font_family"`
			SceneNumber         *int   `json:"scene_number"`
			SceneAlias          *int   `json:"scene"`
			StockCandidateIndex int    `json:"stock_candidate_index"`
			FontSize            int    `json:"font_size"`
			GateVersion         int    `json:"gate_version"`
			DeferUndo           bool   `json:"defer_undo"`
			UndoWindowSec       int    `json:"undo_window_sec"`
		}
		var payload signalBodyPayload
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&scalar); err != nil {
			return signalFormValues{}, signalBodyPayload{}, fmt.Errorf("%w: decode json body: %v", ErrSignalInvalidInput, err)
		}
		if err := dec.Decode(&payload); err != nil {
			return signalFormValues{}, signalBodyPayload{}, fmt.Errorf("%w: decode json body: %v", ErrSignalInvalidInput, err)
		}
		vals := signalFormValues{
			Reviewer:            scalar.Reviewer,
			Source:              scalar.Source,
			ReasonCode:          scalar.ReasonCode,
			Notes:               scalar.Notes,
			PromptOverride:      scalar.PromptOverride,
			FontFamily:          scalar.FontFamily,
			StockCandidateIndex: scalar.StockCandidateIndex,
			FontSize:            scalar.FontSize,
			GateVersion:         scalar.GateVersion,
			DeferUndo:           scalar.DeferUndo,
			UndoWindowSec:       scalar.UndoWindowSec,
		}
		if scalar.SceneNumber != nil {
			vals.SceneNumber, vals.HasSceneNumber = *scalar.SceneNumber, true
		} else if scalar.SceneAlias != nil {
			vals.SceneNumber, vals.HasSceneNumber = *scalar.SceneAlias, true
		}
		return vals, payload, nil
	}
	if err := r.ParseForm(); err != nil {
		var maxBytes *http.MaxBytesError
		if errors.As(err, &maxBytes) {
			return signalFormValues{}, signalBodyPayload{}, fmt.Errorf("%w: request body too large", ErrSignalInvalidInput)
		}
		return signalFormValues{}, signalBodyPayload{}, fmt.Errorf("%w: parse form body: %v", ErrSignalInvalidInput, err)
	}
	var numErr error
	num := func(keys ...string) (int, bool) {
		for _, key := range keys {
			raw := strings.TrimSpace(r.Form.Get(key))
			if raw == "" {
				continue
			}
			parsed, err := strconv.Atoi(raw)
			if err != nil {
				if numErr == nil {
					numErr = fmt.Errorf("%w: %s %q is not an integer", ErrSignalInvalidInput, key, raw)
				}
				return 0, false
			}
			return parsed, true
		}
		return 0, false
	}
	boolOf := func(key string) bool {
		val, err := strconv.ParseBool(strings.TrimSpace(r.Form.Get(key)))
		return err == nil && val
	}
	scene, hasScene := num("scene_number", "scene")
	stock, _ := num("stock_candidate_index")
	fontSize, _ := num("font_size")
	gateVersion, _ := num("gate_version")
	undoWindow := intOrZero("undo_window_sec", num)
	if numErr != nil {
		return signalFormValues{}, signalBodyPayload{}, numErr
	}
	vals := signalFormValues{
		Reviewer:            r.Form.Get("reviewer"),
		Source:              r.Form.Get("source"),
		ReasonCode:          r.Form.Get("reason_code"),
		Notes:               r.Form.Get("notes"),
		PromptOverride:      r.Form.Get("prompt_override"),
		FontFamily:          r.Form.Get("font_family"),
		SceneNumber:         scene,
		HasSceneNumber:      hasScene,
		StockCandidateIndex: stock,
		FontSize:            fontSize,
		GateVersion:         gateVersion,
		DeferUndo:           boolOf("defer_undo"),
		UndoWindowSec:       undoWindow,
	}
	payload := signalBodyPayload{
		VideoID:      r.Form.Get("video_id"),
		VideoURL:     r.Form.Get("video_url"),
		Scope:        r.Form.Get("scope"),
		SubtitlesASS: r.Form.Get("subtitles_ass"),
	}
	if raw := strings.TrimSpace(r.Form.Get("word_timings_json")); raw != "" {
		payload.WordTimingsJSON = json.RawMessage(raw)
	}
	if raw := strings.TrimSpace(r.Form.Get("edits")); raw != "" {
		var edits []WordLexicalEdit
		if err := json.Unmarshal([]byte(raw), &edits); err != nil {
			return signalFormValues{}, signalBodyPayload{}, fmt.Errorf("%w: decode edits: %v", ErrSignalInvalidInput, err)
		}
		payload.Edits = edits
	}
	return vals, payload, nil
}

// intOrZero reads one optional integer form field, defaulting to zero.
// Pre-conditions: num is the numeric reader supplied by signalDecodeBody, which
// records non-integer values as errors; key is the exact form field name.
// Post-conditions: absent, blank or unparseable values collapse to 0 rather than
// error; signalDecodeBody surfaces the unparseable case before using the result.
func intOrZero(key string, num func(...string) (int, bool)) int {
	value, _ := num(key)
	return value
}

// ParseApproveScriptRequest decodes the approve-script request body.
// Pre-conditions: r is non-nil and carries a JSON body under MaxSignalBodyBytes.
// Post-conditions: returns unvalidated fields; no run state check is performed.
func ParseApproveScriptRequest(r *http.Request) (ApproveScriptRequest, error) {
	vals, _, err := signalDecodeBody(r)
	if err != nil {
		return ApproveScriptRequest{}, err
	}
	return ApproveScriptRequest{
		Reviewer:      vals.Reviewer,
		GateVersion:   vals.GateVersion,
		Source:        vals.Source,
		DeferUndo:     vals.DeferUndo,
		UndoWindowSec: vals.UndoWindowSec,
	}, nil
}

// ParseApprovePublishRequest decodes the approve-publish request body.
// Pre-conditions: r is non-nil and carries a JSON body under MaxSignalBodyBytes.
// Post-conditions: returns unvalidated fields; no run state check is performed.
func ParseApprovePublishRequest(r *http.Request) (ApprovePublishRequest, error) {
	vals, _, err := signalDecodeBody(r)
	if err != nil {
		return ApprovePublishRequest{}, err
	}
	return ApprovePublishRequest{
		Reviewer:      vals.Reviewer,
		GateVersion:   vals.GateVersion,
		Source:        vals.Source,
		DeferUndo:     vals.DeferUndo,
		UndoWindowSec: vals.UndoWindowSec,
	}, nil
}

// ParseRejectShortRequest decodes the reject request body.
// Pre-conditions: r is non-nil and carries a JSON body under MaxSignalBodyBytes.
// Post-conditions: returns unvalidated fields; ReasonCode is not yet checked.
func ParseRejectShortRequest(r *http.Request) (RejectShortRequest, error) {
	vals, _, err := signalDecodeBody(r)
	if err != nil {
		return RejectShortRequest{}, err
	}
	return RejectShortRequest{
		Reviewer:      vals.Reviewer,
		GateVersion:   vals.GateVersion,
		Source:        vals.Source,
		ReasonCode:    db.ReasonCode(strings.TrimSpace(vals.ReasonCode)),
		Notes:         vals.Notes,
		DeferUndo:     vals.DeferUndo,
		UndoWindowSec: vals.UndoWindowSec,
	}, nil
}

// ParseRegenerateSceneRequest decodes the regen-scene request body.
// Pre-conditions: r is non-nil and carries a JSON body under MaxSignalBodyBytes.
// Post-conditions: returns unvalidated fields; Scope is not yet checked.
func ParseRegenerateSceneRequest(r *http.Request) (RegenerateSceneRequest, error) {
	vals, payload, err := signalDecodeBody(r)
	if err != nil {
		return RegenerateSceneRequest{}, err
	}
	return RegenerateSceneRequest{
		SceneNumber:         vals.SceneNumber,
		Scope:               workflows.RegenScope(strings.TrimSpace(payload.Scope)),
		PromptOverride:      vals.PromptOverride,
		StockCandidateIndex: vals.StockCandidateIndex,
		Reviewer:            vals.Reviewer,
		GateVersion:         vals.GateVersion,
		Notes:               vals.Notes,
	}, nil
}

// ParseReburnSubtitlesRequest decodes the reburn-subtitles request body.
// Pre-conditions: r is non-nil and carries a JSON body under MaxSignalBodyBytes.
// Post-conditions: returns unvalidated fields; WordTimingsJSON is not yet parsed.
func ParseReburnSubtitlesRequest(r *http.Request) (ReburnSubtitlesRequest, error) {
	vals, payload, err := signalDecodeBody(r)
	if err != nil {
		return ReburnSubtitlesRequest{}, err
	}
	return ReburnSubtitlesRequest{
		WordTimingsJSON: payload.WordTimingsJSON,
		SubtitlesASS:    payload.SubtitlesASS,
		Edits:           payload.Edits,
		FontFamily:      vals.FontFamily,
		FontSize:        vals.FontSize,
		Reviewer:        vals.Reviewer,
		GateVersion:     vals.GateVersion,
		Notes:           vals.Notes,
	}, nil
}

// ParseMarkManuallyUploadedRequest decodes the mark-manual-upload request body.
// Pre-conditions: r is non-nil and carries a JSON body under MaxSignalBodyBytes.
// Post-conditions: returns unvalidated fields; VideoID is not yet normalized.
func ParseMarkManuallyUploadedRequest(r *http.Request) (MarkManuallyUploadedRequest, error) {
	vals, payload, err := signalDecodeBody(r)
	if err != nil {
		return MarkManuallyUploadedRequest{}, err
	}
	video := strings.TrimSpace(payload.VideoID)
	if video == "" {
		video = strings.TrimSpace(payload.VideoURL)
	}
	return MarkManuallyUploadedRequest{
		VideoID:     video,
		Reviewer:    vals.Reviewer,
		GateVersion: vals.GateVersion,
		Notes:       vals.Notes,
	}, nil
}

// signalGateVersion resolves the effective gate version for a request.
// Pre-conditions: reqGateVer <= 0 means the client omitted the field.
// Post-conditions: returns ErrSignalStaleGate when a supplied version mismatches
// run.GateVersion, otherwise the effective version used for dispatch.
func signalGateVersion(reqGateVer int, run db.Run) (int, error) {
	if reqGateVer > 0 && reqGateVer != run.GateVersion {
		return 0, fmt.Errorf("%w: request %d run %d", ErrSignalStaleGate, reqGateVer, run.GateVersion)
	}
	if reqGateVer <= 0 {
		return run.GateVersion, nil
	}
	return reqGateVer, nil
}

// signalUndoWindow validates the operator-selected undo window.
// Pre-conditions: deferUndo is false when no undo deferral was requested.
// Post-conditions: defaults a deferred request with no window to
// DefaultUndoWindowSec and rejects negative or oversized windows.
func signalUndoWindow(deferUndo bool, undoSec int) (int, error) {
	if deferUndo && undoSec == 0 {
		undoSec = DefaultUndoWindowSec
	}
	if undoSec < 0 || undoSec > MaxUndoWindowSec {
		return 0, fmt.Errorf("%w: undo window %d outside 0..%d", ErrSignalInvalidInput, undoSec, MaxUndoWindowSec)
	}
	return undoSec, nil
}

// signalReviewer normalises a reviewer handle.
// Pre-conditions: reviewer may be empty or padded with whitespace.
// Post-conditions: returns the trimmed handle or DefaultSignalReviewer.
func signalReviewer(reviewer string) string {
	if trimmed := strings.TrimSpace(reviewer); trimmed != "" {
		return trimmed
	}
	return DefaultSignalReviewer
}

// signalSource normalises the originating surface of a signal.
// Pre-conditions: source may be empty or padded with whitespace.
// Post-conditions: returns the trimmed source or DefaultSignalSource.
func signalSource(source string) string {
	if trimmed := strings.TrimSpace(source); trimmed != "" {
		return trimmed
	}
	return DefaultSignalSource
}

// signalRuneLimit enforces a rune budget on free-form operator text.
// Pre-conditions: limit is a positive cap taken from the package constants.
// Post-conditions: returns the trimmed text, or an ErrSignalInvalidInput
// wrapper naming field when the trimmed rune count exceeds limit.
func signalRuneLimit(field, text string, limit int) (string, error) {
	trimmed := strings.TrimSpace(text)
	if utf8.RuneCountInString(trimmed) > limit {
		return "", fmt.Errorf("%w: %s longer than %d runes", ErrSignalInvalidInput, field, limit)
	}
	return trimmed, nil
}

// ValidateApproveScript maps a request onto the approve-script signal payload.
// Pre-conditions: run is the loaded target run and req came from a Parse* call.
// Post-conditions: returns ErrSignalInvalidState or ErrSignalStaleGate on refusal.
func ValidateApproveScript(req ApproveScriptRequest, run db.Run) (workflows.ApproveScriptSignalPayload, error) {
	if run.State != db.RunStateAwaitingScriptGate {
		return workflows.ApproveScriptSignalPayload{}, fmt.Errorf("%w: %s does not accept script approval", ErrSignalInvalidState, run.State)
	}
	gateVer, err := signalGateVersion(req.GateVersion, run)
	if err != nil {
		return workflows.ApproveScriptSignalPayload{}, err
	}
	if _, err := signalUndoWindow(req.DeferUndo, req.UndoWindowSec); err != nil {
		return workflows.ApproveScriptSignalPayload{}, err
	}
	return workflows.ApproveScriptSignalPayload{
		Reviewer:    signalReviewer(req.Reviewer),
		Gate:        notify.GateScript,
		GateVersion: gateVer,
		Source:      signalSource(req.Source),
	}, nil
}

// ValidateApprovePublish maps a request onto the approve-publish signal payload.
// Pre-conditions: run is the loaded target run and req came from a Parse* call.
// Post-conditions: returns ErrSignalInvalidState or ErrSignalStaleGate on refusal.
func ValidateApprovePublish(req ApprovePublishRequest, run db.Run) (workflows.ApprovePublishSignalPayload, error) {
	if run.State != db.RunStateAwaitingFinalReview {
		return workflows.ApprovePublishSignalPayload{}, fmt.Errorf("%w: %s does not accept publish approval", ErrSignalInvalidState, run.State)
	}
	gateVer, err := signalGateVersion(req.GateVersion, run)
	if err != nil {
		return workflows.ApprovePublishSignalPayload{}, err
	}
	if _, err := signalUndoWindow(req.DeferUndo, req.UndoWindowSec); err != nil {
		return workflows.ApprovePublishSignalPayload{}, err
	}
	return workflows.ApprovePublishSignalPayload{
		Reviewer:    signalReviewer(req.Reviewer),
		Gate:        notify.GateFinal,
		GateVersion: gateVer,
		Source:      signalSource(req.Source),
	}, nil
}

// ValidateRejectShort maps a request onto the reject payload and its target gate.
// Pre-conditions: run is the loaded target run and req carries a valid ReasonCode.
// Post-conditions: returns the gate the rejection applies to, else an error sentinel.
func ValidateRejectShort(req RejectShortRequest, run db.Run) (workflows.RejectShortSignalPayload, notify.Gate, error) {
	var gate notify.Gate
	switch run.State {
	case db.RunStateAwaitingScriptGate:
		gate = notify.GateScript
	case db.RunStateAwaitingFinalReview:
		gate = notify.GateFinal
	default:
		return workflows.RejectShortSignalPayload{}, notify.GateScript, fmt.Errorf("%w: %s does not accept rejection", ErrSignalInvalidState, run.State)
	}
	gateVer, err := signalGateVersion(req.GateVersion, run)
	if err != nil {
		return workflows.RejectShortSignalPayload{}, gate, err
	}
	if _, err := signalUndoWindow(req.DeferUndo, req.UndoWindowSec); err != nil {
		return workflows.RejectShortSignalPayload{}, gate, err
	}
	reason := db.ReasonCode(strings.TrimSpace(string(req.ReasonCode)))
	if !reason.Valid() {
		return workflows.RejectShortSignalPayload{}, gate, fmt.Errorf("%w: unknown reason code %q", ErrSignalInvalidInput, req.ReasonCode)
	}
	notes, err := signalRuneLimit("notes", req.Notes, MaxSignalNotesRunes)
	if err != nil {
		return workflows.RejectShortSignalPayload{}, gate, err
	}
	if reason == db.ReasonOther && notes == "" {
		return workflows.RejectShortSignalPayload{}, gate, fmt.Errorf("%w: notes required for reason code %q", ErrSignalInvalidInput, reason)
	}
	return workflows.RejectShortSignalPayload{
		Reviewer:    signalReviewer(req.Reviewer),
		Gate:        gate,
		GateVersion: gateVer,
		ReasonCode:  reason,
		Notes:       notes,
		Source:      signalSource(req.Source),
	}, gate, nil
}

// ValidateRegenerateScene maps a request onto the regenerate-scene signal payload.
// Pre-conditions: run is the loaded target run and SceneNumber is 1-based.
// Post-conditions: Scope, prompt and stock index are normalized, else error sentinel.
func ValidateRegenerateScene(req RegenerateSceneRequest, run db.Run) (workflows.RegenerateSceneSignalPayload, error) {
	gateVer, err := signalGateVersion(req.GateVersion, run)
	if err != nil {
		return workflows.RegenerateSceneSignalPayload{}, err
	}
	if req.SceneNumber < 1 {
		return workflows.RegenerateSceneSignalPayload{}, fmt.Errorf("%w: scene_number %d must be >= 1", ErrSignalInvalidInput, req.SceneNumber)
	}
	scope := workflows.RegenScope(strings.TrimSpace(string(req.Scope)))
	if !scope.Valid() {
		return workflows.RegenerateSceneSignalPayload{}, fmt.Errorf("%w: unknown regen scope %q", ErrSignalInvalidInput, req.Scope)
	}
	switch run.State {
	case db.RunStateAwaitingScriptGate:
		if scope != workflows.RegenScopeKeyframeOnly {
			return workflows.RegenerateSceneSignalPayload{}, fmt.Errorf("%w: %s only allows %s regeneration", ErrSignalInvalidState, run.State, workflows.RegenScopeKeyframeOnly)
		}
	case db.RunStateAwaitingFinalReview:
	default:
		return workflows.RegenerateSceneSignalPayload{}, fmt.Errorf("%w: %s does not accept regeneration", ErrSignalInvalidState, run.State)
	}
	if scope == workflows.RegenScopeSwapStock &&
		(req.StockCandidateIndex < MinStockCandidateIndex || req.StockCandidateIndex > MaxStockCandidateIndex) {
		return workflows.RegenerateSceneSignalPayload{}, fmt.Errorf("%w: stock candidate index %d outside %d..%d",
			ErrSignalInvalidInput, req.StockCandidateIndex, MinStockCandidateIndex, MaxStockCandidateIndex)
	}
	prompt, err := signalRuneLimit("prompt_override", req.PromptOverride, MaxPromptOverrideRunes)
	if err != nil {
		return workflows.RegenerateSceneSignalPayload{}, err
	}
	notes, err := signalRuneLimit("notes", req.Notes, MaxSignalNotesRunes)
	if err != nil {
		return workflows.RegenerateSceneSignalPayload{}, err
	}
	return workflows.RegenerateSceneSignalPayload{
		SceneNumber:         req.SceneNumber,
		Scope:               scope,
		PromptOverride:      prompt,
		StockCandidateIndex: req.StockCandidateIndex,
		Reviewer:            signalReviewer(req.Reviewer),
		GateVersion:         gateVer,
		Notes:               notes,
	}, nil
}

// ValidateReburnSubtitles maps a request onto the reburn-subtitles signal payload.
// Pre-conditions: run is the loaded target run and WordTimingsJSON is valid JSON.
// Post-conditions: ASS tape and timings are rebuilt server-side, else error sentinel.
func ValidateReburnSubtitles(req ReburnSubtitlesRequest, run db.Run) (workflows.ReburnSubtitlesSignalPayload, error) {
	if run.State != db.RunStateAwaitingFinalReview {
		return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: %s does not accept subtitle reburn", ErrSignalInvalidState, run.State)
	}
	gateVer, err := signalGateVersion(req.GateVersion, run)
	if err != nil {
		return workflows.ReburnSubtitlesSignalPayload{}, err
	}
	notes, err := signalRuneLimit("notes", req.Notes, MaxSignalNotesRunes)
	if err != nil {
		return workflows.ReburnSubtitlesSignalPayload{}, err
	}
	rawTimings := bytes.TrimSpace(req.WordTimingsJSON)
	subtitles := strings.TrimSpace(req.SubtitlesASS)
	if len(rawTimings) == 0 && subtitles == "" {
		return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: word timings or ass subtitles required", ErrSignalInvalidInput)
	}
	payload := workflows.ReburnSubtitlesSignalPayload{
		Reviewer:    signalReviewer(req.Reviewer),
		GateVersion: gateVer,
		Notes:       notes,
	}
	var doc WordTimingsDocument
	if len(rawTimings) > 0 {
		doc, err = ParseWordTimingsJSON(rawTimings)
		if err != nil {
			return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: word timings: %v", ErrSignalInvalidInput, err)
		}
		if len(req.Edits) > 0 {
			doc, err = ApplyWordEdits(doc, req.Edits)
			if err != nil {
				return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: word edits: %v", ErrSignalInvalidInput, err)
			}
		}
		marshalled, marshalErr := json.Marshal(doc)
		if marshalErr != nil {
			return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: re-marshal word timings: %v", ErrSignalInvalidInput, marshalErr)
		}
		payload.UpdatedWordTimingsJSON = marshalled
	}
	if subtitles != "" {
		if _, assErr := composite.ValidateASS(subtitles); assErr != nil {
			if errors.Is(assErr, composite.ErrSafeZoneViolation) {
				return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: %v", ErrASSTapeSafeZone, assErr)
			}
			return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: subtitles ass: %v", ErrSignalInvalidInput, assErr)
		}
		payload.UpdatedSubtitlesASS = subtitles
	} else {
		rendered, renderErr := RenderSafeZoneASS(doc, ASSBrandStyle{FontFamily: req.FontFamily, FontSize: req.FontSize})
		if renderErr != nil {
			return workflows.ReburnSubtitlesSignalPayload{}, fmt.Errorf("%w: render subtitles ass: %v", ErrSignalInvalidInput, renderErr)
		}
		payload.UpdatedSubtitlesASS = rendered
	}
	if run.WordTimingsS3Key != nil {
		payload.WordTimingsS3Key = *run.WordTimingsS3Key
	}
	return payload, nil
}

// signalYouTubeHosts lists the only hosts accepted for YouTube short URLs.
// Pre-conditions: entries are lowercase canonical host names.
// Post-conditions: any other host is rejected as untrusted input.
var signalYouTubeHosts = map[string]bool{
	"youtube.com":     true,
	"www.youtube.com": true,
	"m.youtube.com":   true,
	"youtu.be":        true,
}

// signalVideoIDCandidate validates a bare 11 character YouTube video id.
// Pre-conditions: candidate is any extracted id-shaped string, possibly empty.
// Post-conditions: returns the candidate when it is exactly YouTubeVideoIDLen
// URL-safe characters, otherwise an ErrSignalInvalidInput wrapper.
func signalVideoIDCandidate(candidate string) (string, error) {
	if len(candidate) != YouTubeVideoIDLen {
		return "", fmt.Errorf("%w: video id %q must be %d characters", ErrSignalInvalidInput, candidate, YouTubeVideoIDLen)
	}
	for _, r := range candidate {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return "", fmt.Errorf("%w: video id %q has unsupported character %q", ErrSignalInvalidInput, candidate, r)
		}
	}
	return candidate, nil
}

// ParseYouTubeVideoID normalizes operator input into a bare YouTube video id.
// Pre-conditions: raw is a video id or a URL referencing one, not empty.
// Post-conditions: returns an exactly YouTubeVideoIDLen char id or an error.
func ParseYouTubeVideoID(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: video id is empty", ErrSignalInvalidInput)
	}
	if candidate, err := signalVideoIDCandidate(trimmed); err == nil {
		return candidate, nil
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: video url %q: %v", ErrSignalInvalidInput, raw, err)
	}
	if !signalYouTubeHosts[strings.ToLower(parsed.Hostname())] {
		return "", fmt.Errorf("%w: video url host %q not allowed", ErrSignalInvalidInput, parsed.Hostname())
	}
	segments := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	switch strings.ToLower(parsed.Hostname()) {
	case "youtu.be":
		if len(segments) < 1 {
			return "", fmt.Errorf("%w: video url %q missing id", ErrSignalInvalidInput, raw)
		}
		return signalVideoIDCandidate(segments[0])
	default:
		if len(segments) == 2 && (segments[0] == "shorts" || segments[0] == "embed" || segments[0] == "live") {
			return signalVideoIDCandidate(segments[1])
		}
		if len(segments) == 1 && segments[0] == "watch" {
			return signalVideoIDCandidate(parsed.Query().Get("v"))
		}
		return "", fmt.Errorf("%w: video url %q has no recognizable video id", ErrSignalInvalidInput, raw)
	}
}

// ValidateMarkManuallyUploaded maps a request onto the manual-upload payload.
// Pre-conditions: run is the loaded target run and req.VideoID is parseable.
// Post-conditions: returns the payload or ErrSignalInvalidState if not final.
func ValidateMarkManuallyUploaded(req MarkManuallyUploadedRequest, run db.Run) (workflows.MarkManuallyUploadedSignalPayload, error) {
	if run.State != db.RunStateAwaitingFinalReview && run.State != db.RunStateQuotaDeferred {
		return workflows.MarkManuallyUploadedSignalPayload{}, fmt.Errorf("%w: %s does not accept manual upload", ErrSignalInvalidState, run.State)
	}
	gateVer, err := signalGateVersion(req.GateVersion, run)
	if err != nil {
		return workflows.MarkManuallyUploadedSignalPayload{}, err
	}
	notes, err := signalRuneLimit("notes", req.Notes, MaxSignalNotesRunes)
	if err != nil {
		return workflows.MarkManuallyUploadedSignalPayload{}, err
	}
	videoID, err := ParseYouTubeVideoID(req.VideoID)
	if err != nil {
		return workflows.MarkManuallyUploadedSignalPayload{}, err
	}
	return workflows.MarkManuallyUploadedSignalPayload{
		VideoID:     videoID,
		Reviewer:    signalReviewer(req.Reviewer),
		GateVersion: gateVer,
		Notes:       notes,
	}, nil
}

// BuildRegenScopeOptions lists the regeneration scopes offered for a run state.
// Pre-conditions: state is a known db.RunState value for the loaded run.
// Post-conditions: options are ordered for display and reflect state availability.
func BuildRegenScopeOptions(state db.RunState) []RegenScopeOption {
	scopes := []workflows.RegenScope{
		workflows.RegenScopeSwapStock,
		workflows.RegenScopeKeyframeOnly,
		workflows.RegenScopeClipOnly,
		workflows.RegenScopeKeyframeAndClip,
	}
	options := make([]RegenScopeOption, 0, len(scopes))
	for _, scope := range scopes {
		opt := RegenScopeOption{Scope: scope, Label: string(scope)}
		switch scope {
		case workflows.RegenScopeSwapStock:
			opt.Label, opt.LatencyHint, opt.ComputeHint = "Swap stock clip", "~5s", "CPU"
		case workflows.RegenScopeKeyframeOnly:
			opt.Label, opt.LatencyHint, opt.ComputeHint = "Regenerate keyframe only", "~20s", "GPU (FLUX.2)"
		case workflows.RegenScopeClipOnly:
			opt.Label, opt.LatencyHint, opt.ComputeHint = "Regenerate clip only", "~5m", "GPU (Wan2.2)"
		case workflows.RegenScopeKeyframeAndClip:
			opt.Label, opt.LatencyHint, opt.ComputeHint = "Regenerate keyframe and clip", "~5.5m", "GPU (FLUX.2 + Wan2.2)"
		}
		switch state {
		case db.RunStateAwaitingScriptGate:
			opt.Allowed = scope == workflows.RegenScopeKeyframeOnly
		case db.RunStateAwaitingFinalReview:
			opt.Allowed = true
		}
		options = append(options, opt)
	}
	return options
}
