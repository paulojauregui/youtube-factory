package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// DetailRoutePattern is the canonical routing pattern for the review detail
// workspace page.
// Pre-conditions: none (package level constant).
// Post-conditions: consumers must register the pattern verbatim so wf_id is
// available via r.PathValue.
const DetailRoutePattern = "/review/{wf_id}"

// Sentinel errors surfaced by the detail data provider contract.
// Pre-conditions: none (package level values).
// Post-conditions: callers compare with errors.Is rather than equality on
// wrapped causes.
var (
	// ErrDetailRunNotFound indicates the requested workflow run is unknown.
	ErrDetailRunNotFound = errors.New("detail run not found")
	// ErrDetailDBUnavailable indicates the backing datastore is unreachable.
	ErrDetailDBUnavailable = errors.New("detail database unavailable")
	// ErrDetailInvalidInput indicates a malformed handler configuration or input.
	ErrDetailInvalidInput = errors.New("detail invalid input")
)

// DetailDataProvider abstracts the persistence read path for the detail page.
// Pre-conditions: implementations must be safe for concurrent use and honour
// the provided context cancellation.
// Post-conditions: LoadDetailSnapshot returns either a usable snapshot or an
// error wrapped from the sentinel errors above or db.ErrNotFound.
type DetailDataProvider interface {
	LoadDetailSnapshot(ctx context.Context, wfID string) (DetailSnapshot, error)
}

// DetailHandlerConfig carries the dependencies for DetailHandler.
// Pre-conditions: Provider is required; RangeProxy and Clock are optional.
// Post-conditions: the value is read-only once passed to NewDetailHandler.
type DetailHandlerConfig struct {
	Provider   DetailDataProvider
	RangeProxy *RangeProxy
	Clock      func() time.Time
}

// DetailHandler serves the review detail workspace page and fragment.
// Pre-conditions: construct via NewDetailHandler so tmpl is initialized.
// Post-conditions: all responses carry the strict CSP, nosniff, DENY framing
// and no-referrer headers.
type DetailHandler struct {
	provider        DetailDataProvider
	rangeProxy      *RangeProxy
	clock           func() time.Time
	loc             *time.Location
	tmpl            *template.Template
	tmplInitialized bool
}

// detailNowLayout formats the Pacific "now" stamp shown in the page chrome.
// Pre-conditions: none (package level constant).
// Post-conditions: layout must follow time.Format reference semantics.
const detailNowLayout = "15:04 PT"

// NewDetailHandler builds a DetailHandler from cfg.
// Pre-conditions: cfg.Provider must not be nil; RangeProxy may be nil.
// Post-conditions: on success the handler owns a parsed template set and a
// non-nil clock, and is ready to register routes.
func NewDetailHandler(cfg DetailHandlerConfig) (*DetailHandler, error) {
	if cfg.Provider == nil {
		return nil, fmt.Errorf("%w: provider must not be nil", ErrDetailInvalidInput)
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	loc := loadPacificLocation()

	tmplFS, err := TemplatesFS()
	if err != nil {
		return nil, fmt.Errorf("web: load template fs: %w", err)
	}

	tmpl, err := template.ParseFS(tmplFS, "base.html", "detail.html", "inspector_panels.html")
	if err != nil {
		return nil, fmt.Errorf("web: parse detail templates: %w", err)
	}

	return &DetailHandler{
		provider:        cfg.Provider,
		rangeProxy:      cfg.RangeProxy,
		clock:           clock,
		loc:             loc,
		tmpl:            tmpl,
		tmplInitialized: true,
	}, nil
}

// RegisterRoutes attaches the detail route and optional range proxy routes.
// Pre-conditions: mux must be non-nil; h must be non-nil.
// Post-conditions: DetailRoutePattern plus the "/review/" subtree are bound to
// HandleDetail so ServeMux cannot answer non-canonical detail paths with its
// own 307 canonicalisation redirect, and the range proxy registers only when
// configured.
func (h *DetailHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}

	mux.HandleFunc(DetailRoutePattern, h.HandleDetail)
	mux.HandleFunc("/review/", h.HandleDetail)
	if h.rangeProxy != nil {
		h.rangeProxy.RegisterRoutes(mux)
	}
}

// HandleDetail renders the detail workspace page or HTMX fragment.
// Pre-conditions: w and r must be non-nil; only GET and HEAD are served.
// Post-conditions: exactly one status code is written, security headers are
// always set, and no provider call happens on the forced-loading path.
func (h *DetailHandler) HandleDetail(w http.ResponseWriter, r *http.Request) {
	h.writeSecurityHeaders(w)

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	wfID, ok := extractDetailWorkflowID(r)
	if !ok {
		http.Error(w, "invalid workflow id", http.StatusBadRequest)
		return
	}

	isFragment := strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true")
	if isFragment {
		w.Header().Set("Cache-Control", "no-store")
	}

	query := ParseDetailQuery(r.URL.Query())
	now := h.clock()

	if query.ForceLoading {
		data := h.baseDetailPageData(now, wfID, isFragment)
		data.State = DetailStateLoading
		h.renderDetail(w, r, data, http.StatusOK)
		return
	}

	snapshot, err := h.provider.LoadDetailSnapshot(r.Context(), wfID)
	switch {
	case err != nil && (errors.Is(err, ErrDetailRunNotFound) || errors.Is(err, db.ErrNotFound)):
		data := h.baseDetailPageData(now, wfID, isFragment)
		data.State = DetailStateEmpty
		data.NotFound = true
		h.renderDetail(w, r, data, http.StatusNotFound)
		return
	case err != nil:
		code, msg := classifyDetailError(err)
		data := h.baseDetailPageData(now, wfID, isFragment)
		data.State = DetailStateError
		data.ErrorCode = code
		data.ErrorMessage = msg
		h.renderDetail(w, r, data, http.StatusServiceUnavailable)
		return
	}

	var token MediaToken
	if h.rangeProxy != nil && h.rangeProxy.Signer() != nil {
		if signed, signErr := h.rangeProxy.Signer().Sign(wfID); signErr == nil {
			token = signed
		}
	}

	data := BuildDetailPageData(snapshot, query, token, now, h.loc, isFragment)
	h.renderDetail(w, r, data, http.StatusOK)
}

// baseDetailPageData builds the chrome shared by the non-success states.
// Pre-conditions: h must be initialized; now must be set and wfID valid.
// Post-conditions: ActiveNav, QuotaLimit, GPUWindowLabel, IsFragment,
// WorkflowID, NowPT and GeneratedAt are populated on the returned value.
func (h *DetailHandler) baseDetailPageData(now time.Time, wfID string, isFragment bool) DetailPageData {
	return DetailPageData{
		ActiveNav:      "review",
		QuotaLimit:     DailyUploadSlotLimit,
		GPUWindowLabel: formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
		IsFragment:     isFragment,
		WorkflowID:     wfID,
		NowPT:          now.In(h.loc).Format(detailNowLayout),
		GeneratedAt:    now,
	}
}

// classifyDetailError maps a provider failure onto a public error code.
// Pre-conditions: err must be non-nil.
// Post-conditions: returns a stable machine code plus a human readable
// message that is safe to render.
func classifyDetailError(err error) (string, string) {
	if errors.Is(err, ErrDetailDBUnavailable) {
		return "DB_UNAVAILABLE", "The history database is temporarily unavailable."
	}
	return "DETAIL_BACKEND_ERROR", "The detail page could not be loaded."
}

// writeSecurityHeaders applies the hardened response headers.
// Pre-conditions: w must be non-nil and this must run before WriteHeader.
// Post-conditions: CSP, nosniff, DENY framing and no-referrer are set.
func (h *DetailHandler) writeSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Security-Policy", StrictCSPHeader)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

// renderDetail executes the selected template and flushes the response.
// Pre-conditions: h.tmpl must be initialized; status must be a valid code.
// Post-conditions: text/html content type is set, status is written, and the
// body is suppressed for HEAD requests.
func (h *DetailHandler) renderDetail(w http.ResponseWriter, r *http.Request, data DetailPageData, status int) {
	name := "base"
	if data.IsFragment {
		name = "detail_workspace"
	}

	if h.tmpl == nil || !h.tmplInitialized {
		http.Error(w, "templates not initialized", http.StatusInternalServerError)
		return
	}

	buf := &bytes.Buffer{}
	if err := h.tmpl.ExecuteTemplate(buf, name, data); err != nil {
		http.Error(w, "detail render failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = buf.WriteTo(w)
	}
}

// extractDetailWorkflowID validates and returns the requested workflow id.
// Pre-conditions: r must be non-nil and routed (or prefixed with /review/).
// Post-conditions: ok is true only for a single path segment free of
// traversal, separators, dots, percent escapes and control runes.
func extractDetailWorkflowID(r *http.Request) (string, bool) {
	rawPath := strings.ToLower(r.URL.RawPath)
	for _, bad := range []string{"%2e", "%2f", "%5c", "%00"} {
		if strings.Contains(rawPath, bad) {
			return "", false
		}
	}

	wfID := r.PathValue("wf_id")
	if wfID == "" {
		wfID = strings.TrimPrefix(r.URL.Path, "/review/")
	}

	if wfID == "" || wfID == "." || wfID == ".." {
		return "", false
	}
	if strings.ContainsAny(wfID, "/\\.%") {
		return "", false
	}
	for _, rn := range wfID {
		if rn <= ' ' {
			return "", false
		}
	}

	return wfID, true
}
