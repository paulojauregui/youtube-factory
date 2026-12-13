package web

// Channel ops workspace (M27) contract surface. This file declares the routes,
// view models, store/schedule/verifier seams and HTTP handler surface for the
// /channels page. Pass 1 is declaration-only: the HTTP handlers answer 501
// until the behaviour passes land.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// Route patterns and tuning constants for the channels ops workspace.
// Pre-conditions: values are compile-time literals and are never mutated.
// Post-conditions: every channel route is served from this block and the
// request-body cap plus expiry threshold are shared by all handlers.
const (
	// ChannelsRoute serves the channels ops page.
	ChannelsRoute = "/channels"
	// ChannelSchedulePauseRoutePattern pauses a channel's scheduler.
	ChannelSchedulePauseRoutePattern = "/api/channels/{slug}/schedule-pause"
	// ChannelScheduleResumeRoutePattern resumes a channel's scheduler.
	ChannelScheduleResumeRoutePattern = "/api/channels/{slug}/schedule-resume"
	// ChannelOAuthReauthRoutePattern starts a reauth handoff for a channel.
	ChannelOAuthReauthRoutePattern = "/api/channels/{slug}/oauth-reauth"
	// ChannelOAuthVerifyRoutePattern re-verifies a channel against YouTube.
	ChannelOAuthVerifyRoutePattern = "/api/channels/{slug}/oauth-verify"
	// channelAPIPrefix is the shared prefix of every channel action endpoint.
	channelAPIPrefix = "/api/channels/"
	// OAuthExpiringSoonThreshold marks tokens that need refresh ahead of use.
	OAuthExpiringSoonThreshold = 24 * time.Hour
	// MaxChannelActionBodyBytes caps the JSON body of every channel action.
	MaxChannelActionBodyBytes = int64(1 << 20)
)

// Sentinel errors for the channels ops workspace.
// Pre-conditions: callers classify failures with errors.Is, never string tests.
// Post-conditions: each sentinel is wrapped with context at the raise site so
// the HTTP layer can map it to a stable ErrorCode.
var (
	// ErrChannelInvalidConfig signals a ChannelsHandlerConfig with missing deps.
	ErrChannelInvalidConfig = fmt.Errorf("web: channels invalid config")
	// ErrChannelInvalidInput signals a malformed channel action request.
	ErrChannelInvalidInput = fmt.Errorf("web: channels invalid input")
	// ErrChannelNotFound signals an unknown channel slug.
	ErrChannelNotFound = fmt.Errorf("web: channels not found")
	// ErrChannelStoreUnavailable signals a store read or write failure.
	ErrChannelStoreUnavailable = fmt.Errorf("web: channels store unavailable")
)

// channelOAuthRestoredSignal is the signal name replayed onto runs blocked on
// OAuth once a channel is reauthorized.
// Pre-conditions: workflows.SignalOAuthRestored stays exported upstream.
// Post-conditions: every OAuth-restored signal fan-out uses this exact name.
var channelOAuthRestoredSignal = workflows.SignalOAuthRestored

// ChannelOpsStore is the persistence seam for the channels ops workspace.
// Pre-conditions: implementations are safe for concurrent use and report
// unknown channels with db.ErrNotFound.
// Post-conditions: every method returns a wrapped error rather than panicking
// and never mutates the caller's context.
type ChannelOpsStore interface {
	// ListChannelsWithOAuth returns channels with OAuth telemetry attached.
	// Pre-conditions: ctx is non-nil.
	// Post-conditions: records are ordered by slug and a nil telemetry field
	// means "unknown", never a zero-time placeholder.
	ListChannelsWithOAuth(ctx context.Context) ([]ChannelOpsRecord, error)
	// GetChannelBySlug resolves a single channel by its URL slug.
	// Pre-conditions: slug is non-empty and already trimmed.
	// Post-conditions: returns db.ErrNotFound wrapped when the channel is
	// absent.
	GetChannelBySlug(ctx context.Context, slug string) (db.Channel, error)
	// UpsertChannelOAuthToken stores the encoded token and its expiry.
	// Pre-conditions: tokenJSON is the output of youtube.EncodeOAuthToken.
	// Post-conditions: the stored token replaces any previous value and
	// expiry is persisted verbatim, including a nil expiry.
	UpsertChannelOAuthToken(ctx context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error
	// UpdateChannelOAuthStatus writes the OAuth status for a channel.
	// Pre-conditions: status is one of the db.OAuthStatus constants.
	// Post-conditions: subsequent reads observe status and no other column.
	UpdateChannelOAuthStatus(ctx context.Context, channelID int64, status db.OAuthStatus) error
	// RecordChannelOAuthError writes status plus the human-readable reason.
	// Pre-conditions: status is non-empty and errMsg is already redacted.
	// Post-conditions: the reason is observable via ChannelOpsRecord.LastError.
	RecordChannelOAuthError(ctx context.Context, channelID int64, status db.OAuthStatus, errMsg string) error
	// ListOAuthBlockedWorkflows returns workflow IDs blocked on OAuth.
	// Pre-conditions: channelID identifies an existing channel.
	// Post-conditions: returns an empty slice, not nil, when nothing is blocked.
	ListOAuthBlockedWorkflows(ctx context.Context, channelID int64) ([]string, error)
}

// ChannelScheduleController toggles the scheduler for a single channel.
// Pre-conditions: implementations are idempotent for repeated calls.
// Post-conditions: the observable schedule state matches the last successful
// call for that slug.
type ChannelScheduleController interface {
	// PauseChannelSchedule stops future uploads for the slug.
	// Pre-conditions: slug resolves to an existing channel.
	// Post-conditions: in-flight work is untouched and future scheduling halts.
	PauseChannelSchedule(ctx context.Context, slug string) error
	// ResumeChannelSchedule re-enables scheduling for the slug.
	// Pre-conditions: slug resolves to an existing channel.
	// Post-conditions: the scheduler may dispatch that channel again.
	ResumeChannelSchedule(ctx context.Context, slug string) error
}

// ChannelOAuthVerifier checks stored credentials against YouTube.
// Pre-conditions: implementations never persist their findings.
// Post-conditions: results are reported to the caller so the handler owns all
// status writes.
type ChannelOAuthVerifier interface {
	// VerifyChannel validates the stored credentials for a channel.
	// Pre-conditions: channelID identifies an existing channel.
	// Post-conditions: returns youtube.ErrOAuthNotConfigured or
	// youtube.ErrOAuthInvalidGrant for the matching credential faults.
	VerifyChannel(ctx context.Context, channelID int64) (*youtube.ChannelVerification, error)
}

// ChannelOpsRecord is the store-facing projection of a channel plus its OAuth
// telemetry.
// Pre-conditions: values originate from a single ChannelOpsStore read.
// Post-conditions: a nil pointer field means "never recorded" rather than a
// zero time.
type ChannelOpsRecord struct {
	Channel        db.Channel
	TokenExpiry    *time.Time
	LastVerifiedAt *time.Time
	LastError      string
	SchedulePaused bool
}

// ChannelRowView is one row of the ops channels table.
// Pre-conditions: the view model is built from a ChannelOpsRecord and every
// value is formatted before rendering.
// Post-conditions: templates/ops.html reads these fields verbatim; badges and
// endpoint strings are non-empty so the table never renders placeholders.
type ChannelRowView struct {
	Slug                  string
	Niche                 string
	YTChannelID           string
	GatePolicy            string
	TimeoutAction         string
	ReservedDailySlots    int
	PriorityWeight        int
	PublishCadenceHours   int
	MaxDailyUploads       int
	FontFamily            string
	LUTName               string
	PrimaryColor          string
	OAuthStatus           string
	OAuthBadge            DetailBadge
	TokenExpiryFormatted  string
	LastVerifiedFormatted string
	LastError             string
	ExpiringSoon          bool
	SchedulePaused        bool
	ScheduleBadge         DetailBadge
	PauseEndpoint         string
	ResumeEndpoint        string
	ReauthEndpoint        string
	VerifyEndpoint        string
}

// ChannelsPageData is the render model for the channels ops page.
// Pre-conditions: State is a workspace state understood by templates/ops.html
// and Rows is ordered by slug.
// Post-conditions: PausedCount matches the number of Rows with SchedulePaused
// set and ExpiredSlugs lists exactly the rows whose OAuth status is expired.
type ChannelsPageData struct {
	ActiveNav        string
	PageTitle        string
	QuotaUsed        int
	QuotaLimit       int
	GPUWindowLabel   string
	AlertCode        string
	AlertMessage     string
	AlertActionHref  string
	AlertActionLabel string
	IsFragment       bool
	State            string
	ErrorCode        string
	ErrorMessage     string
	Rows             []ChannelRowView
	ExpiredSlugs     []string
	PausedCount      int
}

// ChannelActionResult is the JSON reply for a channel action endpoint.
// Pre-conditions: exactly one of OK or ErrorCode carries the outcome signal.
// Post-conditions: Slug and Action echo the request so the client can
// correlate the reply with the row that triggered it.
type ChannelActionResult struct {
	OK           bool   `json:"ok"`
	Slug         string `json:"slug"`
	Action       string `json:"action"`
	BadgeKey     string `json:"badge_key,omitempty"`
	Status       string `json:"status,omitempty"`
	Message      string `json:"message,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
	SignaledRuns int    `json:"signaled_runs,omitempty"`
}

// ChannelsHandlerConfig carries the injected seams for ChannelsHandler.
// Pre-conditions: Store, Schedules, Verifier, Signaler and Auth must be
// non-nil; Clock is optional and defaults to time.Now.
// Post-conditions: the config is copied by value into the handler and is never
// retained by reference.
type ChannelsHandlerConfig struct {
	Store     ChannelOpsStore
	Schedules ChannelScheduleController
	Verifier  ChannelOAuthVerifier
	Signaler  WorkflowSignaler
	Auth      SessionAuthenticator
	Clock     func() time.Time
}

// ChannelsHandler serves the channels ops page and its action endpoints.
// Pre-conditions: build it with NewChannelsHandler so templates are parsed.
// Post-conditions: it is safe for concurrent use; all mutable state lives in
// the injected seams.
type ChannelsHandler struct {
	store     ChannelOpsStore
	schedules ChannelScheduleController
	verifier  ChannelOAuthVerifier
	signaler  WorkflowSignaler
	auth      SessionAuthenticator
	clock     func() time.Time
	loc       *time.Location
	tmpl      *template.Template
}

// NewChannelsHandler validates cfg and parses the ops template set.
// Pre-conditions: cfg must supply Store, Schedules, Verifier, Signaler and
// Auth; base.html and ops.html must exist in TemplatesFS.
// Post-conditions: on success the handler is ready to register routes, Clock
// defaults to time.Now, and dependency or template faults return an error
// wrapping ErrChannelInvalidConfig or the underlying parse failure.
func NewChannelsHandler(cfg ChannelsHandlerConfig) (*ChannelsHandler, error) {
	if cfg.Store == nil || cfg.Schedules == nil || cfg.Verifier == nil || cfg.Signaler == nil || cfg.Auth == nil {
		return nil, fmt.Errorf("%w: store, schedules, verifier, signaler and auth are required", ErrChannelInvalidConfig)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	tmplFS, err := TemplatesFS()
	if err != nil {
		return nil, fmt.Errorf("web: channels templates fs: %w", err)
	}
	tmpl, err := template.ParseFS(tmplFS, "base.html", "ops.html")
	if err != nil {
		return nil, fmt.Errorf("web: parse channels templates: %w", err)
	}
	return &ChannelsHandler{
		store:     cfg.Store,
		schedules: cfg.Schedules,
		verifier:  cfg.Verifier,
		signaler:  cfg.Signaler,
		auth:      cfg.Auth,
		clock:     clock,
		loc:       loadPacificLocation(),
		tmpl:      tmpl,
	}, nil
}

// RegisterRoutes attaches the channels page and action endpoints to mux.
// Pre-conditions: mux is non-nil and the patterns declared in this file are
// still unclaimed.
// Post-conditions: a nil receiver or nil mux is a no-op and every registered
// path maps to exactly one handler method.
func (h *ChannelsHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mux.HandleFunc(ChannelsRoute, h.HandleChannels)
	mux.HandleFunc(ChannelSchedulePauseRoutePattern, h.HandleSchedulePause)
	mux.HandleFunc(ChannelScheduleResumeRoutePattern, h.HandleScheduleResume)
	mux.HandleFunc(ChannelOAuthReauthRoutePattern, h.HandleOAuthReauth)
	mux.HandleFunc(ChannelOAuthVerifyRoutePattern, h.HandleOAuthVerify)
}

// channelSlugPattern is the accepted {slug} shape for channel ops endpoints.
// Post-conditions: lowercase alphanumerics with optional '_' and '-' separators,
// 1 to 64 characters, anchored at both ends.
var channelSlugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// HandleChannels renders the channels ops workspace.
// Pre-conditions: TemplatesFS is readable and h.tmpl is parsed; the caller is
// authenticated or the request is rejected.
// Post-conditions: GET/HEAD only, ?loading=1 short-circuits to the loading
// fragment without touching the store, store faults respond 503 with
// CHANNEL_STORE_UNAVAILABLE, and every response carries the queue security
// headers.
func (h *ChannelsHandler) HandleChannels(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.auth == nil || !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	isFragment := strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true")
	if isFragment {
		w.Header().Set("Cache-Control", "no-store")
	}

	now := h.clock()
	data := ChannelsPageData{
		ActiveNav:      "channels",
		PageTitle:      "Channel Operations",
		GPUWindowLabel: "N/A",
		IsFragment:     isFragment,
	}

	if strings.TrimSpace(r.URL.Query().Get("loading")) == "1" {
		data.State = "loading"
		h.renderChannelsPage(w, data, isFragment, http.StatusOK)
		return
	}

	records, err := h.store.ListChannelsWithOAuth(r.Context())
	if err != nil {
		data.State = "error"
		data.ErrorCode = "CHANNEL_STORE_UNAVAILABLE"
		data.ErrorMessage = "Channel operations are unavailable; retry shortly."
		h.renderChannelsPage(w, data, isFragment, http.StatusServiceUnavailable)
		return
	}
	if len(records) == 0 {
		data.State = "empty"
		h.renderChannelsPage(w, data, isFragment, http.StatusOK)
		return
	}

	h.populateChannelsData(&data, records, now)
	h.renderChannelsPage(w, data, isFragment, http.StatusOK)
}

// renderChannelsPage executes the fragment or shell template for data.
// Pre-conditions: w is unwritten and data.State is a known workspace state.
// Post-conditions: Content-Type is text/html and status is written once; a
// template fault degrades to 500 via http.Error.
func (h *ChannelsHandler) renderChannelsPage(w http.ResponseWriter, data ChannelsPageData, isFragment bool, status int) {
	name := "base"
	if isFragment {
		name = "ops_channels_workspace"
	}

	buf := &bytes.Buffer{}
	if h.tmpl == nil {
		http.Error(w, "channel templates unavailable", http.StatusInternalServerError)
		return
	}
	if err := h.tmpl.ExecuteTemplate(buf, name, data); err != nil {
		http.Error(w, "channel workspace render failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

// populateChannelsData maps ops records onto row views, badges and page state.
// Pre-conditions: data is non-nil and records is non-empty.
// Post-conditions: rows are ordered as returned, ExpiredSlugs and PausedCount
// are populated, and State is error on expired tokens, degraded on paused or
// expiring channels, nominal otherwise.
func (h *ChannelsHandler) populateChannelsData(data *ChannelsPageData, records []ChannelOpsRecord, now time.Time) {
	if data == nil {
		return
	}

	anyExpiring := false
	anyError := false

	for _, rec := range records {
		ch := rec.Channel
		slug := ch.Slug
		expiringSoon := rec.TokenExpiry != nil && rec.TokenExpiry.Sub(now) < OAuthExpiringSoonThreshold
		oauthStatus := string(ch.OAuthStatus)

		badge := DetailBadge{State: "approved", Key: "approved", Label: "VALID"}
		switch {
		case oauthStatus == string(db.OAuthStatusExpired) || oauthStatus == string(db.OAuthStatusError):
			badge = DetailBadge{State: "failed", Key: "failed", Label: "YT_OAUTH_EXPIRED"}
			data.ExpiredSlugs = append(data.ExpiredSlugs, slug)
		case oauthStatus == string(db.OAuthStatusUnconfigured):
			badge = DetailBadge{State: "pending", Key: "pending", Label: "UNCONFIGURED"}
		case expiringSoon:
			badge = DetailBadge{State: "pending", Key: "pending", Label: "EXPIRING_SOON"}
		}
		if badge.State == "failed" {
			anyError = true
		}
		if expiringSoon {
			anyExpiring = true
		}

		scheduleBadge := DetailBadge{State: "approved", Key: "approved", Label: "ACTIVE"}
		if rec.SchedulePaused {
			scheduleBadge = DetailBadge{State: "pending", Key: "pending", Label: "PAUSED"}
			data.PausedCount++
		}

		escapedSlug := url.PathEscape(slug)
		data.Rows = append(data.Rows, ChannelRowView{
			Slug:                  slug,
			Niche:                 ch.Niche,
			YTChannelID:           ch.YTChannelID,
			GatePolicy:            string(ch.GatePolicy),
			TimeoutAction:         string(ch.TimeoutAction),
			ReservedDailySlots:    ch.ReservedDailySlots,
			PriorityWeight:        ch.PriorityWeight,
			PublishCadenceHours:   ch.PublishCadenceHours,
			MaxDailyUploads:       ch.MaxDailyUploads,
			FontFamily:            ch.BrandTokens.FontFamily,
			LUTName:               ch.BrandTokens.LUTName,
			PrimaryColor:          ch.BrandTokens.PrimaryColor,
			OAuthStatus:           oauthStatus,
			OAuthBadge:            badge,
			TokenExpiryFormatted:  formatChannelTimestamp(rec.TokenExpiry, h.loc),
			LastVerifiedFormatted: formatChannelTimestamp(rec.LastVerifiedAt, h.loc),
			LastError:             rec.LastError,
			ExpiringSoon:          expiringSoon,
			SchedulePaused:        rec.SchedulePaused,
			ScheduleBadge:         scheduleBadge,
			PauseEndpoint:         channelAPIPrefix + escapedSlug + "/schedule-pause",
			ResumeEndpoint:        channelAPIPrefix + escapedSlug + "/schedule-resume",
			ReauthEndpoint:        channelAPIPrefix + escapedSlug + "/oauth-reauth",
			VerifyEndpoint:        channelAPIPrefix + escapedSlug + "/oauth-verify",
		})
	}

	switch {
	case len(data.ExpiredSlugs) > 0:
		data.State = "error"
		data.AlertCode = string(db.OAuthStatusExpired)
		data.AlertMessage = "One or more channels lost brand-account authorization. Re-authorize to restore publishing."
		data.AlertActionHref = ChannelsRoute
		data.AlertActionLabel = "Re-Authorize Channels"
	case data.PausedCount > 0 || anyExpiring:
		data.State = "degraded"
		data.AlertCode = "CHANNELS_ATTENTION"
		if data.PausedCount > 0 {
			data.AlertMessage = fmt.Sprintf("%d channel schedule(s) paused; uploads will stall until resumed.", data.PausedCount)
		} else {
			data.AlertMessage = "One or more brand-account tokens expire soon; verify before the next publish window."
		}
		data.AlertActionHref = ChannelsRoute
		data.AlertActionLabel = "Review Channels"
	default:
		data.State = "nominal"
		if anyError {
			data.AlertCode = "CHANNEL_STORE_INCONSISTENT"
			data.AlertMessage = "Channel credentials reported an error state; verify the affected channels."
		}
	}
}

// formatChannelTimestamp renders ts in loc, or a dash placeholder when unset.
// Pre-conditions: none; ts may be nil.
// Post-conditions: the result is RFC3339-style in loc or "-" and never empty.
func formatChannelTimestamp(ts *time.Time, loc *time.Location) string {
	if ts == nil {
		return "-"
	}
	if loc == nil {
		loc = time.UTC
	}
	return ts.In(loc).Format("2006-01-02 15:04:05 MST")
}

// HandleSchedulePause pauses scheduling for the {slug} channel.
// Pre-conditions: the caller is authenticated and {slug} resolves to a channel.
// Post-conditions: PauseChannelSchedule runs at most once and the response
// carries a PAUSED ChannelActionResult as HTMX fragment or JSON.
func (h *ChannelsHandler) HandleSchedulePause(w http.ResponseWriter, r *http.Request) {
	var toggle func(context.Context, string) error
	if h.schedules != nil {
		toggle = h.schedules.PauseChannelSchedule
	}
	h.handleScheduleToggle(w, r, "schedule-pause", "PAUSED", "pending", toggle)
}

// HandleScheduleResume resumes scheduling for the {slug} channel.
// Pre-conditions: the caller is authenticated and {slug} resolves to a channel.
// Post-conditions: ResumeChannelSchedule runs at most once and the response
// carries an ACTIVE ChannelActionResult as HTMX fragment or JSON.
func (h *ChannelsHandler) HandleScheduleResume(w http.ResponseWriter, r *http.Request) {
	var toggle func(context.Context, string) error
	if h.schedules != nil {
		toggle = h.schedules.ResumeChannelSchedule
	}
	h.handleScheduleToggle(w, r, "schedule-resume", "ACTIVE", "approved", toggle)
}

// handleScheduleToggle runs one schedule toggle for {slug} and writes the reply.
// Pre-conditions: w is unwritten; action names the toggle, targetStatus and
// badgeKey label its outcome and fn is the controller call (nil without one).
// Post-conditions: fn is called at most once and the response is 503 without a
// controller, 502 on a controller fault, or 200 carrying targetStatus.
func (h *ChannelsHandler) handleScheduleToggle(w http.ResponseWriter, r *http.Request, action, targetStatus, badgeKey string, fn func(context.Context, string) error) {
	_, result, ok := h.prepareChannelAction(w, r, action)
	if !ok {
		return
	}

	verb := strings.ToLower(strings.TrimPrefix(action, "schedule-"))
	if fn == nil {
		result.OK = false
		result.ErrorCode = "CHANNEL_SCHEDULE_CONTROLLER_UNAVAILABLE"
		result.Message = "Schedule controller unavailable."
		h.writeChannelAction(w, r, result, http.StatusServiceUnavailable)
		return
	}
	if err := fn(r.Context(), result.Slug); err != nil {
		result.OK = false
		result.ErrorCode = "CHANNEL_SCHEDULE_" + strings.ToUpper(verb) + "_FAILED"
		result.Message = "Unable to " + verb + " the channel schedule."
		h.writeChannelAction(w, r, result, http.StatusBadGateway)
		return
	}

	result.OK = true
	result.BadgeKey = badgeKey
	result.Status = targetStatus
	result.Message = "Schedule " + verb + "d for " + result.Slug + "."
	h.writeChannelAction(w, r, result, http.StatusOK)
}

// prepareChannelAction guards an action for {slug} and seeds its result.
// Pre-conditions: w is unwritten; action names the channel ops action.
// Post-conditions: returns false after writing 405, 401, 400, 404 or 503, and
// otherwise returns the resolved channel plus an action result for that slug.
func (h *ChannelsHandler) prepareChannelAction(w http.ResponseWriter, r *http.Request, action string) (db.Channel, ChannelActionResult, bool) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return db.Channel{}, ChannelActionResult{}, false
	}
	if h.auth == nil || !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return db.Channel{}, ChannelActionResult{}, false
	}

	slug := strings.TrimSpace(r.PathValue("slug"))
	if slug == "" {
		slug = channelSlugFromPath(r.URL.Path)
	}
	if !channelSlugPattern.MatchString(slug) {
		http.Error(w, "invalid channel slug", http.StatusBadRequest)
		return db.Channel{}, ChannelActionResult{}, false
	}

	ch, err := h.store.GetChannelBySlug(r.Context(), slug)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.Error(w, "channel not found", http.StatusNotFound)
			return db.Channel{}, ChannelActionResult{}, false
		}
		http.Error(w, "channel store unavailable", http.StatusServiceUnavailable)
		return db.Channel{}, ChannelActionResult{}, false
	}

	return ch, ChannelActionResult{Slug: ch.Slug, Action: action}, true
}

// channelSlugFromPath extracts {slug} from an /api/channels/{slug}/... path.
// Pre-conditions: path is a channel ops API path.
// Post-conditions: the returned slug is unescaped, or "" when the path has no
// channel segment.
func channelSlugFromPath(path string) string {
	const prefix = "/api/channels/"

	if !strings.HasPrefix(path, prefix) {
		return ""
	}
	rest := path[len(prefix):]
	if idx := strings.IndexByte(rest, '/'); idx >= 0 {
		rest = rest[:idx]
	}
	unescaped, err := url.PathUnescape(rest)
	if err != nil {
		return rest
	}
	return unescaped
}

// writeChannelAction serializes a channel action result to w.
// Pre-conditions: w is unwritten and status is the intended response code.
// Post-conditions: HTMX calls receive the ops_channel_action_feedback fragment
// as text/html and other calls receive JSON, both with the given status.
func (h *ChannelsHandler) writeChannelAction(w http.ResponseWriter, r *http.Request, result ChannelActionResult, status int) {
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true") {
		buf := &bytes.Buffer{}
		if h.tmpl == nil {
			http.Error(w, "channel templates unavailable", http.StatusInternalServerError)
			return
		}
		if err := h.tmpl.ExecuteTemplate(buf, "ops_channel_action_feedback", result); err != nil {
			http.Error(w, "channel action render failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(status)
		_, _ = buf.WriteTo(w)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(result)
}

// channelOAuthTokenField is the request field carrying a pasted token payload.
// Post-conditions: both the form encoder and the JSON envelope use this name.
const channelOAuthTokenField = "token_json"

// HandleOAuthReauth stores a pasted brand-account token for the {slug} channel.
// Pre-conditions: the caller is authenticated and {slug} resolves to a channel;
// the body is a JSON envelope, an application/x-www-form-urlencoded form or a
// bare token payload, and never exceeds MaxChannelActionBodyBytes.
// Post-conditions: the token is decoded and re-encoded through the youtube
// helpers, persisted with its expiry via UpsertChannelOAuthToken and the
// channel is flipped to db.OAuthStatusActive for a 200 approved reply; a
// malformed, oversized or empty payload answers 400 with
// INVALID_OAUTH_TOKEN and a store fault answers 503 without ever echoing the
// submitted secret material.
func (h *ChannelsHandler) HandleOAuthReauth(w http.ResponseWriter, r *http.Request) {
	ch, result, ok := h.prepareChannelAction(w, r, "oauth-reauth")
	if !ok {
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxChannelActionBodyBytes+1))
	if err != nil || int64(len(raw)) > MaxChannelActionBodyBytes {
		result.OK = false
		result.ErrorCode = "INVALID_OAUTH_TOKEN"
		result.Message = "OAuth token payload could not be read."
		h.writeChannelAction(w, r, result, http.StatusBadRequest)
		return
	}

	payload := channelOAuthPayload(r, raw)
	if len(bytes.TrimSpace(payload)) == 0 {
		result.OK = false
		result.ErrorCode = "INVALID_OAUTH_TOKEN"
		result.Message = "OAuth token payload is required."
		h.writeChannelAction(w, r, result, http.StatusBadRequest)
		return
	}

	tok, err := youtube.DecodeOAuthToken(payload)
	if err != nil {
		result.OK = false
		result.ErrorCode = "INVALID_OAUTH_TOKEN"
		result.Message = "Invalid OAuth token payload."
		h.writeChannelAction(w, r, result, http.StatusBadRequest)
		return
	}
	encoded, err := youtube.EncodeOAuthToken(tok)
	if err != nil {
		result.OK = false
		result.ErrorCode = "INVALID_OAUTH_TOKEN"
		result.Message = "Invalid OAuth token payload."
		h.writeChannelAction(w, r, result, http.StatusBadRequest)
		return
	}

	var expiry *time.Time
	if !tok.Expiry.IsZero() {
		exp := tok.Expiry.UTC()
		expiry = &exp
	}

	if err := h.store.UpsertChannelOAuthToken(r.Context(), ch.ID, encoded, expiry); err != nil {
		result.OK = false
		result.ErrorCode = "CHANNEL_STORE_UNAVAILABLE"
		result.Message = "Channel operations are unavailable; retry shortly."
		h.writeChannelAction(w, r, result, http.StatusServiceUnavailable)
		return
	}
	if err := h.store.UpdateChannelOAuthStatus(r.Context(), ch.ID, db.OAuthStatusActive); err != nil {
		result.OK = false
		result.ErrorCode = "CHANNEL_STORE_UNAVAILABLE"
		result.Message = "Channel operations are unavailable; retry shortly."
		h.writeChannelAction(w, r, result, http.StatusServiceUnavailable)
		return
	}

	result.OK = true
	result.BadgeKey = "approved"
	result.Status = string(db.OAuthStatusActive)
	result.Message = "Brand-account OAuth token updated for " + ch.Slug + "."
	h.writeChannelAction(w, r, result, http.StatusOK)
}

// channelOAuthPayload pulls the token payload out of a request body.
// Pre-conditions: raw is the fully read (and already size-capped) body.
// Post-conditions: a form encoding yields token_json, a JSON object carrying a
// token_json string field yields that field, and anything else yields the
// trimmed body so a bare token payload still decodes; the result is never
// mutated, only sliced from the caller's bytes.
func channelOAuthPayload(r *http.Request, raw []byte) []byte {
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err == nil {
			return []byte(r.FormValue(channelOAuthTokenField))
		}
		return nil
	}

	trimmed := bytes.TrimSpace(raw)
	if bytes.HasPrefix(trimmed, []byte("{")) && bytes.Contains(trimmed, []byte(channelOAuthTokenField)) {
		var envelope struct {
			TokenJSON *string `json:"token_json"`
		}
		if err := json.Unmarshal(trimmed, &envelope); err == nil && envelope.TokenJSON != nil {
			return []byte(*envelope.TokenJSON)
		}
	}
	return trimmed
}

// HandleOAuthVerify re-verifies the stored credentials for the {slug} channel.
// Pre-conditions: the caller is authenticated and {slug} resolves to a channel.
// Post-conditions: Verifier.VerifyChannel runs exactly once; an invalid or
// missing grant records db.OAuthStatusExpired and answers 422 with
// YT_OAUTH_EXPIRED, a quota fault answers 429 with QUOTA_EXCEEDED, any other
// probe fault answers 502 with OAUTH_VERIFY_FAILED, and a clean probe marks the
// channel ACTIVE, replays channelOAuthRestoredSignal onto every blocked run and
// answers 200 with the number of runs signaled. Store faults answer 503 and
// signal faults are tolerated without failing the reply.
func (h *ChannelsHandler) HandleOAuthVerify(w http.ResponseWriter, r *http.Request) {
	ch, result, ok := h.prepareChannelAction(w, r, "oauth-verify")
	if !ok {
		return
	}

	_, err := h.verifier.VerifyChannel(r.Context(), ch.ID)
	switch {
	case errors.Is(err, youtube.ErrOAuthInvalidGrant), errors.Is(err, youtube.ErrOAuthNotConfigured):
		_ = h.store.RecordChannelOAuthError(r.Context(), ch.ID, db.OAuthStatusExpired,
			"youtube oauth probe failed: invalid or missing grant")
		result.OK = false
		result.BadgeKey = "failed"
		result.ErrorCode = string(db.OAuthStatusExpired)
		result.Message = "YouTube OAuth2 grant expired; re-authorization required."
		h.writeChannelAction(w, r, result, http.StatusUnprocessableEntity)
		return
	case errors.Is(err, youtube.ErrQuotaExceeded):
		result.OK = false
		result.BadgeKey = "quota"
		result.ErrorCode = "QUOTA_EXCEEDED"
		result.Message = "YouTube API daily quota exceeded during verification probe."
		h.writeChannelAction(w, r, result, http.StatusTooManyRequests)
		return
	case err != nil:
		result.OK = false
		result.BadgeKey = "failed"
		result.ErrorCode = "OAUTH_VERIFY_FAILED"
		result.Message = "YouTube OAuth verification probe failed."
		h.writeChannelAction(w, r, result, http.StatusBadGateway)
		return
	}

	if err := h.store.UpdateChannelOAuthStatus(r.Context(), ch.ID, db.OAuthStatusActive); err != nil {
		result.OK = false
		result.ErrorCode = "CHANNEL_STORE_UNAVAILABLE"
		result.Message = "Channel operations are unavailable; retry shortly."
		h.writeChannelAction(w, r, result, http.StatusServiceUnavailable)
		return
	}

	wfIDs, err := h.store.ListOAuthBlockedWorkflows(r.Context(), ch.ID)
	if err != nil {
		result.OK = false
		result.ErrorCode = "CHANNEL_STORE_UNAVAILABLE"
		result.Message = "Channel operations are unavailable; retry shortly."
		h.writeChannelAction(w, r, result, http.StatusServiceUnavailable)
		return
	}

	signaled := 0
	for _, wfID := range wfIDs {
		if sigErr := h.signaler.SignalWorkflow(r.Context(), wfID, "", channelOAuthRestoredSignal,
			map[string]string{"channel_slug": ch.Slug}); sigErr == nil {
			signaled++
		}
	}

	result.OK = true
	result.BadgeKey = "approved"
	result.Status = string(db.OAuthStatusActive)
	result.SignaledRuns = signaled
	result.Message = fmt.Sprintf("OAuth verified for %s; %d run(s) signaled.", ch.Slug, signaled)
	h.writeChannelAction(w, r, result, http.StatusOK)
}
