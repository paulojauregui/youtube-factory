package notify

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// MaxWebhookBodyBytes is the hard cap on accepted webhook request bodies.
// Pre-conditions: none.
// Post-conditions: value is 1 MiB and is used with http.MaxBytesReader.
const MaxWebhookBodyBytes = 1 << 20

// RunStore is the consumer-defined persistence view used by the webhook handler.
// Pre-conditions: implementations are safe for concurrent use and return
// db.ErrNotFound for unknown workflow ids.
// Post-conditions: RecordReviewDecision persists the decision and returns the
// stored row.
type RunStore interface {
	GetRun(ctx context.Context, workflowID string) (db.Run, error)
	RecordReviewDecision(ctx context.Context, decision db.ReviewDecision) (db.ReviewDecision, error)
}

// SignalClient is the consumer-defined view of the workflow engine's signal
// delivery surface.
// Pre-conditions: implementations are safe for concurrent use.
// Post-conditions: a nil error means the engine accepted the signal.
type SignalClient interface {
	SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, arg any) error
}

// TelegramResponder is the consumer-defined view of the Telegram mutating calls
// needed to acknowledge and update a gate message.
// Pre-conditions: implementations are safe for concurrent use.
// Post-conditions: a nil error means Telegram accepted the corresponding call.
type TelegramResponder interface {
	AnswerCallbackQuery(ctx context.Context, callbackQueryID string, text string, showAlert bool) error
	EditMessageCaption(ctx context.Context, chatID string, messageID int64, caption string, replyMarkup *InlineKeyboardMarkup) error
	EditMessageReplyMarkup(ctx context.Context, chatID string, messageID int64, replyMarkup *InlineKeyboardMarkup) error
}

// ApproveSignalPayload is the signal argument delivered on approval.
// Pre-conditions: Reviewer and Gate are non-empty when signalled.
// Post-conditions: JSON field names are the stable wire contract.
type ApproveSignalPayload struct {
	Reviewer    string `json:"reviewer"`
	Gate        Gate   `json:"gate"`
	GateVersion int    `json:"gate_version"`
	Source      string `json:"source"`
}

// RejectSignalPayload is the signal argument delivered on rejection.
// Pre-conditions: Reviewer, Gate and ReasonCode are non-empty when signalled.
// Post-conditions: JSON field names are the stable wire contract.
type RejectSignalPayload struct {
	Reviewer    string        `json:"reviewer"`
	Gate        Gate          `json:"gate"`
	GateVersion int           `json:"gate_version"`
	ReasonCode  db.ReasonCode `json:"reason_code"`
	Notes       string        `json:"notes"`
	Source      string        `json:"source"`
}

// TelegramUpdate is the subset of the Telegram update envelope that the webhook
// consumes.
// Pre-conditions: the JSON body decodes to a valid object.
// Post-conditions: CallbackQuery is nil for non-callback updates.
type TelegramUpdate struct {
	UpdateID      int64                  `json:"update_id"`
	CallbackQuery *TelegramCallbackQuery `json:"callback_query,omitempty"`
}

// TelegramCallbackQuery is the callback_query subset consumed by the webhook.
// Pre-conditions: Telegram populates ID and Data.
// Post-conditions: Message is nil when the callback has no attached message.
type TelegramCallbackQuery struct {
	ID      string           `json:"id"`
	From    TelegramUser     `json:"from"`
	Message *TelegramMessage `json:"message,omitempty"`
	Data    string           `json:"data"`
}

// TelegramUser identifies the operator who pressed a gate button.
// Pre-conditions: Telegram populates ID for real users.
// Post-conditions: Username may be empty for accounts without one.
type TelegramUser struct {
	ID       int64  `json:"id"`
	Username string `json:"username,omitempty"`
}

// TelegramMessage is the message attached to a callback query.
// Pre-conditions: Telegram populates Chat.
// Post-conditions: Text and Caption may both be empty.
type TelegramMessage struct {
	MessageID int64        `json:"message_id"`
	Chat      TelegramChat `json:"chat"`
	Text      string       `json:"text,omitempty"`
	Caption   string       `json:"caption,omitempty"`
}

// TelegramChat identifies the chat owning a gate message.
// Pre-conditions: ID is Telegram's chat identifier.
// Post-conditions: no derived state.
type TelegramChat struct {
	ID int64 `json:"id"`
}

// WebhookConfig bundles the dependencies and knobs for WebhookHandler.
// Pre-conditions: WebhookSecret is at least MinWebhookSecretLen bytes; Store
// and Signals are non-nil; AllowedChatID is empty or a decimal int64.
// Post-conditions: Now defaults to time.Now when nil.
type WebhookConfig struct {
	WebhookSecret string            `json:"-"`
	AllowedChatID string            `json:"allowed_chat_id"`
	Store         RunStore          `json:"-"`
	Signals       SignalClient      `json:"-"`
	Responder     TelegramResponder `json:"-"`
	Now           func() time.Time  `json:"-"`
}

// WebhookResponse is the JSON reply written by the webhook handler.
// Pre-conditions: Status is always set; other fields are set only when
// relevant.
// Post-conditions: empty optional fields are omitted from the payload.
type WebhookResponse struct {
	Status       string      `json:"status"`
	WorkflowID   string      `json:"workflow_id,omitempty"`
	Gate         Gate        `json:"gate,omitempty"`
	GateVersion  int         `json:"gate_version,omitempty"`
	SignalName   string      `json:"signal_name,omitempty"`
	Decision     string      `json:"decision,omitempty"`
	CurrentState db.RunState `json:"current_state,omitempty"`
	Message      string      `json:"message,omitempty"`
}

// WebhookHandler handles Telegram gate callbacks end to end.
// Pre-conditions: built by NewWebhookHandler; fields are immutable after
// construction.
// Post-conditions: the zero value is not usable.
type WebhookHandler struct {
	webhookSecret string
	allowedChatID string
	store         RunStore
	signals       SignalClient
	responder     TelegramResponder
	now           func() time.Time
}

// NewWebhookHandler validates cfg and builds a WebhookHandler.
// Pre-conditions: cfg.WebhookSecret is non-blank and at least
// MinWebhookSecretLen bytes; cfg.Store and cfg.Signals are non-nil;
// cfg.AllowedChatID is blank or a decimal int64.
// Post-conditions: returns a wrapped ErrInvalidConfig on any violation,
// otherwise a handler with a non-nil clock and normalized chat id.
func NewWebhookHandler(cfg WebhookConfig) (*WebhookHandler, error) {
	if strings.TrimSpace(cfg.WebhookSecret) == "" {
		return nil, fmt.Errorf("%w: blank webhook secret", ErrInvalidConfig)
	}
	if len(cfg.WebhookSecret) < MinWebhookSecretLen {
		return nil, fmt.Errorf("%w: webhook secret len=%d min=%d", ErrInvalidConfig, len(cfg.WebhookSecret), MinWebhookSecretLen)
	}
	if isNilInterface(cfg.Store) {
		return nil, fmt.Errorf("%w: nil run store", ErrInvalidConfig)
	}
	if isNilInterface(cfg.Signals) {
		return nil, fmt.Errorf("%w: nil signal client", ErrInvalidConfig)
	}

	responder := cfg.Responder
	if isNilInterface(responder) {
		responder = nil
	}

	allowedChatID := strings.TrimSpace(cfg.AllowedChatID)
	if allowedChatID != "" {
		parsed, err := strconv.ParseInt(allowedChatID, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: allowed chat id %q: %v", ErrInvalidConfig, allowedChatID, err)
		}
		allowedChatID = strconv.FormatInt(parsed, 10)
	}

	now := cfg.Now
	if now == nil {
		now = time.Now
	}

	return &WebhookHandler{
		webhookSecret: cfg.WebhookSecret,
		allowedChatID: allowedChatID,
		store:         cfg.Store,
		signals:       cfg.Signals,
		responder:     responder,
		now:           now,
	}, nil
}

// ServeHTTP handles one Telegram webhook delivery.
// Pre-conditions: w and r come from an http.Server; r.Body is non-nil; the
// handler was built by NewWebhookHandler.
// Post-conditions: exactly one JSON WebhookResponse is written; no signal or
// audit row is produced unless the secret, chat allowlist, signature and run
// state all pass.
func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil {
		writeJSONResponse(w, http.StatusInternalServerError, WebhookResponse{Status: "error", Message: "handler not initialized"})
		return
	}

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONResponse(w, http.StatusMethodNotAllowed, WebhookResponse{Status: "method_not_allowed", Message: "method not allowed"})
		return
	}

	gotSecret := r.Header.Get(TelegramSecretHeader)
	if len(gotSecret) != len(h.webhookSecret) ||
		subtle.ConstantTimeCompare([]byte(gotSecret), []byte(h.webhookSecret)) != 1 {
		writeJSONResponse(w, http.StatusUnauthorized, WebhookResponse{Status: "unauthorized", Message: "invalid webhook secret"})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxWebhookBodyBytes)
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, MaxWebhookBodyBytes))
		_ = r.Body.Close()
	}()

	body, err := io.ReadAll(r.Body)
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeJSONResponse(w, http.StatusRequestEntityTooLarge, WebhookResponse{Status: "payload_too_large", Message: "request body exceeds 1MB limit"})
		return
	}
	if err != nil || strings.TrimSpace(string(body)) == "" {
		writeJSONResponse(w, http.StatusBadRequest, WebhookResponse{Status: "bad_request", Message: "invalid request body"})
		return
	}

	var update TelegramUpdate
	if err := json.Unmarshal(body, &update); err != nil {
		writeJSONResponse(w, http.StatusBadRequest, WebhookResponse{Status: "bad_request", Message: "invalid json payload"})
		return
	}

	if update.CallbackQuery == nil {
		writeJSONResponse(w, http.StatusOK, WebhookResponse{Status: "ignored", Message: "update has no callback_query"})
		return
	}
	cb := update.CallbackQuery

	if h.allowedChatID != "" {
		if cb.Message == nil || strconv.FormatInt(cb.Message.Chat.ID, 10) != h.allowedChatID {
			writeJSONResponse(w, http.StatusForbidden, WebhookResponse{Status: "forbidden", Message: "chat not allowed"})
			return
		}
	}

	payload, err := VerifyCallbackData(cb.Data, h.webhookSecret)
	if errors.Is(err, ErrInvalidSignature) {
		writeJSONResponse(w, http.StatusForbidden, WebhookResponse{Status: "forbidden", Message: "invalid callback signature"})
		return
	}
	if err != nil {
		writeJSONResponse(w, http.StatusBadRequest, WebhookResponse{Status: "invalid_callback", Message: "malformed callback data"})
		return
	}

	ctx := r.Context()

	run, err := h.store.GetRun(ctx, payload.WorkflowID)
	if errors.Is(err, db.ErrNotFound) {
		if h.responder != nil && cb.ID != "" {
			_ = h.responder.AnswerCallbackQuery(ctx, cb.ID, "Run not found", false)
		}
		writeJSONResponse(w, http.StatusOK, WebhookResponse{
			Status:      "not_found",
			WorkflowID:  payload.WorkflowID,
			Gate:        payload.Gate,
			GateVersion: payload.GateVersion,
			Message:     "run not found",
		})
		return
	}
	if err != nil {
		writeJSONResponse(w, http.StatusServiceUnavailable, WebhookResponse{
			Status:      "unavailable",
			WorkflowID:  payload.WorkflowID,
			Gate:        payload.Gate,
			GateVersion: payload.GateVersion,
			Message:     "failed to load run state",
		})
		return
	}

	if run.GateVersion != payload.GateVersion || run.State != payload.Gate.ExpectedRunState() {
		ts := h.now()
		if run.CompletedAt != nil && !run.CompletedAt.IsZero() {
			ts = *run.CompletedAt
		}
		notice := fmt.Sprintf("Already resolved via Dashboard (%s) at %s", run.State, formatPTClock(ts))
		h.reconcileMessage(ctx, cb, notice)
		writeJSONResponse(w, http.StatusOK, WebhookResponse{
			Status:       "stale",
			WorkflowID:   payload.WorkflowID,
			Gate:         payload.Gate,
			GateVersion:  payload.GateVersion,
			CurrentState: run.State,
			Message:      notice,
		})
		return
	}

	reviewer := formatReviewer(cb.From)

	var (
		signalName string
		decision   string
		signalArg  any
		reasonCode *db.ReasonCode
		notes      string
		ackPrefix  string
	)

	switch {
	case payload.Action == ActionApprove && payload.Gate == GateScript:
		signalName = SignalApproveScript
		decision = DecisionApproved
		signalArg = ApproveSignalPayload{Reviewer: reviewer, Gate: payload.Gate, GateVersion: payload.GateVersion, Source: "telegram"}
		reasonCode = nil
		notes = "approved via Telegram inline callback"
		ackPrefix = "Approved via Telegram at "
	case payload.Action == ActionApprove && payload.Gate == GateFinal:
		signalName = SignalApprovePublish
		decision = DecisionApproved
		signalArg = ApproveSignalPayload{Reviewer: reviewer, Gate: payload.Gate, GateVersion: payload.GateVersion, Source: "telegram"}
		reasonCode = nil
		notes = "approved via Telegram inline callback"
		ackPrefix = "Approved via Telegram at "
	case payload.Action == ActionReject && (payload.Gate == GateScript || payload.Gate == GateFinal):
		signalName = SignalRejectShort
		decision = DecisionRejected
		rc := db.ReasonOther
		reasonCode = &rc
		notes = "rejected via Telegram inline callback"
		signalArg = RejectSignalPayload{
			Reviewer:    reviewer,
			Gate:        payload.Gate,
			GateVersion: payload.GateVersion,
			ReasonCode:  db.ReasonOther,
			Notes:       notes,
			Source:      "telegram",
		}
		ackPrefix = "Rejected via Telegram at "
	default:
		writeJSONResponse(w, http.StatusBadRequest, WebhookResponse{
			Status:      "invalid_callback",
			WorkflowID:  payload.WorkflowID,
			Gate:        payload.Gate,
			GateVersion: payload.GateVersion,
			Message:     "malformed callback data",
		})
		return
	}

	if err := h.signals.SignalWorkflow(ctx, payload.WorkflowID, "", signalName, signalArg); err != nil {
		if h.responder != nil && cb.ID != "" {
			_ = h.responder.AnswerCallbackQuery(ctx, cb.ID, "Failed to dispatch workflow signal", true)
		}
		writeJSONResponse(w, http.StatusBadGateway, WebhookResponse{
			Status:       "signal_failed",
			WorkflowID:   payload.WorkflowID,
			Gate:         payload.Gate,
			GateVersion:  payload.GateVersion,
			SignalName:   signalName,
			CurrentState: run.State,
			Message:      "failed to dispatch workflow signal",
		})
		return
	}

	_, err = h.store.RecordReviewDecision(ctx, db.ReviewDecision{
		WorkflowID:  payload.WorkflowID,
		Gate:        string(payload.Gate),
		GateVersion: payload.GateVersion,
		Reviewer:    reviewer,
		Decision:    decision,
		ReasonCode:  reasonCode,
		Notes:       notes,
	})
	if err != nil {
		writeJSONResponse(w, http.StatusInternalServerError, WebhookResponse{
			Status:       "audit_failed",
			WorkflowID:   payload.WorkflowID,
			Gate:         payload.Gate,
			GateVersion:  payload.GateVersion,
			SignalName:   signalName,
			Decision:     decision,
			CurrentState: run.State,
			Message:      "failed to record review decision",
		})
		return
	}

	ackText := ackPrefix + formatPTClock(h.now())
	h.reconcileMessage(ctx, cb, ackText)

	writeJSONResponse(w, http.StatusOK, WebhookResponse{
		Status:       "dispatched",
		WorkflowID:   payload.WorkflowID,
		Gate:         payload.Gate,
		GateVersion:  payload.GateVersion,
		SignalName:   signalName,
		Decision:     decision,
		CurrentState: run.State,
		Message:      ackText,
	})
}

// reconcileMessage best-effort updates the Telegram gate message and answers
// the callback query.
// Pre-conditions: notice is the human-readable resolution text; ctx is valid.
// Post-conditions: all responder errors are ignored; a nil responder or
// callback query is a no-op.
func (h *WebhookHandler) reconcileMessage(ctx context.Context, cb *TelegramCallbackQuery, notice string) {
	if h.responder == nil || cb == nil {
		return
	}

	if cb.Message != nil {
		emptyMarkup := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{}}
		chatID := strconv.FormatInt(cb.Message.Chat.ID, 10)
		if cb.Message.Caption == "" && cb.Message.Text != "" {
			_ = h.responder.EditMessageReplyMarkup(ctx, chatID, cb.Message.MessageID, emptyMarkup)
		} else {
			updated := appendResolutionCaption(cb.Message.Caption, notice)
			_ = h.responder.EditMessageCaption(ctx, chatID, cb.Message.MessageID, updated, emptyMarkup)
		}
	}

	if cb.ID != "" {
		_ = h.responder.AnswerCallbackQuery(ctx, cb.ID, notice, false)
	}
}

// isNilInterface reports whether v is nil or a non-nil interface holding a nil
// pointer, map, slice, channel or func.
// Pre-conditions: none; v may be any value including an untyped nil.
// Post-conditions: true only for nil-ness of reference kinds.
func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// writeJSONResponse encodes resp as JSON with the given status code.
// Pre-conditions: w is non-nil; statusCode is a valid HTTP status.
// Post-conditions: Content-Type is application/json and the body is a JSON
// object.
func writeJSONResponse(w http.ResponseWriter, statusCode int, resp WebhookResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(resp)
}

// formatReviewer renders a stable reviewer identity for audit rows.
// Pre-conditions: u comes from a Telegram callback query.
// Post-conditions: result is prefixed with "telegram:" and never empty.
func formatReviewer(u TelegramUser) string {
	if username := strings.TrimSpace(u.Username); username != "" {
		return "telegram:@" + username
	}
	if u.ID != 0 {
		return fmt.Sprintf("telegram:%d", u.ID)
	}
	return "telegram:operator"
}

// appendResolutionCaption appends a resolution notice to an existing caption.
// Pre-conditions: existing and notice are valid UTF-8.
// Post-conditions: result is at most MaxCaptionRunes runes; notice is preserved
// when it alone fits, otherwise the caption is trimmed on rune boundaries.
func appendResolutionCaption(existing string, notice string) string {
	if strings.TrimSpace(existing) == "" {
		return truncateRunes(notice, MaxCaptionRunes)
	}

	combined := existing + "\n\n" + notice
	if utf8.RuneCountInString(combined) <= MaxCaptionRunes {
		return combined
	}

	noticeBudget := MaxCaptionRunes - utf8.RuneCountInString(notice) - len("\n\n")
	if noticeBudget > 0 {
		return truncateRunes(existing, noticeBudget) + "\n\n" + notice
	}
	return truncateRunes(notice, MaxCaptionRunes)
}

// formatPTClock renders t as a HH:MM clock string in Los Angeles time.
// Pre-conditions: t is a valid time.Time.
// Post-conditions: result has the form "15:04 PT".
func formatPTClock(t time.Time) string {
	return t.In(loadPacificLocation()).Format("15:04") + " PT"
}
