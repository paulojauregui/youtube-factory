// Package notify implements Telegram review-gate primitives: callback token
// signing/verification, contact-sheet validation, deep links and captions.
package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// Defaults and protocol limits for the Telegram notification pipeline.
//
// Pre-conditions: constants are immutable process-wide configuration.
// Post-conditions: all limits are byte-based except MaxCaptionRunes, which
// is enforced in runes.
const (
	DefaultTelegramAPIBaseURL = "https://api.telegram.org"
	DefaultDashboardBaseURL   = "https://shorts.paulojauregui.com"
	DefaultHTTPTimeout        = 15 * time.Second
	MaxContactSheetBytes      = 409600
	MaxCallbackDataBytes      = 64
	MaxCaptionRunes           = 1024
	MaxTelegramResponseBytes  = 1 << 20
	MinWebhookSecretLen       = 16
	CallbackSignatureBytes    = 12
	TelegramSecretHeader      = "X-Telegram-Bot-Api-Secret-Token"
	SignalApproveScript       = "ApproveScriptSignal"
	SignalApprovePublish      = "ApprovePublishSignal"
	SignalRejectShort         = "RejectShortSignal"
	DecisionApproved          = "APPROVED"
	DecisionRejected          = "REJECTED"
)

// pngSignature is the 8-byte magic prefix required of every contact sheet.
var pngSignature = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}

// Gate identifies a human review checkpoint in a workflow run.
//
// Pre-conditions: only GateScript and GateFinal are valid values.
// Post-conditions: Valid, ExpectedRunState and DisplayLabel are total
// functions returning zero values for unknown gates.
type Gate string

const (
	GateScript Gate = "script"
	GateFinal  Gate = "final"
)

// Valid reports whether g is a known gate.
//
// Pre-conditions: none.
// Post-conditions: true only for GateScript and GateFinal.
func (g Gate) Valid() bool {
	switch g {
	case GateScript, GateFinal:
		return true
	default:
		return false
	}
}

// ExpectedRunState returns the db.RunState a run must occupy for this gate.
//
// Pre-conditions: none.
// Post-conditions: returns "" for an unknown gate.
func (g Gate) ExpectedRunState() db.RunState {
	switch g {
	case GateScript:
		return db.RunStateAwaitingScriptGate
	case GateFinal:
		return db.RunStateAwaitingFinalReview
	default:
		return ""
	}
}

// DisplayLabel returns the uppercase caption label for this gate.
//
// Pre-conditions: none.
// Post-conditions: returns "" for an unknown gate.
func (g Gate) DisplayLabel() string {
	switch g {
	case GateScript:
		return "SCRIPT GATE"
	case GateFinal:
		return "FINAL GATE"
	default:
		return ""
	}
}

// CallbackAction is the user intent encoded in a Telegram inline callback.
//
// Pre-conditions: only ActionApprove and ActionReject are valid values.
// Post-conditions: Valid is a total function over all CallbackAction values.
type CallbackAction string

const (
	ActionApprove CallbackAction = "approve"
	ActionReject  CallbackAction = "reject"
)

// Valid reports whether a is a known action.
//
// Pre-conditions: none.
// Post-conditions: true only for ActionApprove and ActionReject.
func (a CallbackAction) Valid() bool {
	switch a {
	case ActionApprove, ActionReject:
		return true
	default:
		return false
	}
}

// Sentinel errors for the notify package; all are prefixed with "notify: ".
//
// Pre-conditions: compare with errors.Is; never match on error strings.
// Post-conditions: each value is immutable and safe for concurrent use.
var (
	ErrInvalidConfig        = errors.New("notify: invalid config")
	ErrInvalidInput         = errors.New("notify: invalid input")
	ErrInvalidContactSheet  = errors.New("notify: invalid contact sheet")
	ErrContactSheetTooLarge = errors.New("notify: contact sheet too large")
	ErrCallbackTooLong      = errors.New("notify: callback data too long")
	ErrInvalidCallbackData  = errors.New("notify: invalid callback data")
	ErrInvalidSignature     = errors.New("notify: invalid callback signature")
	ErrUnauthorized         = errors.New("notify: unauthorized")
	ErrTelegramAPI          = errors.New("notify: telegram api error")
)

// ObjectStore is the subset of object storage needed to fetch contact sheets.
//
// Pre-conditions: implementations must be safe for concurrent use.
// Post-conditions: GetObjectBytes returns the full object body plus its
// recorded metadata.
type ObjectStore interface {
	GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, s3store.ObjectMeta, error)
}

// CallbackPayload is the signed intent carried by an inline keyboard button.
//
// Pre-conditions: Gate and Action must be Valid, GateVersion >= 1 and
// WorkflowID must satisfy validWorkflowID before signing.
// Post-conditions: a payload round-trips through SignCallbackData and
// VerifyCallbackData unchanged.
type CallbackPayload struct {
	WorkflowID  string
	Gate        Gate
	GateVersion int
	Action      CallbackAction
}

// ReviewCard is everything needed to render one Telegram review message.
//
// Pre-conditions: WorkflowID and Gate must be valid before use by senders.
// Post-conditions: ContactSheetPNG, when non-empty, is a validated PNG.
type ReviewCard struct {
	WorkflowID       string
	ChannelSlug      string
	Title            string
	Gate             Gate
	GateVersion      int
	RenderProvenance string
	DegradedReason   string
	ExpiresAt        time.Time
	IsExpiryWarning  bool
	ContactSheetPNG  []byte
}

// InlineKeyboardButton mirrors the Telegram Bot API button shape.
//
// Pre-conditions: exactly one of CallbackData or URL should be set.
// Post-conditions: empty optional fields are omitted from the JSON payload.
type InlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data,omitempty"`
	URL          string `json:"url,omitempty"`
}

// InlineKeyboardMarkup mirrors the Telegram Bot API reply_markup shape.
//
// Pre-conditions: the outer slice should contain at least one row.
// Post-conditions: rows are serialized in slice order.
type InlineKeyboardMarkup struct {
	InlineKeyboard [][]InlineKeyboardButton `json:"inline_keyboard"`
}

// SentMessage records the outcome of a delivered Telegram message.
//
// Pre-conditions: populated only after a successful Bot API call.
// Post-conditions: DeepLink is the review link attached to the message.
type SentMessage struct {
	MessageID int64  `json:"message_id"`
	ChatID    string `json:"chat_id"`
	DeepLink  string `json:"deep_link"`
}

// SignCallbackData produces a compact signed token for an inline button.
//
// Pre-conditions: secret is non-blank and at least MinWebhookSecretLen bytes;
// payload carries a valid Gate, Action, GateVersion >= 1 and a valid
// WorkflowID.
// Post-conditions: the token is "<a|r><s|f><version>:<id>:<sig>", is at most
// MaxCallbackDataBytes bytes and verifies under VerifyCallbackData.
func SignCallbackData(payload CallbackPayload, secret string) (string, error) {
	if err := checkSecret(secret); err != nil {
		return "", err
	}
	if !payload.Gate.Valid() || !payload.Action.Valid() {
		return "", fmt.Errorf("%w: gate=%q action=%q", ErrInvalidInput, payload.Gate, payload.Action)
	}
	if payload.GateVersion < 1 {
		return "", fmt.Errorf("%w: gate_version=%d", ErrInvalidInput, payload.GateVersion)
	}
	if !validWorkflowID(payload.WorkflowID) {
		return "", fmt.Errorf("%w: workflow_id", ErrInvalidInput)
	}

	sig := base64.RawURLEncoding.EncodeToString(callbackSignature(payload, secret))
	data := fmt.Sprintf("%s%s%d:%s:%s",
		actionChar(payload.Action),
		gateChar(payload.Gate),
		payload.GateVersion,
		payload.WorkflowID,
		sig,
	)
	if len(data) > MaxCallbackDataBytes {
		return "", fmt.Errorf("%w: len=%d max=%d", ErrCallbackTooLong, len(data), MaxCallbackDataBytes)
	}
	return data, nil
}

// VerifyCallbackData parses and authenticates an inline callback token.
//
// Pre-conditions: secret is non-blank and at least MinWebhookSecretLen bytes;
// data comes from an untrusted webhook payload.
// Post-conditions: a nil error implies the token is structurally valid and
// its HMAC matches under a constant-time comparison.
func VerifyCallbackData(data string, secret string) (CallbackPayload, error) {
	if err := checkSecret(secret); err != nil {
		return CallbackPayload{}, err
	}
	if data == "" || len(data) > MaxCallbackDataBytes {
		return CallbackPayload{}, fmt.Errorf("%w: len=%d", ErrInvalidCallbackData, len(data))
	}
	firstColon := strings.Index(data, ":")
	lastColon := strings.LastIndex(data, ":")
	if firstColon <= 0 || lastColon <= firstColon || lastColon == len(data)-1 {
		return CallbackPayload{}, fmt.Errorf("%w: malformed segments", ErrInvalidCallbackData)
	}

	header := data[:firstColon]
	if len(header) < 3 {
		return CallbackPayload{}, fmt.Errorf("%w: header=%q", ErrInvalidCallbackData, header)
	}
	action, err := actionFromChar(header[0])
	if err != nil {
		return CallbackPayload{}, err
	}
	gate, err := gateFromChar(header[1])
	if err != nil {
		return CallbackPayload{}, err
	}
	versionStr := header[2:]
	gateVersion, convErr := strconv.Atoi(versionStr)
	if convErr != nil || gateVersion < 1 || strconv.Itoa(gateVersion) != versionStr {
		return CallbackPayload{}, fmt.Errorf("%w: version=%q", ErrInvalidCallbackData, versionStr)
	}

	workflowID := data[firstColon+1 : lastColon]
	if !validWorkflowID(workflowID) {
		return CallbackPayload{}, fmt.Errorf("%w: workflow_id", ErrInvalidCallbackData)
	}

	sigStr := data[lastColon+1:]
	if len(sigStr) != base64.RawURLEncoding.EncodedLen(CallbackSignatureBytes) {
		return CallbackPayload{}, fmt.Errorf("%w: signature length", ErrInvalidSignature)
	}
	gotSig, decErr := base64.RawURLEncoding.DecodeString(sigStr)
	if decErr != nil || len(gotSig) != CallbackSignatureBytes {
		return CallbackPayload{}, fmt.Errorf("%w: signature encoding", ErrInvalidSignature)
	}
	expectedSig := callbackSignature(CallbackPayload{
		WorkflowID:  workflowID,
		Gate:        gate,
		GateVersion: gateVersion,
		Action:      action,
	}, secret)
	if !hmac.Equal(gotSig, expectedSig) {
		return CallbackPayload{}, ErrInvalidSignature
	}

	return CallbackPayload{
		WorkflowID:  workflowID,
		Gate:        gate,
		GateVersion: gateVersion,
		Action:      action,
	}, nil
}

// ValidateContactSheetPNG checks the PNG magic and size budget of a sheet.
//
// Pre-conditions: data is a raw object body, possibly attacker controlled.
// Post-conditions: a nil error implies data starts with the PNG signature and
// is strictly smaller than MaxContactSheetBytes.
func ValidateContactSheetPNG(data []byte) error {
	if !bytes.HasPrefix(data, pngSignature) {
		return fmt.Errorf("%w: missing png signature", ErrInvalidContactSheet)
	}
	if len(data) >= MaxContactSheetBytes {
		return fmt.Errorf("%w: len=%d max=%d", ErrContactSheetTooLarge, len(data), MaxContactSheetBytes-1)
	}
	return nil
}

// BuildReviewDeepLink composes the dashboard review URL for a run gate.
//
// Pre-conditions: dashboardBaseURL is an absolute http/https URL with a host;
// workflowID and gate are valid.
// Post-conditions: the result is
// "<scheme>://<host><path>/review/<escaped id>?gate=<gate>&src=tg" with any
// trailing slash trimmed from the base path.
func BuildReviewDeepLink(dashboardBaseURL string, workflowID string, gate Gate) (string, error) {
	if strings.TrimSpace(dashboardBaseURL) == "" {
		return "", fmt.Errorf("%w: empty dashboard base url", ErrInvalidConfig)
	}
	parsed, err := url.Parse(strings.TrimSpace(dashboardBaseURL))
	if err != nil {
		return "", fmt.Errorf("%w: dashboard base url %q: %v", ErrInvalidConfig, dashboardBaseURL, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("%w: scheme %q", ErrInvalidConfig, parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%w: missing host", ErrInvalidConfig)
	}
	if !validWorkflowID(workflowID) {
		return "", fmt.Errorf("%w: workflow_id", ErrInvalidInput)
	}
	if !gate.Valid() {
		return "", fmt.Errorf("%w: gate=%q", ErrInvalidInput, gate)
	}

	basePath := strings.TrimRight(parsed.Path, "/")
	return fmt.Sprintf("%s://%s%s/review/%s?gate=%s&src=tg",
		scheme,
		parsed.Host,
		basePath,
		url.PathEscape(workflowID),
		url.QueryEscape(string(gate)),
	), nil
}

// BuildReviewCaption renders the plain-text caption for a review message.
//
// Pre-conditions: card.Gate should be Valid; deepLink is opaque and may be
// empty to omit the Dashboard line.
// Post-conditions: the result is at most MaxCaptionRunes runes; overflow is
// absorbed by truncating the title with a "..." suffix on a rune boundary.
func BuildReviewCaption(card ReviewCard, deepLink string) string {
	title := card.Title

	header := "[" + card.Gate.DisplayLabel() + "] | " + card.ChannelSlug
	if card.IsExpiryWarning {
		header = "[EXPIRY WARNING] " + header
	}

	provenance := strings.TrimSpace(card.RenderProvenance)
	if provenance == "" {
		provenance = "pending"
	}
	if reason := strings.TrimSpace(card.DegradedReason); reason != "" {
		provenance = provenance + " | Degraded: " + reason
	}

	lines := []string{
		header,
		"Title: " + title,
		fmt.Sprintf("Run: %s (v%d)", card.WorkflowID, card.GateVersion),
		"Provenance: " + provenance,
	}
	if !card.ExpiresAt.IsZero() {
		lines = append(lines, "Expires: "+card.ExpiresAt.In(loadPacificLocation()).Format("2006-01-02 15:04")+" PT")
	}
	if strings.TrimSpace(deepLink) != "" {
		lines = append(lines, "Dashboard: "+deepLink)
	}

	caption := strings.Join(lines, "\n")
	if utf8.RuneCountInString(caption) <= MaxCaptionRunes {
		return caption
	}

	// Overflow is charged entirely to the title line.
	overhead := utf8.RuneCountInString(caption) - utf8.RuneCountInString(title)
	available := MaxCaptionRunes - overhead - len("...")
	if available < 0 {
		available = 0
	}
	title = truncateRunes(title, available) + "..."

	lines[1] = "Title: " + title
	return strings.Join(lines, "\n")
}

// checkSecret enforces the shared webhook secret policy.
//
// Pre-conditions: secret is operator-supplied configuration.
// Post-conditions: returns ErrInvalidConfig for blank or short secrets.
func checkSecret(secret string) error {
	if strings.TrimSpace(secret) == "" {
		return fmt.Errorf("%w: blank webhook secret", ErrInvalidConfig)
	}
	if len(secret) < MinWebhookSecretLen {
		return fmt.Errorf("%w: webhook secret len=%d min=%d", ErrInvalidConfig, len(secret), MinWebhookSecretLen)
	}
	return nil
}

// callbackSignature computes the truncated HMAC-SHA256 tag for a payload.
//
// Pre-conditions: secret is non-empty; payload fields need not be validated.
// Post-conditions: the returned slice is exactly CallbackSignatureBytes long.
func callbackSignature(payload CallbackPayload, secret string) []byte {
	canonical := fmt.Sprintf("yt-factory:tg-cb:v1|%s|%s|%d|%s",
		payload.Action, payload.Gate, payload.GateVersion, payload.WorkflowID)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(canonical))
	sum := mac.Sum(nil)
	return sum[:CallbackSignatureBytes]
}

// actionChar maps an action to its single-character token prefix.
//
// Pre-conditions: a must be Valid.
// Post-conditions: returns "a" for approval, "r" otherwise.
func actionChar(a CallbackAction) string {
	if a == ActionApprove {
		return "a"
	}
	return "r"
}

// gateChar maps a gate to its single-character token prefix.
//
// Pre-conditions: g must be Valid.
// Post-conditions: returns "s" for the script gate, "f" otherwise.
func gateChar(g Gate) string {
	if g == GateScript {
		return "s"
	}
	return "f"
}

// actionFromChar decodes an action character from a callback header.
//
// Pre-conditions: c is a raw byte taken from untrusted callback data.
// Post-conditions: returns ErrInvalidCallbackData for any byte other than
// 'a' or 'r'.
func actionFromChar(c byte) (CallbackAction, error) {
	switch c {
	case 'a':
		return ActionApprove, nil
	case 'r':
		return ActionReject, nil
	default:
		return "", fmt.Errorf("%w: action char %q", ErrInvalidCallbackData, string(c))
	}
}

// gateFromChar decodes a gate character from a callback header.
//
// Pre-conditions: c is a raw byte taken from untrusted callback data.
// Post-conditions: returns ErrInvalidCallbackData for any byte other than
// 's' or 'f'.
func gateFromChar(c byte) (Gate, error) {
	switch c {
	case 's':
		return GateScript, nil
	case 'f':
		return GateFinal, nil
	default:
		return "", fmt.Errorf("%w: gate char %q", ErrInvalidCallbackData, string(c))
	}
}

// validWorkflowID reports whether id is safe to embed in callback data and
// dashboard review links.
//
// Pre-conditions: id is untrusted input.
// Post-conditions: true only for a non-empty id free of whitespace, ASCII
// control characters (<0x20 or 0x7f) and Unicode separators. Colons (':') are
// permitted so Temporal Schedule workflow IDs carrying RFC3339 timestamps are
// accepted.
func validWorkflowID(id string) bool {
	if id == "" {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if c == 0x7f || c < 0x20 || c == ' ' {
			return false
		}
		if utf8.RuneStart(c) && !printableRuneAt(id, i) {
			return false
		}
	}
	return true
}

// printableRuneAt rejects non-space Unicode separators and control runes at a
// rune boundary.
//
// Pre-conditions: s is a UTF-8 string and i starts a rune in s.
// Post-conditions: false when the rune at i is invalid, a space, a control
// character or a Unicode separator.
func printableRuneAt(s string, i int) bool {
	r, size := utf8.DecodeRuneInString(s[i:])
	if r == utf8.RuneError && size <= 1 {
		return false
	}
	return !unicode.IsSpace(r) && !unicode.IsControl(r)
}

// truncateRunes cuts s to at most n runes on a rune boundary.
//
// Pre-conditions: n >= 0.
// Post-conditions: the result is a prefix of s holding at most n runes.
func truncateRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}

// redactSecrets replaces every occurrence of each secret in s.
//
// Pre-conditions: secrets are optional values taken from error payloads.
// Post-conditions: each non-empty secret is replaced by "***"; s is returned
// unchanged when no secret matches.
func redactSecrets(s string, secrets ...string) string {
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		s = strings.ReplaceAll(s, secret, "***")
	}
	return s
}

// loadPacificLocation returns the America/Los_Angeles location.
//
// Pre-conditions: none; time/tzdata is embedded for portability.
// Post-conditions: never returns nil; falls back to a fixed UTC-8 zone when
// the tz database is unavailable.
func loadPacificLocation() *time.Location {
	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		return time.FixedZone("PST", -8*60*60)
	}
	return loc
}

// ClientConfig is the operator-supplied wiring for a Telegram Client.
//
// Pre-conditions: BotToken and ChatID are non-blank and WebhookSecret is at
// least MinWebhookSecretLen bytes; the two URLs are absolute http/https.
// Post-conditions: zero-valued URL and HTTPClient fields are defaulted by
// NewClient; secrets never appear in JSON output.
type ClientConfig struct {
	BotToken         string       `json:"-"`
	ChatID           string       `json:"chat_id"`
	WebhookSecret    string       `json:"-"`
	DashboardBaseURL string       `json:"dashboard_base_url"`
	APIBaseURL       string       `json:"api_base_url"`
	HTTPClient       *http.Client `json:"-"`
}

// Client talks to the Telegram Bot API for one bot and one chat.
//
// Pre-conditions: build with NewClient or NewClientFromConfig; the zero value
// is not usable.
// Post-conditions: all exported methods are safe for concurrent use and never
// leak the bot token or webhook secret into returned errors.
type Client struct {
	botToken         string
	chatID           string
	webhookSecret    string
	dashboardBaseURL string
	apiBaseURL       string
	httpClient       *http.Client
}

// telegramResponseEnvelope models the Bot API reply envelope.
//
// Pre-conditions: decoded from at most MaxTelegramResponseBytes of body.
// Post-conditions: Result.MessageID is meaningful only when OK is true.
type telegramResponseEnvelope struct {
	OK          bool   `json:"ok"`
	Description string `json:"description"`
	ErrorCode   int    `json:"error_code"`
	Result      struct {
		MessageID int64 `json:"message_id"`
	} `json:"result"`
}

// answerCallbackQueryRequest is the answerCallbackQuery JSON body.
//
// Pre-conditions: CallbackQueryID is non-blank and comes from an
// authenticated webhook update.
// Post-conditions: empty optional fields are omitted from the JSON payload.
type answerCallbackQueryRequest struct {
	CallbackQueryID string `json:"callback_query_id"`
	Text            string `json:"text,omitempty"`
	ShowAlert       bool   `json:"show_alert,omitempty"`
}

// editMessageCaptionRequest is the editMessageCaption JSON body.
//
// Pre-conditions: ChatID is non-blank and MessageID > 0.
// Post-conditions: a nil ReplyMarkup is omitted from the JSON payload.
type editMessageCaptionRequest struct {
	ChatID      string                `json:"chat_id"`
	MessageID   int64                 `json:"message_id"`
	Caption     string                `json:"caption"`
	ReplyMarkup *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
}

// editMessageReplyMarkupRequest is the editMessageReplyMarkup JSON body.
//
// Pre-conditions: ChatID is non-blank and MessageID > 0.
// Post-conditions: a nil ReplyMarkup is omitted from the JSON payload.
type editMessageReplyMarkupRequest struct {
	ChatID      string                `json:"chat_id"`
	MessageID   int64                 `json:"message_id"`
	ReplyMarkup *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
}

// NewClient validates cfg and returns a ready Telegram Bot API client.
//
// Pre-conditions: cfg.BotToken and cfg.ChatID are non-blank;
// cfg.WebhookSecret is at least MinWebhookSecretLen bytes; the URLs are
// absolute http/https with a host (defaults applied when blank).
// Post-conditions: a nil error implies every field is normalized,
// apiBaseURL has no trailing slash and httpClient is non-nil.
func NewClient(cfg ClientConfig) (*Client, error) {
	if strings.TrimSpace(cfg.BotToken) == "" {
		return nil, fmt.Errorf("%w: blank bot token", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.ChatID) == "" {
		return nil, fmt.Errorf("%w: blank chat id", ErrInvalidConfig)
	}
	if err := checkSecret(cfg.WebhookSecret); err != nil {
		return nil, err
	}

	dashboardBaseURL := strings.TrimSpace(cfg.DashboardBaseURL)
	if dashboardBaseURL == "" {
		dashboardBaseURL = DefaultDashboardBaseURL
	}
	dashboardBaseURL, err := validateAbsoluteURL(dashboardBaseURL, "dashboard base url")
	if err != nil {
		return nil, err
	}

	apiBaseURL := strings.TrimSpace(cfg.APIBaseURL)
	if apiBaseURL == "" {
		apiBaseURL = DefaultTelegramAPIBaseURL
	}
	apiBaseURL, err = validateAbsoluteURL(apiBaseURL, "telegram api base url")
	if err != nil {
		return nil, err
	}
	apiBaseURL = strings.TrimRight(apiBaseURL, "/")

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultHTTPTimeout}
	}

	return &Client{
		botToken:         strings.TrimSpace(cfg.BotToken),
		chatID:           strings.TrimSpace(cfg.ChatID),
		webhookSecret:    cfg.WebhookSecret,
		dashboardBaseURL: dashboardBaseURL,
		apiBaseURL:       apiBaseURL,
		httpClient:       httpClient,
	}, nil
}

// NewClientFromConfig adapts parsed app config into a Telegram client.
//
// Pre-conditions: tg and dash come from validated configuration; httpClient
// may be nil to select DefaultHTTPTimeout.
// Post-conditions: behaves exactly like NewClient on the projected
// ClientConfig.
func NewClientFromConfig(tg config.TelegramConfig, dash config.DashboardConfig, httpClient *http.Client) (*Client, error) {
	return NewClient(ClientConfig{
		BotToken:         tg.BotToken,
		ChatID:           tg.ChatID,
		WebhookSecret:    tg.WebhookSecret,
		DashboardBaseURL: dash.BaseURL,
		HTTPClient:       httpClient,
	})
}

// SendReviewCard uploads a contact sheet and its caption to the review chat.
//
// Pre-conditions: c and ctx are non-nil; card has a valid WorkflowID,
// non-blank ChannelSlug and Title, a Valid Gate, GateVersion >= 1 and a
// contact sheet accepted by ValidateContactSheetPNG.
// Post-conditions: a nil error implies Telegram accepted the photo and the
// result holds its message id, c's chat id and the deep link.
func (c *Client) SendReviewCard(ctx context.Context, card ReviewCard) (SentMessage, error) {
	if c == nil {
		return SentMessage{}, fmt.Errorf("%w: nil client", ErrInvalidConfig)
	}
	if ctx == nil {
		return SentMessage{}, fmt.Errorf("%w: nil context", ErrInvalidInput)
	}
	if !validWorkflowID(card.WorkflowID) {
		return SentMessage{}, fmt.Errorf("%w: workflow_id", ErrInvalidInput)
	}
	if strings.TrimSpace(card.ChannelSlug) == "" {
		return SentMessage{}, fmt.Errorf("%w: channel_slug", ErrInvalidInput)
	}
	if strings.TrimSpace(card.Title) == "" {
		return SentMessage{}, fmt.Errorf("%w: title", ErrInvalidInput)
	}
	if !card.Gate.Valid() {
		return SentMessage{}, fmt.Errorf("%w: gate=%q", ErrInvalidInput, card.Gate)
	}
	if card.GateVersion < 1 {
		return SentMessage{}, fmt.Errorf("%w: gate_version=%d", ErrInvalidInput, card.GateVersion)
	}
	if err := ValidateContactSheetPNG(card.ContactSheetPNG); err != nil {
		return SentMessage{}, err
	}

	approveCB, err := SignCallbackData(CallbackPayload{
		WorkflowID: card.WorkflowID, Gate: card.Gate, GateVersion: card.GateVersion, Action: ActionApprove,
	}, c.webhookSecret)
	if err != nil {
		return SentMessage{}, err
	}
	rejectCB, err := SignCallbackData(CallbackPayload{
		WorkflowID: card.WorkflowID, Gate: card.Gate, GateVersion: card.GateVersion, Action: ActionReject,
	}, c.webhookSecret)
	if err != nil {
		return SentMessage{}, err
	}

	deepLink, err := BuildReviewDeepLink(c.dashboardBaseURL, card.WorkflowID, card.Gate)
	if err != nil {
		return SentMessage{}, err
	}
	caption := BuildReviewCaption(card, deepLink)

	markup := &InlineKeyboardMarkup{
		InlineKeyboard: [][]InlineKeyboardButton{
			{
				{Text: "Approve", CallbackData: approveCB},
				{Text: "Reject", CallbackData: rejectCB},
			},
			{
				{Text: "Open", URL: deepLink},
			},
		},
	}
	replyMarkup, err := json.Marshal(markup)
	if err != nil {
		return SentMessage{}, fmt.Errorf("%w: encode reply markup: %s",
			ErrInvalidInput, redactSecrets(err.Error(), c.botToken, c.webhookSecret))
	}

	body, contentType, err := buildSendPhotoMultipart(c.chatID, caption, string(replyMarkup), card.ContactSheetPNG)
	if err != nil {
		return SentMessage{}, err
	}

	env, err := c.callBotAPI(ctx, "sendPhoto", bytes.NewReader(body), contentType)
	if err != nil {
		return SentMessage{}, err
	}

	return SentMessage{MessageID: env.Result.MessageID, ChatID: c.chatID, DeepLink: deepLink}, nil
}

// SendReviewCardFromS3 fetches a stored contact sheet and sends the card.
//
// Pre-conditions: c and ctx are non-nil, store is neither nil nor a typed
// nil, s3Key is non-blank and card otherwise satisfies SendReviewCard once
// its ContactSheetPNG is populated.
// Post-conditions: card.ContactSheetPNG is replaced by the stored object and
// storage failures surface as redacted ErrInvalidInput errors.
func (c *Client) SendReviewCardFromS3(ctx context.Context, store ObjectStore, card ReviewCard, s3Key string) (SentMessage, error) {
	if c == nil {
		return SentMessage{}, fmt.Errorf("%w: nil client", ErrInvalidConfig)
	}
	if ctx == nil {
		return SentMessage{}, fmt.Errorf("%w: nil context", ErrInvalidInput)
	}
	if isNilStore(store) {
		return SentMessage{}, fmt.Errorf("%w: nil object store", ErrInvalidInput)
	}
	if strings.TrimSpace(s3Key) == "" {
		return SentMessage{}, fmt.Errorf("%w: blank s3 key", ErrInvalidInput)
	}

	data, _, err := store.GetObjectBytes(ctx, s3Key, true)
	if err != nil {
		return SentMessage{}, fmt.Errorf("%w: fetch contact sheet: %s",
			ErrInvalidInput, unwrapAndRedact(err, c.botToken, c.webhookSecret))
	}
	card.ContactSheetPNG = data

	return c.SendReviewCard(ctx, card)
}

// AnswerCallbackQuery acknowledges a pressed inline button.
//
// Pre-conditions: c and ctx are non-nil and callbackQueryID is non-blank.
// Post-conditions: a nil error implies Telegram accepted the acknowledgement.
func (c *Client) AnswerCallbackQuery(ctx context.Context, callbackQueryID string, text string, showAlert bool) error {
	if c == nil {
		return fmt.Errorf("%w: nil client", ErrInvalidConfig)
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrInvalidInput)
	}
	if strings.TrimSpace(callbackQueryID) == "" {
		return fmt.Errorf("%w: blank callback_query_id", ErrInvalidInput)
	}

	_, err := c.postJSON(ctx, "answerCallbackQuery", answerCallbackQueryRequest{
		CallbackQueryID: callbackQueryID,
		Text:            text,
		ShowAlert:       showAlert,
	})
	return err
}

// EditMessageCaption replaces the caption of a previously sent message.
//
// Pre-conditions: c and ctx are non-nil, chatID is non-blank and
// messageID > 0; replyMarkup may be nil to leave the keyboard untouched.
// Post-conditions: a nil error implies Telegram accepted the new caption.
func (c *Client) EditMessageCaption(ctx context.Context, chatID string, messageID int64, caption string, replyMarkup *InlineKeyboardMarkup) error {
	if c == nil {
		return fmt.Errorf("%w: nil client", ErrInvalidConfig)
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrInvalidInput)
	}
	if strings.TrimSpace(chatID) == "" {
		return fmt.Errorf("%w: blank chat id", ErrInvalidInput)
	}
	if messageID <= 0 {
		return fmt.Errorf("%w: message_id=%d", ErrInvalidInput, messageID)
	}

	_, err := c.postJSON(ctx, "editMessageCaption", editMessageCaptionRequest{
		ChatID:      chatID,
		MessageID:   messageID,
		Caption:     caption,
		ReplyMarkup: replyMarkup,
	})
	return err
}

// EditMessageReplyMarkup swaps the inline keyboard of a sent message.
//
// Pre-conditions: c and ctx are non-nil, chatID is non-blank and
// messageID > 0; a nil replyMarkup clears the keyboard.
// Post-conditions: a nil error implies Telegram accepted the new markup.
func (c *Client) EditMessageReplyMarkup(ctx context.Context, chatID string, messageID int64, replyMarkup *InlineKeyboardMarkup) error {
	if c == nil {
		return fmt.Errorf("%w: nil client", ErrInvalidConfig)
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrInvalidInput)
	}
	if strings.TrimSpace(chatID) == "" {
		return fmt.Errorf("%w: blank chat id", ErrInvalidInput)
	}
	if messageID <= 0 {
		return fmt.Errorf("%w: message_id=%d", ErrInvalidInput, messageID)
	}

	_, err := c.postJSON(ctx, "editMessageReplyMarkup", editMessageReplyMarkupRequest{
		ChatID:      chatID,
		MessageID:   messageID,
		ReplyMarkup: replyMarkup,
	})
	return err
}

// postJSON marshals payload and POSTs it as JSON to one Bot API method.
//
// Pre-conditions: c is non-nil, method is non-empty and payload is marshalable.
// Post-conditions: failures are ErrTelegramAPI-wrapped and secret-redacted.
func (c *Client) postJSON(ctx context.Context, method string, payload any) (telegramResponseEnvelope, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return telegramResponseEnvelope{}, fmt.Errorf("%w: encode %s payload: %s",
			ErrTelegramAPI, method, redactSecrets(err.Error(), c.botToken, c.webhookSecret))
	}
	return c.callBotAPI(ctx, method, bytes.NewReader(body), "application/json; charset=utf-8")
}

// callBotAPI POSTs body to one Bot API method and decodes the reply envelope.
//
// Pre-conditions: c is non-nil with a non-nil httpClient, method is non-empty
// and body matches contentType.
// Post-conditions: the reply read is capped at MaxTelegramResponseBytes, a
// nil error implies HTTP 2xx with ok=true and no error exposes the bot token
// or the request URL.
func (c *Client) callBotAPI(ctx context.Context, method string, body io.Reader, contentType string) (telegramResponseEnvelope, error) {
	if c == nil {
		return telegramResponseEnvelope{}, fmt.Errorf("%w: nil client", ErrInvalidConfig)
	}
	if c.httpClient == nil {
		return telegramResponseEnvelope{}, fmt.Errorf("%w: nil http client", ErrInvalidConfig)
	}
	endpoint := c.apiBaseURL + "/bot" + c.botToken + "/" + method

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return telegramResponseEnvelope{}, fmt.Errorf("%w: build %s request: %s",
			ErrTelegramAPI, method, unwrapAndRedact(err, c.botToken, c.webhookSecret))
	}
	req.Header.Set("Content-Type", contentType)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return telegramResponseEnvelope{}, fmt.Errorf("%w: post %s: %s",
			ErrTelegramAPI, method, unwrapAndRedact(err, c.botToken, c.webhookSecret))
	}
	defer func() { _ = resp.Body.Close() }()

	var env telegramResponseEnvelope
	if decErr := json.NewDecoder(io.LimitReader(resp.Body, MaxTelegramResponseBytes)).Decode(&env); decErr != nil {
		return telegramResponseEnvelope{}, fmt.Errorf("%w: decode %s reply: %s",
			ErrTelegramAPI, method, redactSecrets(decErr.Error(), c.botToken, c.webhookSecret))
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return env, fmt.Errorf("%w: %s http_status=%d error_code=%d description=%s",
			ErrTelegramAPI, method, resp.StatusCode, env.ErrorCode,
			redactSecrets(env.Description, c.botToken, c.webhookSecret))
	}
	if !env.OK {
		return env, fmt.Errorf("%w: %s error_code=%d description=%s",
			ErrTelegramAPI, method, env.ErrorCode,
			redactSecrets(env.Description, c.botToken, c.webhookSecret))
	}
	return env, nil
}

// buildSendPhotoMultipart encodes a sendPhoto multipart/form-data body.
//
// Pre-conditions: photo is a validated PNG body and the three field values
// are already rendered.
// Post-conditions: returns the buffer bytes plus a content type carrying the
// writer boundary.
func buildSendPhotoMultipart(chatID string, caption string, replyMarkup string, photo []byte) ([]byte, string, error) {
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	fields := []struct {
		name  string
		value string
	}{
		{"chat_id", chatID},
		{"caption", caption},
		{"reply_markup", replyMarkup},
	}
	for _, field := range fields {
		if err := writer.WriteField(field.name, field.value); err != nil {
			return nil, "", fmt.Errorf("%w: multipart field %s: %v", ErrTelegramAPI, field.name, err)
		}
	}

	part, err := writer.CreateFormFile("photo", "contact_sheet.png")
	if err != nil {
		return nil, "", fmt.Errorf("%w: multipart photo header: %v", ErrTelegramAPI, err)
	}
	if _, err := part.Write(photo); err != nil {
		return nil, "", fmt.Errorf("%w: multipart photo body: %v", ErrTelegramAPI, err)
	}
	if err := writer.Close(); err != nil {
		return nil, "", fmt.Errorf("%w: multipart close: %v", ErrTelegramAPI, err)
	}
	return buf.Bytes(), writer.FormDataContentType(), nil
}

// validateAbsoluteURL normalizes a required http/https base URL.
//
// Pre-conditions: raw is operator-supplied configuration and label names it
// in errors.
// Post-conditions: returns ErrInvalidConfig for unparseable URLs, non
// http/https schemes and empty hosts; the success value keeps only scheme,
// host and path.
func validateAbsoluteURL(raw string, label string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", fmt.Errorf("%w: %s %q: %v", ErrInvalidConfig, label, raw, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("%w: %s scheme %q", ErrInvalidConfig, label, parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%w: %s missing host", ErrInvalidConfig, label)
	}
	return scheme + "://" + parsed.Host + parsed.Path, nil
}

// isNilStore reports whether store is nil or a typed-nil interface value.
//
// Pre-conditions: store is an interface value supplied by a caller.
// Post-conditions: true for a nil interface or a nil pointer stored in one.
func isNilStore(store ObjectStore) bool {
	if store == nil {
		return true
	}
	rv := reflect.ValueOf(store)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.UnsafePointer, reflect.Interface:
		return rv.IsNil()
	default:
		return false
	}
}

// unwrapAndRedact renders err for logs without exposing URL-embedded secrets.
//
// Pre-conditions: err may be a *url.Error produced by net/http whose URL
// carries the bot token.
// Post-conditions: a nil err yields "", a url.Error collapses to
// "<op> <inner>" dropping the URL, and each non-empty secret becomes "***".
func unwrapAndRedact(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		msg = ue.Op + " " + ue.Err.Error()
	}
	return redactSecrets(msg, secrets...)
}
