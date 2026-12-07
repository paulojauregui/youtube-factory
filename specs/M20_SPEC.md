# Milestone M20 Specification: Telegram Contact-Sheet Cards & HMAC-Signed Callback Webhook

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M20`
**Branch:** `agy-wt/M20`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/notify/telegram.go`
- `internal/notify/webhook.go`
- `internal/notify/telegram_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/notify && go vet ./internal/notify/... && go test -v -race ./internal/notify/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package notify` under `internal/notify/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum` (do NOT modify `go.mod` or `go.sum`).
3. **Allowed Imports:**
   - Go standard library only: `bytes`, `context`, `crypto/hmac`, `crypto/sha256`, `crypto/subtle`, `encoding/base64`, `encoding/json`, `errors`, `fmt`, `io`, `mime/multipart`, `net/http`, `net/url`, `reflect`, `strconv`, `strings`, `time`, `_ "time/tzdata"`, `unicode/utf8`.
   - Internal packages:
     - `github.com/paulojauregui/youtube-factory/internal/config`
     - `github.com/paulojauregui/youtube-factory/internal/db`
     - `github.com/paulojauregui/youtube-factory/internal/s3store`
4. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and in-package fakes only.
5. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
6. **Zero Emojis:** Prohibited everywhere in source code, comments, captions, button labels, error messages, and tests.
7. **Secret Hygiene:**
   - `BotToken` and `WebhookSecret` MUST carry `json:"-"` tags and MUST NEVER appear in any error message, log, `String()` output, or JSON serialized output.
   - `http.Client.Do` returns `*url.Error` containing the full URL (`https://api.telegram.org/bot<TOKEN>/...`). All transport errors MUST unwrap `*url.Error` (using `ue.Err`) and pass error text through a `redactSecrets` helper replacing `BotToken` and `WebhookSecret` with `[REDACTED]`.
8. **Concurrency Safety:** `*Client` and `*WebhookHandler` MUST be safe for concurrent use across goroutines (verified under `go test -race`).

---

## 2. `internal/notify/telegram.go` Specification

### 2.1 Constants

```go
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
```

- `MaxContactSheetBytes` (`409600`) matches `internal/composite.MaxContactSheetBytes`; contact sheets MUST be strictly `< MaxContactSheetBytes` (`len(data) >= MaxContactSheetBytes` returns `ErrContactSheetTooLarge`).
- `CallbackSignatureBytes = 12` produces a 16-character `base64.RawURLEncoding` signature.

### 2.2 Enums (`Gate` & `CallbackAction`)

```go
type Gate string

const (
	GateScript Gate = "script"
	GateFinal  Gate = "final"
)

type CallbackAction string

const (
	ActionApprove CallbackAction = "approve"
	ActionReject  CallbackAction = "reject"
)
```

Methods:
- `(g Gate) Valid() bool`: true iff `g == GateScript || g == GateFinal`.
- `(g Gate) ExpectedRunState() db.RunState`: `GateScript` -> `db.RunStateAwaitingScriptGate`, `GateFinal` -> `db.RunStateAwaitingFinalReview`, else `""`.
- `(g Gate) DisplayLabel() string`: `GateScript` -> `"SCRIPT GATE"`, `GateFinal` -> `"FINAL GATE"`, else `""`.
- `(a CallbackAction) Valid() bool`: true iff `a == ActionApprove || a == ActionReject`.

### 2.3 Sentinel Errors

```go
var (
	ErrInvalidConfig        = errors.New("notify: invalid configuration")
	ErrInvalidInput         = errors.New("notify: invalid input")
	ErrInvalidContactSheet  = errors.New("notify: invalid contact sheet png")
	ErrContactSheetTooLarge = errors.New("notify: contact sheet exceeds 400KB size budget")
	ErrCallbackTooLong      = errors.New("notify: callback_data exceeds 64 byte limit")
	ErrInvalidCallbackData  = errors.New("notify: malformed callback_data")
	ErrInvalidSignature     = errors.New("notify: invalid callback signature")
	ErrUnauthorized         = errors.New("notify: unauthorized webhook request")
	ErrTelegramAPI          = errors.New("notify: telegram api error")
)
```

### 2.4 Consumer-Defined `ObjectStore` Interface

Natively satisfied by `*s3store.Client`:
```go
type ObjectStore interface {
	GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, s3store.ObjectMeta, error)
}
```

### 2.5 Callback HMAC-SHA256 Signing & Verification

```go
type CallbackPayload struct {
	WorkflowID  string
	Gate        Gate
	GateVersion int
	Action      CallbackAction
}
```

1. `SignCallbackData(payload CallbackPayload, secret string) (string, error)`:
   - Reject `len(secret) < MinWebhookSecretLen` (or blank `strings.TrimSpace(secret) == ""`) with `ErrInvalidConfig`.
   - Reject `!payload.Gate.Valid()`, `!payload.Action.Valid()`, `payload.GateVersion < 1`, or invalid `payload.WorkflowID` (empty, contains whitespace, ASCII control chars `< 0x20` or `0x7f`, or `':'`) with `ErrInvalidInput`.
   - Canonical HMAC-SHA256 message:
     `fmt.Sprintf("yt-factory:tg-cb:v1|%s|%s|%d|%s", payload.Action, payload.Gate, payload.GateVersion, payload.WorkflowID)`
     signed with HMAC-SHA256 using `[]byte(secret)`.
   - Take the first `CallbackSignatureBytes` (12 bytes) of the 32-byte digest and encode with `base64.RawURLEncoding.EncodeToString` (16 ASCII chars).
   - Wire encoding: `<actionCode><gateCode><gateVersion>:<workflowID>:<sig>`, where `actionCode` is `'a'` (`ActionApprove`) or `'r'` (`ActionReject`) and `gateCode` is `'s'` (`GateScript`) or `'f'` (`GateFinal`).
   - Note on length budget: for `short-politics-laws-20261206-abcdef012345` (41 chars) and `gate_version = 1..999`, total length is `62..64 <= 64`.
   - If `len(encoded) > MaxCallbackDataBytes`, return `ErrCallbackTooLong`.

2. `VerifyCallbackData(data string, secret string) (CallbackPayload, error)`:
   - Reject `len(secret) < MinWebhookSecretLen` (or blank `strings.TrimSpace(secret) == ""`) with `ErrInvalidConfig`.
   - Reject empty `data` or `len(data) > MaxCallbackDataBytes` with `ErrInvalidCallbackData`.
   - Split by `":"` (`strings.Split(data, ":")`); if `len(parts) != 3`, return `ErrInvalidCallbackData`.
   - Parse `parts[0]` (`header`): must have `len(header) >= 3`; `header[0]` must be `'a'` (`ActionApprove`) or `'r'` (`ActionReject`); `header[1]` must be `'s'` (`GateScript`) or `'f'` (`GateFinal`); `header[2:]` must parse via `strconv.Atoi` to `gateVersion >= 1` (and reject leading `+` or `-` or non-digit chars so formatting is canonical: `strconv.Itoa(gateVersion) == header[2:]`). Any header error -> `ErrInvalidCallbackData`.
   - Validate `parts[1]` (`workflowID`): non-empty, no whitespace, no ASCII control chars `< 0x20` or `0x7f`. Any violation -> `ErrInvalidCallbackData`.
   - Check `parts[2]` (`sigStr`): if `len(sigStr) != base64.RawURLEncoding.EncodedLen(CallbackSignatureBytes)` or `base64.RawURLEncoding.DecodeString(sigStr)` returns an error, return `ErrInvalidSignature`.
   - Recompute canonical HMAC-SHA256 digest over `fmt.Sprintf("yt-factory:tg-cb:v1|%s|%s|%d|%s", action, gate, gateVersion, workflowID)` with `[]byte(secret)`, take first `CallbackSignatureBytes` bytes, and compare with `hmac.Equal(gotSig, expectedSig)`. On mismatch, return `ErrInvalidSignature`.
   - On match, return `CallbackPayload{WorkflowID: workflowID, Gate: gate, GateVersion: gateVersion, Action: action}, nil`.

### 2.6 Deep Link, Caption & PNG Validation Helpers

1. `BuildReviewDeepLink(dashboardBaseURL string, workflowID string, gate Gate) (string, error)`:
   - Trim spaces on `dashboardBaseURL`. Parse with `url.Parse`; require scheme `http` or `https` (case-insensitive normalized to lowercase) and non-empty `Host`. Invalid -> `ErrInvalidConfig`.
   - Validate `workflowID` (non-empty, no whitespace, no control chars) and `gate.Valid()`. Invalid -> `ErrInvalidInput`.
   - Strip trailing `/` from `u.Path`, construct `<scheme>://<host><basePath>/review/<url.PathEscape(workflowID)>?gate=<gate>&src=tg` (preserving `u.Scheme`, `u.Host`, and any path prefix cleanly).
   - Default `https://shorts.paulojauregui.com` + `wf-123` + `GateScript` yields `https://shorts.paulojauregui.com/review/wf-123?gate=script&src=tg`.

2. `BuildReviewCaption(card ReviewCard, deepLink string) string`:
   - Plain-text zero-emoji caption formatting:
     - Line 1 (header): if `card.IsExpiryWarning` is true, prefix `"[EXPIRY WARNING] "`, then `fmt.Sprintf("[%s] | %s", card.Gate.DisplayLabel(), card.ChannelSlug)`.
     - Line 2: `Title: <title>`
     - Line 3: `Run: <workflow_id> (v<gate_version>)`
     - Line 4: `Provenance: <render_provenance>` (if `strings.TrimSpace(card.DegradedReason) != ""`, append `fmt.Sprintf(" | Degraded: %s", strings.TrimSpace(card.DegradedReason))`). If `card.RenderProvenance` is empty, use `"pending"`.
     - Line 5 (optional): when `!card.ExpiresAt.IsZero()`, load `America/Los_Angeles` via `time.LoadLocation("America/Los_Angeles")` and format `Expires: <card.ExpiresAt.In(loc).Format("2006-01-02 15:04")} PT`.
     - Line 6 (when `strings.TrimSpace(deepLink) != ""`): `Dashboard: <deepLink>`
   - Enforce `utf8.RuneCountInString(caption) <= MaxCaptionRunes` (`1024`): if the assembled caption exceeds `MaxCaptionRunes`, truncate `card.Title` cleanly by runes and append `"..."` so the full caption (preserving header, run line, provenance, expiry, and dashboard deep link) fits within `MaxCaptionRunes` runes. If even with empty title it exceeds `MaxCaptionRunes`, trim the resulting string to `MaxCaptionRunes` runes.

3. `ValidateContactSheetPNG(data []byte) error`:
   - PNG magic header: `[]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}` (8 bytes).
   - If `len(data) < 8 || !bytes.Equal(data[:8], pngMagic)` -> return `ErrInvalidContactSheet`.
   - If `len(data) >= MaxContactSheetBytes` (`409600`) -> return `ErrContactSheetTooLarge`.
   - Otherwise return `nil`.

### 2.7 Client Types & Methods

```go
type ClientConfig struct {
	BotToken         string       `json:"-"`
	ChatID           string       `json:"chat_id"`
	WebhookSecret    string       `json:"-"`
	DashboardBaseURL string       `json:"dashboard_base_url"`
	APIBaseURL       string       `json:"api_base_url"`
	HTTPClient       *http.Client `json:"-"`
}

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

type InlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data,omitempty"`
	URL          string `json:"url,omitempty"`
}

type InlineKeyboardMarkup struct {
	InlineKeyboard [][]InlineKeyboardButton `json:"inline_keyboard"`
}

type SentMessage struct {
	MessageID int64  `json:"message_id"`
	ChatID    string `json:"chat_id"`
	DeepLink  string `json:"deep_link"`
}
```

Constructors:
- `NewClient(cfg ClientConfig) (*Client, error)`:
  - Validates `BotToken` non-blank, `ChatID` non-blank, `len(WebhookSecret) >= MinWebhookSecretLen` (and non-blank).
  - Defaults `DashboardBaseURL` to `DefaultDashboardBaseURL` when empty; validates `http`/`https` with non-empty host.
  - Defaults `APIBaseURL` to `DefaultTelegramAPIBaseURL` when empty; validates `http`/`https` with non-empty host (trimming trailing slash).
  - Defaults `HTTPClient` to `&http.Client{Timeout: DefaultHTTPTimeout}` when nil.
  - Note: Does NOT mutate `cfg` or store raw shared references to mutable config.
- `NewClientFromConfig(tg config.TelegramConfig, dash config.DashboardConfig, httpClient *http.Client) (*Client, error)`:
  - Maps `tg.BotToken`, `tg.ChatID`, `tg.WebhookSecret`, `dash.BaseURL`, `HTTPClient: httpClient` into `NewClient`.

Methods on `*Client`:
1. `(c *Client) SendReviewCard(ctx context.Context, card ReviewCard) (SentMessage, error)`:
   - Reject `c == nil` (`ErrInvalidConfig`), `ctx == nil` (`ErrInvalidInput`).
   - Validate `card.WorkflowID` (valid workflow ID), `strings.TrimSpace(card.ChannelSlug) != ""`, `strings.TrimSpace(card.Title) != ""`, `card.Gate.Valid()`, `card.GateVersion >= 1` (`ErrInvalidInput`).
   - Validate `ValidateContactSheetPNG(card.ContactSheetPNG)`.
   - Sign `ActionApprove` and `ActionReject` callback data via `SignCallbackData`.
   - Build deep link via `BuildReviewDeepLink(c.dashboardBaseURL, card.WorkflowID, card.Gate)`.
   - Build caption via `BuildReviewCaption(card, deepLink)`.
   - Construct `InlineKeyboardMarkup`:
     - Row 1: `{Text: "Approve", CallbackData: approveCB}`, `{Text: "Reject", CallbackData: rejectCB}`
     - Row 2: `{Text: "Open", URL: deepLink}`
   - Encode `reply_markup` as JSON.
   - Build `multipart/form-data` body using `multipart.NewWriter`:
     - Field `chat_id`: `c.chatID`
     - Field `caption`: `caption`
     - Field `reply_markup`: JSON bytes
     - Form file `photo` with filename `"contact_sheet.png"`: `card.ContactSheetPNG`
   - POST to `<apiBaseURL>/bot<botToken>/sendPhoto` with `Content-Type: writer.FormDataContentType()`.
   - Decode Telegram envelope `{"ok": bool, "description": string, "error_code": int, "result": {"message_id": int64}}` bounded by `io.LimitReader(resp.Body, MaxTelegramResponseBytes)`.
   - On HTTP != 200 or `!env.OK`, return wrapped `ErrTelegramAPI` with redacted error text (never containing `BotToken` or `WebhookSecret`).
   - On success, return `SentMessage{MessageID: env.Result.MessageID, ChatID: c.chatID, DeepLink: deepLink}, nil`.

2. `(c *Client) SendReviewCardFromS3(ctx context.Context, store ObjectStore, card ReviewCard, s3Key string) (SentMessage, error)`:
   - Reject `c == nil` (`ErrInvalidConfig`), `ctx == nil` (`ErrInvalidInput`), nil or typed-nil `store` via `reflect.ValueOf(store)` (`ErrInvalidInput`), blank `s3Key` (`ErrInvalidInput`).
   - Call `data, _, err := store.GetObjectBytes(ctx, s3Key, true)`. If `err != nil`, return wrapped redacted error.
   - Set `card.ContactSheetPNG = data` (on local copy `card`) and delegate to `c.SendReviewCard(ctx, card)`.

3. `(c *Client) AnswerCallbackQuery(ctx context.Context, callbackQueryID string, text string, showAlert bool) error`:
   - Validate `c != nil`, `ctx != nil`, `strings.TrimSpace(callbackQueryID) != ""`.
   - JSON POST to `<apiBaseURL>/bot<botToken>/answerCallbackQuery` with `{"callback_query_id": ..., "text": ..., "show_alert": ...}`.
   - Check Telegram `ok == true` and HTTP 2xx; redact secrets on error.

4. `(c *Client) EditMessageCaption(ctx context.Context, chatID string, messageID int64, caption string, replyMarkup *InlineKeyboardMarkup) error`:
   - Validate `c != nil`, `ctx != nil`, `strings.TrimSpace(chatID) != ""`, `messageID > 0`.
   - JSON POST to `<apiBaseURL>/bot<botToken>/editMessageCaption` with `chat_id`, `message_id`, `caption`, and optional `reply_markup`.
   - Check Telegram `ok == true` and HTTP 2xx; redact secrets on error.

5. `(c *Client) EditMessageReplyMarkup(ctx context.Context, chatID string, messageID int64, replyMarkup *InlineKeyboardMarkup) error`:
   - Validate `c != nil`, `ctx != nil`, `strings.TrimSpace(chatID) != ""`, `messageID > 0`.
   - JSON POST to `<apiBaseURL>/bot<botToken>/editMessageReplyMarkup` with `chat_id`, `message_id`, and optional `reply_markup`.
   - Check Telegram `ok == true` and HTTP 2xx; redact secrets on error.

Secret redaction helper:
- `unwrapAndRedact(err error, secrets ...string) string`:
  - If `var ue *url.Error; errors.As(err, &ue)` and `ue.Err != nil`, format with `ue.Op + " " + ue.Err.Error()` (dropping `ue.URL` completely so `/bot<token>/...` never leaks).
  - Replace every non-empty secret in `secrets` with `"[REDACTED]"` using `strings.ReplaceAll`.

---

## 3. `internal/notify/webhook.go` Specification

### 3.1 Constants & Consumer-Defined Interfaces

```go
const MaxWebhookBodyBytes = 1 << 20
```

Interfaces:
```go
// RunStore reads workflow state and records human review decisions.
// Natively satisfied by *db.Store.
type RunStore interface {
	GetRun(ctx context.Context, workflowID string) (db.Run, error)
	RecordReviewDecision(ctx context.Context, decision db.ReviewDecision) (db.ReviewDecision, error)
}

// SignalClient dispatches Temporal workflow signals.
// Natively satisfied by go.temporal.io/sdk/client.Client.
type SignalClient interface {
	SignalWorkflow(ctx context.Context, workflowID string, runID string, signalName string, arg any) error
}

// TelegramResponder acknowledges inline callbacks and updates message cards in place.
// Natively satisfied by *Client.
type TelegramResponder interface {
	AnswerCallbackQuery(ctx context.Context, callbackQueryID string, text string, showAlert bool) error
	EditMessageCaption(ctx context.Context, chatID string, messageID int64, caption string, replyMarkup *InlineKeyboardMarkup) error
	EditMessageReplyMarkup(ctx context.Context, chatID string, messageID int64, replyMarkup *InlineKeyboardMarkup) error
}
```

### 3.2 Signal, Telegram Update, Handler & Response Types

```go
type ApproveSignalPayload struct {
	Reviewer    string `json:"reviewer"`
	Gate        Gate   `json:"gate"`
	GateVersion int    `json:"gate_version"`
	Source      string `json:"source"`
}

type RejectSignalPayload struct {
	Reviewer    string        `json:"reviewer"`
	Gate        Gate          `json:"gate"`
	GateVersion int           `json:"gate_version"`
	ReasonCode  db.ReasonCode `json:"reason_code"`
	Notes       string        `json:"notes"`
	Source      string        `json:"source"`
}

type TelegramUpdate struct {
	UpdateID      int64                  `json:"update_id"`
	CallbackQuery *TelegramCallbackQuery `json:"callback_query,omitempty"`
}

type TelegramCallbackQuery struct {
	ID      string           `json:"id"`
	From    TelegramUser     `json:"from"`
	Message *TelegramMessage `json:"message,omitempty"`
	Data    string           `json:"data"`
}

type TelegramUser struct {
	ID       int64  `json:"id"`
	Username string `json:"username,omitempty"`
}

type TelegramMessage struct {
	MessageID int64        `json:"message_id"`
	Chat      TelegramChat `json:"chat"`
	Text      string       `json:"text,omitempty"`
	Caption   string       `json:"caption,omitempty"`
}

type TelegramChat struct {
	ID int64 `json:"id"`
}

type WebhookConfig struct {
	WebhookSecret string            `json:"-"`
	AllowedChatID string            `json:"allowed_chat_id"`
	Store         RunStore          `json:"-"`
	Signals       SignalClient      `json:"-"`
	Responder     TelegramResponder `json:"-"`
	Now           func() time.Time  `json:"-"`
}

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
```

### 3.3 `NewWebhookHandler` & `ServeHTTP` Contract

`NewWebhookHandler(cfg WebhookConfig) (*WebhookHandler, error)`:
- Reject `len(cfg.WebhookSecret) < MinWebhookSecretLen` (or blank) with `ErrInvalidConfig`.
- Reject nil or typed-nil `cfg.Store` or `cfg.Signals` (`reflect.ValueOf`) with `ErrInvalidConfig`.
- `cfg.Responder` is optional (if nil or typed-nil, skip Telegram UI feedback calls cleanly without panic).
- `cfg.AllowedChatID` is trimmed; if non-empty, validate it parses as a base-10 `int64` (`strconv.ParseInt(..., 10, 64)`), returning `ErrInvalidConfig` if malformed.
- `cfg.Now` defaults to `time.Now` when nil.

`(h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request)`:
Must return `Content-Type: application/json` for every response and follow this exact ordered gate sequence:
1. **Method check:** If `r.Method != http.MethodPost`, set `Allow: POST`, write HTTP `405 Method Not Allowed` with `WebhookResponse{Status: "method_not_allowed", Message: "method not allowed"}`.
2. **Webhook Secret Header:** Read `r.Header.Get(TelegramSecretHeader)` and verify constant-time equality against `h.webhookSecret` (`len(got) == len(want) && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1`). On mismatch/missing, write HTTP `401 Unauthorized` with `WebhookResponse{Status: "unauthorized", Message: "invalid webhook secret"}`.
3. **Body Read & JSON Decode:** Use `http.MaxBytesReader(w, r.Body, MaxWebhookBodyBytes)`. If `errors.As(err, &maxErr)` (`*http.MaxBytesError`), write HTTP `413 Request Entity Too Large`. If JSON decode fails or body is empty, write HTTP `400 Bad Request`.
4. **Update Filter:** If `update.CallbackQuery == nil`, write HTTP `200 OK` with `WebhookResponse{Status: "ignored", Message: "update has no callback_query"}`.
5. **Chat ID Allowlist (before signature/DB/signal):** If `h.allowedChatID != ""`, require `cb.Message != nil && strconv.FormatInt(cb.Message.Chat.ID, 10) == h.allowedChatID`. If violated, write HTTP `403 Forbidden` with `WebhookResponse{Status: "forbidden", Message: "chat not allowed"}` (zero DB/Signal calls).
6. **Verify Signed Callback Data:** Call `VerifyCallbackData(cb.Data, h.webhookSecret)`.
   - If `errors.Is(err, ErrInvalidSignature)` -> HTTP `403 Forbidden` (`status: "forbidden"`), zero DB/Signal calls.
   - If `errors.Is(err, ErrInvalidCallbackData)` or any other error -> HTTP `400 Bad Request` (`status: "invalid_callback"`), zero DB/Signal calls.
7. **Lookup Run State:** Call `h.store.GetRun(ctx, payload.WorkflowID)`.
   - If `errors.Is(err, db.ErrNotFound)`: best-effort `AnswerCallbackQuery(ctx, cb.ID, "Run not found", false)` (if responder != nil and `cb.ID != ""`), write HTTP `200 OK` with `WebhookResponse{Status: "not_found", WorkflowID: payload.WorkflowID, Gate: payload.Gate, GateVersion: payload.GateVersion, Message: "run not found"}`.
   - Other DB error -> HTTP `503 Service Unavailable`.
8. **Stale Click Reconciliation:**
   If `run.GateVersion != payload.GateVersion || run.State != payload.Gate.ExpectedRunState()`:
   - **MUST NOT** call `SignalWorkflow` and **MUST NOT** call `RecordReviewDecision`.
   - Compute `ts := h.now()` (or `*run.CompletedAt` if `run.CompletedAt != nil`), convert to `America/Los_Angeles`, format `ptClock := ts.In(ptLoc).Format("15:04") + " PT"`.
   - `notice := fmt.Sprintf("Already resolved via Dashboard (%s) at %s", run.State, ptClock)`.
   - Best-effort reconcile Telegram card in place (if `h.responder != nil` and `cb.Message != nil`):
     - Empty inline keyboard `&InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{}}`.
     - `chatID := strconv.FormatInt(cb.Message.Chat.ID, 10)`.
     - If `cb.Message.Caption == "" && cb.Message.Text != ""`, call `h.responder.EditMessageReplyMarkup(ctx, chatID, cb.Message.MessageID, emptyMarkup)`.
     - Otherwise, build updated caption (`cb.Message.Caption` + `"\n\n"` + `notice` when non-empty, else `notice`, truncated to `MaxCaptionRunes` if needed) and call `h.responder.EditMessageCaption(ctx, chatID, cb.Message.MessageID, updatedCaption, emptyMarkup)`.
     - If `cb.ID != ""`, call `h.responder.AnswerCallbackQuery(ctx, cb.ID, notice, false)`.
   - Write HTTP `200 OK` with `WebhookResponse{Status: "stale", WorkflowID: payload.WorkflowID, Gate: payload.Gate, GateVersion: payload.GateVersion, CurrentState: run.State, Message: notice}`.
9. **Fresh Click Dispatch & Audit:**
   - Map `(payload.Action, payload.Gate)`:
     - `ActionApprove` + `GateScript` -> `signalName = SignalApproveScript`, `decision = DecisionApproved`, `signalArg = ApproveSignalPayload{Reviewer: reviewer, Gate: payload.Gate, GateVersion: payload.GateVersion, Source: "telegram"}`.
     - `ActionApprove` + `GateFinal` -> `signalName = SignalApprovePublish`, `decision = DecisionApproved`, `signalArg = ApproveSignalPayload{...}`.
     - `ActionReject` + (`GateScript` | `GateFinal`) -> `signalName = SignalRejectShort`, `decision = DecisionRejected`, `signalArg = RejectSignalPayload{Reviewer: reviewer, Gate: payload.Gate, GateVersion: payload.GateVersion, ReasonCode: db.ReasonOther, Notes: "rejected via Telegram inline callback", Source: "telegram"}`.
   - `reviewer` format: if `strings.TrimSpace(cb.From.Username) != ""`, `"telegram:@" + strings.TrimSpace(cb.From.Username)`; else if `cb.From.ID != 0`, `fmt.Sprintf("telegram:%d", cb.From.ID)`; else `"telegram:operator"`.
   - Dispatch `h.signals.SignalWorkflow(ctx, payload.WorkflowID, "", signalName, signalArg)` FIRST.
     - If error: best-effort `AnswerCallbackQuery(ctx, cb.ID, "Failed to dispatch workflow signal", true)`, write HTTP `502 Bad Gateway` WITHOUT calling `RecordReviewDecision`.
   - Record immutable audit row via `h.store.RecordReviewDecision(ctx, db.ReviewDecision{...})`:
     - `WorkflowID: payload.WorkflowID`, `Gate: string(payload.Gate)`, `GateVersion: payload.GateVersion`, `Reviewer: reviewer`, `Decision: decision`.
     - For `ActionReject`, set `ReasonCode: &reasonOther` (`db.ReasonOther`) and `Notes: "rejected via Telegram inline callback"`.
     - For `ActionApprove`, `ReasonCode: nil` and `Notes: "approved via Telegram inline callback"`.
     - If error: write HTTP `500 Internal Server Error`.
   - Best-effort reconcile Telegram card in place (ignoring responder errors so signal + DB commit remain authoritative):
     - `ptClock := h.now().In(ptLoc).Format("15:04") + " PT"`
     - `ackText`: `"Approved via Telegram at " + ptClock` (or `"Rejected via Telegram at " + ptClock`).
     - Update message caption/markup (removing inline buttons via empty `[][]InlineKeyboardButton{}`) and call `AnswerCallbackQuery(ctx, cb.ID, ackText, false)`.
   - Write HTTP `200 OK` with `WebhookResponse{Status: "dispatched", WorkflowID: payload.WorkflowID, Gate: payload.Gate, GateVersion: payload.GateVersion, SignalName: signalName, Decision: decision, CurrentState: run.State, Message: ackText}`.

---

## 4. `internal/notify/telegram_test.go` Specification

Must include:
1. **Compile-time interface satisfaction assertions:**
   - `var _ ObjectStore = (*s3store.Client)(nil)`
   - `var _ RunStore = (*db.Store)(nil)`
   - `var _ SignalClient = (fakeSignalClient)(nil)` (or pointer)
   - `var _ TelegramResponder = (*Client)(nil)`
2. **Callback signing & verification tests:**
   - Round-trip all 4 combinations (`ActionApprove`/`ActionReject` x `GateScript`/`GateFinal`).
   - Verify `len(cb) <= MaxCallbackDataBytes` (`64`) for longest production ID `short-politics-laws-20261206-abcdef012345` across `GateVersion` `1` and `999`.
   - Verify `ErrCallbackTooLong` when `WorkflowID` pushes wire string > 64 bytes.
   - Verify tampered signature, tampered workflow ID, tampered gate version, wrong secret -> `ErrInvalidSignature`.
   - Verify malformed wire strings (`""`, wrong colons, bad header, `gateVersion=0`) -> `ErrInvalidCallbackData`.
   - Verify short/empty secret -> `ErrInvalidConfig`.
3. **PNG validation & deep link & caption tests:**
   - `ValidateContactSheetPNG`: rejects empty, non-PNG bytes (`ErrInvalidContactSheet`), `len == 409600` (`ErrContactSheetTooLarge`); accepts `len == 409599` with PNG magic.
   - `BuildReviewDeepLink`: produces `https://shorts.paulojauregui.com/review/<wf>?gate=script&src=tg` and `gate=final`.
   - `BuildReviewCaption`: includes `[EXPIRY WARNING]` when set, `Degraded:` when set, `PT` formatted expiry, and enforces `<= 1024` runes when title is > 1500 chars without dropping the deep link or header.
4. **Client HTTP & S3 tests (`httptest.NewServer` + fake `ObjectStore`):**
   - `NewClient` & `NewClientFromConfig` validation and JSON redaction (`BotToken` and `WebhookSecret` absent from `json.Marshal(cfg)`).
   - `SendReviewCard`: verifies `POST /bot<token>/sendPhoto`, `multipart/form-data` `photo` bytes match PNG, `chat_id`, `caption`, and `reply_markup` contains Row 1 `Approve`/`Reject` (signed callbacks verifiable with `VerifyCallbackData`) and Row 2 `Open` button with deep link URL.
   - `SendReviewCardFromS3`: fetches bytes with `verifyChecksum == true` and calls `sendPhoto`; rejects nil/typed-nil `ObjectStore`.
   - Secret redaction: when HTTP transport fails (connection refused / `*url.Error`) or Telegram API returns HTTP 401/500 containing the token, returned error MUST NOT contain `BotToken` or `WebhookSecret`.
   - `AnswerCallbackQuery`, `EditMessageCaption`, `EditMessageReplyMarkup` endpoint and payload checks.
5. **Webhook handler tests (`httptest.NewRecorder`):**
   - HTTP method != POST -> `405` + `Allow: POST`.
   - Missing or wrong `X-Telegram-Bot-Api-Secret-Token` -> `401`.
   - Oversized body (> 1 MiB) -> `413`; malformed JSON -> `400`.
   - Non-callback update (`callback_query == nil`) -> `200` `status: "ignored"`.
   - Wrong `chat.id` when `AllowedChatID` configured -> `403`, zero DB/Signal calls.
   - Invalid HMAC signature -> `403`, zero DB/Signal calls; malformed `callback_data` -> `400`, zero DB/Signal calls.
   - Fresh `Approve` on `GateScript` -> dispatches `ApproveScriptSignal`, records `APPROVED` review decision, clears inline keyboard and answers callback, returns `200` `status: "dispatched"`.
   - Fresh `Approve` on `GateFinal` -> dispatches `ApprovePublishSignal`, records `APPROVED` review decision.
   - Fresh `Reject` on `GateScript` / `GateFinal` -> dispatches `RejectShortSignal` with `db.ReasonOther`, records `REJECTED` review decision with `ReasonCode: db.ReasonOther`.
   - Stale click on `gate_version` mismatch AND stale click on `runs.state` mismatch (already `PUBLISHED` / `REJECTED`): verifies **zero** `SignalWorkflow` calls, **zero** `RecordReviewDecision` calls, in-place `EditMessageCaption` (or `EditMessageReplyMarkup` when text-only message) with `"Already resolved via Dashboard (<STATE>) at <HH:MM PT>"` and empty `inline_keyboard`, `AnswerCallbackQuery`, and `200` `status: "stale"`.
   - `db.ErrNotFound` -> `200` `status: "not_found"`, zero Signal calls.
   - Signal dispatch error -> `502`, zero `RecordReviewDecision` calls.
   - Telegram responder edit error after successful Signal + DB audit -> still returns `200` `status: "dispatched"`.
   - Concurrent `SendReviewCard` and `WebhookHandler.ServeHTTP` stress test under `-race`.
