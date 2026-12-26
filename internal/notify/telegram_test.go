package notify

import (
	"bytes"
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
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// Compile-time proof that the production adapters satisfy the package contracts.
//
// Pre-conditions: none (evaluated by the compiler).
// Post-conditions: s3store.Client implements ObjectStore, db.Store implements
// RunStore, Client implements TelegramResponder.
var (
	_ ObjectStore       = (*s3store.Client)(nil)
	_ RunStore          = (*db.Store)(nil)
	_ TelegramResponder = (*Client)(nil)
)

const (
	testBotToken      = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"
	testWebhookSecret = "super-secret-webhook-key-0001"
	testChatID        = "-1001234567890"
)

// makeTestPNG builds a size-byte payload that begins with the PNG magic header.
//
// Pre-conditions: size >= 8.
// Post-conditions: returned slice has exactly size bytes and starts with the PNG
// signature, so it passes structural validation.
func makeTestPNG(size int) []byte {
	buf := make([]byte, size)
	copy(buf, []byte("\x89PNG\r\n\x1a\n"))
	for i := 8; i < size; i++ {
		buf[i] = byte(i % 251)
	}
	return buf
}

// requireErr fails the test unless err wraps want.
//
// Pre-conditions: t is a live *testing.T.
// Post-conditions: test aborts when errors.Is(err, want) is false.
func requireErr(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}

// TestCallbackSigningAndVerification covers HMAC callback round-trips, size caps
// and the failure taxonomy for tampered or malformed wire strings.
//
// Pre-conditions: test secrets are unused by any live service.
// Post-conditions: valid payloads round-trip; every forged input maps to its
// documented sentinel error.
func TestCallbackSigningAndVerification(t *testing.T) {
	t.Parallel()

	base := CallbackPayload{
		WorkflowID:  "short-politics-laws-20261206-abcdef012345",
		GateVersion: 1,
	}

	for _, action := range []CallbackAction{ActionApprove, ActionReject} {
		for _, gate := range []Gate{GateScript, GateFinal} {
			cb, err := SignCallbackData(CallbackPayload{
				WorkflowID: base.WorkflowID, Gate: gate, GateVersion: base.GateVersion, Action: action,
			}, testWebhookSecret)
			if err != nil {
				t.Fatalf("SignCallbackData(%s/%s): %v", action, gate, err)
			}
			if len(cb) > MaxCallbackDataBytes {
				t.Fatalf("callback len = %d, want <= %d (%s)", len(cb), MaxCallbackDataBytes, cb)
			}
			got, err := VerifyCallbackData(cb, testWebhookSecret)
			if err != nil {
				t.Fatalf("VerifyCallbackData(%s/%s): %v", action, gate, err)
			}
			if got.WorkflowID != base.WorkflowID || got.Gate != gate || got.GateVersion != 1 || got.Action != action {
				t.Fatalf("round-trip mismatch: %+v", got)
			}
		}
	}

	if _, err := SignCallbackData(CallbackPayload{
		WorkflowID: strings.Repeat("x", 55), Gate: GateFinal, GateVersion: 7, Action: ActionApprove,
	}, testWebhookSecret); !errors.Is(err, ErrCallbackTooLong) {
		t.Fatalf("long workflow id: err = %v, want ErrCallbackTooLong", err)
	}

	if _, err := SignCallbackData(base, "short"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("short secret sign: err = %v, want ErrInvalidConfig", err)
	}

	good, err := SignCallbackData(CallbackPayload{
		WorkflowID: base.WorkflowID, Gate: GateScript, GateVersion: 999, Action: ActionReject,
	}, testWebhookSecret)
	if err != nil {
		t.Fatalf("SignCallbackData v999: %v", err)
	}
	if len(good) > MaxCallbackDataBytes {
		t.Fatalf("callback len = %d, want <= %d", len(good), MaxCallbackDataBytes)
	}

	parts := strings.SplitN(good, ":", 3)
	if len(parts) != 3 {
		t.Fatalf("wire shape unexpected: %q", good)
	}
	tamperSig := parts[0] + ":" + parts[1] + ":" + parts[2][:len(parts[2])-1] + "0"
	tamperWF := parts[0] + ":" + strings.TrimSuffix(parts[1], "5") + "6:" + parts[2]
	for _, bad := range []string{tamperSig, tamperWF} {
		if _, err := VerifyCallbackData(bad, testWebhookSecret); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("tampered %q: err = %v, want ErrInvalidSignature", bad, err)
		}
	}
	if _, err := VerifyCallbackData(good, "different-secret-key-0000002"); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong secret: err = %v, want ErrInvalidSignature", err)
	}

	for _, malformed := range []string{"", "a:b", "xs1:wf:sig", "as0:wf:sig", "as01:wf:sig"} {
		if _, err := VerifyCallbackData(malformed, testWebhookSecret); !errors.Is(err, ErrInvalidCallbackData) {
			t.Fatalf("malformed %q: err = %v, want ErrInvalidCallbackData", malformed, err)
		}
	}
}

// TestValidateContactSheetPNG asserts structural and size limits on contact sheets.
//
// Pre-conditions: MaxContactSheetBytes is the inclusive payload budget.
// Post-conditions: only PNG-headed payloads at or below MaxContactSheetBytes-1 pass.
func TestValidateContactSheetPNG(t *testing.T) {
	t.Parallel()

	requireErr(t, ValidateContactSheetPNG(nil), ErrInvalidContactSheet)
	requireErr(t, ValidateContactSheetPNG([]byte("not a png at all")), ErrInvalidContactSheet)
	requireErr(t, ValidateContactSheetPNG(make([]byte, 0)), ErrInvalidContactSheet)
	requireErr(t, ValidateContactSheetPNG(makeTestPNG(MaxContactSheetBytes)), ErrContactSheetTooLarge)
	if err := ValidateContactSheetPNG(makeTestPNG(MaxContactSheetBytes - 1)); err != nil {
		t.Fatalf("valid png: err = %v, want nil", err)
	}
	if !bytes.HasPrefix(makeTestPNG(16), []byte("\x89PNG\r\n\x1a\n")) {
		t.Fatal("helper lost png magic")
	}
}

// TestBuildReviewDeepLinkAndCaption checks dashboard routing and caption budgeting.
//
// Pre-conditions: DefaultDashboardBaseURL points at the production dashboard.
// Post-conditions: deep links carry gate and src params; captions stay within
// MaxCaptionRunes while preserving gate labels, provenance and the dashboard link.
func TestBuildReviewDeepLinkAndCaption(t *testing.T) {
	t.Parallel()

	link, err := BuildReviewDeepLink(DefaultDashboardBaseURL, "wf-123", GateScript)
	if err != nil {
		t.Fatalf("BuildReviewDeepLink script: %v", err)
	}
	if want := "https://shorts.paulojauregui.com/review/wf-123?gate=script&src=tg"; link != want {
		t.Fatalf("script link = %q, want %q", link, want)
	}
	final, err := BuildReviewDeepLink(DefaultDashboardBaseURL, "wf-123", GateFinal)
	if err != nil {
		t.Fatalf("BuildReviewDeepLink final: %v", err)
	}
	if !strings.Contains(final, "gate=final") || !strings.Contains(final, "src=tg") {
		t.Fatalf("final link = %q, want gate=final and src=tg", final)
	}

	card := ReviewCard{
		WorkflowID: "wf-123", ChannelSlug: "short-politics-laws", Gate: GateScript, GateVersion: 3,
		DegradedReason: "thumbnail fallback used", ExpiresAt: time.Now().UTC().Add(2 * time.Hour),
		IsExpiryWarning: true, ContactSheetPNG: makeTestPNG(64),
	}
	normal := card
	normal.IsExpiryWarning = false
	normal.DegradedReason = ""

	warn := BuildReviewCaption(card, link)
	plain := BuildReviewCaption(normal, link)
	for _, want := range []string{"[EXPIRY WARNING]", "[SCRIPT GATE]", "Degraded:", "PT", link, "Dashboard:"} {
		if !strings.Contains(warn, want) {
			t.Fatalf("warning caption %q missing %q", warn, want)
		}
	}
	if strings.Contains(plain, "[EXPIRY WARNING]") || strings.Contains(plain, "Degraded:") {
		t.Fatalf("plain caption %q must not warn or degrade", plain)
	}

	long := card
	long.Title = strings.Repeat("r", 1500)
	caption := BuildReviewCaption(long, link)
	if n := utf8.RuneCountInString(caption); n > MaxCaptionRunes {
		t.Fatalf("caption runes = %d, want <= %d", n, MaxCaptionRunes)
	}
	if !strings.Contains(caption, "Dashboard:") || !strings.Contains(caption, link) {
		t.Fatalf("truncated caption %q lost dashboard link", caption)
	}
}

// fakeObjectStore is an in-memory ObjectStore double for contact sheet fetches.
//
// Pre-conditions: use the zero value unless a forced err is required.
// Post-conditions: lastKey and lastVerifyChecksum record the final call so
// tests can assert the client requested the expected object.
type fakeObjectStore struct {
	data               []byte
	err                error
	lastKey            string
	lastVerifyChecksum bool
}

// GetObjectBytes returns the canned payload and records the request.
//
// Pre-conditions: none; key and verifyChecksum are recorded verbatim.
// Post-conditions: f.err is returned unchanged when set.
func (f *fakeObjectStore) GetObjectBytes(_ context.Context, key string, verifyChecksum bool) ([]byte, s3store.ObjectMeta, error) {
	f.lastKey = key
	f.lastVerifyChecksum = verifyChecksum
	if f.err != nil {
		return nil, s3store.ObjectMeta{}, f.err
	}
	return f.data, s3store.ObjectMeta{Key: key, Size: int64(len(f.data)), ContentType: "image/png"}, nil
}

// testCard builds a script-gate card accepted by SendReviewCard.
//
// Pre-conditions: png must satisfy ValidateContactSheetPNG.
// Post-conditions: the card carries workflow wf-send-1 at gate version 1.
func testCard(png []byte) ReviewCard {
	return ReviewCard{
		WorkflowID: "wf-send-1", ChannelSlug: "short-politics-laws", Title: "Sent",
		Gate: GateScript, GateVersion: 1, RenderProvenance: "render-1",
		ExpiresAt: time.Now().UTC().Add(time.Hour), ContactSheetPNG: png,
	}
}

// newTestClient builds a client pointed at apiURL with the prod dashboard.
//
// Pre-conditions: apiURL is an httptest server URL or the URL of a closed one.
// Post-conditions: the returned client is non-nil and usable.
func newTestClient(t *testing.T, apiURL string) *Client {
	t.Helper()
	c, err := NewClient(ClientConfig{
		BotToken: testBotToken, ChatID: testChatID, WebhookSecret: testWebhookSecret,
		DashboardBaseURL: DefaultDashboardBaseURL, APIBaseURL: apiURL,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

// TestClientConfigAndSendReviewCard exercises config validation, secret
// suppression in serialization and the sendPhoto wire contract.
//
// Pre-conditions: no live Telegram bot is contacted; all traffic stays local.
// Post-conditions: invalid configs fail with ErrInvalidConfig, JSON output
// hides secrets, and the multipart upload matches the documented contract.
func TestClientConfigAndSendReviewCard(t *testing.T) {
	t.Parallel()

	for name, cfg := range map[string]ClientConfig{
		"blank token":  {ChatID: testChatID, WebhookSecret: testWebhookSecret},
		"blank chat":   {BotToken: testBotToken, WebhookSecret: testWebhookSecret},
		"short secret": {BotToken: testBotToken, ChatID: testChatID, WebhookSecret: "tiny"},
		"bad url":      {BotToken: testBotToken, ChatID: testChatID, WebhookSecret: testWebhookSecret, APIBaseURL: "not a url"},
	} {
		if _, err := NewClient(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%s: err = %v, want ErrInvalidConfig", name, err)
		}
	}

	fromCfg, err := NewClientFromConfig(
		config.TelegramConfig{BotToken: testBotToken, ChatID: testChatID, WebhookSecret: testWebhookSecret},
		config.DashboardConfig{BaseURL: DefaultDashboardBaseURL}, nil)
	if err != nil || fromCfg == nil {
		t.Fatalf("NewClientFromConfig: client=%v err=%v", fromCfg, err)
	}

	// BotToken and WebhookSecret are json:"-" tagged and must never serialize.
	blob, err := json.Marshal(ClientConfig{BotToken: testBotToken, ChatID: testChatID, WebhookSecret: testWebhookSecret})
	if err != nil {
		t.Fatalf("marshal ClientConfig: %v", err)
	}
	if strings.Contains(string(blob), testBotToken) || strings.Contains(string(blob), testWebhookSecret) {
		t.Fatalf("serialized ClientConfig leaked secrets: %s", blob)
	}

	var failures []string
	var mu sync.Mutex
	record := func(msg string) { mu.Lock(); failures = append(failures, msg); mu.Unlock() }
	png := makeTestPNG(64)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/bot"+testBotToken+"/sendPhoto") || r.Method != http.MethodPost {
			record("sendPhoto path or method unexpected: " + r.URL.Path)
		}
		if err := r.ParseMultipartForm(2 << 20); err != nil {
			record("ParseMultipartForm failed")
			return
		}
		if r.FormValue("chat_id") != testChatID {
			record("chat_id mismatch")
		}
		if !strings.Contains(r.FormValue("caption"), "[SCRIPT GATE]") {
			record("caption missing gate label")
		}
		var markup InlineKeyboardMarkup
		if err := json.Unmarshal([]byte(r.FormValue("reply_markup")), &markup); err != nil {
			record("reply_markup not json")
		} else if len(markup.InlineKeyboard) != 2 || len(markup.InlineKeyboard[0]) != 2 || len(markup.InlineKeyboard[1]) != 1 {
			record("reply_markup shape unexpected")
		} else {
			approve, reject := markup.InlineKeyboard[0][0], markup.InlineKeyboard[0][1]
			if approve.Text != "Approve" || reject.Text != "Reject" {
				record("action button labels unexpected")
			}
			for _, cb := range []string{approve.CallbackData, reject.CallbackData} {
				if _, err := VerifyCallbackData(cb, testWebhookSecret); err != nil {
					record("callback data failed verification: " + err.Error())
				}
			}
			if want := "https://shorts.paulojauregui.com/review/wf-send-1?gate=script&src=tg"; markup.InlineKeyboard[1][0].URL != want {
				record("open url mismatch: " + markup.InlineKeyboard[1][0].URL)
			}
		}
		file, header, err := r.FormFile("photo")
		if err != nil {
			record("photo part missing")
			return
		}
		defer func() { _ = file.Close() }()
		if header.Filename != "contact_sheet.png" {
			record("photo filename mismatch")
		}
		got, err := io.ReadAll(file)
		if err != nil || !bytes.Equal(got, png) {
			record("photo bytes mismatch")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":777}}`)
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL)
	sent, err := client.SendReviewCard(context.Background(), testCard(png))
	if err != nil {
		t.Fatalf("SendReviewCard: %v", err)
	}
	if sent.MessageID != 777 || sent.ChatID != testChatID || sent.DeepLink == "" {
		t.Fatalf("SentMessage = %+v", sent)
	}

	store := &fakeObjectStore{data: png}
	if _, err := client.SendReviewCardFromS3(context.Background(), store, testCard(nil), "runs/wf-send-1/contact_sheet_v1.png"); err != nil {
		t.Fatalf("SendReviewCardFromS3: %v", err)
	}
	if store.lastKey != "runs/wf-send-1/contact_sheet_v1.png" || !store.lastVerifyChecksum {
		t.Fatalf("store call recorded key=%q verify=%v", store.lastKey, store.lastVerifyChecksum)
	}
	if _, err := client.SendReviewCardFromS3(context.Background(), (*fakeObjectStore)(nil), testCard(png), "k"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("typed nil store: err = %v, want ErrInvalidInput", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, msg := range failures {
		t.Error(msg)
	}
}

// TestClientResponderAndSecretRedaction covers the responder methods and the
// guarantee that transport and API failures never echo secrets.
//
// Pre-conditions: the test bot token and webhook secret are throwaway values.
// Post-conditions: each responder hits its documented method path with the
// expected JSON fields, and every surfaced error is secret-free.
func TestClientResponderAndSecretRedaction(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error("responder body not json")
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/answerCallbackQuery"):
			if body["callback_query_id"] != "cb-1" || body["text"] != "ack" {
				t.Error("answerCallbackQuery fields unexpected")
			}
		case strings.HasSuffix(r.URL.Path, "/editMessageCaption"):
			if body["chat_id"] != testChatID || body["caption"] != "approved" || body["message_id"].(float64) != 777 {
				t.Error("editMessageCaption fields unexpected")
			}
			if _, ok := body["reply_markup"].(map[string]any); !ok {
				t.Error("editMessageCaption lost reply_markup")
			}
		case strings.HasSuffix(r.URL.Path, "/editMessageReplyMarkup"):
			if body["chat_id"] != testChatID || body["message_id"].(float64) != 777 {
				t.Error("editMessageReplyMarkup fields unexpected")
			}
			if _, ok := body["reply_markup"]; ok {
				t.Error("editMessageReplyMarkup must omit nil reply_markup")
			}
		default:
			t.Error("unexpected responder path " + r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":777}}`)
	}))
	defer srv.Close()

	client := newTestClient(t, srv.URL)
	ctx := context.Background()
	markup := &InlineKeyboardMarkup{InlineKeyboard: [][]InlineKeyboardButton{{{Text: "Approved", CallbackData: "as1:wf-send-1:sig"}}}}
	if err := client.AnswerCallbackQuery(ctx, "cb-1", "ack", true); err != nil {
		t.Fatalf("AnswerCallbackQuery: %v", err)
	}
	if err := client.EditMessageCaption(ctx, testChatID, 777, "approved", markup); err != nil {
		t.Fatalf("EditMessageCaption: %v", err)
	}
	if err := client.EditMessageReplyMarkup(ctx, testChatID, 777, nil); err != nil {
		t.Fatalf("EditMessageReplyMarkup: %v", err)
	}

	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	if _, err := newTestClient(t, deadURL).SendReviewCard(ctx, testCard(makeTestPNG(64))); err == nil {
		t.Fatal("closed transport: err = nil, want failure")
	} else if strings.Contains(err.Error(), testBotToken) || strings.Contains(err.Error(), testWebhookSecret) {
		t.Fatalf("transport error leaked secrets: %v", err)
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"ok":false,"error_code":401,"description":"bad token `+testBotToken+` and secret `+testWebhookSecret+`"}`)
	}))
	defer bad.Close()
	if _, err := newTestClient(t, bad.URL).SendReviewCard(ctx, testCard(makeTestPNG(64))); !errors.Is(err, ErrTelegramAPI) {
		t.Fatalf("api error: err = %v, want ErrTelegramAPI", err)
	} else if strings.Contains(err.Error(), testBotToken) || strings.Contains(err.Error(), testWebhookSecret) {
		t.Fatalf("api error leaked secrets: %v", err)
	}
}

// --- webhook test doubles -------------------------------------------------

// testChatIDNumeric is the int64 form of testChatID used to build updates.
//
// Pre-conditions: none.
// Post-conditions: formatting it as base 10 reproduces testChatID.
const testChatIDNumeric int64 = -1001234567890

// signalCall records one SignalWorkflow invocation.
//
// Pre-conditions: written only by fakeSignalClient under its mutex.
// Post-conditions: arg holds an ApproveSignalPayload or RejectSignalPayload.
type signalCall struct {
	workflowID string
	runID      string
	signalName string
	arg        any
}

// answerCall records one AnswerCallbackQuery invocation.
//
// Pre-conditions: written only by fakeResponder under its mutex.
// Post-conditions: text mirrors the notice handed to Telegram.
type answerCall struct {
	callbackQueryID string
	text            string
	showAlert       bool
}

// captionEditCall records one EditMessageCaption invocation.
//
// Pre-conditions: written only by fakeResponder under its mutex.
// Post-conditions: markup is the reply markup sent with the caption.
type captionEditCall struct {
	chatID    string
	messageID int64
	caption   string
	markup    *InlineKeyboardMarkup
}

// markupEditCall records one EditMessageReplyMarkup invocation.
//
// Pre-conditions: written only by fakeResponder under its mutex.
// Post-conditions: markup may be nil to clear the keyboard.
type markupEditCall struct {
	chatID    string
	messageID int64
	markup    *InlineKeyboardMarkup
}

// fakeRunStore is an in-memory RunStore for handler tests.
//
// Pre-conditions: runs is non-nil before use; getErr and recordErr, when set,
// are returned verbatim.
// Post-conditions: all access is mutex guarded; recorded decisions keep the
// exact fields passed by the handler.
type fakeRunStore struct {
	mu        sync.Mutex
	runs      map[string]db.Run
	getErr    error
	recordErr error
	getCalls  int
	decisions []db.ReviewDecision
}

// GetRun returns the stored run or db.ErrNotFound.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: getCalls is incremented exactly once.
func (f *fakeRunStore) GetRun(_ context.Context, workflowID string) (db.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if f.getErr != nil {
		return db.Run{}, f.getErr
	}
	run, ok := f.runs[workflowID]
	if !ok {
		return db.Run{}, db.ErrNotFound
	}
	return run, nil
}

// RecordReviewDecision appends decision to the audit log.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: the stored row equals the argument plus a DecidedAt stamp.
func (f *fakeRunStore) RecordReviewDecision(_ context.Context, decision db.ReviewDecision) (db.ReviewDecision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.recordErr != nil {
		return db.ReviewDecision{}, f.recordErr
	}
	decision.DecidedAt = time.Now().UTC()
	f.decisions = append(f.decisions, decision)
	return decision, nil
}

// snapshot copies the call counter and recorded decisions.
//
// Pre-conditions: none.
// Post-conditions: the returned slice is safe to read without holding mu.
func (f *fakeRunStore) snapshot() (int, []db.ReviewDecision) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCalls, append([]db.ReviewDecision(nil), f.decisions...)
}

// fakeSignalClient is an in-memory SignalClient for handler tests.
//
// Pre-conditions: err, when set, is returned instead of recording a call.
// Post-conditions: calls preserves argument order and the exact signal arg.
type fakeSignalClient struct {
	mu    sync.Mutex
	err   error
	calls []signalCall
}

// SignalWorkflow records the dispatch or fails with the injected error.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: no call is recorded when f.err is non-nil.
func (f *fakeSignalClient) SignalWorkflow(_ context.Context, workflowID string, runID string, signalName string, arg any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.calls = append(f.calls, signalCall{workflowID: workflowID, runID: runID, signalName: signalName, arg: arg})
	return nil
}

// snapshot copies the recorded signal calls.
//
// Pre-conditions: none.
// Post-conditions: the returned slice is safe to read without holding mu.
func (f *fakeSignalClient) snapshot() []signalCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]signalCall(nil), f.calls...)
}

// fakeResponder is an in-memory TelegramResponder for handler tests.
//
// Pre-conditions: the *Err fields, when set, are returned by the matching call.
// Post-conditions: every accepted call is appended to its matching log.
type fakeResponder struct {
	mu             sync.Mutex
	answerErr      error
	editCaptionErr error
	editMarkupErr  error
	answers        []answerCall
	captionEdits   []captionEditCall
	markupEdits    []markupEditCall
}

// AnswerCallbackQuery logs the toast or fails with answerErr.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: exactly one answerCall is appended on success.
func (f *fakeResponder) AnswerCallbackQuery(_ context.Context, callbackQueryID string, text string, showAlert bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.answerErr != nil {
		return f.answerErr
	}
	f.answers = append(f.answers, answerCall{callbackQueryID: callbackQueryID, text: text, showAlert: showAlert})
	return nil
}

// EditMessageCaption logs the caption edit or fails with editCaptionErr.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: exactly one captionEditCall is appended on success.
func (f *fakeResponder) EditMessageCaption(_ context.Context, chatID string, messageID int64, caption string, replyMarkup *InlineKeyboardMarkup) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.editCaptionErr != nil {
		return f.editCaptionErr
	}
	f.captionEdits = append(f.captionEdits, captionEditCall{chatID: chatID, messageID: messageID, caption: caption, markup: replyMarkup})
	return nil
}

// EditMessageReplyMarkup logs the markup edit or fails with editMarkupErr.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: exactly one markupEditCall is appended on success.
func (f *fakeResponder) EditMessageReplyMarkup(_ context.Context, chatID string, messageID int64, replyMarkup *InlineKeyboardMarkup) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.editMarkupErr != nil {
		return f.editMarkupErr
	}
	f.markupEdits = append(f.markupEdits, markupEditCall{chatID: chatID, messageID: messageID, markup: replyMarkup})
	return nil
}

// snapshot copies the three responder logs.
//
// Pre-conditions: none.
// Post-conditions: returned slices are safe to read without holding mu.
func (f *fakeResponder) snapshot() ([]answerCall, []captionEditCall, []markupEditCall) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]answerCall(nil), f.answers...),
		append([]captionEditCall(nil), f.captionEdits...),
		append([]markupEditCall(nil), f.markupEdits...)
}

// postWebhook delivers body to h and decodes the JSON reply.
//
// Pre-conditions: t is a live *testing.T; h is non-nil; secret is the value
// sent in TelegramSecretHeader (empty omits the header).
// Post-conditions: the recorder holds exactly one decodable WebhookResponse.
func postWebhook(t *testing.T, h http.Handler, method string, secret string, body []byte) (*httptest.ResponseRecorder, WebhookResponse) {
	t.Helper()
	req := httptest.NewRequest(method, "/webhook/telegram", bytes.NewReader(body))
	if secret != "" {
		req.Header.Set(TelegramSecretHeader, secret)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	var resp WebhookResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode reply %q: %v", rec.Body.String(), err)
	}
	return rec, resp
}

// makeCallbackUpdate encodes a callback_query update carrying data.
//
// Pre-conditions: chatID and messageID are Telegram identifiers; data is raw
// untrusted callback data.
// Post-conditions: the JSON body carries From.Username "paulo" and the given
// caption and text verbatim.
func makeCallbackUpdate(chatID int64, messageID int64, caption string, text string, data string) []byte {
	body, err := json.Marshal(TelegramUpdate{
		UpdateID: 4242,
		CallbackQuery: &TelegramCallbackQuery{
			ID:   "cb-4242",
			From: TelegramUser{ID: 77, Username: "paulo"},
			Message: &TelegramMessage{
				MessageID: messageID,
				Chat:      TelegramChat{ID: chatID},
				Text:      text,
				Caption:   caption,
			},
			Data: data,
		},
	})
	if err != nil {
		panic("notify: encode webhook update: " + err.Error())
	}
	return body
}

// TestWebhookValidationAndSecurity proves the handler rejects every untrusted
// delivery shape before touching the store or the workflow engine.
//
// Pre-conditions: test doubles are fresh and the secret is testWebhookSecret.
// Post-conditions: config errors wrap ErrInvalidConfig and every rejected
// request leaves 0 GetRun calls and 0 signal calls.
func TestWebhookValidationAndSecurity(t *testing.T) {
	t.Parallel()

	baseConfig := func() WebhookConfig {
		return WebhookConfig{
			WebhookSecret: testWebhookSecret,
			AllowedChatID: testChatID,
			Store:         &fakeRunStore{runs: map[string]db.Run{}},
			Signals:       &fakeSignalClient{},
		}
	}
	for name, mutate := range map[string]func(*WebhookConfig){
		"short secret": func(c *WebhookConfig) { c.WebhookSecret = "tiny" },
		"nil store":    func(c *WebhookConfig) { c.Store = nil },
		"nil signals":  func(c *WebhookConfig) { c.Signals = nil },
		"bad chat id":  func(c *WebhookConfig) { c.AllowedChatID = "not-a-number" },
	} {
		cfg := baseConfig()
		mutate(&cfg)
		if _, err := NewWebhookHandler(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%s: err = %v, want ErrInvalidConfig", name, err)
		}
	}

	store := &fakeRunStore{runs: map[string]db.Run{"wf-1": {WorkflowID: "wf-1"}}}
	signals := &fakeSignalClient{}
	handler, err := NewWebhookHandler(WebhookConfig{
		WebhookSecret: testWebhookSecret,
		AllowedChatID: testChatID,
		Store:         store,
		Signals:       signals,
		Responder:     &fakeResponder{},
		Now:           func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
	})
	if err != nil {
		t.Fatalf("NewWebhookHandler: %v", err)
	}

	good, err := SignCallbackData(CallbackPayload{WorkflowID: "wf-1", Gate: GateScript, GateVersion: 1, Action: ActionApprove}, testWebhookSecret)
	if err != nil {
		t.Fatalf("SignCallbackData: %v", err)
	}
	valid := makeCallbackUpdate(testChatIDNumeric, 501, "Review gate", "", good)
	parts := strings.SplitN(good, ":", 3)
	if len(parts) != 3 {
		t.Fatalf("callback wire shape: %q", good)
	}
	tampered := parts[0] + ":" + parts[1] + ":" + parts[2][:len(parts[2])-1] + "0"

	rec, resp := postWebhook(t, handler, http.MethodGet, testWebhookSecret, nil)
	if rec.Code != http.StatusMethodNotAllowed || resp.Status != "method_not_allowed" || rec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET: code=%d status=%q allow=%q", rec.Code, resp.Status, rec.Header().Get("Allow"))
	}

	for _, secret := range []string{"", "wrong-secret-value-00000000", testWebhookSecret[:len(testWebhookSecret)-1] + "9"} {
		rec, resp := postWebhook(t, handler, http.MethodPost, secret, valid)
		if rec.Code != http.StatusUnauthorized || resp.Status != "unauthorized" {
			t.Fatalf("secret %q: code=%d status=%q", secret, rec.Code, resp.Status)
		}
	}

	rec, resp = postWebhook(t, handler, http.MethodPost, testWebhookSecret, bytes.Repeat([]byte("a"), MaxWebhookBodyBytes+1))
	if rec.Code != http.StatusRequestEntityTooLarge || resp.Status != "payload_too_large" {
		t.Fatalf("oversized body: code=%d status=%q", rec.Code, resp.Status)
	}
	rec, resp = postWebhook(t, handler, http.MethodPost, testWebhookSecret, []byte(`{"update_id":`))
	if rec.Code != http.StatusBadRequest || resp.Status != "bad_request" {
		t.Fatalf("malformed json: code=%d status=%q", rec.Code, resp.Status)
	}
	rec, resp = postWebhook(t, handler, http.MethodPost, testWebhookSecret, []byte(`{"update_id":7}`))
	if rec.Code != http.StatusOK || resp.Status != "ignored" {
		t.Fatalf("no callback_query: code=%d status=%q", rec.Code, resp.Status)
	}

	rec, resp = postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(-1009999999999, 501, "Review gate", "", good))
	if rec.Code != http.StatusForbidden || resp.Status != "forbidden" {
		t.Fatalf("wrong chat: code=%d status=%q", rec.Code, resp.Status)
	}
	rec, resp = postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 501, "Review gate", "", tampered))
	if rec.Code != http.StatusForbidden || resp.Status != "forbidden" {
		t.Fatalf("tampered signature: code=%d status=%q", rec.Code, resp.Status)
	}
	rec, resp = postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 501, "Review gate", "", "not-a-callback"))
	if rec.Code != http.StatusBadRequest || resp.Status != "invalid_callback" {
		t.Fatalf("malformed callback: code=%d status=%q", rec.Code, resp.Status)
	}

	if getCalls, decisions := store.snapshot(); getCalls != 0 || len(decisions) != 0 {
		t.Fatalf("rejected traffic touched db: getCalls=%d decisions=%d", getCalls, len(decisions))
	}
	if calls := signals.snapshot(); len(calls) != 0 {
		t.Fatalf("rejected traffic signalled workflows: %d calls", len(calls))
	}
}

// TestWebhookFreshDispatch covers callbacks whose run still sits in the gate
// state, so the signal and the audit row must both be produced.
//
// Pre-conditions: each case installs a run matching the callback gate and
// version, with a captioned gate message.
// Post-conditions: dispatched replies carry the right signal name, payload,
// single audit row, cleared keyboard and one answered callback.
func TestWebhookFreshDispatch(t *testing.T) {
	t.Parallel()

	now := func() time.Time { return time.Unix(1_700_000_000, 0).UTC() }
	sign := func(p CallbackPayload) string {
		t.Helper()
		data, err := SignCallbackData(p, testWebhookSecret)
		if err != nil {
			t.Fatalf("SignCallbackData: %v", err)
		}
		return data
	}
	setup := func(run db.Run, responder *fakeResponder) (http.Handler, *fakeRunStore, *fakeSignalClient) {
		t.Helper()
		store := &fakeRunStore{runs: map[string]db.Run{run.WorkflowID: run}}
		signals := &fakeSignalClient{}
		handler, err := NewWebhookHandler(WebhookConfig{
			WebhookSecret: testWebhookSecret,
			AllowedChatID: testChatID,
			Store:         store,
			Signals:       signals,
			Responder:     responder,
			Now:           now,
		})
		if err != nil {
			t.Fatalf("NewWebhookHandler: %v", err)
		}
		return handler, store, signals
	}

	cases := []struct {
		name       string
		gate       Gate
		version    int
		state      db.RunState
		action     CallbackAction
		signalName string
		decision   string
		ackPrefix  string
	}{
		{"approve script gate", GateScript, 1, db.RunStateAwaitingScriptGate, ActionApprove, SignalApproveScript, DecisionApproved, "Approved via Telegram at "},
		{"approve final gate", GateFinal, 2, db.RunStateAwaitingFinalReview, ActionApprove, SignalApprovePublish, DecisionApproved, "Approved via Telegram at "},
		{"reject script gate", GateScript, 1, db.RunStateAwaitingScriptGate, ActionReject, SignalRejectShort, DecisionRejected, "Rejected via Telegram at "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := db.Run{WorkflowID: "wf-1", State: tc.state, GateVersion: tc.version}
			responder := &fakeResponder{}
			handler, store, signals := setup(run, responder)

			data := sign(CallbackPayload{WorkflowID: "wf-1", Gate: tc.gate, GateVersion: tc.version, Action: tc.action})
			rec, resp := postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 900, "Awaiting review", "", data))
			if rec.Code != http.StatusOK || resp.Status != "dispatched" {
				t.Fatalf("reply: code=%d status=%q message=%q", rec.Code, resp.Status, resp.Message)
			}
			if resp.WorkflowID != "wf-1" || resp.Gate != tc.gate || resp.GateVersion != tc.version {
				t.Fatalf("reply identity: %+v", resp)
			}
			if resp.SignalName != tc.signalName || resp.Decision != tc.decision || resp.CurrentState != tc.state {
				t.Fatalf("reply dispatch: signal=%q decision=%q state=%q", resp.SignalName, resp.Decision, resp.CurrentState)
			}

			calls := signals.snapshot()
			if len(calls) != 1 {
				t.Fatalf("signal calls = %d, want 1", len(calls))
			}
			if calls[0].workflowID != "wf-1" || calls[0].runID != "" || calls[0].signalName != tc.signalName {
				t.Fatalf("signal call: %+v", calls[0])
			}
			if tc.action == ActionApprove {
				p, ok := calls[0].arg.(ApproveSignalPayload)
				if !ok {
					t.Fatalf("signal arg type = %T, want ApproveSignalPayload", calls[0].arg)
				}
				if p.Reviewer != "telegram:@paulo" || p.Gate != tc.gate || p.GateVersion != tc.version || p.Source != "telegram" {
					t.Fatalf("approve payload: %+v", p)
				}
			} else {
				p, ok := calls[0].arg.(RejectSignalPayload)
				if !ok {
					t.Fatalf("signal arg type = %T, want RejectSignalPayload", calls[0].arg)
				}
				if p.Reviewer != "telegram:@paulo" || p.Gate != tc.gate || p.GateVersion != tc.version || p.ReasonCode != db.ReasonOther || p.Source != "telegram" {
					t.Fatalf("reject payload: %+v", p)
				}
			}

			_, decisions := store.snapshot()
			if len(decisions) != 1 {
				t.Fatalf("decisions = %d, want 1", len(decisions))
			}
			got := decisions[0]
			if got.WorkflowID != "wf-1" || got.Gate != string(tc.gate) || got.GateVersion != tc.version || got.Decision != tc.decision {
				t.Fatalf("decision row: %+v", got)
			}
			if got.Reviewer != "telegram:@paulo" {
				t.Fatalf("decision reviewer = %q", got.Reviewer)
			}
			if tc.action == ActionApprove {
				if got.ReasonCode != nil {
					t.Fatalf("approve ReasonCode = %v, want nil", *got.ReasonCode)
				}
			} else if got.ReasonCode == nil || *got.ReasonCode != db.ReasonOther {
				t.Fatalf("reject ReasonCode = %v, want %q", got.ReasonCode, db.ReasonOther)
			}

			answers, captionEdits, markupEdits := responder.snapshot()
			if len(captionEdits) != 1 || len(answers) != 1 || len(markupEdits) != 0 {
				t.Fatalf("responder: captions=%d answers=%d markups=%d", len(captionEdits), len(answers), len(markupEdits))
			}
			if !strings.Contains(captionEdits[0].caption, tc.ackPrefix) {
				t.Fatalf("caption = %q, want %q", captionEdits[0].caption, tc.ackPrefix)
			}
			if captionEdits[0].markup == nil || len(captionEdits[0].markup.InlineKeyboard) != 0 {
				t.Fatalf("caption markup not cleared: %+v", captionEdits[0].markup)
			}
			if captionEdits[0].chatID != testChatID || captionEdits[0].messageID != 900 {
				t.Fatalf("caption target: chat=%q message=%d", captionEdits[0].chatID, captionEdits[0].messageID)
			}
			if answers[0].callbackQueryID != "cb-4242" || answers[0].showAlert {
				t.Fatalf("answer call: %+v", answers[0])
			}
		})
	}

	t.Run("telegram failures do not roll back dispatch", func(t *testing.T) {
		run := db.Run{WorkflowID: "wf-2", State: db.RunStateAwaitingScriptGate, GateVersion: 1}
		responder := &fakeResponder{
			answerErr:      errors.New("telegram 429"),
			editCaptionErr: errors.New("telegram 429"),
			editMarkupErr:  errors.New("telegram 429"),
		}
		handler, store, signals := setup(run, responder)
		data := sign(CallbackPayload{WorkflowID: "wf-2", Gate: GateScript, GateVersion: 1, Action: ActionApprove})

		rec, resp := postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 901, "Awaiting review", "", data))
		if rec.Code != http.StatusOK || resp.Status != "dispatched" {
			t.Fatalf("reply: code=%d status=%q", rec.Code, resp.Status)
		}
		if getCalls, decisions := store.snapshot(); getCalls != 1 || len(decisions) != 1 {
			t.Fatalf("db calls: getCalls=%d decisions=%d", getCalls, len(decisions))
		}
		if calls := signals.snapshot(); len(calls) != 1 || calls[0].signalName != SignalApproveScript {
			t.Fatalf("signal calls: %+v", calls)
		}
	})
}

// staleNotice builds the expected dashboard-reconciliation notice fragment.
//
// Pre-conditions: state is a db.RunState string; clock matches formatPTClock.
// Post-conditions: the result is a substring of the handler's stale Message.
func staleNotice(state string, clock string) string {
	return "Already resolved via Dashboard (" + state + ") at " + clock
}

// TestWebhookStaleReconciliation proves callbacks for already-resolved gates
// are answered idempotently without touching Temporal or the audit log.
//
// Pre-conditions: doubles are fresh; callback data is signed with
// testWebhookSecret; each subtest pins Now.
// Post-conditions: stale replies return 200 with status "stale", 0 signal
// calls, 0 recorded decisions, and the gate message markup stripped.
func TestWebhookStaleReconciliation(t *testing.T) {
	t.Parallel()

	sign := func(p CallbackPayload) string {
		t.Helper()
		data, err := SignCallbackData(p, testWebhookSecret)
		if err != nil {
			t.Fatalf("SignCallbackData: %v", err)
		}
		return data
	}
	setup := func(run db.Run, now time.Time) (http.Handler, *fakeRunStore, *fakeSignalClient, *fakeResponder) {
		t.Helper()
		store := &fakeRunStore{runs: map[string]db.Run{run.WorkflowID: run}}
		signals, responder := &fakeSignalClient{}, &fakeResponder{}
		handler, err := NewWebhookHandler(WebhookConfig{
			WebhookSecret: testWebhookSecret, AllowedChatID: testChatID,
			Store: store, Signals: signals, Responder: responder,
			Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWebhookHandler: %v", err)
		}
		return handler, store, signals, responder
	}
	assertStale := func(t *testing.T, store *fakeRunStore, signals *fakeSignalClient, want string) {
		t.Helper()
		if calls := signals.snapshot(); len(calls) != 0 {
			t.Fatalf("stale callback dispatched signals: %+v", calls)
		}
		if getCalls, decisions := store.snapshot(); getCalls != 1 || len(decisions) != 0 {
			t.Fatalf("stale callback audited: getCalls=%d decisions=%d", getCalls, len(decisions))
		}
	}

	t.Run("gate_version mismatch", func(t *testing.T) {
		run := db.Run{WorkflowID: "wf-stale-ver", State: db.RunStateAwaitingScriptGate, GateVersion: 2}
		handler, store, signals, responder := setup(run, time.Date(2026, 12, 6, 18, 30, 0, 0, time.UTC))
		data := sign(CallbackPayload{WorkflowID: run.WorkflowID, Gate: GateScript, GateVersion: 1, Action: ActionApprove})
		want := staleNotice("AWAITING_SCRIPT_GATE", "10:30 PT")

		rec, resp := postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 55, "Awaiting review", "", data))
		if rec.Code != http.StatusOK || resp.Status != "stale" || resp.CurrentState != db.RunStateAwaitingScriptGate || !strings.Contains(resp.Message, want) {
			t.Fatalf("stale reply: code=%d status=%q state=%q msg=%q", rec.Code, resp.Status, resp.CurrentState, resp.Message)
		}
		assertStale(t, store, signals, want)
		answers, captionEdits, markupEdits := responder.snapshot()
		if len(markupEdits) != 0 {
			t.Fatalf("caption message must not use EditMessageReplyMarkup: %+v", markupEdits)
		}
		if len(captionEdits) != 1 || !strings.Contains(captionEdits[0].caption, want) {
			t.Fatalf("caption edits = %+v, want one containing %q", captionEdits, want)
		}
		if captionEdits[0].markup == nil || len(captionEdits[0].markup.InlineKeyboard) != 0 {
			t.Fatalf("caption markup not stripped: %+v", captionEdits[0].markup)
		}
		if len(answers) != 1 || answers[0].callbackQueryID != "cb-4242" {
			t.Fatalf("answer calls = %+v, want one toast", answers)
		}
	})

	t.Run("state mismatch uses CompletedAt", func(t *testing.T) {
		completed := time.Date(2026, 12, 6, 17, 15, 0, 0, time.UTC)
		run := db.Run{WorkflowID: "wf-stale-state", State: db.RunStatePublished, GateVersion: 1, CompletedAt: &completed}
		handler, store, signals, responder := setup(run, time.Date(2026, 12, 6, 18, 30, 0, 0, time.UTC))
		data := sign(CallbackPayload{WorkflowID: run.WorkflowID, Gate: GateFinal, GateVersion: 1, Action: ActionApprove})
		want := staleNotice("PUBLISHED", "09:15 PT")

		rec, resp := postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 56, "Awaiting review", "", data))
		if rec.Code != http.StatusOK || resp.Status != "stale" || !strings.Contains(resp.Message, want) {
			t.Fatalf("stale reply: code=%d status=%q msg=%q", rec.Code, resp.Status, resp.Message)
		}
		assertStale(t, store, signals, want)
		if _, captionEdits, _ := responder.snapshot(); len(captionEdits) != 1 {
			t.Fatalf("caption edits = %+v, want exactly one", captionEdits)
		}
	})

	t.Run("text-only message calls EditMessageReplyMarkup", func(t *testing.T) {
		run := db.Run{WorkflowID: "wf-stale-state", State: db.RunStatePublished, GateVersion: 1}
		handler, store, signals, responder := setup(run, time.Date(2026, 12, 6, 18, 30, 0, 0, time.UTC))
		data := sign(CallbackPayload{WorkflowID: run.WorkflowID, Gate: GateFinal, GateVersion: 1, Action: ActionApprove})

		rec, resp := postWebhook(t, handler, http.MethodPost, testWebhookSecret, makeCallbackUpdate(testChatIDNumeric, 55, "", "old text message", data))
		if rec.Code != http.StatusOK || resp.Status != "stale" {
			t.Fatalf("stale reply: code=%d status=%q", rec.Code, resp.Status)
		}
		assertStale(t, store, signals, "")
		_, captionEdits, markupEdits := responder.snapshot()
		if len(captionEdits) != 0 {
			t.Fatalf("text message must not edit caption: %+v", captionEdits)
		}
		if len(markupEdits) != 1 || markupEdits[0].messageID != 55 || markupEdits[0].markup == nil || len(markupEdits[0].markup.InlineKeyboard) != 0 {
			t.Fatalf("markup edits = %+v, want one stripped markup", markupEdits)
		}
	})
}

// TestWebhookErrorPathsAndConcurrency covers store and signal failure modes
// and races the Telegram client against the handler under -race.
//
// Pre-conditions: doubles inject the documented errors; no live Telegram or
// Temporal endpoint is contacted.
// Post-conditions: each failure maps to its documented HTTP status with no
// side effects past the failure point, and concurrent traffic stays clean.
func TestWebhookErrorPathsAndConcurrency(t *testing.T) {
	t.Parallel()

	sign := func(p CallbackPayload) string {
		t.Helper()
		data, err := SignCallbackData(p, testWebhookSecret)
		if err != nil {
			t.Fatalf("SignCallbackData: %v", err)
		}
		return data
	}
	setup := func(store *fakeRunStore, signals *fakeSignalClient, responder *fakeResponder) http.Handler {
		t.Helper()
		handler, err := NewWebhookHandler(WebhookConfig{
			WebhookSecret: testWebhookSecret, AllowedChatID: testChatID,
			Store: store, Signals: signals, Responder: responder,
			Now: func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		})
		if err != nil {
			t.Fatalf("NewWebhookHandler: %v", err)
		}
		return handler
	}
	bodyFor := func(t *testing.T, workflowID string, gate Gate) []byte {
		t.Helper()
		data := sign(CallbackPayload{WorkflowID: workflowID, Gate: gate, GateVersion: 1, Action: ActionApprove})
		return makeCallbackUpdate(testChatIDNumeric, 910, "Awaiting review", "", data)
	}

	t.Run("db.ErrNotFound", func(t *testing.T) {
		store := &fakeRunStore{runs: map[string]db.Run{}}
		signals, responder := &fakeSignalClient{}, &fakeResponder{}
		rec, resp := postWebhook(t, setup(store, signals, responder), http.MethodPost, testWebhookSecret, bodyFor(t, "wf-missing", GateScript))
		if rec.Code != http.StatusOK || resp.Status != "not_found" {
			t.Fatalf("not_found reply: code=%d status=%q", rec.Code, resp.Status)
		}
		if calls := signals.snapshot(); len(calls) != 0 {
			t.Fatalf("missing run dispatched signals: %+v", calls)
		}
		if answers, _, _ := responder.snapshot(); len(answers) != 1 {
			t.Fatalf("answer calls = %+v, want one toast", answers)
		}
	})

	t.Run("DB unavailable", func(t *testing.T) {
		store := &fakeRunStore{runs: map[string]db.Run{}, getErr: errors.New("pg down")}
		signals, responder := &fakeSignalClient{}, &fakeResponder{}
		rec, _ := postWebhook(t, setup(store, signals, responder), http.MethodPost, testWebhookSecret, bodyFor(t, "wf-down", GateScript))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("unavailable reply: code=%d, want 503", rec.Code)
		}
		if calls := signals.snapshot(); len(calls) != 0 {
			t.Fatalf("unavailable db dispatched signals: %+v", calls)
		}
	})

	t.Run("SignalWorkflow failure skips RecordReviewDecision", func(t *testing.T) {
		run := db.Run{WorkflowID: "wf-sig-fail", State: db.RunStateAwaitingScriptGate, GateVersion: 1}
		store := &fakeRunStore{runs: map[string]db.Run{run.WorkflowID: run}}
		signals, responder := &fakeSignalClient{err: errors.New("temporal unavailable")}, &fakeResponder{}
		rec, resp := postWebhook(t, setup(store, signals, responder), http.MethodPost, testWebhookSecret, bodyFor(t, run.WorkflowID, GateScript))
		if rec.Code != http.StatusBadGateway || resp.Status != "signal_failed" {
			t.Fatalf("signal_failed reply: code=%d status=%q", rec.Code, resp.Status)
		}
		if getCalls, decisions := store.snapshot(); getCalls != 1 || len(decisions) != 0 {
			t.Fatalf("audit written after signal failure: getCalls=%d decisions=%d", getCalls, len(decisions))
		}
		if answers, _, _ := responder.snapshot(); len(answers) != 1 || !answers[0].showAlert {
			t.Fatalf("answer calls = %+v, want one alert toast", answers)
		}
	})

	t.Run("concurrent SendReviewCard and WebhookHandler", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":4242}}`)
		}))
		defer srv.Close()

		run := db.Run{WorkflowID: "wf-race", State: db.RunStateAwaitingScriptGate, GateVersion: 1}
		store := &fakeRunStore{runs: map[string]db.Run{run.WorkflowID: run}}
		signals, responder := &fakeSignalClient{}, &fakeResponder{}
		handler := setup(store, signals, responder)
		body := bodyFor(t, run.WorkflowID, GateScript)

		client := newTestClient(t, srv.URL)
		card := testCard(makeTestPNG(64))
		const workers = 12
		failures := make(chan string, workers)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						failures <- "panic in worker"
					}
				}()
				if i%2 == 0 {
					if _, err := client.SendReviewCard(context.Background(), card); err != nil {
						failures <- "SendReviewCard failed"
					}
					return
				}
				req := httptest.NewRequest(http.MethodPost, "/webhook/telegram", bytes.NewReader(body))
				req.Header.Set(TelegramSecretHeader, testWebhookSecret)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				var resp WebhookResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
					failures <- "reply not decodable"
					return
				}
				if rec.Code != http.StatusOK || resp.Status != "dispatched" {
					failures <- "webhook reply rejected"
				}
			}(i)
		}
		wg.Wait()
		close(failures)
		for msg := range failures {
			t.Fatal(msg)
		}
		if getCalls, decisions := store.snapshot(); getCalls != workers/2 || len(decisions) != workers/2 {
			t.Fatalf("concurrent db calls: getCalls=%d decisions=%d", getCalls, len(decisions))
		}
		if calls := signals.snapshot(); len(calls) != workers/2 {
			t.Fatalf("concurrent signal calls = %d, want %d", len(calls), workers/2)
		}
	})
}

// TestScheduledWorkflowIDWithColons verifies Temporal Schedule workflow IDs
// containing RFC3339 colons across BuildReviewDeepLink, SignCallbackData and
// VerifyCallbackData, plus malformed callback rejections.
//
// Pre-conditions: testWebhookSecret satisfies MinWebhookSecretLen.
// Post-conditions: colon-bearing workflow IDs escape cleanly in deep links,
// round-trip through SignCallbackData/VerifyCallbackData when within
// MaxCallbackDataBytes, and malformed or whitespace-bearing inputs fail with
// the documented sentinels.
func TestScheduledWorkflowIDWithColons(t *testing.T) {
	t.Parallel()

	const fullScheduledID = "produce-short-celebrity-run-2026-12-20T06:00:00Z"
	link, err := BuildReviewDeepLink(DefaultDashboardBaseURL, fullScheduledID, GateScript)
	if err != nil {
		t.Fatalf("BuildReviewDeepLink(scheduled id): %v", err)
	}
	if !strings.HasPrefix(link, "https://shorts.paulojauregui.com/review/") || !strings.HasSuffix(link, "?gate=script&src=tg") {
		t.Fatalf("scheduled deep link = %q, unexpected shape", link)
	}
	if !strings.Contains(link, "2026-12-20T06") {
		t.Fatalf("scheduled deep link = %q, missing timestamp", link)
	}

	// Overlong colon-bearing ID must fail on length (ErrCallbackTooLong), not
	// validWorkflowID (ErrInvalidInput).
	if _, err := SignCallbackData(CallbackPayload{
		WorkflowID: fullScheduledID, Gate: GateScript, GateVersion: 1, Action: ActionApprove,
	}, testWebhookSecret); !errors.Is(err, ErrCallbackTooLong) {
		t.Fatalf("SignCallbackData(overlong scheduled id) err = %v, want ErrCallbackTooLong", err)
	}

	// Colon-bearing scheduled IDs within MaxCallbackDataBytes round-trip cleanly.
	for _, wfID := range []string{
		"short-celeb-2026-12-20T06:00:00Z",
		"run:2026-12-20T06:00:00Z",
		"a:b:c:d",
	} {
		for _, action := range []CallbackAction{ActionApprove, ActionReject} {
			for _, gate := range []Gate{GateScript, GateFinal} {
				want := CallbackPayload{
					WorkflowID:  wfID,
					Gate:        gate,
					GateVersion: 2,
					Action:      action,
				}
				token, err := SignCallbackData(want, testWebhookSecret)
				if err != nil {
					t.Fatalf("SignCallbackData(%q/%s/%s): %v", wfID, action, gate, err)
				}
				got, err := VerifyCallbackData(token, testWebhookSecret)
				if err != nil {
					t.Fatalf("VerifyCallbackData(%q/%s/%s): %v", wfID, action, gate, err)
				}
				if got != want {
					t.Fatalf("round-trip = %+v, want %+v", got, want)
				}
			}
		}
	}

	// Negative tests: malformed callback strings and forbidden workflow ID runes.
	for _, badCB := range []string{
		"",
		"nocolons",
		"only:one",
		":wf:sig",
		"as1::sig",
		"as1:wf:",
		"as1:wf with space:0123456789abcdef",
		"as1:wf\t:0123456789abcdef",
		"as1:wf\x7f:0123456789abcdef",
		"as1:wf\u00a0:0123456789abcdef",
		"as1:wf\u2028:0123456789abcdef",
	} {
		if _, err := VerifyCallbackData(badCB, testWebhookSecret); !errors.Is(err, ErrInvalidCallbackData) {
			t.Fatalf("VerifyCallbackData(%q) err = %v, want ErrInvalidCallbackData", badCB, err)
		}
	}

	for _, badID := range []string{
		"",
		"bad space",
		"bad\ttab",
		"bad\nline",
		"bad\x00nul",
		"bad\x7fdel",
		"bad\u00a0nbsp",
		"bad\u2028lsep",
		"bad\u2029psep",
	} {
		if _, err := BuildReviewDeepLink(DefaultDashboardBaseURL, badID, GateScript); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("BuildReviewDeepLink(%q) err = %v, want ErrInvalidInput", badID, err)
		}
	}
}
