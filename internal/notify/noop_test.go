package notify

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestNoopNotifierAndDisabledWebhook verifies Dashboard-Only review link
// generation and fail-closed 404 behaviour on the disabled webhook route.
//
// Pre-conditions: none.
// Post-conditions: valid workflow cards produce canonical dashboard deep links
// with MessageID 0; invalid URLs/gates fail closed; disabled webhook returns 404.
func TestNoopNotifierAndDisabledWebhook(t *testing.T) {
	t.Parallel()

	if _, err := NewNoopNotifier("://bad-url"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewNoopNotifier(bad url) err = %v, want ErrInvalidConfig", err)
	}

	n, err := NewNoopNotifier("https://shorts.paulojauregui.com")
	if err != nil {
		t.Fatalf("NewNoopNotifier: %v", err)
	}

	sent, err := n.SendReviewCardFromS3(context.Background(), nil, ReviewCard{
		WorkflowID:  "wf-test-42",
		ChannelSlug: "tech-news",
		Title:       "Test Short",
		Gate:        GateFinal,
		GateVersion: 1,
	}, "runs/wf-test-42/contact_sheet.png")
	if err != nil {
		t.Fatalf("SendReviewCardFromS3: %v", err)
	}
	if sent.MessageID != 0 || sent.ChatID != "" || !strings.Contains(sent.DeepLink, "wf-test-42") {
		t.Fatalf("unexpected SentMessage: %+v", sent)
	}

	h := NewDisabledWebhookHandler()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/webhooks/telegram", strings.NewReader("{}"))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled webhook status = %d, want 404", rec.Code)
	}
}
