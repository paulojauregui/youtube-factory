package notify

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// NoopNotifier satisfies workflows.ReviewNotifier when Telegram integration is
// disabled, computing deterministic Web Dashboard review deep links without
// performing outbound Telegram Bot API requests.
//
// Pre-conditions: construct via NewNoopNotifier with a valid HTTP/HTTPS dashboard URL.
// Post-conditions: all methods are concurrency-safe and return MessageID 0 with
// the canonical dashboard DeepLink.
type NoopNotifier struct {
	dashboardBaseURL string
}

// NewNoopNotifier constructs a Dashboard-Only review notifier.
//
// Pre-conditions: dashboardBaseURL is a valid absolute HTTP or HTTPS URL (or
// empty to use DefaultDashboardBaseURL).
// Post-conditions: returns a non-nil *NoopNotifier or an ErrInvalidConfig error.
func NewNoopNotifier(dashboardBaseURL string) (*NoopNotifier, error) {
	base := strings.TrimSpace(dashboardBaseURL)
	if base == "" {
		base = DefaultDashboardBaseURL
	}
	if _, err := BuildReviewDeepLink(base, "probe", GateScript); err != nil {
		return nil, fmt.Errorf("%w: dashboard base url: %v", ErrInvalidConfig, err)
	}
	return &NoopNotifier{dashboardBaseURL: base}, nil
}

// SendReviewCard validates the gate/workflow link parameters and returns the
// Web Dashboard DeepLink without sending a Telegram message.
//
// Pre-conditions: ctx and n are non-nil; card.WorkflowID is non-blank and card.Gate is valid.
// Post-conditions: returns SentMessage{MessageID: 0, ChatID: "", DeepLink: url} on success.
func (n *NoopNotifier) SendReviewCard(ctx context.Context, card ReviewCard) (SentMessage, error) {
	if n == nil {
		return SentMessage{}, fmt.Errorf("%w: nil noop notifier", ErrInvalidConfig)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SentMessage{}, err
		}
	}
	if !card.Gate.Valid() {
		return SentMessage{}, fmt.Errorf("%w: gate=%q", ErrInvalidInput, card.Gate)
	}
	deepLink, err := BuildReviewDeepLink(n.dashboardBaseURL, card.WorkflowID, card.Gate)
	if err != nil {
		return SentMessage{}, err
	}
	return SentMessage{MessageID: 0, ChatID: "", DeepLink: deepLink}, nil
}

// SendReviewCardFromS3 delegates to SendReviewCard without downloading the
// contact sheet from S3 when Telegram delivery is disabled.
//
// Pre-conditions: same as SendReviewCard.
// Post-conditions: returns SentMessage with canonical dashboard DeepLink and zero S3 reads.
func (n *NoopNotifier) SendReviewCardFromS3(ctx context.Context, _ ObjectStore, card ReviewCard, _ string) (SentMessage, error) {
	return n.SendReviewCard(ctx, card)
}

// NewDisabledWebhookHandler returns a fail-closed HTTP handler for
// /webhooks/telegram when Telegram integration is unconfigured.
//
// Pre-conditions: none.
// Post-conditions: every request receives 404 Not Found with a plain-text notice.
func NewDisabledWebhookHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("telegram webhook disabled\n"))
	})
}
