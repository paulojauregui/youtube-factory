package workflows

import (
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
)

// =============================================================================
// M18 Pass 2D - quota and OAuth resilience tests for ProduceShortWorkflow.
//
// Reuses the permanent harness from produce_short_test.go (newTestHarness,
// registerDefaultHappyMocks, newTestInput, queryStatus, anyArgs, record) and the
// helpers in produce_short_gates_test.go (completedOutput). No harness or fake is
// redeclared. Every custom h.Env.OnActivity override is registered BEFORE
// registerDefaultHappyMocks so testify matches the specific expectation first.
// =============================================================================

// TestProduceShort_ApprovePublishStops7DayTimerAndDefersOnQuota asserts that an
// ApprovePublishSignal cancels the 168h final-review expiry timer and that a
// quota-blocked run parks in QUOTA_DEFERRED until the dispatcher opens a slot.
//
// Pre-conditions: the first CheckQuotaActivity call must report Allowed=false with
// a next dispatcher window, the second call is served by the happy mocks; the
// script approval, video window and publish approvals are delivered at 1m, 2m
// and 3m under the gate_script_and_final policy.
// Post-conditions: the workflow is still alive and QUOTA_DEFERRED at 240h (10 days,
// beyond the 168h gate TTL, proving the timer was cancelled), and the quota slot
// signal drives the run to RunStatePublished with the mocked YouTube id and a
// single upload call.
func TestProduceShort_ApprovePublishStops7DayTimerAndDefersOnQuota(t *testing.T) {
	h := newTestHarness(t)

	h.Env.OnActivity(h.CPU.CheckQuotaActivity, anyArgs()...).
		Return(CheckQuotaOutput{
			Allowed: false,
			Status: youtube.QuotaStatus{
				DailyLimit:             10000,
				UnitsRemaining:         500,
				NextDispatcherWindowPT: time.Date(2026, 12, 8, 8, 5, 0, 0, time.UTC),
			},
		}, nil).Once()

	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalApproveScript, ApproveScriptSignalPayload{
			Reviewer: "paulo", Gate: notify.GateScript, GateVersion: 1, Source: "web",
		})
	}, 1*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 2*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalApprovePublish, ApprovePublishSignalPayload{
			Reviewer: "paulo", Gate: notify.GateFinal, GateVersion: 1, Source: "web",
		})
	}, 3*time.Minute)

	// 10 days after start: the 7d final-review timer must already be cancelled, so
	// the run is still waiting on quota instead of having expired and archived.
	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateQuotaDeferred, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalDispatchQuotaSlot, DispatchQuotaSlotSignalPayload{
			DispatcherWorkflowID: "disp-1", DispatchedAt: h.Env.Now(),
		})
	}, 240*time.Hour)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

	out := completedOutput(t, h)
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "yt-vid-123", out.YTVideoID)
	require.Len(t, h.UploadCalls, 1)
}

// TestProduceShort_Upload403QuotaExceededDefersAndResumes asserts that a
// non-retryable 403 quotaExceeded upload failure parks the run in QUOTA_DEFERRED
// and that a later dispatcher slot resumes it to publication.
//
// Pre-conditions: the first UploadYouTubeActivity call must fail with a
// non-retryable ErrTypeQuotaExceeded application error, the retry served by the
// happy mocks must succeed; the run uses the auto_render policy with the GPU video
// window released at 1m.
// Post-conditions: the run is QUOTA_DEFERRED at 10m, and the SignalDispatchQuotaSlot
// delivery drives it to RunStatePublished with the mocked YouTube id.
func TestProduceShort_Upload403QuotaExceededDefersAndResumes(t *testing.T) {
	h := newTestHarness(t)

	h.Env.OnActivity(h.CPU.UploadYouTubeActivity, anyArgs()...).
		Return(UploadYouTubeOutput{}, temporal.NewNonRetryableApplicationError("403 quotaExceeded", ErrTypeQuotaExceeded, nil)).Once()

	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateQuotaDeferred, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalDispatchQuotaSlot, DispatchQuotaSlotSignalPayload{
			DispatcherWorkflowID: "disp-1", DispatchedAt: h.Env.Now(),
		})
	}, 10*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))

	out := completedOutput(t, h)
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "yt-vid-123", out.YTVideoID)
}

// TestProduceShort_UploadOAuthExpiredAwaitsRestore asserts that a non-retryable
// invalid_grant upload failure parks the run until an operator restores the
// channel OAuth credentials.
//
// Pre-conditions: the first UploadYouTubeActivity call must fail with a
// non-retryable ErrTypeOAuthExpired application error, the retry served by the
// happy mocks must succeed; the run uses the auto_render policy with the GPU video
// window released at 1m.
// Post-conditions: the SignalOAuthRestored delivery at 10m releases the parked run,
// which then publishes with the mocked YouTube id.
func TestProduceShort_UploadOAuthExpiredAwaitsRestore(t *testing.T) {
	h := newTestHarness(t)

	h.Env.OnActivity(h.CPU.UploadYouTubeActivity, anyArgs()...).
		Return(UploadYouTubeOutput{}, temporal.NewNonRetryableApplicationError("invalid_grant", ErrTypeOAuthExpired, nil)).Once()

	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalOAuthRestored, OAuthRestoredSignalPayload{
			ChannelID: 1, RestoredBy: "paulo", RestoredAt: h.Env.Now(),
		})
	}, 10*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))

	out := completedOutput(t, h)
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "yt-vid-123", out.YTVideoID)
}
