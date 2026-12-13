package workflows

import (
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/stretchr/testify/require"
)

// =============================================================================
// M18 Pass 2C - gate interaction tests for ProduceShortWorkflow.
//
// Reuses the permanent harness from produce_short_test.go (newTestHarness,
// registerDefaultHappyMocks, newTestInput, queryStatus, anyArgs, record) and the
// signal/activity types from activities.go. No harness or fake is redeclared.
// Any custom h.Env.OnActivity override must be registered BEFORE
// registerDefaultHappyMocks so testify matches the specific expectation first.
// =============================================================================

// completedOutput asserts the workflow finished cleanly and decodes its result.
//
// Pre-conditions: h.Env must have executed ProduceShortWorkflow already.
// Post-conditions: fails t unless the run completed without error and the result
// decodes; returns the decoded ProduceShortOutput.
func completedOutput(t *testing.T, h *testWorkflowHarness) ProduceShortOutput {
	t.Helper()

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	return out
}

// queueScriptApprovalAndWindow registers the two callbacks that clear the script
// gate and release the GPU video window at 1m and 2m.
//
// Pre-conditions: h must come from newTestHarness and no callback may be scheduled
// at those offsets yet.
// Post-conditions: the run advances to READY_FOR_VIDEO_WINDOW and then into the
// video window once the workflow body consumes both signals.
func queueScriptApprovalAndWindow(h *testWorkflowHarness) {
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
}

// queueRegen registers a RegenerateSceneSignal delivery at the given offset.
//
// Pre-conditions: payload must satisfy the workflow-side scope and scene checks.
// Post-conditions: the signal is delivered exactly once at the scheduled offset.
func queueRegen(h *testWorkflowHarness, at time.Duration, payload RegenerateSceneSignalPayload) {
	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalRegenerateScene, payload)
	}, at)
}

// splitExpiryWarnings partitions review notifications into the initial card and the
// pre-expiry warning cards.
//
// Pre-conditions: calls must come from testWorkflowHarness.notifyCalls.
// Post-conditions: initial + warnings equals len(calls), and both counts are
// non-negative. The function is pure.
func splitExpiryWarnings(calls []NotifyReviewInput) (initial int, warnings int) {
	for _, c := range calls {
		if c.IsExpiryWarning {
			warnings++
			continue
		}
		initial++
	}
	return initial, warnings
}

// TestProduceShort_ScriptGate_RegenKeyframeOnlyAndReject exercises the script gate
// partial-regeneration path and the reviewer rejection path.
//
// Pre-conditions: the default happy mocks satisfy every stage of the pipeline.
// Post-conditions: the keyframe-only regeneration bumps only the keyframe version
// and still publishes; the rejection stops the run before any render or composite
// activity runs.
func TestProduceShort_ScriptGate_RegenKeyframeOnlyAndReject(t *testing.T) {
	t.Run("RegenKeyframeOnly_ThenApprove", func(t *testing.T) {
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		h.Env.RegisterDelayedCallback(func() {
			require.Equal(t, db.RunStateAwaitingScriptGate, queryStatus(t, h.Env).State)
			h.Env.SignalWorkflow(SignalRegenerateScene, RegenerateSceneSignalPayload{
				SceneNumber:    2,
				Scope:          RegenScopeKeyframeOnly,
				PromptOverride: "sharper portrait",
				Reviewer:       "paulo",
				GateVersion:    1,
			})
		}, 1*time.Minute)

		h.Env.RegisterDelayedCallback(func() {
			snap := queryStatus(t, h.Env)
			require.Equal(t, db.RunStateAwaitingScriptGate, snap.State)
			require.Equal(t, 2, snap.GateVersion)
			require.Equal(t, 2, snap.ActiveSceneVersions[2].KeyframeVersion)
			require.GreaterOrEqual(t, len(h.notifyCalls(notify.GateScript)), 2)

			h.Env.SignalWorkflow(SignalApproveScript, ApproveScriptSignalPayload{
				Reviewer: "paulo", Gate: notify.GateScript, GateVersion: 2, Source: "web",
			})
		}, 2*time.Minute)

		h.Env.RegisterDelayedCallback(func() {
			h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
				BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
			})
		}, 3*time.Minute)

		h.Env.RegisterDelayedCallback(func() {
			h.Env.SignalWorkflow(SignalApprovePublish, ApprovePublishSignalPayload{
				Reviewer: "paulo", Gate: notify.GateFinal, GateVersion: 2, Source: "web",
			})
		}, 4*time.Minute)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

		out := completedOutput(t, h)
		require.Equal(t, db.RunStatePublished, out.FinalState)
	})

	t.Run("RejectAtScriptGate_ZeroVideoRendered", func(t *testing.T) {
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		h.Env.RegisterDelayedCallback(func() {
			require.Equal(t, db.RunStateAwaitingScriptGate, queryStatus(t, h.Env).State)
			h.Env.SignalWorkflow(SignalRejectShort, RejectShortSignalPayload{
				Reviewer:    "paulo",
				Gate:        notify.GateScript,
				GateVersion: 1,
				ReasonCode:  db.ReasonLowHook,
				Notes:       "weak hook",
			})
		}, 1*time.Minute)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

		out := completedOutput(t, h)
		require.Equal(t, db.RunStateRejected, out.FinalState)
		require.Len(t, h.RenderCalls, 0)
		require.Len(t, h.CompositeCalls, 0)
	})
}

// TestProduceShort_ScriptGate_WarningAndTimeout covers the gate TTL timer branch:
// the T-4h expiry warning card, the expire-and-archive terminal state and the
// auto-advance fallback.
//
// Pre-conditions: newTestChannel sets ScriptGateTimeoutHours to 24, so the warning
// fires at 20h and the deadline at 24h.
// Post-conditions: expire-and-archive ends in EXPIRED_UNREVIEWED with no renders
// and both script cards delivered; auto-advance reaches Published once the video
// window opens after the timeout.
func TestProduceShort_ScriptGate_WarningAndTimeout(t *testing.T) {
	t.Run("TMinus4hWarning_ThenExpireAndArchive", func(t *testing.T) {
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

		out := completedOutput(t, h)
		require.Equal(t, db.RunStateExpiredUnreviewed, out.FinalState)
		require.Len(t, h.RenderCalls, 0)

		initial, warnings := splitExpiryWarnings(h.notifyCalls(notify.GateScript))
		require.Equal(t, 1, initial, "exactly one initial script review card")
		require.Equal(t, 1, warnings, "exactly one T-4h expiry warning card")
	})

	t.Run("AutoAdvanceOnTimeout", func(t *testing.T) {
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		h.Env.RegisterDelayedCallback(func() {
			h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
				BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
			})
		}, 25*time.Hour)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScript, config.TimeoutActionAutoAdvance))

		out := completedOutput(t, h)
		require.Equal(t, db.RunStatePublished, out.FinalState)
		require.Len(t, h.RenderCalls, 5)
	})
}

// TestProduceShort_FinalReview_SwapStockAndReburnSubtitles asserts the cheapest
// final-review remediation ladder: a stock swap plus a subtitle reburn must not
// re-render a single GPU scene.
//
// Pre-conditions: the script gate and video window are cleared at 1m and 2m, and
// scene 2 already composited from the A14B tier.
// Post-conditions: scene 2 switches to the stock tier at gate version 2, one
// reburn and three composites run (initial, swap_stock, reburn), the render count
// stays at five and the run publishes at gate version 3.
func TestProduceShort_FinalReview_SwapStockAndReburnSubtitles(t *testing.T) {
	h := newTestHarness(t)
	registerDefaultHappyMocks(h)

	queueScriptApprovalAndWindow(h)
	queueRegen(h, 3*time.Minute, RegenerateSceneSignalPayload{
		SceneNumber:         2,
		Scope:               RegenScopeSwapStock,
		StockCandidateIndex: 1,
		Reviewer:            "paulo",
		GateVersion:         1,
	})

	h.Env.RegisterDelayedCallback(func() {
		snap := queryStatus(t, h.Env)
		require.Equal(t, db.RunStateAwaitingFinalReview, snap.State)
		require.Equal(t, 2, snap.GateVersion)
		require.Equal(t, VideoModelTierStock, snap.ActiveSceneVersions[2].SourceTier)

		h.Env.SignalWorkflow(SignalReburnSubtitles, ReburnSubtitlesSignalPayload{
			UpdatedSubtitlesASS: "[Script Info]\nPlayResX: 1080\nPlayResY: 1920\n",
			Reviewer:            "paulo",
			GateVersion:         2,
		})
	}, 4*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		snap := queryStatus(t, h.Env)
		require.Equal(t, db.RunStateAwaitingFinalReview, snap.State)
		require.Equal(t, 3, snap.GateVersion)
		require.Len(t, h.ReburnCalls, 1)
		require.Len(t, h.CompositeCalls, 3)
		require.Len(t, h.RenderCalls, 5)

		h.Env.SignalWorkflow(SignalApprovePublish, ApprovePublishSignalPayload{
			Reviewer: "paulo", Gate: notify.GateFinal, GateVersion: 3, Source: "web",
		})
	}, 5*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

	out := completedOutput(t, h)
	require.Equal(t, db.RunStatePublished, out.FinalState)
}

// TestProduceShort_FinalReview_RegenClipOnlyAndKeyframeAndClip covers the two clip
// regeneration scopes, each of which must bounce the run back through the GPU video
// window for exactly one extra render.
//
// Pre-conditions: the script gate and video window are cleared at 1m and 2m and the
// first pass renders five scenes with one composite.
// Post-conditions: the run returns to READY_FOR_VIDEO_WINDOW while the scene is
// regenerated, publishes at gate version 2, and costs exactly one extra render
// (six total) plus one extra composite (two total).
func TestProduceShort_FinalReview_RegenClipOnlyAndKeyframeAndClip(t *testing.T) {
	t.Run("ClipOnly", func(t *testing.T) {
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		queueScriptApprovalAndWindow(h)
		queueRegen(h, 3*time.Minute, RegenerateSceneSignalPayload{
			SceneNumber: 1,
			Scope:       RegenScopeClipOnly,
			Reviewer:    "paulo",
			GateVersion: 1,
		})

		h.Env.RegisterDelayedCallback(func() {
			require.Equal(t, db.RunStateReadyForVideoWindow, queryStatus(t, h.Env).State)
			h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
				BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
			})
		}, 4*time.Minute)

		h.Env.RegisterDelayedCallback(func() {
			snap := queryStatus(t, h.Env)
			require.Equal(t, db.RunStateAwaitingFinalReview, snap.State)
			require.Equal(t, 2, snap.GateVersion)
			require.Len(t, h.RenderCalls, 6)
			require.Len(t, h.CompositeCalls, 2)

			h.Env.SignalWorkflow(SignalApprovePublish, ApprovePublishSignalPayload{
				Reviewer: "paulo", Gate: notify.GateFinal, GateVersion: 2, Source: "web",
			})
		}, 5*time.Minute)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

		out := completedOutput(t, h)
		require.Equal(t, db.RunStatePublished, out.FinalState)
	})

	t.Run("KeyframeAndClip", func(t *testing.T) {
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		queueScriptApprovalAndWindow(h)
		queueRegen(h, 3*time.Minute, RegenerateSceneSignalPayload{
			SceneNumber: 4,
			Scope:       RegenScopeKeyframeAndClip,
			Reviewer:    "paulo",
			GateVersion: 1,
		})

		h.Env.RegisterDelayedCallback(func() {
			require.Equal(t, db.RunStateReadyForVideoWindow, queryStatus(t, h.Env).State)
			h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
				BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
			})
		}, 4*time.Minute)

		h.Env.RegisterDelayedCallback(func() {
			snap := queryStatus(t, h.Env)
			require.Equal(t, db.RunStateAwaitingFinalReview, snap.State)
			require.Equal(t, 2, snap.GateVersion)
			require.Equal(t, 2, snap.ActiveSceneVersions[4].KeyframeVersion)
			require.Equal(t, 2, snap.ActiveSceneVersions[4].ClipVersion)
			require.Len(t, h.RenderCalls, 6)
			require.Len(t, h.CompositeCalls, 2)

			h.Env.SignalWorkflow(SignalApprovePublish, ApprovePublishSignalPayload{
				Reviewer: "paulo", Gate: notify.GateFinal, GateVersion: 2, Source: "web",
			})
		}, 5*time.Minute)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

		out := completedOutput(t, h)
		require.Equal(t, db.RunStatePublished, out.FinalState)
	})
}

// TestProduceShort_FinalReview_MarkManuallyUploaded asserts the manual publish
// escape hatch records the reviewer supplied video id without touching the YouTube
// upload path.
//
// Pre-conditions: the script gate and video window are cleared at 1m and 2m.
// Post-conditions: the run ends in PUBLISHED_MANUAL carrying manual-yt-999 and the
// upload activity never runs.
func TestProduceShort_FinalReview_MarkManuallyUploaded(t *testing.T) {
	h := newTestHarness(t)
	registerDefaultHappyMocks(h)

	queueScriptApprovalAndWindow(h)

	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateAwaitingFinalReview, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalMarkManuallyUploaded, MarkManuallyUploadedSignalPayload{
			VideoID:     "manual-yt-999",
			Reviewer:    "paulo",
			GateVersion: 1,
		})
	}, 3*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

	out := completedOutput(t, h)
	require.Equal(t, db.RunStatePublishedManual, out.FinalState)
	require.Equal(t, "manual-yt-999", out.YTVideoID)
	require.Len(t, h.UploadCalls, 0)
}

// TestProduceShort_FinalReview_RejectShort asserts a final-review rejection stops
// the run before any upload is attempted.
//
// Pre-conditions: the script gate and video window are cleared at 1m and 2m.
// Post-conditions: the run ends in REJECTED and the upload activity never runs.
func TestProduceShort_FinalReview_RejectShort(t *testing.T) {
	h := newTestHarness(t)
	registerDefaultHappyMocks(h)

	queueScriptApprovalAndWindow(h)

	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateAwaitingFinalReview, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalRejectShort, RejectShortSignalPayload{
			Reviewer:    "paulo",
			Gate:        notify.GateFinal,
			GateVersion: 1,
			ReasonCode:  db.ReasonVisualArtifact,
			Notes:       "artifact on scene 3",
		})
	}, 3*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

	out := completedOutput(t, h)
	require.Equal(t, db.RunStateRejected, out.FinalState)
	require.Len(t, h.UploadCalls, 0)
}
