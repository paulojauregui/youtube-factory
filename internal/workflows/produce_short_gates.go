package workflows

import (
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
)

// notifyGate pushes the current gate state to the Telegram reviewer.
//
// Pre-conditions: ctx is a live workflow context; gate is a known notify.Gate;
// r.script/r.topic, r.wfID, r.gateVersion, r.provenance, r.degradedNotes and
// r.contactSheetKey are already populated by the preceding stage.
//
// Post-conditions: on success exactly one NotifyReviewActivity call has been
// delivered and r.expiresAt is untouched. Failures are returned so the caller
// can decide whether the gate may continue.
func (r *shortRunner) notifyGate(ctx workflow.Context, gate notify.Gate, isWarning bool) error {
	title := r.script.Title
	if title == "" {
		title = r.topic.Title
	}
	var exp time.Time
	if r.expiresAt != nil {
		exp = *r.expiresAt
	}
	var out NotifyReviewOutput
	in := NotifyReviewInput{WorkflowID: r.wfID, ChannelSlug: r.in.Channel.Slug, Title: title,
		Gate: gate, GateVersion: r.gateVersion, RenderProvenance: r.provenance,
		DegradedReason: strings.Join(r.degradedNotes, "; "), ExpiresAt: exp,
		IsExpiryWarning: isWarning, ContactSheetS3Key: r.contactSheetKey}
	return workflow.ExecuteActivity(r.cpuCtx(ctx, 30*time.Second, 0, 3), cpuActs.NotifyReviewActivity, in).Get(ctx, &out)
}

// runScriptGate parks the run in AWAITING_SCRIPT_GATE until the reviewer
// approves, asks for a keyframe regeneration, or rejects the short.
//
// Pre-conditions: the script stage completed; ctx is the parent workflow
// context; r.scenes holds every planned scene.
//
// Post-conditions: terminal is true only when the run ended (REJECTED or
// EXPIRED_UNREVIEWED) or an error interrupted the gate. On approval, or when
// the TTL expires with TimeoutActionAutoAdvance, terminal is false so the
// pipeline may advance. A regeneration restarts the gate with a fresh TTL and
// bumped r.gateVersion; an ignored signal (unknown scene, unsupported scope or
// stale gate version) never resets the deadline timers.
func (r *shortRunner) runScriptGate(ctx workflow.Context) (bool, error) {
	ttl := DefaultScriptGateTimeout
	if r.in.Channel.ScriptGateTimeoutHours > 0 {
		ttl = time.Duration(r.in.Channel.ScriptGateTimeoutHours) * time.Hour
	}
	approveCh := workflow.GetSignalChannel(ctx, SignalApproveScript)
	regenCh := workflow.GetSignalChannel(ctx, SignalRegenerateScene)
	rejectCh := workflow.GetSignalChannel(ctx, SignalRejectShort)

	for {
		exp := workflow.Now(ctx).Add(ttl)
		r.expiresAt = &exp
		if err := r.syncState(ctx, db.RunStateAwaitingScriptGate, false, nil, nil); err != nil {
			return false, err
		}
		if err := r.notifyGate(ctx, notify.GateScript, false); err != nil {
			return false, err
		}

		timerCtx, cancelTimers := workflow.WithCancel(ctx)
		expFuture := workflow.NewTimer(timerCtx, ttl)
		var warnFuture workflow.Future
		if ttl > DefaultGateWarningLead {
			warnFuture = workflow.NewTimer(timerCtx, ttl-DefaultGateWarningLead)
		}

		for {
			done, restart, terminal := false, false, false
			var loopErr error

			sel := workflow.NewSelector(ctx)
			sel.AddReceive(approveCh, func(c workflow.ReceiveChannel, more bool) {
				var sig ApproveScriptSignalPayload
				c.Receive(ctx, &sig)
				if !more || (sig.GateVersion > 0 && sig.GateVersion != r.gateVersion) {
					return
				}
				cancelTimers()
				r.expiresAt = nil
				dec := db.ReviewDecision{WorkflowID: r.wfID, Gate: string(notify.GateScript), GateVersion: r.gateVersion,
					Reviewer: sig.Reviewer, Decision: notify.DecisionApproved, DecidedAt: workflow.Now(ctx)}
				loopErr = r.syncState(ctx, db.RunStateAwaitingScriptGate, false, nil, &dec)
				done = true
			})
			sel.AddReceive(regenCh, func(c workflow.ReceiveChannel, more bool) {
				var sig RegenerateSceneSignalPayload
				c.Receive(ctx, &sig)
				_, ok := r.scenes[sig.SceneNumber]
				if !more || sig.Scope != RegenScopeKeyframeOnly || !ok ||
					(sig.GateVersion > 0 && sig.GateVersion != r.gateVersion) {
					return
				}
				cancelTimers()
				r.expiresAt = nil
				if loopErr = r.regenerateKeyframes(ctx, sig.SceneNumber, sig.PromptOverride); loopErr == nil {
					r.gateVersion++
					restart = true
				}
			})
			sel.AddReceive(rejectCh, func(c workflow.ReceiveChannel, more bool) {
				var sig RejectShortSignalPayload
				c.Receive(ctx, &sig)
				if !more {
					return
				}
				cancelTimers()
				terminal = true
				loopErr = r.completeRejection(ctx, notify.GateScript, sig)
				done = true
			})
			if warnFuture != nil {
				sel.AddFuture(warnFuture, func(f workflow.Future) {
					warnFuture = nil
					_ = f.Get(timerCtx, nil)
					if err := r.notifyGate(ctx, notify.GateScript, true); err != nil {
						cancelTimers()
						loopErr = err
						done = true
					}
				})
			}
			sel.AddFuture(expFuture, func(f workflow.Future) {
				cancelTimers()
				r.expiresAt = nil
				done = true
				if r.in.Channel.TimeoutAction != config.TimeoutActionAutoAdvance {
					terminal = true
					loopErr = r.syncState(ctx, db.RunStateExpiredUnreviewed, false, nil, nil)
				}
			})
			sel.Select(ctx)

			if loopErr != nil {
				cancelTimers()
				return false, loopErr
			}
			if done {
				cancelTimers()
				return terminal, nil
			}
			if restart {
				break
			}
		}
	}
}

// handleFinalReviewRegen applies one regeneration request received while the
// run sat in AWAITING_FINAL_REVIEW.
//
// Pre-conditions: the composite stage completed; sig carries a scene number
// and one of RegenScopeSwapStock, RegenScopeClipOnly or
// RegenScopeKeyframeAndClip.
//
// Post-conditions: rejected is true only when the GPU window was rejected for
// a clip regeneration (the caller then aborts the gate). Otherwise the scene
// (and the composite) is rebuilt, r.gateVersion is bumped, and rejected is
// false so the gate re-notifies. Unknown scenes and unsupported scopes are
// no-ops.
func (r *shortRunner) handleFinalReviewRegen(ctx workflow.Context, sig RegenerateSceneSignalPayload) (bool, error) {
	st, ok := r.scenes[sig.SceneNumber]
	if !ok {
		return false, nil
	}
	switch sig.Scope {
	case RegenScopeSwapStock:
		if len(st.StockCandidateKeys) == 0 {
			return false, nil
		}
		idx := sig.StockCandidateIndex - 1
		if idx < 0 {
			idx = 0
		}
		if idx > len(st.StockCandidateKeys)-1 {
			idx = len(st.StockCandidateKeys) - 1
		}
		st.ClipVersion++
		st.ClipS3Key = st.StockCandidateKeys[idx]
		st.SourceTier = VideoModelTierStock
		st.SHA256 = ""
		r.scenes[sig.SceneNumber] = st
		r.appendDegraded(fmt.Sprintf("scene %d swapped to stock candidate %d", sig.SceneNumber, idx+1))
		r.recomputeProvenance()
		if err := r.runComposite(ctx); err != nil {
			return false, err
		}
		r.gateVersion++
		return false, nil
	case RegenScopeClipOnly, RegenScopeKeyframeAndClip:
		r.pendingGPUScenes = []int{sig.SceneNumber}
		rejected, err := r.awaitVideoWindow(ctx)
		if err != nil || rejected {
			r.pendingGPUScenes = nil
			return rejected, err
		}
		if err := r.syncState(ctx, db.RunStateRenderingVideo, false, nil, nil); err != nil {
			r.pendingGPUScenes = nil
			return false, err
		}
		if sig.Scope == RegenScopeKeyframeAndClip {
			if err := r.regenerateKeyframes(ctx, sig.SceneNumber, sig.PromptOverride); err != nil {
				r.pendingGPUScenes = nil
				return false, err
			}
		}
		st = r.scenes[sig.SceneNumber]
		st.ClipVersion++
		r.scenes[sig.SceneNumber] = st
		if err := r.renderSceneWithOOMFallback(ctx, sig.SceneNumber, true, sig.PromptOverride); err != nil {
			r.pendingGPUScenes = nil
			return false, err
		}
		r.pendingGPUScenes = nil
		r.recomputeProvenance()
		if err := r.runComposite(ctx); err != nil {
			return false, err
		}
		r.gateVersion++
		return false, nil
	default:
		return false, nil
	}
}

// runFinalReviewGate parks the run in AWAITING_FINAL_REVIEW until the reviewer
// approves publication, asks for a regeneration, reburns the subtitles,
// rejects the short, or marks it as manually uploaded.
//
// Pre-conditions: r.finalKey is set by the composite stage; ctx is the parent
// workflow context.
//
// Post-conditions: terminal is true only when the run ended (REJECTED,
// PUBLISHED_MANUAL or EXPIRED_UNREVIEWED), when a clip regeneration was
// rejected for the GPU window, or when an error occurred. On approval, on a
// completed regeneration or reburn, or when the TTL expires with
// TimeoutActionAutoAdvance, terminal is false. Every handler validates the
// signal before cancelling the deadline timers, so a stale or closed channel
// leaves the gate parked. Publication is never dispatched here; step 9
// (runUploadDispatch) owns that.
func (r *shortRunner) runFinalReviewGate(ctx workflow.Context) (bool, error) {
	ttl := DefaultFinalGateTimeout
	if r.in.Channel.FinalGateTimeoutHours > 0 {
		ttl = time.Duration(r.in.Channel.FinalGateTimeoutHours) * time.Hour
	}
	approveCh := workflow.GetSignalChannel(ctx, SignalApprovePublish)
	regenCh := workflow.GetSignalChannel(ctx, SignalRegenerateScene)
	rejectCh := workflow.GetSignalChannel(ctx, SignalRejectShort)
	reburnCh := workflow.GetSignalChannel(ctx, SignalReburnSubtitles)
	manualCh := workflow.GetSignalChannel(ctx, SignalMarkManuallyUploaded)

	for {
		exp := workflow.Now(ctx).Add(ttl)
		r.expiresAt = &exp
		if err := r.syncState(ctx, db.RunStateAwaitingFinalReview, false, nil, nil); err != nil {
			return false, err
		}
		if err := r.notifyGate(ctx, notify.GateFinal, false); err != nil {
			return false, err
		}

		timerCtx, cancelTimers := workflow.WithCancel(ctx)
		expFuture := workflow.NewTimer(timerCtx, ttl)
		var warnFuture workflow.Future
		if ttl > DefaultGateWarningLead {
			warnFuture = workflow.NewTimer(timerCtx, ttl-DefaultGateWarningLead)
		}

		for {
			done, restart, terminal := false, false, false
			var loopErr error

			sel := workflow.NewSelector(ctx)
			sel.AddReceive(approveCh, func(c workflow.ReceiveChannel, more bool) {
				var sig ApprovePublishSignalPayload
				c.Receive(ctx, &sig)
				if !more || (sig.GateVersion > 0 && sig.GateVersion != r.gateVersion) {
					return
				}
				cancelTimers()
				r.expiresAt = nil
				dec := db.ReviewDecision{WorkflowID: r.wfID, Gate: string(notify.GateFinal), GateVersion: r.gateVersion,
					Reviewer: sig.Reviewer, Decision: notify.DecisionApproved, DecidedAt: workflow.Now(ctx)}
				loopErr = r.syncState(ctx, db.RunStateAwaitingFinalReview, false, nil, &dec)
				done = true
			})
			sel.AddReceive(rejectCh, func(c workflow.ReceiveChannel, more bool) {
				var sig RejectShortSignalPayload
				c.Receive(ctx, &sig)
				if !more {
					return
				}
				cancelTimers()
				terminal = true
				loopErr = r.completeRejection(ctx, notify.GateFinal, sig)
				done = true
			})
			sel.AddReceive(manualCh, func(c workflow.ReceiveChannel, more bool) {
				var sig MarkManuallyUploadedSignalPayload
				c.Receive(ctx, &sig)
				if !more {
					return
				}
				cancelTimers()
				r.expiresAt = nil
				terminal = true
				loopErr = r.completeManualUpload(ctx, sig)
				done = true
			})
			sel.AddReceive(reburnCh, func(c workflow.ReceiveChannel, more bool) {
				var sig ReburnSubtitlesSignalPayload
				c.Receive(ctx, &sig)
				if !more || (sig.GateVersion > 0 && sig.GateVersion != r.gateVersion) {
					return
				}
				cancelTimers()
				r.expiresAt = nil
				nextVer := r.subtitlesVersion + 1
				if nextVer < 2 {
					nextVer = 2
				}
				var out ReburnSubtitlesOutput
				in := ReburnSubtitlesInput{
					WorkflowID:      r.wfID,
					NewVersion:      nextVer,
					WordTimingsJSON: sig.UpdatedWordTimingsJSON,
					SubtitlesASS:    sig.UpdatedSubtitlesASS,
				}
				if loopErr = workflow.ExecuteActivity(
					r.cpuCtx(ctx, 60*time.Second, 0, 2, ErrTypeSafeZoneViolation, ErrTypeInvalidInput),
					cpuActs.ReburnSubtitlesActivity, in,
				).Get(ctx, &out); loopErr == nil {
					r.subtitlesVersion = nextVer
					r.subtitlesKey = out.SubtitlesS3Key
					if out.WordTimingsS3Key != "" {
						r.wordTimingsKey = out.WordTimingsS3Key
					}
					if err := r.runComposite(ctx); err != nil {
						loopErr = err
					} else {
						r.gateVersion++
						restart = true
					}
				}
			})
			sel.AddReceive(regenCh, func(c workflow.ReceiveChannel, more bool) {
				var sig RegenerateSceneSignalPayload
				c.Receive(ctx, &sig)
				_, ok := r.scenes[sig.SceneNumber]
				validScope := sig.Scope == RegenScopeSwapStock ||
					sig.Scope == RegenScopeClipOnly ||
					sig.Scope == RegenScopeKeyframeAndClip
				if !more || !ok || !validScope || (sig.GateVersion > 0 && sig.GateVersion != r.gateVersion) {
					return
				}
				cancelTimers()
				r.expiresAt = nil
				var rejected bool
				if rejected, loopErr = r.handleFinalReviewRegen(ctx, sig); loopErr == nil {
					if rejected {
						terminal = true
						done = true
					} else {
						restart = true
					}
				}
			})
			if warnFuture != nil {
				sel.AddFuture(warnFuture, func(f workflow.Future) {
					warnFuture = nil
					_ = f.Get(timerCtx, nil)
					if err := r.notifyGate(ctx, notify.GateFinal, true); err != nil {
						cancelTimers()
						loopErr = err
						done = true
					}
				})
			}
			sel.AddFuture(expFuture, func(f workflow.Future) {
				cancelTimers()
				r.expiresAt = nil
				done = true
				if r.in.Channel.TimeoutAction != config.TimeoutActionAutoAdvance {
					terminal = true
					loopErr = r.syncState(ctx, db.RunStateExpiredUnreviewed, false, nil, nil)
				}
			})
			sel.Select(ctx)

			if loopErr != nil {
				cancelTimers()
				return false, loopErr
			}
			if done {
				cancelTimers()
				return terminal, nil
			}
			if restart {
				break
			}
		}
	}
}
