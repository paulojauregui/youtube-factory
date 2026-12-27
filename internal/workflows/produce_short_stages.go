package workflows

import (
	"fmt"
	"math"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/script"
)

// sceneSpec returns the script scene matching the given scene number.
//
// Pre-conditions: r.script may hold zero or more scenes.
// Post-conditions: the matching scene and true are returned, or the zero value and
// false when no scene carries the requested number.
func (r *shortRunner) sceneSpec(sceneNum int) (script.Scene, bool) {
	for _, sc := range r.script.Scenes {
		if sc.SceneNumber == sceneNum {
			return sc, true
		}
	}
	return script.Scene{}, false
}

// completeRejection records a rejection decision and moves the run to rejected.
//
// Pre-conditions: sig is a decoded reject signal; r.wfID and r.gateVersion are set.
// Post-conditions: r.expiresAt and r.quotaDeferredUntil are nil and the run state
// is persisted as rejected with the recorded decision.
func (r *shortRunner) completeRejection(ctx workflow.Context, gate notify.Gate, sig RejectShortSignalPayload) error {
	r.expiresAt = nil
	r.quotaDeferredUntil = nil

	resolvedGate := gate
	if sig.Gate != "" {
		resolvedGate = sig.Gate
	}

	dec := db.ReviewDecision{WorkflowID: r.wfID, Gate: string(resolvedGate), GateVersion: r.gateVersion,
		Reviewer: sig.Reviewer, Decision: notify.DecisionRejected, Notes: sig.Notes, DecidedAt: workflow.Now(ctx)}
	if sig.ReasonCode.Valid() {
		rc := sig.ReasonCode
		dec.ReasonCode = &rc
	}
	return r.syncState(ctx, db.RunStateRejected, false, nil, &dec)
}

// completeManualUpload records a manual upload decision and moves the run to the
// manually published state.
//
// Pre-conditions: sig carries a reviewer supplied video id.
// Post-conditions: r.ytVideoID holds the trimmed id, timers are cleared and the run
// state is persisted as manually published with the recorded decision.
func (r *shortRunner) completeManualUpload(ctx workflow.Context, sig MarkManuallyUploadedSignalPayload) error {
	r.expiresAt = nil
	r.quotaDeferredUntil = nil
	r.ytVideoID = strings.TrimSpace(sig.VideoID)

	dec := db.ReviewDecision{WorkflowID: r.wfID, Gate: string(notify.GateFinal), GateVersion: r.gateVersion,
		Reviewer: sig.Reviewer, Decision: "MANUAL_UPLOAD", Notes: sig.Notes, DecidedAt: workflow.Now(ctx)}
	return r.syncState(ctx, db.RunStatePublishedManual, false, nil, &dec)
}

// runDiscoveryAndScript discovers the topic when needed, generates the script and
// fetches fallback b-roll plus the background music track.
//
// Pre-conditions: r.in is fully populated and r.scenes is initialised.
// Post-conditions: r.topic, r.script, r.scriptKey and r.bgmKey are set and each
// scene carries its initial artifact state with stock candidate keys.
func (r *shortRunner) runDiscoveryAndScript(ctx workflow.Context) error {
	if r.in.Topic == nil {
		if err := r.syncState(ctx, db.RunStateDiscovering, true, nil, nil); err != nil {
			return err
		}
		var discOut DiscoverTopicOutput
		discIn := DiscoverTopicInput{ChannelID: r.in.ChannelID, Niche: r.in.Channel.Niche, Limit: DefaultDiscoveryLimit}
		if err := workflow.ExecuteActivity(r.cpuCtx(ctx, 60*time.Second, 0, 3), cpuActs.DiscoverTopicActivity, discIn).Get(ctx, &discOut); err != nil {
			return err
		}
		r.topic = discOut.Topic
		if err := r.syncState(ctx, db.RunStateScripting, false, nil, nil); err != nil {
			return err
		}
	} else {
		if err := r.syncState(ctx, db.RunStateScripting, true, nil, nil); err != nil {
			return err
		}
	}

	bt := r.in.Channel.BrandTokens
	var scriptOut GenerateScriptOutput
	scriptIn := GenerateScriptInput{WorkflowID: r.wfID, TopicTitle: r.topic.Title, TopicSummary: r.topic.Summary,
		Niche: r.in.Channel.Niche, BrandTokens: &bt, Version: 1}
	scriptCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueCPU,
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        10 * time.Second,
			BackoffCoefficient:     2.0,
			MaximumInterval:        2 * time.Minute,
			MaximumAttempts:        6,
			NonRetryableErrorTypes: []string{ErrTypeInvalidInput},
		},
	})
	if err := workflow.ExecuteActivity(scriptCtx, cpuActs.GenerateScriptActivity, scriptIn).Get(ctx, &scriptOut); err != nil {
		return err
	}
	r.script = scriptOut.Script
	r.scriptKey = scriptOut.ScriptS3Key
	for _, sc := range r.script.Scenes {
		r.scenes[sc.SceneNumber] = SceneArtifactState{SceneNumber: sc.SceneNumber}
	}

	var brollOut FetchFallbackBRollOutput
	brollIn := FetchFallbackBRollInput{WorkflowID: r.wfID, Channel: r.in.Channel, Script: r.script, CandidatesPerScene: DefaultStockCandidatesPerScene}
	if err := workflow.ExecuteActivity(r.cpuCtx(ctx, 180*time.Second, 0, 3), cpuActs.FetchFallbackBRollActivity, brollIn).Get(ctx, &brollOut); err != nil {
		return err
	}
	r.bgmKey = brollOut.BGMS3Key
	for _, n := range r.orderedSceneNumbers() {
		st := r.scenes[n]
		if keys := brollOut.SceneStockKeys[n]; len(keys) > 0 {
			st.StockCandidateKeys = append([]string(nil), keys...)
		}
		r.scenes[n] = st
	}
	return nil
}

// withPausedLLM suspends the resident vLLM server before running fn on happy
// and guarantees a disconnected RestoreLLMActivity cleanup on every exit path.
//
// Pre-conditions: ctx is an active workflow context; fn executes GPU stages on
// TaskQueueGPU while unified memory is reclaimed from vLLM.
// Post-conditions: returns any error from PauseLLMActivity or fn, or a wrapped
// ErrRestoreLLMFailed when cleanup fails and fn otherwise succeeded.
func (r *shortRunner) withPausedLLM(ctx workflow.Context, fn func(workflow.Context) error) (retErr error) {
	pauseCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueGPU,
		StartToCloseTimeout: PauseLLMStartToCloseTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    PauseLLMMaxAttempts,
			NonRetryableErrorTypes: []string{
				ErrTypeInvalidInput,
			},
		},
	})
	var pauseOut PauseLLMOutput
	if err := workflow.ExecuteActivity(pauseCtx, batchGPUActs.PauseLLMActivity).Get(ctx, &pauseOut); err != nil {
		return err
	}

	defer func() {
		disconnCtx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		restoreCtx := workflow.WithActivityOptions(disconnCtx, workflow.ActivityOptions{
			TaskQueue:              TaskQueueGPU,
			ScheduleToCloseTimeout: RestoreLLMScheduleToCloseTimeout,
			StartToCloseTimeout:    RestoreLLMStartToCloseTimeout,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    5 * time.Second,
				BackoffCoefficient: 2.0,
				MaximumInterval:    1 * time.Minute,
				MaximumAttempts:    RestoreLLMMaxAttempts,
			},
		})
		if err := workflow.ExecuteActivity(restoreCtx, batchGPUActs.RestoreLLMActivity, RestoreLLMInput{Mode: pauseOut.Mode}).Get(disconnCtx, nil); err != nil {
			if retErr == nil {
				retErr = fmt.Errorf("%w: %v", ErrRestoreLLMFailed, err)
			}
		}
	}()

	return fn(ctx)
}

// runPreProd synthesizes the narration, aligns subtitles with word timings and
// renders every scene keyframe plus the shared thumbnail.
//
// Pre-conditions: runDiscoveryAndScript completed so r.script and r.scriptKey are set.
// Post-conditions: r.narrationKey, r.sentenceTimingsKey, r.wordTimingsKey,
// r.subtitlesKey, r.alignedSceneDurations (when reported by the aligner) and
// r.thumbnailKey are set, every scene stores version 1 keyframes, or an
// application error is returned.
func (r *shortRunner) runPreProd(ctx workflow.Context) error {
	if err := r.syncState(ctx, db.RunStatePreProd, false, nil, nil); err != nil {
		return err
	}

	return r.withPausedLLM(ctx, func(ctx workflow.Context) error {
		var narrOut SynthesizeNarrationOutput
		narrIn := SynthesizeNarrationInput{WorkflowID: r.wfID, Attempt: 1, Version: 1, ScriptS3Key: r.scriptKey,
			VoicePreset: r.in.Channel.VoicePreset, BrandTokens: r.in.Channel.BrandTokens}
		if err := workflow.ExecuteActivity(r.gpuCtx(ctx, 10*time.Minute, 90*time.Second, 2,
			ErrTypeStageDataErr, ErrTypeInvalidInput), gpuActs.SynthesizeNarrationActivity, narrIn).Get(ctx, &narrOut); err != nil {
			return err
		}
		r.narrationKey = narrOut.NarrationS3Key
		r.sentenceTimingsKey = narrOut.SentenceTimingsS3Key

		var subOut AlignSubtitlesOutput
		subIn := AlignSubtitlesInput{WorkflowID: r.wfID, Attempt: 1, Version: 1, AudioS3Key: r.narrationKey,
			ScriptS3Key: r.scriptKey, SentenceTimingsS3Key: r.sentenceTimingsKey, BrandTokens: r.in.Channel.BrandTokens}
		if err := workflow.ExecuteActivity(r.gpuCtx(ctx, 5*time.Minute, 90*time.Second, 2,
			ErrTypeStageDataErr, ErrTypeInvalidInput), gpuActs.AlignSubtitlesActivity, subIn).Get(ctx, &subOut); err != nil {
			return err
		}
		r.wordTimingsKey = subOut.WordTimingsS3Key
		r.subtitlesKey = subOut.SubtitlesS3Key
		r.subtitlesVersion = 1
		if len(subOut.SceneDurationsSec) > 0 {
			r.alignedSceneDurations = make(map[int]float64, len(subOut.SceneDurationsSec))
			for sceneNum, dur := range subOut.SceneDurationsSec {
				r.alignedSceneDurations[sceneNum] = dur
			}
		}

		sceneNums := r.orderedSceneNumbers()
		sceneVers := make(map[int]int, len(sceneNums))
		for _, n := range sceneNums {
			sceneVers[n] = 1
		}

		var kfOut GenerateKeyframesOutput
		kfIn := GenerateKeyframesInput{WorkflowID: r.wfID, Attempt: 1, ScriptS3Key: r.scriptKey, SceneVersions: sceneVers,
			SceneNumbers: sceneNums, ThumbnailVersion: 1, RenderThumbnail: true, BrandTokens: r.in.Channel.BrandTokens}
		if err := workflow.ExecuteActivity(r.gpuCtx(ctx, 10*time.Minute, 90*time.Second, 2,
			ErrTypeStageDataErr, ErrTypeInvalidInput), gpuActs.GenerateKeyframesActivity, kfIn).Get(ctx, &kfOut); err != nil {
			return err
		}
		for _, n := range sceneNums {
			st := r.scenes[n]
			st.KeyframeVersion = 1
			st.KeyframeS3Key = kfOut.KeyframeS3Keys[n]
			r.scenes[n] = st
		}
		r.thumbnailKey = kfOut.ThumbnailS3Key
		return nil
	})
}

// regenerateKeyframes renders a single scene keyframe at the next version.
//
// Pre-conditions: sceneNum exists in r.scenes; promptOverride may be empty.
// Post-conditions: the scene stores an incremented keyframe version and the newly
// returned keyframe key; the shared thumbnail is not re-rendered.
func (r *shortRunner) regenerateKeyframes(ctx workflow.Context, sceneNum int, promptOverride string) error {
	_ = promptOverride
	st, ok := r.scenes[sceneNum]
	if !ok {
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf("unknown scene %d", sceneNum), ErrTypeInvalidInput, ErrInvalidInput)
	}
	st.KeyframeVersion++

	return r.withPausedLLM(ctx, func(ctx workflow.Context) error {
		var kfOut GenerateKeyframesOutput
		kfIn := GenerateKeyframesInput{WorkflowID: r.wfID, Attempt: st.KeyframeVersion, ScriptS3Key: r.scriptKey,
			SceneVersions: map[int]int{sceneNum: st.KeyframeVersion}, SceneNumbers: []int{sceneNum},
			ThumbnailVersion: st.KeyframeVersion, RenderThumbnail: false, BrandTokens: r.in.Channel.BrandTokens}
		if err := workflow.ExecuteActivity(r.gpuCtx(ctx, 10*time.Minute, 90*time.Second, 2,
			ErrTypeStageDataErr, ErrTypeInvalidInput), gpuActs.GenerateKeyframesActivity, kfIn).Get(ctx, &kfOut); err != nil {
			return err
		}
		st.KeyframeS3Key = kfOut.KeyframeS3Keys[sceneNum]
		r.scenes[sceneNum] = st
		return nil
	})
}

// awaitVideoWindow blocks until the batch dispatch signal releases the run or a
// reviewer rejects the short.
//
// Pre-conditions: ctx is a top level workflow context.
// Post-conditions: the run state is persisted as ready for video window; the returned
// flag reports a rejection and the error carries the rejection bookkeeping result.
func (r *shortRunner) awaitVideoWindow(ctx workflow.Context) (bool, error) {
	if err := r.syncState(ctx, db.RunStateReadyForVideoWindow, false, nil, nil); err != nil {
		return false, err
	}

	winCh := workflow.GetSignalChannel(ctx, SignalReadyForVideoWindow)
	rejCh := workflow.GetSignalChannel(ctx, SignalRejectShort)

	var (
		rejected bool
		rejErr   error
	)
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(winCh, func(c workflow.ReceiveChannel, _ bool) {
		var sig ReadyForVideoWindowSignalPayload
		c.Receive(ctx, &sig)
	})
	sel.AddReceive(rejCh, func(c workflow.ReceiveChannel, _ bool) {
		var sig RejectShortSignalPayload
		c.Receive(ctx, &sig)
		rejected = true
		rejErr = r.completeRejection(ctx, notify.GateScript, sig)
	})
	sel.Select(ctx)
	return rejected, rejErr
}

// renderSceneWithOOMFallback renders one scene clip starting at
// r.in.PreferredVideoModelTier (defaulting to VideoModelTierA14B), downgrading
// cleanly through lower tiers after GPU OOM or stage unavailability and
// finally to stock b-roll.
//
// Pre-conditions: sceneNum exists in r.scenes and carries a keyframe key unless
// PreferredVideoModelTier is VideoModelTierStock.
// Post-conditions: the scene stores the rendered clip key, version, source tier and
// hash; RenderSceneVideoActivity receives the WhisperX-aligned spoken duration
// from r.alignedSceneDurations when positive and finite, falling back to
// float64(sc.DurationSec); an unrecoverable tier chain returns an error unless a
// stock key exists.
func (r *shortRunner) renderSceneWithOOMFallback(ctx workflow.Context, sceneNum int, forceRegen bool, promptOverride string) error {
	st, ok := r.scenes[sceneNum]
	if !ok {
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf("unknown scene %d", sceneNum), ErrTypeInvalidInput, ErrInvalidInput)
	}
	sc, _ := r.sceneSpec(sceneNum)

	startTier := r.in.PreferredVideoModelTier
	if startTier == "" {
		startTier = VideoModelTierA14B
	}
	if !startTier.Valid() {
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf("invalid preferred video model tier %q", startTier), ErrTypeInvalidInput, ErrInvalidInput)
	}

	prompt := strings.TrimSpace(promptOverride)
	if prompt == "" {
		prompt = sc.VisualPrompt
	}
	clipVer := st.ClipVersion
	if clipVer <= 0 {
		clipVer = 1
	}

	applyStock := func() {
		st.ClipVersion = clipVer
		st.ClipS3Key = st.StockCandidateKeys[0]
		st.SourceTier = VideoModelTierStock
		st.SHA256 = ""
		r.scenes[sceneNum] = st
	}

	if startTier == VideoModelTierStock {
		if len(st.StockCandidateKeys) == 0 {
			return temporal.NewNonRetryableApplicationError(fmt.Sprintf("scene %d has no stock candidate for stock_fallback", sceneNum), ErrTypeStageDataErr, ErrInvalidInput)
		}
		applyStock()
		return nil
	}

	durationSec := r.alignedSceneDurations[sceneNum]
	if math.IsNaN(durationSec) || math.IsInf(durationSec, 0) || durationSec <= 0 {
		durationSec = float64(sc.DurationSec)
	}

	tryTier := func(tier VideoModelTier, attempt int) (RenderSceneVideoOutput, error) {
		var out RenderSceneVideoOutput
		in := RenderSceneVideoInput{WorkflowID: r.wfID, Attempt: attempt, SceneNumber: sceneNum, ClipVersion: clipVer,
			KeyframeS3Key: st.KeyframeS3Key, Prompt: prompt, ModelTier: tier, DurationSec: durationSec,
			ForceRegenerate: forceRegen, BrandTokens: r.in.Channel.BrandTokens}
		err := workflow.ExecuteActivity(r.gpuCtx(ctx, 30*time.Minute, 90*time.Second, 2,
			ErrTypeGPUOOM, ErrTypeStageDataErr, ErrTypeInvalidInput), gpuActs.RenderSceneVideoActivity, in).Get(ctx, &out)
		return out, err
	}

	applyRender := func(out RenderSceneVideoOutput, fallbackTier VideoModelTier) {
		tier := out.ModelTier
		if tier == "" {
			tier = fallbackTier
		}
		st.ClipVersion = clipVer
		st.ClipS3Key = out.ClipS3Key
		st.SourceTier = tier
		st.SHA256 = out.SHA256
		r.scenes[sceneNum] = st
	}

	attempt := 1
	if startTier == VideoModelTierA14B {
		out, err := tryTier(VideoModelTierA14B, attempt)
		if err == nil {
			applyRender(out, VideoModelTierA14B)
			return nil
		}
		switch {
		case isAppErrType(err, ErrTypeGPUOOM):
			r.appendDegraded(fmt.Sprintf("scene %d a14b oom -> downgraded to 5b", sceneNum))
		case isAppErrType(err, ErrTypeStageUnavailable):
			r.appendDegraded(fmt.Sprintf("scene %d a14b unavailable -> downgraded to 5b", sceneNum))
		default:
			return err
		}
		attempt++
	}

	out, err := tryTier(VideoModelTier5B, attempt)
	if err == nil {
		applyRender(out, VideoModelTier5B)
		return nil
	}
	if !isAppErrType(err, ErrTypeGPUOOM) {
		return err
	}
	r.appendDegraded(fmt.Sprintf("scene %d 5b oom -> downgraded to stock_fallback", sceneNum))
	if len(st.StockCandidateKeys) == 0 {
		return err
	}
	applyStock()
	return nil
}

// runInitialVideoWindow waits for the dispatch signal then renders every scene clip.
//
// Pre-conditions: pre production completed so every scene carries a keyframe key.
// Post-conditions: pendingGPUScenes is cleared; on acceptance every scene stores its
// clip and provenance is recomputed, on rejection no scene is rendered.
func (r *shortRunner) runInitialVideoWindow(ctx workflow.Context) (bool, error) {
	sceneNums := r.orderedSceneNumbers()
	r.pendingGPUScenes = append([]int(nil), sceneNums...)

	rejected, err := r.awaitVideoWindow(ctx)
	if err != nil || rejected {
		r.pendingGPUScenes = nil
		return rejected, err
	}

	if err := r.syncState(ctx, db.RunStateRenderingVideo, false, nil, nil); err != nil {
		return false, err
	}
	for _, n := range sceneNums {
		if err := r.renderSceneWithOOMFallback(ctx, n, false, ""); err != nil {
			return false, err
		}
	}
	r.pendingGPUScenes = nil
	r.recomputeProvenance()
	return false, nil
}

// runComposite assembles the final short from the scene clips, narration, subtitles
// and background music.
//
// Pre-conditions: every scene carries a clip key and the media keys are populated.
// Post-conditions: r.finalKey, r.contactSheetKey and r.finalVersion are set; when
// at least one scene has a positive finite WhisperX-aligned duration,
// CompositeVideoInput.SceneDurationsSec is populated in ascending scene order.
func (r *shortRunner) runComposite(ctx workflow.Context) error {
	if err := r.syncState(ctx, db.RunStateCompositing, false, nil, nil); err != nil {
		return err
	}
	ordered := r.orderedSceneNumbers()
	clips := make([]string, 0, len(ordered))
	keyframes := make([]string, 0, len(ordered))
	sceneDurations := make([]float64, 0, len(ordered))
	hasAlignedDurations := false
	for _, n := range ordered {
		st := r.scenes[n]
		clips = append(clips, st.ClipS3Key)
		keyframes = append(keyframes, st.KeyframeS3Key)
		dur := r.alignedSceneDurations[n]
		if math.IsNaN(dur) || math.IsInf(dur, 0) || dur < 0 {
			dur = 0
		}
		if dur > 0 {
			hasAlignedDurations = true
		}
		sceneDurations = append(sceneDurations, dur)
	}
	r.finalVersion++

	var compOut CompositeVideoOutput
	compIn := CompositeVideoInput{WorkflowID: r.wfID, Channel: r.in.Channel, SceneClipS3Keys: clips,
		KeyframeS3Keys: keyframes, NarrationS3Key: r.narrationKey, SubtitlesS3Key: r.subtitlesKey,
		BGMS3Key: r.bgmKey, FinalVersion: r.finalVersion}
	if hasAlignedDurations {
		compIn.SceneDurationsSec = sceneDurations
	}
	if err := workflow.ExecuteActivity(r.cpuCtx(ctx, 300*time.Second, 0, 2,
		ErrTypeSafeZoneViolation, ErrTypeInvalidInput), cpuActs.CompositeVideoActivity, compIn).Get(ctx, &compOut); err != nil {
		return err
	}
	r.finalKey = compOut.FinalS3Key
	if compOut.FinalSizeBytes > 0 {
		r.finalSizeBytes = compOut.FinalSizeBytes
	}
	if compOut.ContactSheetS3Key != "" {
		r.contactSheetKey = compOut.ContactSheetS3Key
	}
	return nil
}
