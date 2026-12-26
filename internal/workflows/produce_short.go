package workflows

import (
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/script"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// ProduceShortInput is the deterministic, JSON-serialisable payload delivered to
// ProduceShortWorkflow at scheduling time. It carries everything the workflow
// needs without exposing secrets, credentials or live handles.
//
// Pre-conditions: constructed by the caller (API, scheduler or CLI) before
// ExecuteWorkflow; Channel.Slug and Channel.Niche must be non-empty and
// ChannelID must be a positive database primary key. WorkflowID may be empty,
// in which case the workflow falls back to the workflow.GetInfo(ctx) identity.
// PriorityRank <= 0 and an empty PrivacyStatus are tolerated and normalised by
// the workflow body. Topic may be nil, which defers topic selection to
// DiscoverTopicActivity.
// Post-conditions: the value is immutable from the workflow's perspective and is
// replay-safe, meaning every field is persisted in the Temporal history and can
// be rehydrated identically on any worker.
type ProduceShortInput struct {
	// WorkflowID is the run identifier used for S3 key namespacing and the runs
	// table row. When empty it defaults to the Temporal workflow execution ID.
	WorkflowID string
	// Channel is the fully resolved channel configuration (niche, voice, gates,
	// quotas) for this run.
	Channel config.ChannelConfig
	// ChannelID is the database primary key backing runs.channel_id and topics.
	ChannelID int64
	// Topic is an optional pre-selected topic. When nil the workflow runs
	// DiscoverTopicActivity to pick one.
	Topic *db.Topic
	// PriorityRank orders this run against the channel backlog; values <= 0 are
	// normalised to the default rank.
	PriorityRank int
	// DryRunUpload skips the real YouTube publish and records a synthetic video
	// identifier instead.
	DryRunUpload bool
	// PrivacyStatus is the YouTube privacy state to publish with. Empty falls
	// back to the configured default.
	PrivacyStatus string
	// PreferredVideoModelTier selects the initial video generation tier for scene
	// clips. Empty defaults to VideoModelTierA14B for backward compatibility.
	PreferredVideoModelTier VideoModelTier
}

// ProduceShortOutput is the terminal result of ProduceShortWorkflow. It reports
// the final run state plus every durable artifact key produced by the pipeline,
// so callers (dashboard, scheduler, tests) can inspect outcomes without reading
// the Temporal history or the database.
//
// Pre-conditions: only produced by ProduceShortWorkflow on a clean return path
// (published, rejected, expired-unreviewed or manual upload); error returns
// carry the zero value.
// Post-conditions: FinalState is one of the terminal db.RunState values and the
// S3 key fields are the exact object keys written by the activities that
// produced them, empty when a stage did not run. DegradedReason and
// RenderProvenance describe any quality downgrades applied during the video
// window.
type ProduceShortOutput struct {
	// WorkflowID echoes the effective run identifier used for artifact keys.
	WorkflowID string
	// ChannelSlug echoes the channel the short was produced for.
	ChannelSlug string
	// FinalState is the terminal persisted state of the runs row.
	FinalState db.RunState
	// TopicID is the database identifier of the topic the short covers.
	TopicID int64
	// ScriptS3Key is the object key of the generated script document.
	ScriptS3Key string
	// FinalS3Key is the object key of the composited final short.
	FinalS3Key string
	// ThumbnailS3Key is the object key of the generated thumbnail.
	ThumbnailS3Key string
	// ContactSheetS3Key is the object key of the keyframe contact sheet used for
	// review cards, empty when no contact sheet was produced.
	ContactSheetS3Key string
	// WordTimingsS3Key is the object key of the aligned word timing report used
	// for subtitle burning.
	WordTimingsS3Key string
	// YTVideoID is the published YouTube video identifier, the synthetic dry-run
	// identifier, or the manually supplied identifier.
	YTVideoID string
	// RenderProvenance summarises the model tiers used for scene clips (a14b,
	// 5b, stock_fallback or mixed).
	RenderProvenance string
	// DegradedReason explains why a scene was downgraded from its preferred
	// tier, empty when no degradation occurred.
	DegradedReason string
	// GateVersion counts the review gate iterations performed across the script
	// and final review gates.
	GateVersion int
}

// ProduceShortWorkflow orchestrates end-to-end production of one YouTube Short across the CPU and GPU task queues.
// Pre-conditions: ctx is a valid Temporal workflow.Context; in.Channel.Slug and in.Channel.Niche are non-empty and in.ChannelID > 0.
// Post-conditions: registers QueryWorkflowStatus returning a deep snapshot copy, runs discovery, scripting, pre-production, optional gates, the OOM-downgradable video window, compositing and quota-aware upload, returning the terminal ProduceShortOutput or a non-retryable ErrTypeInvalidInput error on bad inputs. On any unhandled non-nil error after the run row has been created and while the persisted state is non-terminal, a disconnected context persists db.RunStateFailed with a sanitized, bounded error message without overwriting the returned error.
func ProduceShortWorkflow(ctx workflow.Context, in ProduceShortInput) (out ProduceShortOutput, retErr error) {
	if strings.TrimSpace(in.Channel.Slug) == "" || strings.TrimSpace(in.Channel.Niche) == "" || in.ChannelID <= 0 {
		return ProduceShortOutput{}, temporal.NewNonRetryableApplicationError(
			"channel slug, niche, and positive channel_id are required",
			ErrTypeInvalidInput,
			ErrInvalidInput,
		)
	}
	if in.PriorityRank <= 0 {
		in.PriorityRank = 100
	}
	if strings.TrimSpace(in.PrivacyStatus) == "" {
		in.PrivacyStatus = youtube.PrivacyPublic
	}
	r := newShortRunner(ctx, in)
	query := func() (WorkflowStatusSnapshot, error) { return r.snapshot(), nil }
	if err := workflow.SetQueryHandler(ctx, QueryWorkflowStatus, query); err != nil {
		return ProduceShortOutput{}, err
	}
	defer func() {
		if retErr == nil || !r.runCreated || r.persistedState.IsTerminal() {
			return
		}
		disconnCtx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		errMsg := sanitizeWorkflowErrorMessage(retErr)
		_ = r.syncState(disconnCtx, db.RunStateFailed, false, &errMsg, nil)
	}()
	if err := r.runDiscoveryAndScript(ctx); err != nil {
		return ProduceShortOutput{}, err
	}
	if err := r.runPreProd(ctx); err != nil {
		return ProduceShortOutput{}, err
	}
	if r.in.Channel.GatePolicy != config.GatePolicyAutoRender {
		terminal, err := r.runScriptGate(ctx)
		if err != nil {
			return ProduceShortOutput{}, err
		}
		if terminal {
			return r.output(), nil
		}
	}
	rejected, err := r.runInitialVideoWindow(ctx)
	if err != nil {
		return ProduceShortOutput{}, err
	}
	if rejected {
		return r.output(), nil
	}
	if err := r.runComposite(ctx); err != nil {
		return ProduceShortOutput{}, err
	}
	if r.in.Channel.GatePolicy == config.GatePolicyGateScriptAndFinal {
		terminal, err := r.runFinalReviewGate(ctx)
		if err != nil {
			return ProduceShortOutput{}, err
		}
		if terminal {
			return r.output(), nil
		}
	}
	if err := r.runUploadDispatch(ctx); err != nil {
		return ProduceShortOutput{}, err
	}
	return r.output(), nil
}

// Nil receivers used for type-safe, reflection-based activity dispatch.
// Pre-conditions: these values are never dereferenced; Temporal resolves the method by name on the type and routes the call through the worker registry.
// Post-conditions: calling an activity through them never panics on a nil receiver inside the workflow binary and requires no worker-side dependency at compile time.
var (
	cpuActs *CPUActivities
	gpuActs *GPUActivities
)

// shortRunner is the single mutable state container for one ProduceShort run.
// Pre-conditions: built exclusively by newShortRunner; callers mutate it only from the deterministic workflow body, never from a query or signal handler.
// Post-conditions: every persisted artefact reference lives here exactly once, so snapshot and output stay consistent with the runs row written by syncState, and the struct never carries credentials or artefact bytes.
type shortRunner struct {
	in                    ProduceShortInput
	wfID                  string
	state                 db.RunState
	persistedState        db.RunState
	runCreated            bool
	gateVersion           int
	topic                 db.Topic
	script                script.ShortScript
	scriptKey             string
	narrationKey          string
	sentenceTimingsKey    string
	wordTimingsKey        string
	subtitlesKey          string
	thumbnailKey          string
	contactSheetKey       string
	bgmKey                string
	finalKey              string
	finalSizeBytes        int64
	ytVideoID             string
	provenance            string
	finalVersion          int
	subtitlesVersion      int
	expiresAt             *time.Time
	quotaDeferredUntil    *time.Time
	scenes                map[int]SceneArtifactState
	alignedSceneDurations map[int]float64
	pendingGPUScenes      []int
	degradedNotes         []string
}

// newShortRunner builds the run-scoped state container for one execution.
// Pre-conditions: ctx is a live workflow.Context supplied by a worker or WorkflowTestSuite; in may carry a nil Topic, deferring topic selection to the discovery stage.
// Post-conditions: wfID is the trimmed in.WorkflowID or the workflow.GetInfo identity, gateVersion is 1, scenes is non-nil and a non-nil in.Topic is copied by value so caller mutations cannot leak in.
func newShortRunner(ctx workflow.Context, in ProduceShortInput) *shortRunner {
	wfID := strings.TrimSpace(in.WorkflowID)
	if wfID == "" {
		wfID = workflow.GetInfo(ctx).WorkflowExecution.ID
	}
	r := &shortRunner{
		in:          in,
		wfID:        wfID,
		gateVersion: 1,
		scenes:      make(map[int]SceneArtifactState),
	}
	if in.Topic != nil {
		r.topic = *in.Topic
	}
	return r
}

// snapshot projects the runner state into the query-facing status value.
// Pre-conditions: r was built by newShortRunner; answering a query must never touch the network or the database.
// Post-conditions: the returned snapshot is a deep copy of the scene map, pending GPU scenes and time pointers, and DegradedReason is the "; " join of the collected notes.
func (r *shortRunner) snapshot() WorkflowStatusSnapshot {
	scenes := make(map[int]SceneArtifactState, len(r.scenes))
	for n, st := range r.scenes {
		if st.StockCandidateKeys != nil {
			st.StockCandidateKeys = append([]string(nil), st.StockCandidateKeys...)
		}
		scenes[n] = st
	}
	snap := WorkflowStatusSnapshot{
		WorkflowID:          r.wfID,
		ChannelSlug:         r.in.Channel.Slug,
		TopicID:             r.topic.ID,
		State:               r.state,
		GateVersion:         r.gateVersion,
		ScriptS3Key:         r.scriptKey,
		NarrationS3Key:      r.narrationKey,
		WordTimingsS3Key:    r.wordTimingsKey,
		SubtitlesS3Key:      r.subtitlesKey,
		ThumbnailS3Key:      r.thumbnailKey,
		ContactSheetS3Key:   r.contactSheetKey,
		FinalS3Key:          r.finalKey,
		FinalVersion:        r.finalVersion,
		YTVideoID:           r.ytVideoID,
		RenderProvenance:    r.provenance,
		DegradedReason:      strings.Join(r.degradedNotes, "; "),
		ActiveSceneVersions: scenes,
	}
	if len(r.pendingGPUScenes) > 0 {
		snap.PendingGPUScenes = append([]int(nil), r.pendingGPUScenes...)
	}
	if r.expiresAt != nil {
		copied := *r.expiresAt
		snap.ExpiresAt = &copied
	}
	if r.quotaDeferredUntil != nil {
		copied := *r.quotaDeferredUntil
		snap.QuotaDeferredUntil = &copied
	}
	return snap
}

// output projects the runner state into the terminal workflow result.
// Pre-conditions: r was built by newShortRunner and the workflow calls this only on a clean return path so r.state is a terminal db.RunState.
// Post-conditions: the result echoes the run identity, channel slug, topic id, artefact keys and aggregated degradation notes, and shares no slices with the runner so callers may mutate it freely.
func (r *shortRunner) output() ProduceShortOutput {
	return ProduceShortOutput{
		WorkflowID:        r.wfID,
		ChannelSlug:       r.in.Channel.Slug,
		FinalState:        r.state,
		TopicID:           r.topic.ID,
		ScriptS3Key:       r.scriptKey,
		FinalS3Key:        r.finalKey,
		ThumbnailS3Key:    r.thumbnailKey,
		ContactSheetS3Key: r.contactSheetKey,
		WordTimingsS3Key:  r.wordTimingsKey,
		YTVideoID:         r.ytVideoID,
		RenderProvenance:  r.provenance,
		DegradedReason:    strings.Join(r.degradedNotes, "; "),
		GateVersion:       r.gateVersion,
	}
}

// syncState persists the current state plus every artefact reference to the runs row through UpdateRunStateActivity.
// Pre-conditions: ctx is the workflow context, state is a declared db.RunState, create is true only for the first persistence, errMsg and decision are nil or fully populated.
// Post-conditions: r.state equals state and the activity ran on the CPU queue with a 30s timeout and 3 attempts; marshal or activity failures are returned without rolling back local state.
func (r *shortRunner) syncState(ctx workflow.Context, state db.RunState, create bool, errMsg *string, decision *db.ReviewDecision) error {
	r.state = state
	activeJSON, err := json.Marshal(r.scenes)
	if err != nil {
		return err
	}
	input := UpdateRunStateInput{
		WorkflowID:          r.wfID,
		ChannelID:           r.in.ChannelID,
		CreateIfMissing:     create,
		State:               state,
		GateVersion:         r.gateVersion,
		ScriptS3Key:         r.scriptKey,
		FinalS3Key:          r.finalKey,
		ThumbnailS3Key:      r.thumbnailKey,
		ContactSheetS3Key:   r.contactSheetKey,
		WordTimingsS3Key:    r.wordTimingsKey,
		ActiveSceneVersions: activeJSON,
		RenderProvenance:    r.provenance,
		DegradedReason:      strings.Join(r.degradedNotes, "; "),
		ExpiresAt:           r.expiresAt,
		QuotaDeferredUntil:  r.quotaDeferredUntil,
		YTVideoID:           r.ytVideoID,
		ErrorMessage:        errMsg,
		Decision:            decision,
	}
	if r.topic.ID > 0 {
		topicID := r.topic.ID
		input.TopicID = &topicID
	}
	if r.finalSizeBytes > 0 {
		sz := r.finalSizeBytes
		input.FinalSizeBytes = &sz
	}
	if err := workflow.ExecuteActivity(r.cpuCtx(ctx, 30*time.Second, 0, 3), cpuActs.UpdateRunStateActivity, input).Get(ctx, nil); err != nil {
		return err
	}
	if create {
		r.runCreated = true
	}
	r.persistedState = state
	return nil
}

// cpuCtx derives an activity context bound to the CPU task queue.
// Pre-conditions: stc is a positive start-to-close timeout, hb may be zero to disable heartbeats, maxAttempts <= 0 defers to the Temporal default, nonRetryable names fail-fast ApplicationError types.
// Post-conditions: the returned context carries only ActivityOptions, can be derived from further and never mutates ctx.
func (r *shortRunner) cpuCtx(ctx workflow.Context, stc, hb time.Duration, maxAttempts int, nonRetryable ...string) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueCPU,
		StartToCloseTimeout: stc,
		HeartbeatTimeout:    hb,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: int32(maxAttempts), NonRetryableErrorTypes: nonRetryable},
	})
}

// gpuCtx derives an activity context bound to the single-concurrency GPU queue.
// Pre-conditions: identical to cpuCtx; callers must keep GPU stages serialized because the queue admits one activity at a time.
// Post-conditions: the returned context only differs from cpuCtx in its task queue, so timeout and retry semantics stay comparable across tiers.
func (r *shortRunner) gpuCtx(ctx workflow.Context, stc, hb time.Duration, maxAttempts int, nonRetryable ...string) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           TaskQueueGPU,
		StartToCloseTimeout: stc,
		HeartbeatTimeout:    hb,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: int32(maxAttempts), NonRetryableErrorTypes: nonRetryable},
	})
}

// orderedSceneNumbers returns the ascending scene numbers tracked by the runner.
// Pre-conditions: r.scenes may be empty or nil.
// Post-conditions: the result is a freshly allocated sorted slice, so map keys cannot be mutated through it and iteration order stays deterministic across replays.
func (r *shortRunner) orderedSceneNumbers() []int {
	nums := make([]int, 0, len(r.scenes))
	for n := range r.scenes {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	return nums
}

// appendDegraded records one quality-degradation note.
// Pre-conditions: note is a human-readable, credential-free explanation; blank or whitespace-only notes are ignored.
// Post-conditions: a non-blank note is appended verbatim to degradedNotes so snapshot and output surface the notes in first-seen order.
func (r *shortRunner) appendDegraded(note string) {
	if strings.TrimSpace(note) == "" {
		return
	}
	r.degradedNotes = append(r.degradedNotes, note)
}

// recomputeProvenance derives the render provenance label from the active scene tiers.
// Pre-conditions: r.scenes holds the currently active artefacts; scenes with an empty SourceTier count as unknown and are skipped.
// Post-conditions: provenance is the single agreed tier, "mixed" when known tiers disagree, and empty when no scene reports a tier.
func (r *shortRunner) recomputeProvenance() {
	var tier VideoModelTier
	seen := false
	mixed := false
	for _, n := range r.orderedSceneNumbers() {
		current := r.scenes[n].SourceTier
		if current == "" {
			continue
		}
		if !seen {
			tier, seen = current, true
			continue
		}
		if current != tier {
			mixed = true
			break
		}
	}
	switch {
	case !seen:
		r.provenance = ""
	case mixed:
		r.provenance = "mixed"
	default:
		r.provenance = string(tier)
	}
}

// isAppErrType reports whether err is a Temporal ApplicationError carrying the given error type.
// Pre-conditions: errType is one of the declared ErrType* constants; err may be nil, which is never a match.
// Post-conditions: the check unwraps wrapped errors through errors.As and has no side effects, so workflows can branch deterministically on classified failures.
func isAppErrType(err error, errType string) bool {
	var appErr *temporal.ApplicationError
	return errors.As(err, &appErr) && appErr.Type() == errType
}

const maxWorkflowErrorMessageRunes = 500

var (
	workflowErrURLCredsPattern = regexp.MustCompile(`(://)([^/\s:@]+):([^/\s@]+)@`)
	workflowErrSecretKVPattern = regexp.MustCompile(`(?i)\b(api[_-]?key|access[_-]?token|refresh[_-]?token|token|password|passwd|secret|authorization)\s*([=:])\s*([^\s,;'"&]+)`)
	workflowErrBearerPattern   = regexp.MustCompile(`(?i)\bBearer\s+[^\s,;'"&]+`)
	workflowErrSpacePattern    = regexp.MustCompile(`\s+`)
)

// sanitizeWorkflowErrorMessage converts an unhandled workflow error into a
// single-line, credential-redacted, rune-bounded string suitable for persisting
// in runs.error_message.
//
// Pre-conditions: err may be nil or arbitrarily nested/verbose.
// Post-conditions: returns a non-empty string of at most
// maxWorkflowErrorMessageRunes runes free of raw goroutine stack traces,
// control characters, URL userinfo credentials, Bearer tokens and common
// key/secret query or key-value assignments. The function is pure and
// deterministic for Temporal replay safety.
func sanitizeWorkflowErrorMessage(err error) string {
	if err == nil {
		return "workflow execution failed"
	}
	msg := err.Error()
	if idx := strings.Index(msg, "\ngoroutine "); idx >= 0 {
		msg = msg[:idx]
	}
	if idx := strings.Index(msg, "goroutine "); idx > 0 && strings.Contains(msg[idx:], "[running]:") {
		msg = msg[:idx]
	}
	var cleaned strings.Builder
	cleaned.Grow(len(msg))
	for _, r := range msg {
		if unicode.IsControl(r) {
			cleaned.WriteByte(' ')
			continue
		}
		cleaned.WriteRune(r)
	}
	s := cleaned.String()
	s = workflowErrURLCredsPattern.ReplaceAllString(s, "${1}[redacted]@")
	s = workflowErrBearerPattern.ReplaceAllString(s, "Bearer [redacted]")
	s = workflowErrSecretKVPattern.ReplaceAllString(s, "${1}${2}[redacted]")
	s = strings.TrimSpace(workflowErrSpacePattern.ReplaceAllString(s, " "))
	if s == "" {
		return "workflow execution failed"
	}
	runes := []rune(s)
	if len(runes) > maxWorkflowErrorMessageRunes {
		return string(runes[:maxWorkflowErrorMessageRunes])
	}
	return s
}
