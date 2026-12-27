package workflows

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/broll"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/script"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// =============================================================================
// M18 Pass 2A - permanent test harness for ProduceShortWorkflow.
//
// Everything declared in this file is intentionally reusable from sibling test
// files in package workflows (notably produce_short_gates_test.go in Pass 2B):
// the harness (newTestHarness / testWorkflowHarness), the fixture builders
// (newTestChannel / newTestInput / newTestScript / newTestClipKey), the
// happy-path mock registrar (registerDefaultHappyMocks), the query helper
// (queryStatus) and the in-package fakes (fakeRunRepository, fakeObjectStore,
// fakeRunner, fakeUploader, fakeQuotaChecker, fakeCompositor, fakeNotifier,
// fakeTopicDiscoverer, fakeScriptGenerator, fakeBRollFetcher, fakeMusicPicker).
//
// No external mocking library is used: only go.temporal.io/sdk/testsuite,
// github.com/stretchr/testify/require and the standard library.
// =============================================================================

// minInt64i clamps n to [0, max] for byte-slice sizing in the fakes.
//
// Post-conditions: the result always fits in an int and is never negative.
func minInt64i(n int64, max int) int {
	if n < 0 {
		return 0
	}
	if n > int64(max) {
		return max
	}
	return int(n)
}

// fakeSHA returns a deterministic pseudo SHA-256 for a key.
//
// Post-conditions: the value is 64 lowercase hex-like characters, which is what
// the production code only ever stores or compares, never re-derives.
func fakeSHA(key string) string {
	const alphabet = "0123456789abcdef"
	var b strings.Builder
	b.Grow(64)
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	for i := 0; i < 64; i++ {
		h ^= h << 13
		h ^= h >> 17
		h ^= h << 5
		b.WriteByte(alphabet[h%16])
	}
	return b.String()
}

// -----------------------------------------------------------------------------
// Object store fake
// -----------------------------------------------------------------------------

// objectEntry records one object observed by fakeObjectStore.
type objectEntry struct {
	Key         string
	SHA256      string
	Size        int64
	Body        []byte
	ContentType string
	Metadata    map[string]string
}

// fakeObjectStore is an in-memory ObjectStore double.
//
// Behaviour notes (important for the activity unit tests):
//   - HeadObject reports s3store.ErrNotFound unless the key was written or
//     explicitly seeded with seedObject, so checkpoint hits are test-controlled.
//   - GetObject / GetObjectBytes synthesise a non-empty deterministic body for
//     unknown keys. Production activities download clips, narration and
//     subtitle assets and reject empty downloads; synthesising keeps those
//     paths reachable without seeding every key.
//   - Every write is recorded in call order in Puts; every HeadObject key in
//     Heads (so "HeadObject must never be called" is assertable).
type fakeObjectStore struct {
	mu      sync.Mutex
	objects map[string]objectEntry
	jsons   map[string][]byte
	Puts    []objectEntry
	Heads   []string
	GetErr  error
	PutErr  error
}

// newFakeObjectStore builds an empty fake object store.
//
// Post-conditions: all recording slices and maps are non-nil and safe for
// concurrent use by the test suite.
func newFakeObjectStore() *fakeObjectStore {
	return &fakeObjectStore{
		objects: make(map[string]objectEntry),
		jsons:   make(map[string][]byte),
	}
}

// seedObject pre-populates a key so HeadObject reports the given SHA-256.
//
// Pre-conditions: key must be non-blank; size <= 0 selects a default size.
// Post-conditions: HeadObject(key) succeeds with the supplied SHA-256/size and
// GetObject returns a matching non-empty body.
func (f *fakeObjectStore) seedObject(key, sha256 string, size int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if size <= 0 {
		size = 4096
	}
	f.objects[key] = objectEntry{
		Key:    key,
		SHA256: sha256,
		Size:   size,
		Body:   bytes.Repeat([]byte("x"), minInt64i(size, 1<<16)),
	}
}

// PutJSON stores a deterministic payload and records the write.
func (f *fakeObjectStore) PutJSON(_ context.Context, key string, value any) (*s3store.PutResult, error) {
	if f.PutErr != nil {
		return nil, f.PutErr
	}
	body := []byte(fmt.Sprintf(`{"key":%q,"value":"%v"}`, key, value))
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jsons[key] = body
	f.objects[key] = objectEntry{Key: key, SHA256: fakeSHA(key), Size: int64(len(body)), Body: body, ContentType: "application/json"}
	f.Puts = append(f.Puts, objectEntry{Key: key, SHA256: fakeSHA(key), Size: int64(len(body)), Body: body, ContentType: "application/json"})
	return &s3store.PutResult{Key: key, Size: int64(len(body)), SHA256: fakeSHA(key), ContentType: "application/json"}, nil
}

// GetJSON returns a previously stored payload or s3store.ErrNotFound.
func (f *fakeObjectStore) GetJSON(_ context.Context, key string, target any) (s3store.ObjectMeta, error) {
	f.mu.Lock()
	body, ok := f.jsons[key]
	f.mu.Unlock()
	if !ok {
		return s3store.ObjectMeta{}, fmt.Errorf("get json %s: %w", key, s3store.ErrNotFound)
	}
	if ptr, ok2 := target.(*[]byte); ok2 && ptr != nil {
		*ptr = append((*ptr)[:0], body...)
	}
	return s3store.ObjectMeta{Key: key, Size: int64(len(body)), SHA256: fakeSHA(key), ContentType: "application/json"}, nil
}

// PutObject stores the readable payload and records the write.
//
// Pre-conditions: body must be non-nil and readable to EOF.
func (f *fakeObjectStore) PutObject(_ context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*s3store.PutResult, error) {
	if f.PutErr != nil {
		return nil, f.PutErr
	}
	var raw []byte
	if body != nil {
		b, err := io.ReadAll(body)
		if err != nil {
			return nil, fmt.Errorf("read body for %s: %w", key, err)
		}
		raw = b
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = objectEntry{Key: key, SHA256: fakeSHA(key), Size: int64(len(raw)), Body: raw, ContentType: contentType, Metadata: metadata}
	f.Puts = append(f.Puts, objectEntry{Key: key, SHA256: fakeSHA(key), Size: int64(len(raw)), Body: raw, ContentType: contentType, Metadata: metadata})
	return &s3store.PutResult{Key: key, Size: int64(len(raw)), SHA256: fakeSHA(key), ContentType: contentType}, nil
}

// GetObject returns a non-empty deterministic body, synthesised for unknown keys.
func (f *fakeObjectStore) GetObject(_ context.Context, key string) (io.ReadCloser, s3store.ObjectMeta, error) {
	if f.GetErr != nil {
		return nil, s3store.ObjectMeta{}, f.GetErr
	}
	f.mu.Lock()
	entry, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		body := []byte("fake-object-body:" + key)
		return io.NopCloser(bytes.NewReader(body)), s3store.ObjectMeta{Key: key, Size: int64(len(body)), SHA256: fakeSHA(key)}, nil
	}
	return io.NopCloser(bytes.NewReader(entry.Body)), s3store.ObjectMeta{Key: key, Size: entry.Size, SHA256: entry.SHA256, ContentType: entry.ContentType}, nil
}

// GetObjectBytes mirrors GetObject as a byte slice.
func (f *fakeObjectStore) GetObjectBytes(ctx context.Context, key string, _ bool) ([]byte, s3store.ObjectMeta, error) {
	rc, meta, err := f.GetObject(ctx, key)
	if err != nil {
		return nil, s3store.ObjectMeta{}, err
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(rc)
	if err != nil {
		return nil, s3store.ObjectMeta{}, err
	}
	return raw, meta, nil
}

// HeadObject reports s3store.ErrNotFound for unseeded keys and records the key.
func (f *fakeObjectStore) HeadObject(_ context.Context, key string) (s3store.ObjectMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Heads = append(f.Heads, key)
	entry, ok := f.objects[key]
	if !ok {
		return s3store.ObjectMeta{}, fmt.Errorf("head %s: %w", key, s3store.ErrNotFound)
	}
	return s3store.ObjectMeta{Key: key, Size: entry.Size, SHA256: entry.SHA256, ContentType: entry.ContentType, Metadata: entry.Metadata}, nil
}

// headCalls returns a snapshot of the keys passed to HeadObject.
func (f *fakeObjectStore) headCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.Heads...)
}

// putKeys returns the keys passed to PutObject/PutJSON in call order.
func (f *fakeObjectStore) putKeys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.Puts))
	for _, p := range f.Puts {
		out = append(out, p.Key)
	}
	return out
}

// -----------------------------------------------------------------------------
// Run repository fake
// -----------------------------------------------------------------------------

// stateTransition records one UpdateRunState call observed by the repository.
type stateTransition struct {
	WorkflowID  string
	State       db.RunState
	GateVersion int
	Created     bool
}

// oauthRecord records one RecordChannelOAuthError call.
type oauthRecord struct {
	ChannelID  int64
	Status     db.OAuthStatus
	ReasonCode string
}

// fakeRunRepository is an in-memory RunRepository double recording every state
// transition, review decision and OAuth downgrade.
type fakeRunRepository struct {
	mu             sync.Mutex
	Runs           map[string]db.Run
	Transitions    []stateTransition
	OAuthRecords   []oauthRecord
	Decisions      []db.ReviewDecision
	Channels       map[int64]db.Channel
	ChannelSlugs   map[string]db.Channel
	CreateRunErr   error
	UpdateStateErr error
	OAuthErr       error
}

// newFakeRunRepository builds an empty repository double.
//
// Post-conditions: all maps and slices are non-nil and usable concurrently.
func newFakeRunRepository() *fakeRunRepository {
	return &fakeRunRepository{
		Runs:         make(map[string]db.Run),
		Channels:     make(map[int64]db.Channel),
		ChannelSlugs: make(map[string]db.Channel),
	}
}

// CreateRun stores the run when it is unknown.
func (f *fakeRunRepository) CreateRun(_ context.Context, run db.Run) error {
	if f.CreateRunErr != nil {
		return f.CreateRunErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.Runs[run.WorkflowID]; !ok {
		f.Runs[run.WorkflowID] = run
	}
	return nil
}

// GetRun returns the stored run or db.ErrNotFound.
func (f *fakeRunRepository) GetRun(_ context.Context, workflowID string) (db.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.Runs[workflowID]
	if !ok {
		return db.Run{}, fmt.Errorf("run %s: %w", workflowID, db.ErrNotFound)
	}
	return run, nil
}

// UpdateRunState implements RunRepository: it stamps the state and optional
// error message onto the stored run and records the transition.
//
// Pre-conditions: workflowID must be non-empty, state must be a declared
// db.RunState value, and errMsg is nil for a clean transition.
// Post-conditions: the run is created when unknown, its State and ErrorMessage
// match the arguments, the transition is observable through transitions(), and a
// non-nil UpdateStateErr is returned without touching stored state.
func (f *fakeRunRepository) UpdateRunState(_ context.Context, workflowID string, state db.RunState, errMsg *string) error {
	if f.UpdateStateErr != nil {
		return f.UpdateStateErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.Runs[workflowID]
	if !ok {
		run = db.Run{WorkflowID: workflowID}
	}
	run.State = state
	run.ErrorMessage = errMsg
	f.Runs[workflowID] = run
	f.Transitions = append(f.Transitions, stateTransition{WorkflowID: workflowID, State: state})
	return nil
}

// UpdateRun implements RunRepository: it merges populated artifacts/metadata and
// stamps state, expires_at, quota_deferred_until and error_message onto the stored run.
//
// Pre-conditions: incoming.WorkflowID and incoming.State must be non-empty.
// Post-conditions: stored run reflects the transition and latest populated artifact keys.
func (f *fakeRunRepository) UpdateRun(_ context.Context, incoming db.Run) error {
	if f.UpdateStateErr != nil {
		return f.UpdateStateErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.Runs[incoming.WorkflowID]
	if !ok {
		run = db.Run{WorkflowID: incoming.WorkflowID}
	}
	run.State = incoming.State
	run.ErrorMessage = incoming.ErrorMessage
	run.ExpiresAt = incoming.ExpiresAt
	run.QuotaDeferredUntil = incoming.QuotaDeferredUntil
	if incoming.GateVersion > 0 {
		run.GateVersion = incoming.GateVersion
	}
	if incoming.TopicID != nil {
		run.TopicID = incoming.TopicID
	}
	if incoming.ScriptS3Key != nil {
		run.ScriptS3Key = incoming.ScriptS3Key
	}
	if incoming.FinalS3Key != nil {
		run.FinalS3Key = incoming.FinalS3Key
	}
	if incoming.FinalSizeBytes != nil {
		run.FinalSizeBytes = incoming.FinalSizeBytes
	}
	if incoming.ThumbnailS3Key != nil {
		run.ThumbnailS3Key = incoming.ThumbnailS3Key
	}
	if incoming.ContactSheetS3Key != nil {
		run.ContactSheetS3Key = incoming.ContactSheetS3Key
	}
	if incoming.WordTimingsS3Key != nil {
		run.WordTimingsS3Key = incoming.WordTimingsS3Key
	}
	if len(incoming.ActiveSceneVersions) > 0 && string(incoming.ActiveSceneVersions) != "{}" {
		run.ActiveSceneVersions = incoming.ActiveSceneVersions
	}
	if incoming.RenderProvenance != "" {
		run.RenderProvenance = incoming.RenderProvenance
	}
	if incoming.DegradedReason != nil {
		run.DegradedReason = incoming.DegradedReason
	}
	if incoming.YTVideoID != nil {
		run.YTVideoID = incoming.YTVideoID
	}
	f.Runs[incoming.WorkflowID] = run
	f.Transitions = append(f.Transitions, stateTransition{WorkflowID: incoming.WorkflowID, State: incoming.State})
	return nil
}

// RecordReviewDecision stores the decision and stamps an incrementing ID.
func (f *fakeRunRepository) RecordReviewDecision(_ context.Context, decision db.ReviewDecision) (db.ReviewDecision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if decision.DecidedAt.IsZero() {
		decision.DecidedAt = time.Now().UTC()
	}
	decision.ID = int64(len(f.Decisions) + 1)
	f.Decisions = append(f.Decisions, decision)
	return decision, nil
}

// GetChannelByID returns the seeded channel or db.ErrNotFound.
func (f *fakeRunRepository) GetChannelByID(_ context.Context, id int64) (db.Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch, ok := f.Channels[id]
	if !ok {
		return db.Channel{}, fmt.Errorf("channel %d: %w", id, db.ErrNotFound)
	}
	return ch, nil
}

// GetChannelBySlug returns the seeded channel or db.ErrNotFound.
func (f *fakeRunRepository) GetChannelBySlug(_ context.Context, slug string) (db.Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch, ok := f.ChannelSlugs[slug]
	if !ok {
		return db.Channel{}, fmt.Errorf("channel %s: %w", slug, db.ErrNotFound)
	}
	return ch, nil
}

// RecordChannelOAuthError records the OAuth downgrade call.
func (f *fakeRunRepository) RecordChannelOAuthError(_ context.Context, channelID int64, status db.OAuthStatus, reasonCode string) error {
	if f.OAuthErr != nil {
		return f.OAuthErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.OAuthRecords = append(f.OAuthRecords, oauthRecord{ChannelID: channelID, Status: status, ReasonCode: reasonCode})
	return nil
}

// transitions returns a snapshot of the recorded state transitions.
func (f *fakeRunRepository) transitions() []stateTransition {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]stateTransition(nil), f.Transitions...)
}

// states returns the ordered list of observed run states.
func (f *fakeRunRepository) states() []db.RunState {
	out := make([]db.RunState, 0)
	for _, tr := range f.transitions() {
		out = append(out, tr.State)
	}
	return out
}

// oauthCalls returns a snapshot of the recorded OAuth downgrades.
func (f *fakeRunRepository) oauthCalls() []oauthRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]oauthRecord(nil), f.OAuthRecords...)
}

// decisionCalls returns a snapshot of the recorded review decisions.
func (f *fakeRunRepository) decisionCalls() []db.ReviewDecision {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]db.ReviewDecision(nil), f.Decisions...)
}

// =============================================================================
// Workflow harness
// =============================================================================

// testWorkflowHarness bundles the Temporal test environment, the activity struct
// receivers used for registration and the inputs recorded by the mock callbacks.
//
// Pre-conditions: instances are created exclusively by newTestHarness.
// Post-conditions: every recorded slice is guarded by mu, so the activity mock
// callbacks and the test body can read and append them concurrently.
type testWorkflowHarness struct {
	Suite            testsuite.WorkflowTestSuite
	Env              *testsuite.TestWorkflowEnvironment
	CPU              *CPUActivities
	GPU              *GPUActivities
	BatchGPU         *BatchGPUActivities
	mu               sync.Mutex
	NotifyCalls      []NotifyReviewInput
	RenderCalls      []RenderSceneVideoInput
	CompositeCalls   []CompositeVideoInput
	ReburnCalls      []ReburnSubtitlesInput
	UpdateStateCalls []UpdateRunStateInput
	UploadCalls      []UploadYouTubeInput
}

// newTestHarness builds a deterministic workflow environment with the workflow and
// both activity struct receivers registered.
//
// Pre-conditions: t must be the live *testing.T owned by the calling test.
// Post-conditions: h.Env is ready for mocks and ExecuteWorkflow; the caller still
// owns AssertExpectations.
func newTestHarness(t *testing.T) *testWorkflowHarness {
	t.Helper()

	h := &testWorkflowHarness{}
	h.Env = h.Suite.NewTestWorkflowEnvironment()
	h.CPU = &CPUActivities{}
	h.GPU = &GPUActivities{}
	h.BatchGPU = &BatchGPUActivities{}

	h.Env.RegisterWorkflow(ProduceShortWorkflow)
	h.Env.RegisterActivity(h.CPU)
	h.Env.RegisterActivity(h.GPU)
	h.Env.RegisterActivity(h.BatchGPU)

	return h
}

// record appends v to dst under the harness mutex.
//
// Pre-conditions: dst must point at one of the harness recording slices.
// Post-conditions: dst contains every value recorded so far, with v last.
func record[T any](h *testWorkflowHarness, dst *[]T, v T) {
	h.mu.Lock()
	defer h.mu.Unlock()
	*dst = append(*dst, v)
}

// anyArgs returns the mock matchers for activities taking a context and one input
// struct. A helper is required because testify rejects func values in On.
func anyArgs() []any {
	return []any{mock.Anything, mock.Anything}
}

// notifyCalls returns the recorded review notifications delivered for gate.
//
// Pre-conditions: gate must be a valid notify.Gate value.
// Post-conditions: the result is a stable-order snapshot copy, empty when the gate
// never notified.
func (h *testWorkflowHarness) notifyCalls(gate notify.Gate) []NotifyReviewInput {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]NotifyReviewInput, 0, len(h.NotifyCalls))
	for _, in := range h.NotifyCalls {
		if in.Gate == gate {
			out = append(out, in)
		}
	}
	return out
}

// newTestChannel returns the fully populated tech-news channel configuration.
//
// Pre-conditions: policy and action must be valid config enum values.
// Post-conditions: the channel is enabled and carries the silicon brand kit.
func newTestChannel(policy config.GatePolicy, action config.TimeoutAction) config.ChannelConfig {
	return config.ChannelConfig{
		Slug:                   "tech-news",
		Niche:                  "tech-news",
		VoicePreset:            "orpheus:tara",
		MusicGenre:             "synth_minimal",
		GatePolicy:             policy,
		ScriptGateTimeoutHours: 24,
		FinalGateTimeoutHours:  168,
		TimeoutAction:          action,
		BrandTokens: config.BrandTokens{
			LUTName:          "silicon_cool_clean.cube",
			FontFile:         "SpaceGrotesk-Bold.ttf",
			PrimaryColor:     "#F4F4F6",
			ActiveWordColor:  "#38BDF8",
			FluxStyleAnchor:  "studio",
			WanMotionProfile: "pan",
			SeriesBadgeLabel: "SILICON",
			VoiceFallback:    "af_bella",
		},
		Enabled: true,
	}
}

// newTestInput returns the canonical run input for a tech-news short.
//
// Pre-conditions: policy and action must be valid config enum values.
// Post-conditions: the workflow id encodes slug, date and source hash.
func newTestInput(policy config.GatePolicy, action config.TimeoutAction) ProduceShortInput {
	return ProduceShortInput{
		WorkflowID:    "short-tech-news-20261207-abcdef123456",
		Channel:       newTestChannel(policy, action),
		ChannelID:     1,
		PriorityRank:  10,
		PrivacyStatus: youtube.PrivacyPublic,
	}
}

// newTestScript returns a schema v1 five-scene script totalling 30 seconds.
//
// Pre-conditions: none.
// Post-conditions: scenes are numbered 1..5 with DurationSec 6 each.
func newTestScript() script.ShortScript {
	scenes := make([]script.Scene, 0, 5)
	for i := 1; i <= 5; i++ {
		scenes = append(scenes, script.Scene{
			SceneNumber: i,
			DurationSec: 6,
		})
	}

	return script.ShortScript{
		Title:           "Three Breakthroughs",
		Hook:            "Watch this quick fact",
		Scenes:          scenes,
		Tags:            []string{"#Shorts", "tech"},
		Description:     "Tech short",
		ThumbnailPrompt: "Studio tech",
		Niche:           "tech-news",
		SchemaVersion:   1,
	}
}

// registerDefaultHappyMocks registers every activity with a passing result and
// records the inputs of the activities that mutate state or publish.
//
// Pre-conditions: h must come from newTestHarness and no other mock may already be
// registered for the same activity.
// Post-conditions: Env.AssertExpectations passes for a full happy-path run.
func registerDefaultHappyMocks(h *testWorkflowHarness) {
	h.Env.OnActivity(h.CPU.UpdateRunStateActivity, anyArgs()...).
		Return(func(ctx context.Context, in UpdateRunStateInput) error {
			record(h, &h.UpdateStateCalls, in)
			return nil
		})

	h.Env.OnActivity(h.CPU.DiscoverTopicActivity, anyArgs()...).
		Return(DiscoverTopicOutput{
			Topic: db.Topic{
				ID:            42,
				ChannelID:     1,
				Title:         "Topic",
				Summary:       "Summary",
				SourceURL:     "https://example.com/1",
				SourceURLHash: "abcdef1234567890",
			},
		}, nil)

	h.Env.OnActivity(h.CPU.GenerateScriptActivity, anyArgs()...).
		Return(GenerateScriptOutput{
			Script:      newTestScript(),
			ScriptS3Key: "runs/wf/script_v1.json",
			SHA256:      "sha-script",
		}, nil)

	h.Env.OnActivity(h.CPU.FetchFallbackBRollActivity, anyArgs()...).
		Return(FetchFallbackBRollOutput{
			SceneStockKeys: map[int][]string{
				1: {"runs/wf/stock_candidates/scene_01_1.mp4"},
				2: {"runs/wf/stock_candidates/scene_02_1.mp4"},
				3: {"runs/wf/stock_candidates/scene_03_1.mp4"},
				4: {"runs/wf/stock_candidates/scene_04_1.mp4"},
				5: {"runs/wf/stock_candidates/scene_05_1.mp4"},
			},
			BGMTrack: &broll.MusicTrack{
				ID:            "synth-minimal-01",
				Title:         "Neon Grid",
				Genre:         "synth_minimal",
				Niche:         "tech-news",
				S3Key:         "bgm/synth.mp3",
				DurationSec:   30,
				ContentIDFree: true,
			},
			BGMS3Key: "bgm/synth.mp3",
		}, nil)

	h.Env.OnActivity(h.BatchGPU.PauseLLMActivity, mock.Anything).
		Return(PauseLLMOutput{Mode: gpuexec.PauseModeSystemdStop}, nil)

	h.Env.OnActivity(h.BatchGPU.RestoreLLMActivity, anyArgs()...).
		Return(nil)

	h.Env.OnActivity(h.GPU.SynthesizeNarrationActivity, anyArgs()...).
		Return(SynthesizeNarrationOutput{
			NarrationS3Key:       "runs/wf/narration_v1.wav",
			SentenceTimingsS3Key: "runs/wf/sentence_timings.json",
			ModelUsed:            "orpheus",
		}, nil)

	h.Env.OnActivity(h.GPU.AlignSubtitlesActivity, anyArgs()...).
		Return(AlignSubtitlesOutput{
			WordTimingsS3Key: "runs/wf/word_timings.json",
			WERReportS3Key:   "runs/wf/wer_report.json",
			SubtitlesS3Key:   "runs/wf/subtitles_v1.ass",
		}, nil)

	h.Env.OnActivity(h.GPU.GenerateKeyframesActivity, anyArgs()...).
		Return(func(ctx context.Context, in GenerateKeyframesInput) (GenerateKeyframesOutput, error) {
			ver := in.ThumbnailVersion
			if ver <= 0 {
				ver = 1
			}
			keys := make(map[int]string, len(in.SceneNumbers))
			for _, s := range in.SceneNumbers {
				keys[s] = fmt.Sprintf("runs/wf/keyframes/scene_%02d_v%d.png", s, ver)
			}
			return GenerateKeyframesOutput{
				KeyframeS3Keys: keys,
				ThumbnailS3Key: "runs/wf/thumbnail_v1.png",
			}, nil
		})

	h.Env.OnActivity(h.CPU.NotifyReviewActivity, anyArgs()...).
		Return(func(ctx context.Context, in NotifyReviewInput) (NotifyReviewOutput, error) {
			record(h, &h.NotifyCalls, in)
			return NotifyReviewOutput{
				MessageID: 1,
				ChatID:    "123",
				DeepLink:  "https://shorts.paulojauregui.com/review/wf",
			}, nil
		})

	h.Env.OnActivity(h.GPU.RenderSceneVideoActivity, anyArgs()...).
		Return(func(ctx context.Context, in RenderSceneVideoInput) (RenderSceneVideoOutput, error) {
			record(h, &h.RenderCalls, in)
			return RenderSceneVideoOutput{
				SceneNumber: in.SceneNumber,
				ClipVersion: in.ClipVersion,
				ClipS3Key:   fmt.Sprintf("runs/wf/clips/scene_%02d_v%d.mp4", in.SceneNumber, in.ClipVersion),
				SHA256:      "sha-clip",
				ModelTier:   in.ModelTier,
				ModelUsed:   string(in.ModelTier),
			}, nil
		})

	h.Env.OnActivity(h.CPU.CompositeVideoActivity, anyArgs()...).
		Return(func(ctx context.Context, in CompositeVideoInput) (CompositeVideoOutput, error) {
			record(h, &h.CompositeCalls, in)
			return CompositeVideoOutput{
				FinalS3Key:         fmt.Sprintf("runs/wf/final_v%d.mp4", in.FinalVersion),
				ContactSheetS3Key:  fmt.Sprintf("runs/wf/contact_sheet_v%d.png", in.FinalVersion),
				AudioEnvelopeS3Key: "runs/wf/audio_envelope.json",
				FinalSizeBytes:     1024,
				ASSDialogueCount:   5,
			}, nil
		})

	h.Env.OnActivity(h.CPU.ReburnSubtitlesActivity, anyArgs()...).
		Return(func(ctx context.Context, in ReburnSubtitlesInput) (ReburnSubtitlesOutput, error) {
			record(h, &h.ReburnCalls, in)
			return ReburnSubtitlesOutput{
				WordTimingsS3Key: "runs/wf/word_timings.json",
				SubtitlesS3Key:   fmt.Sprintf("runs/wf/subtitles_v%d.ass", in.NewVersion),
				DialogueCount:    5,
			}, nil
		})

	h.Env.OnActivity(h.CPU.CheckQuotaActivity, anyArgs()...).
		Return(CheckQuotaOutput{
			Allowed: true,
			Status: youtube.QuotaStatus{
				DailyLimit:     10000,
				UnitsRemaining: 8350,
			},
		}, nil)

	h.Env.OnActivity(h.CPU.UploadYouTubeActivity, anyArgs()...).
		Return(func(ctx context.Context, in UploadYouTubeInput) (UploadYouTubeOutput, error) {
			record(h, &h.UploadCalls, in)
			return UploadYouTubeOutput{
				Result: youtube.UploadResult{
					VideoID:   "yt-vid-123",
					ChannelID: in.ChannelID,
				},
			}, nil
		})
}

// queryStatus runs the workflow_status query against a started environment.
//
// Pre-conditions: env must host a workflow exposing the workflow_status query.
// Post-conditions: returns the decoded snapshot or fails t on any error.
func queryStatus(t *testing.T, env *testsuite.TestWorkflowEnvironment) WorkflowStatusSnapshot {
	t.Helper()

	result, err := env.QueryWorkflow("workflow_status")
	require.NoError(t, err)

	var snap WorkflowStatusSnapshot
	require.NoError(t, result.Get(&snap))
	return snap
}

// =============================================================================
// Core workflow behaviour tests (Pass 2A).
// =============================================================================

// TestProduceShort_HappyPath_GateScriptAndFinal drives a full run under the
// strictest gate policy, approving both review gates step by step.
//
// Pre-conditions: newTestHarness and registerDefaultHappyMocks must succeed; the
// GPU video window is released by the ReadyForVideoWindow signal.
// Post-conditions: the run reaches RunStatePublished with the mocked YouTube id,
// the A14B provenance, five scene renders, one composite and exactly one review
// notification per gate.
func TestProduceShort_HappyPath_GateScriptAndFinal(t *testing.T) {
	h := newTestHarness(t)
	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateAwaitingScriptGate, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalApproveScript, ApproveScriptSignalPayload{
			Reviewer: "paulo", Gate: notify.GateScript, GateVersion: 1, Source: "web",
		})
	}, 1*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateReadyForVideoWindow, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 2*time.Minute)

	h.Env.RegisterDelayedCallback(func() {
		require.Equal(t, db.RunStateAwaitingFinalReview, queryStatus(t, h.Env).State)
		h.Env.SignalWorkflow(SignalApprovePublish, ApprovePublishSignalPayload{
			Reviewer: "paulo", Gate: notify.GateFinal, GateVersion: 1, Source: "web",
		})
	}, 3*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScriptAndFinal, config.TimeoutActionExpireAndArchive))

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "yt-vid-123", out.YTVideoID)
	require.Equal(t, string(VideoModelTierA14B), out.RenderProvenance)
	require.Len(t, h.RenderCalls, 5)
	require.Len(t, h.CompositeCalls, 1)
	require.Len(t, h.notifyCalls(notify.GateScript), 1)
	require.Len(t, h.notifyCalls(notify.GateFinal), 1)
	var sawFinalSize bool
	for _, call := range h.UpdateStateCalls {
		if call.State == db.RunStateAwaitingFinalReview || call.State == db.RunStatePublished {
			if call.FinalSizeBytes != nil && *call.FinalSizeBytes == 1024 {
				sawFinalSize = true
			}
		}
	}
	require.True(t, sawFinalSize, "expected FinalSizeBytes to be persisted after compositing")
}

// TestProduceShort_PreferredVideoModelTier5B_SkipsA14BWithoutDegradation
// verifies that starting at VideoModelTier5B skips A14B completely, executes 5B
// at attempt 1 without recording a degraded warning, and persists clean
// wan2.2-ti2v-5b provenance.
//
// Pre-conditions: PreferredVideoModelTier is VideoModelTier5B on a normal run.
// Post-conditions: zero A14B render calls occur, all five scenes use 5B with
// Attempt == 1, out.DegradedReason is empty, and RenderProvenance is 5B.
func TestProduceShort_PreferredVideoModelTier5B_SkipsA14BWithoutDegradation(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	in := newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive)
	in.PreferredVideoModelTier = VideoModelTier5B

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, in)

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "", out.DegradedReason)
	require.Equal(t, string(VideoModelTier5B), out.RenderProvenance)
	require.Len(t, h.RenderCalls, 5)
	for _, call := range h.RenderCalls {
		require.Equal(t, VideoModelTier5B, call.ModelTier)
		require.Equal(t, 1, call.Attempt)
	}
}

// TestProduceShort_AutoRenderSkipsBothGates asserts the fully automated policy
// publishes without any human interaction.
//
// Pre-conditions: the video window signal is the only external input.
// Post-conditions: the run is published, no review notification is sent, five
// scenes render and exactly one upload happens.
func TestProduceShort_AutoRenderSkipsBothGates(t *testing.T) {
	h := newTestHarness(t)
	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Len(t, h.NotifyCalls, 0)
	require.Len(t, h.RenderCalls, 5)
	require.Len(t, h.UploadCalls, 1)
}

// TestProduceShort_GateScriptSkipsFinalGate asserts the script-only policy
// notifies the script gate once and auto-publishes the final cut.
//
// Pre-conditions: the script approval and the video window signal are delivered
// in order.
// Post-conditions: the run is published with one script notification and zero
// final-review notifications.
func TestProduceShort_GateScriptSkipsFinalGate(t *testing.T) {
	h := newTestHarness(t)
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

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyGateScript, config.TimeoutActionExpireAndArchive))

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Len(t, h.notifyCalls(notify.GateScript), 1)
	require.Len(t, h.notifyCalls(notify.GateFinal), 0)
}

// TestProduceShort_OOMDowngrade_A14BTo5BToStock forces CUDA OOM failures on the
// preferred tiers and asserts the per-scene downgrade ladder.
//
// Pre-conditions: the failing RenderSceneVideoActivity expectations must be
// registered before registerDefaultHappyMocks so testify matches them first.
// Post-conditions: the run still publishes, provenance is "mixed", a degradation
// reason is reported and scene 3 composites the stock candidate clip.
func TestProduceShort_OOMDowngrade_A14BTo5BToStock(t *testing.T) {
	h := newTestHarness(t)

	oom := func(msg string) error {
		return temporal.NewNonRetryableApplicationError(msg, ErrTypeGPUOOM, nil)
	}

	h.Env.OnActivity(h.GPU.RenderSceneVideoActivity, mock.Anything,
		mock.MatchedBy(func(in RenderSceneVideoInput) bool {
			return in.SceneNumber == 2 && in.ModelTier == VideoModelTierA14B
		})).Return(RenderSceneVideoOutput{}, oom("cuda oom")).Once()

	h.Env.OnActivity(h.GPU.RenderSceneVideoActivity, mock.Anything,
		mock.MatchedBy(func(in RenderSceneVideoInput) bool {
			return in.SceneNumber == 3 && in.ModelTier == VideoModelTierA14B
		})).Return(RenderSceneVideoOutput{}, oom("cuda oom")).Once()

	h.Env.OnActivity(h.GPU.RenderSceneVideoActivity, mock.Anything,
		mock.MatchedBy(func(in RenderSceneVideoInput) bool {
			return in.SceneNumber == 3 && in.ModelTier == VideoModelTier5B
		})).Return(RenderSceneVideoOutput{}, oom("cuda oom 5b")).Once()

	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "mixed", out.RenderProvenance)
	require.NotEmpty(t, out.DegradedReason)
	require.NotEmpty(t, h.CompositeCalls)
	require.Greater(t, len(h.CompositeCalls[0].SceneClipS3Keys), 2)
	require.Equal(t, "runs/wf/stock_candidates/scene_03_1.mp4", h.CompositeCalls[0].SceneClipS3Keys[2])
}

// TestProduceShort_UnavailableDowngrade_A14BTo5B verifies that an unavailable
// A14B model (ErrTypeStageUnavailable) downgrades scene rendering to 5B.
//
// Pre-conditions: newTestHarness with A14B mocked to return a retryable
// ErrTypeStageUnavailable error and default happy mocks for 5B.
// Post-conditions: the workflow completes, scene 2 renders on 5B, provenance is
// "mixed", and DegradedReason records the unavailable downgrade.
func TestProduceShort_UnavailableDowngrade_A14BTo5B(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)

	unavailable := func(msg string) error {
		return temporal.NewApplicationError(msg, ErrTypeStageUnavailable)
	}

	h.Env.OnActivity(h.GPU.RenderSceneVideoActivity, mock.Anything,
		mock.MatchedBy(func(in RenderSceneVideoInput) bool {
			return in.SceneNumber == 2 && in.ModelTier == VideoModelTierA14B
		})).Return(RenderSceneVideoOutput{}, unavailable("model unavailable offline")).Twice()

	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))

	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	var out ProduceShortOutput
	require.NoError(t, h.Env.GetWorkflowResult(&out))
	require.Equal(t, db.RunStatePublished, out.FinalState)
	require.Equal(t, "mixed", out.RenderProvenance)
	require.Contains(t, out.DegradedReason, "scene 2 a14b unavailable -> downgraded to 5b")
}

// TestProduceShortWorkflow_PauseAndRestoreLLMAroundPreProd_Success verifies
// that PREPROD pauses the resident LLM before SynthesizeNarrationActivity and
// restores it with the returned mode after GenerateKeyframesActivity.
//
// Pre-conditions: newTestHarness with ordered mock hooks for Pause/TTS/Align/Image/Restore.
// Post-conditions: observed call order is pause -> tts -> align -> keyframes -> restore
// and RestoreLLMActivity receives PauseModeSystemdStop.
func TestProduceShortWorkflow_PauseAndRestoreLLMAroundPreProd_Success(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	var mu sync.Mutex
	var order []string
	var restoredModes []gpuexec.PauseMode

	push := func(step string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, step)
	}

	h.Env.OnActivity(h.BatchGPU.PauseLLMActivity, mock.Anything).
		Return(func(_ context.Context) (PauseLLMOutput, error) {
			push("pause")
			return PauseLLMOutput{Mode: gpuexec.PauseModeSystemdStop}, nil
		})
	h.Env.OnActivity(h.GPU.SynthesizeNarrationActivity, anyArgs()...).
		Return(func(_ context.Context, _ SynthesizeNarrationInput) (SynthesizeNarrationOutput, error) {
			push("tts")
			return SynthesizeNarrationOutput{
				NarrationS3Key:       "runs/wf/narration_v1.wav",
				SentenceTimingsS3Key: "runs/wf/sentence_timings.json",
				ModelUsed:            "orpheus",
			}, nil
		})
	h.Env.OnActivity(h.GPU.AlignSubtitlesActivity, anyArgs()...).
		Return(func(_ context.Context, _ AlignSubtitlesInput) (AlignSubtitlesOutput, error) {
			push("align")
			return AlignSubtitlesOutput{
				WordTimingsS3Key: "runs/wf/word_timings.json",
				WERReportS3Key:   "runs/wf/wer_report.json",
				SubtitlesS3Key:   "runs/wf/subtitles_v1.ass",
			}, nil
		})
	h.Env.OnActivity(h.GPU.GenerateKeyframesActivity, anyArgs()...).
		Return(func(_ context.Context, in GenerateKeyframesInput) (GenerateKeyframesOutput, error) {
			push("keyframes")
			keys := make(map[int]string, len(in.SceneNumbers))
			for _, s := range in.SceneNumbers {
				keys[s] = fmt.Sprintf("runs/wf/keyframes/scene_%02d_v1.png", s)
			}
			return GenerateKeyframesOutput{KeyframeS3Keys: keys, ThumbnailS3Key: "runs/wf/thumbnail_v1.png"}, nil
		})
	h.Env.OnActivity(h.BatchGPU.RestoreLLMActivity, anyArgs()...).
		Return(func(_ context.Context, in RestoreLLMInput) error {
			push("restore")
			mu.Lock()
			restoredModes = append(restoredModes, in.Mode)
			mu.Unlock()
			return nil
		})

	registerDefaultHappyMocks(h)

	h.Env.RegisterDelayedCallback(func() {
		h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
			BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
		})
	}, 1*time.Minute)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
	require.True(t, h.Env.IsWorkflowCompleted())
	require.NoError(t, h.Env.GetWorkflowError())

	mu.Lock()
	gotOrder := append([]string(nil), order...)
	gotModes := append([]gpuexec.PauseMode(nil), restoredModes...)
	mu.Unlock()

	require.Equal(t, []string{"pause", "tts", "align", "keyframes", "restore"}, gotOrder)
	require.Equal(t, []gpuexec.PauseMode{gpuexec.PauseModeSystemdStop}, gotModes)
}

// TestProduceShortWorkflow_RestoresLLMOnPreProdFailure verifies that when a
// PREPROD GPU stage fails, deferred RestoreLLMActivity still runs cleanly while
// preserving the original stage error.
//
// Pre-conditions: SynthesizeNarrationActivity returns a non-retryable STAGE_DATA_ERR.
// Post-conditions: PauseLLMActivity and RestoreLLMActivity each ran once, and the
// workflow fails with the TTS error.
func TestProduceShortWorkflow_RestoresLLMOnPreProdFailure(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	var mu sync.Mutex
	pauseCalls := 0
	restoreCalls := 0

	h.Env.OnActivity(h.BatchGPU.PauseLLMActivity, mock.Anything).
		Return(func(_ context.Context) (PauseLLMOutput, error) {
			mu.Lock()
			pauseCalls++
			mu.Unlock()
			return PauseLLMOutput{Mode: gpuexec.PauseModeSleepL2}, nil
		})
	h.Env.OnActivity(h.BatchGPU.RestoreLLMActivity, anyArgs()...).
		Return(func(_ context.Context, in RestoreLLMInput) error {
			mu.Lock()
			restoreCalls++
			mu.Unlock()
			require.Equal(t, gpuexec.PauseModeSleepL2, in.Mode)
			return nil
		})
	h.Env.OnActivity(h.GPU.SynthesizeNarrationActivity, anyArgs()...).
		Return(SynthesizeNarrationOutput{}, temporal.NewNonRetryableApplicationError("tts failed", ErrTypeStageDataErr, nil))

	registerDefaultHappyMocks(h)

	h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
	require.True(t, h.Env.IsWorkflowCompleted())
	err := h.Env.GetWorkflowError()
	require.Error(t, err)
	require.Contains(t, err.Error(), "tts failed")

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, pauseCalls)
	require.Equal(t, 1, restoreCalls)
}

// updateStateCalls returns a copy of every UpdateRunStateActivity input
// recorded by the harness in call order.
func (h *testWorkflowHarness) updateStateCalls() []UpdateRunStateInput {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]UpdateRunStateInput(nil), h.UpdateStateCalls...)
}

// TestProduceShortWorkflow_PersistsFailedStateOnUnhandledError verifies that an
// unhandled activity error after the run row has been created persists
// db.RunStateFailed with a sanitized, bounded error_message via a disconnected
// context without overwriting the original workflow error, and that failures
// prior to initial row creation do not emit a stray FAILED update.
func TestProduceShortWorkflow_PersistsFailedStateOnUnhandledError(t *testing.T) {
	t.Parallel()

	t.Run("persists sanitized failed state after run created", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		rawErr := "upstream failed at postgres://ytf:supersecret@db:5432/ytf?api_key=leak123 Bearer tok999\ngoroutine 1 [running]:\nmain.boom()"
		h.Env.OnActivity(h.CPU.GenerateScriptActivity, anyArgs()...).
			Return(GenerateScriptOutput{}, temporal.NewNonRetryableApplicationError(rawErr, ErrTypeInvalidInput, nil))

		registerDefaultHappyMocks(h)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
		require.True(t, h.Env.IsWorkflowCompleted())
		err := h.Env.GetWorkflowError()
		require.Error(t, err)
		require.Contains(t, err.Error(), "upstream failed")

		calls := h.updateStateCalls()
		require.NotEmpty(t, calls)
		last := calls[len(calls)-1]
		require.Equal(t, db.RunStateFailed, last.State)
		require.False(t, last.CreateIfMissing)
		require.NotNil(t, last.ErrorMessage)
		require.NotEmpty(t, *last.ErrorMessage)
		require.LessOrEqual(t, len([]rune(*last.ErrorMessage)), maxWorkflowErrorMessageRunes)
		require.NotContains(t, *last.ErrorMessage, "supersecret")
		require.NotContains(t, *last.ErrorMessage, "leak123")
		require.NotContains(t, *last.ErrorMessage, "tok999")
		require.NotContains(t, *last.ErrorMessage, "goroutine 1 [running]")
	})

	t.Run("does not overwrite original error when failed state sync fails", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.Env.OnActivity(h.CPU.UpdateRunStateActivity, anyArgs()...).
			Return(func(_ context.Context, in UpdateRunStateInput) error {
				record(h, &h.UpdateStateCalls, in)
				if in.State == db.RunStateFailed {
					return temporal.NewNonRetryableApplicationError("db unavailable", ErrTypeInvalidInput, nil)
				}
				return nil
			})
		h.Env.OnActivity(h.CPU.GenerateScriptActivity, anyArgs()...).
			Return(GenerateScriptOutput{}, temporal.NewNonRetryableApplicationError("original script boom", ErrTypeInvalidInput, nil))

		registerDefaultHappyMocks(h)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
		require.True(t, h.Env.IsWorkflowCompleted())
		err := h.Env.GetWorkflowError()
		require.Error(t, err)
		require.Contains(t, err.Error(), "original script boom")
		require.NotContains(t, err.Error(), "db unavailable")

		calls := h.updateStateCalls()
		require.NotEmpty(t, calls)
		require.Equal(t, db.RunStateFailed, calls[len(calls)-1].State)
	})

	t.Run("skips failed update if initial create failed", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.Env.OnActivity(h.CPU.UpdateRunStateActivity, anyArgs()...).
			Return(func(_ context.Context, in UpdateRunStateInput) error {
				record(h, &h.UpdateStateCalls, in)
				return temporal.NewNonRetryableApplicationError("initial insert failed", ErrTypeInvalidInput, nil)
			})

		registerDefaultHappyMocks(h)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
		require.True(t, h.Env.IsWorkflowCompleted())
		require.Error(t, h.Env.GetWorkflowError())

		for _, call := range h.updateStateCalls() {
			require.NotEqual(t, db.RunStateFailed, call.State)
		}
	})
}

// TestProduceShortWorkflow_WhisperXAlignedVideoDurations verifies that
// ProduceShortWorkflow forwards WhisperX-aligned per-scene float64 durations
// from AlignSubtitlesActivity into RenderSceneVideoActivity (falling back to
// float64(sc.DurationSec) whenever a scene's aligned duration is absent or
// non-positive) and into CompositeVideoActivity.SceneDurationsSec when at least
// one scene has a positive aligned duration.
//
// Pre-conditions: newTestScript yields 5 scenes each with scripted DurationSec 6.
// Post-conditions: scenes present in AlignSubtitlesOutput.SceneDurationsSec with
// positive values render with their exact float64 aligned durations, absent or
// non-positive scenes fall back to 6.0 for video rendering, and
// CompositeVideoInput.SceneDurationsSec carries the ordered aligned durations
// (or remains empty when no positive aligned duration was reported).
func TestProduceShortWorkflow_WhisperXAlignedVideoDurations(t *testing.T) {
	t.Parallel()

	t.Run("uses aligned float64 durations and falls back per missing scene", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.Env.OnActivity(h.GPU.AlignSubtitlesActivity, anyArgs()...).
			Return(AlignSubtitlesOutput{
				WordTimingsS3Key: "runs/wf/word_timings.json",
				WERReportS3Key:   "runs/wf/wer_report.json",
				SubtitlesS3Key:   "runs/wf/subtitles_v1.ass",
				SceneDurationsSec: map[int]float64{
					1: 3.425,
					2: 5.875,
					4: 7.125,
					5: 0,
				},
			}, nil)
		registerDefaultHappyMocks(h)

		h.Env.RegisterDelayedCallback(func() {
			h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
				BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
			})
		}, 1*time.Minute)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
		require.True(t, h.Env.IsWorkflowCompleted())
		require.NoError(t, h.Env.GetWorkflowError())

		require.Len(t, h.RenderCalls, 5)
		gotDurations := make(map[int]float64, len(h.RenderCalls))
		for _, call := range h.RenderCalls {
			gotDurations[call.SceneNumber] = call.DurationSec
		}
		require.Equal(t, map[int]float64{
			1: 3.425,
			2: 5.875,
			3: 6.0,
			4: 7.125,
			5: 6.0,
		}, gotDurations)
		require.Len(t, h.CompositeCalls, 1)
		require.Equal(t, []float64{3.425, 5.875, 0, 7.125, 0}, h.CompositeCalls[0].SceneDurationsSec)
	})

	t.Run("falls back to scripted DurationSec when aligner omits SceneDurationsSec", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		registerDefaultHappyMocks(h)

		h.Env.RegisterDelayedCallback(func() {
			h.Env.SignalWorkflow(SignalReadyForVideoWindow, ReadyForVideoWindowSignalPayload{
				BatchWorkflowID: "batch-1", DispatchedAt: h.Env.Now(),
			})
		}, 1*time.Minute)

		h.Env.ExecuteWorkflow(ProduceShortWorkflow, newTestInput(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive))
		require.True(t, h.Env.IsWorkflowCompleted())
		require.NoError(t, h.Env.GetWorkflowError())

		require.Len(t, h.RenderCalls, 5)
		for _, call := range h.RenderCalls {
			require.Equal(t, 6.0, call.DurationSec, "scene %d should fall back to scripted duration", call.SceneNumber)
		}
		require.Len(t, h.CompositeCalls, 1)
		require.Empty(t, h.CompositeCalls[0].SceneDurationsSec)
	})
}
