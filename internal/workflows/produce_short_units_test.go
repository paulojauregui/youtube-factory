package workflows

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
)

// -----------------------------------------------------------------------------
// Fakes for the activity unit tests.
//
// fakeObjectStore and fakeRunRepository live in produce_short_test.go and are
// reused here unchanged.
// -----------------------------------------------------------------------------

// fakeRunner is a deterministic gpuexec.Runner double.
//
// Pre-conditions: constructed as the zero value; set Err to force RunStage to fail
// and Result to control the reported stage outcome.
// Post-conditions: every call is recorded under mu so the fake is safe for
// concurrent use, RunCalls counts RunStage invocations only, and no method touches
// the host (no containers, no files, no network).
type fakeRunner struct {
	mu           sync.Mutex
	Err          error
	Result       gpuexec.StageResult
	RunCalls     int
	LastSpec     gpuexec.StageSpec
	ProgressHits int
	ReconcileErr error
	PauseErr     error
	RestoreErr   error
	Reconciles   int
	Pauses       int
	Restores     int
	LastPause    gpuexec.PauseMode
}

// ReconcileOrphans records the call and returns the configured error.
func (r *fakeRunner) ReconcileOrphans(_ context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Reconciles++
	return r.ReconcileErr
}

// PauseLLM records the call and returns the configured pause mode.
func (r *fakeRunner) PauseLLM(_ context.Context) (gpuexec.PauseMode, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Pauses++
	return gpuexec.PauseModeSleepL2, r.PauseErr
}

// RunStage records the spec and returns Err when set, Result otherwise.
//
// Post-conditions: RunCalls is incremented exactly once per call and LastSpec is
// the spec the activity passed in.
func (r *fakeRunner) RunStage(_ context.Context, spec gpuexec.StageSpec, progress func(detail string)) (gpuexec.StageResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.RunCalls++
	r.LastSpec = spec
	if progress != nil {
		r.ProgressHits++
		progress("unit progress")
	}
	if r.Err != nil {
		return gpuexec.StageResult{}, r.Err
	}
	return r.Result, nil
}

// RestoreLLM records the call and returns the configured error.
func (r *fakeRunner) RestoreLLM(_ context.Context, mode gpuexec.PauseMode) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Restores++
	r.LastPause = mode
	return r.RestoreErr
}

// calls returns a race safe snapshot of the recorded RunStage calls.
//
// Post-conditions: the counters are read under the same mutex the fake writes
// under, so the values are race free.
func (r *fakeRunner) calls() (int, gpuexec.StageSpec) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.RunCalls, r.LastSpec
}

// fakeUploader is a deterministic YouTubeUploader double.
//
// Pre-conditions: set Err to drive the failure under test, otherwise Result must be
// a non-nil *youtube.UploadResult so the success contract is satisfied.
// Post-conditions: Calls counts UploadShort invocations and LastRequest is the last
// request received. No HTTP traffic is ever produced.
type fakeUploader struct {
	mu          sync.Mutex
	Err         error
	Result      *youtube.UploadResult
	Calls       int
	LastRequest youtube.UploadRequest
}

// UploadShort records the request and returns the configured outcome.
func (u *fakeUploader) UploadShort(_ context.Context, req youtube.UploadRequest) (*youtube.UploadResult, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.Calls++
	u.LastRequest = req
	if u.Err != nil {
		return nil, u.Err
	}
	return u.Result, nil
}

// calls returns the recorded upload call count and last request.
func (u *fakeUploader) calls() (int, youtube.UploadRequest) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.Calls, u.LastRequest
}

// fakeQuotaChecker is a deterministic QuotaChecker double.
//
// Pre-conditions: the zero value is usable; StatusValue is returned by every read
// and Err is returned by every method when set.
// Post-conditions: the four counters observe which method the activity used, in
// particular ExhaustedCalls proves the quota write back performed on
// youtube.ErrQuotaExceeded. No persistence layer is involved.
type fakeQuotaChecker struct {
	mu             sync.Mutex
	Err            error
	StatusValue    youtube.QuotaStatus
	Allowed        bool
	CanUploadCalls int
	ReserveCalls   int
	ExhaustedCalls int
	StatusCalls    int
}

// CanUpload reports the configured allowance.
func (q *fakeQuotaChecker) CanUpload(_ context.Context, _ bool) (bool, youtube.QuotaStatus, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.CanUploadCalls++
	if q.Err != nil {
		return false, youtube.QuotaStatus{}, q.Err
	}
	return q.Allowed, q.StatusValue, nil
}

// ReserveUpload returns the configured status.
func (q *fakeQuotaChecker) ReserveUpload(_ context.Context, _ bool) (youtube.QuotaStatus, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.ReserveCalls++
	if q.Err != nil {
		return youtube.QuotaStatus{}, q.Err
	}
	return q.StatusValue, nil
}

// RecordExternalQuotaExhaustion counts the write back the upload classifier performs.
func (q *fakeQuotaChecker) RecordExternalQuotaExhaustion(_ context.Context) (youtube.QuotaStatus, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.ExhaustedCalls++
	if q.Err != nil {
		return youtube.QuotaStatus{}, q.Err
	}
	return q.StatusValue, nil
}

// Status returns the configured status.
func (q *fakeQuotaChecker) Status(_ context.Context) (youtube.QuotaStatus, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.StatusCalls++
	if q.Err != nil {
		return youtube.QuotaStatus{}, q.Err
	}
	return q.StatusValue, nil
}

// counters returns a race safe snapshot of the recorded call counts.
func (q *fakeQuotaChecker) counters() (canUpload, reserve, exhausted, status int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.CanUploadCalls, q.ReserveCalls, q.ExhaustedCalls, q.StatusCalls
}

// fakeCompositor is a deterministic VideoCompositor double.
//
// Pre-conditions: set Err to drive the failure under test; otherwise Result must be
// a non-nil *composite.CompositeResult carrying a non-blank OutputVideoPath so the
// activity can resolve an output.
// Post-conditions: CompositeCalls and ContactSheetCalls count the respective calls
// and LastRequest is the request handed to Composite. Nothing shells out to ffmpeg.
type fakeCompositor struct {
	mu                sync.Mutex
	Err               error
	Result            *composite.CompositeResult
	ContactSheetErr   error
	ContactSheet      *composite.ContactSheetResult
	CompositeCalls    int
	ContactSheetCalls int
	LastRequest       composite.CompositeRequest
}

// Composite records the request and returns the configured outcome.
func (c *fakeCompositor) Composite(_ context.Context, req composite.CompositeRequest) (*composite.CompositeResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.CompositeCalls++
	c.LastRequest = req
	if c.Err != nil {
		return nil, c.Err
	}
	return c.Result, nil
}

// GenerateContactSheet returns the configured contact sheet outcome.
func (c *fakeCompositor) GenerateContactSheet(_ context.Context, _ []string, _ string) (*composite.ContactSheetResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ContactSheetCalls++
	if c.ContactSheetErr != nil {
		return nil, c.ContactSheetErr
	}
	return c.ContactSheet, nil
}

// counters returns a race safe snapshot of the compositor call counts.
func (c *fakeCompositor) counters() (compositeCalls, contactSheetCalls int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.CompositeCalls, c.ContactSheetCalls
}

// unitActivityDeps bundles the fakes a unit test drives.
//
// Pre-conditions: populated only by newUnitActivitySet.
// Post-conditions: every field is non-nil so activities never hit the
// ErrInvalidConfig dependency path unless a test deliberately overrides one field.
type unitActivityDeps struct {
	runner     *fakeRunner
	uploader   *fakeUploader
	quota      *fakeQuotaChecker
	compositor *fakeCompositor
	store      *fakeObjectStore
	repo       *fakeRunRepository
}

// newUnitActivitySet wires CPU and GPU activities over in-memory fakes.
//
// Pre-conditions: t must be a live *testing.T; lutDir is the directory composite
// activities resolve BrandTokens.LUTName against and may be empty when the test does
// not exercise composition.
// Post-conditions: both returned receivers are built by the production constructors,
// every dependency is non-nil, and deps exposes the recorded calls. No real Temporal
// worker, container or HTTP client is created.
func newUnitActivitySet(t *testing.T, lutDir string) (*CPUActivities, *GPUActivities, *unitActivityDeps) {
	t.Helper()

	deps := &unitActivityDeps{
		runner:     &fakeRunner{Result: gpuexec.StageResult{ExitCode: 0, DurationSeconds: 1.5, ModelUsed: "wan-fake"}},
		uploader:   &fakeUploader{Result: &youtube.UploadResult{VideoID: "yt-video-1"}},
		quota:      &fakeQuotaChecker{Allowed: true, StatusValue: youtube.QuotaStatus{DailyLimit: 6, UnitsRemaining: 1600}},
		compositor: &fakeCompositor{Result: &composite.CompositeResult{OutputVideoPath: filepath.Join(t.TempDir(), "final.mp4"), VideoSizeBytes: 2048}},
		store:      newFakeObjectStore(),
		repo:       newFakeRunRepository(),
	}

	cpuActs, err := NewCPUActivities(CPUActivitiesConfig{
		Repo:       deps.repo,
		Store:      deps.store,
		Compositor: deps.compositor,
		Quota:      deps.quota,
		Uploader:   deps.uploader,
		LUTDir:     lutDir,
		TempDir:    t.TempDir(),
	})
	require.NoError(t, err)

	gpuActs, err := NewGPUActivities(GPUActivitiesConfig{
		Runner: deps.runner,
		Store:  deps.store,
	})
	require.NoError(t, err)

	return cpuActs, gpuActs, deps
}

// writeUnitLUT creates the LUT file the composite activities resolve for the
// standard test channel.
//
// Pre-conditions: t must be a live *testing.T.
// Post-conditions: returns a directory holding a non-empty file named exactly
// BrandTokens.LUTName of newTestChannel, which is what composite.ResolveLUTPath
// requires. Any I/O failure fails the test immediately.
func writeUnitLUT(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	path := filepath.Join(dir, newTestChannel(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive).BrandTokens.LUTName)
	require.NoError(t, os.WriteFile(path, []byte("LUT 3D\nTITLE \"unit\"\n0 0 0\n1 1 1\n"), 0o644))
	return dir
}

// TestProduceShort_ActivityUnits exercises the individual activity units of the
// produce-short pipeline: id derivation, checkpoint reuse, and the non-retryable
// error classifications that decide whether the workflow retries or parks.
//
// Pre-conditions: the package fakes (fakeObjectStore, fakeRunRepository) and the
// constructors NewCPUActivities and NewGPUActivities are available; no external
// services are reachable.
// Post-conditions: every subtest asserts on observable outcomes (returned outputs,
// Temporal application error types and retryability, fake call counters) rather than
// on internal state, and no files are written outside t.TempDir().
func TestProduceShort_ActivityUnits(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("BuildWorkflowID", func(t *testing.T) {
		t.Parallel()

		now := time.Date(2026, time.December, 7, 15, 4, 5, 0, time.UTC)
		got, err := BuildWorkflowID("tech-news", now, "ABCDEF123456")
		require.NoError(t, err)
		require.Equal(t, "short-tech-news-20261207-abcdef123456", got)

		again, err := BuildWorkflowID("tech-news", now, "ABCDEF123456")
		require.NoError(t, err)
		require.Equal(t, got, again, "id derivation must be deterministic")

		_, err = BuildWorkflowID("   ", now, "abcdef123456")
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrInvalidInput), "blank slug must be rejected: %v", err)

		_, err = BuildWorkflowID("", now, "abcdef123456")
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrInvalidInput), "empty slug must be rejected: %v", err)

		_, err = BuildWorkflowID("tech-news", now, "abcdef12345")
		require.Error(t, err)
		require.True(t, errors.Is(err, ErrInvalidInput), "hash shorter than 12 chars must be rejected: %v", err)
	})

	t.Run("RenderSceneVideoActivity_CheckpointHitAndForceRegen", func(t *testing.T) {
		t.Parallel()

		_, gpuActs, deps := newUnitActivitySet(t, "")

		wfID := "short-tech-news-20261207-abcdef123456"
		const clipSHA = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"

		clipKey, err := s3store.ClipKey(wfID, 1, 1)
		require.NoError(t, err)
		require.Equal(t, "runs/"+wfID+"/clips/scene_01_v1.mp4", clipKey)
		deps.store.seedObject(clipKey, clipSHA, 4096)

		in := RenderSceneVideoInput{
			WorkflowID:    wfID,
			SceneNumber:   1,
			ClipVersion:   1,
			KeyframeS3Key: "runs/" + wfID + "/keyframes/scene_01_v1.png",
			ModelTier:     VideoModelTierA14B,
		}

		out, err := gpuActs.RenderSceneVideoActivity(ctx, in)
		require.NoError(t, err)
		require.True(t, out.ReusedCheckpoint, "existing checkpoint must be reused")
		require.Equal(t, clipSHA, out.SHA256)
		require.Equal(t, clipKey, out.ClipS3Key)
		runs, _ := deps.runner.calls()
		require.Equal(t, 0, runs, "checkpoint hit must not start a container")

		in.ForceRegenerate = true
		out, err = gpuActs.RenderSceneVideoActivity(ctx, in)
		require.NoError(t, err)
		require.False(t, out.ReusedCheckpoint, "force_regenerate must bypass the checkpoint")
		runs, lastSpec := deps.runner.calls()
		require.Equal(t, 1, runs)
		require.Equal(t, wfID, lastSpec.RunID)
		require.Equal(t, 1, lastSpec.SceneNumber)
		require.Equal(t, clipSHA, out.SHA256, "post-run head read must re-resolve the stored digest")
	})

	t.Run("RenderSceneVideoActivity_Errors", func(t *testing.T) {
		t.Parallel()

		_, gpuActs, deps := newUnitActivitySet(t, "")
		wfID := "short-tech-news-20261207-abcdef123456"

		in := RenderSceneVideoInput{
			WorkflowID:      wfID,
			SceneNumber:     1,
			ClipVersion:     2,
			KeyframeS3Key:   "runs/" + wfID + "/keyframes/scene_01_v1.png",
			ModelTier:       VideoModelTierA14B,
			ForceRegenerate: true,
		}

		deps.runner.mu.Lock()
		deps.runner.Err = gpuexec.ErrStageOOM
		deps.runner.mu.Unlock()

		_, err := gpuActs.RenderSceneVideoActivity(ctx, in)
		var appErr *temporal.ApplicationError
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable(), "OOM must not be retried")
		require.Equal(t, ErrTypeGPUOOM, appErr.Type())

		deps.runner.mu.Lock()
		deps.runner.Err = gpuexec.ErrStageNonRetryable
		deps.runner.mu.Unlock()

		_, err = gpuActs.RenderSceneVideoActivity(ctx, in)
		appErr = nil
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable(), "stage data errors must not be retried")
		require.Equal(t, ErrTypeStageDataErr, appErr.Type())

		deps.runner.mu.Lock()
		deps.runner.Err = gpuexec.ErrStageRetryable
		deps.runner.mu.Unlock()

		_, err = gpuActs.RenderSceneVideoActivity(ctx, in)
		appErr = nil
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.False(t, appErr.NonRetryable(), "stage unavailable errors must stay retryable")
		require.Equal(t, ErrTypeStageUnavailable, appErr.Type())
	})

	t.Run("UploadYouTubeActivity_Errors", func(t *testing.T) {
		t.Parallel()

		cpuActs, _, deps := newUnitActivitySet(t, "")
		wfID := "short-tech-news-20261207-abcdef123456"

		finalS3Key, err := s3store.FinalVideoKey(wfID, 1)
		require.NoError(t, err)
		deps.store.seedObject(finalS3Key, "cafe0000cafe0000cafe0000cafe0000cafe0000cafe0000cafe0000cafe0000", 8192)

		newInput := func() UploadYouTubeInput {
			return UploadYouTubeInput{
				WorkflowID:    wfID,
				ChannelID:     1,
				Title:         "Unit short title",
				FinalS3Key:    finalS3Key,
				PrivacyStatus: youtube.PrivacyPublic,
			}
		}

		deps.uploader.mu.Lock()
		deps.uploader.Err = youtube.ErrQuotaExceeded
		deps.uploader.mu.Unlock()

		_, err = cpuActs.UploadYouTubeActivity(ctx, newInput())
		var appErr *temporal.ApplicationError
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable(), "quota exhaustion must not be retried")
		require.Equal(t, ErrTypeQuotaExceeded, appErr.Type())
		_, _, exhausted, _ := deps.quota.counters()
		require.Equal(t, 1, exhausted, "external quota exhaustion must be recorded once")

		deps.uploader.mu.Lock()
		deps.uploader.Err = youtube.ErrOAuthInvalidGrant
		deps.uploader.mu.Unlock()

		_, err = cpuActs.UploadYouTubeActivity(ctx, newInput())
		appErr = nil
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable(), "an expired OAuth grant must not be retried")
		require.Equal(t, ErrTypeOAuthExpired, appErr.Type())

		oauthCalls := deps.repo.oauthCalls()
		require.Len(t, oauthCalls, 1)
		require.Equal(t, db.OAuthStatusExpired, oauthCalls[0].Status)
		require.Equal(t, int64(1), oauthCalls[0].ChannelID)
	})

	t.Run("CompositeAndReburn_SafeZoneViolation", func(t *testing.T) {
		t.Parallel()

		lutDir := writeUnitLUT(t)
		cpuActs, _, deps := newUnitActivitySet(t, lutDir)
		deps.compositor.mu.Lock()
		deps.compositor.Err = composite.ErrSafeZoneViolation
		deps.compositor.mu.Unlock()

		wfID := "short-tech-news-20261207-abcdef123456"
		clipKey, err := s3store.ClipKey(wfID, 1, 1)
		require.NoError(t, err)
		narrationKey, err := s3store.NarrationKey(wfID, 1)
		require.NoError(t, err)
		subtitlesKey, err := s3store.SubtitlesKey(wfID, 1)
		require.NoError(t, err)
		for _, key := range []string{clipKey, narrationKey, subtitlesKey} {
			deps.store.seedObject(key, "11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff", 1024)
		}

		_, err = cpuActs.CompositeVideoActivity(ctx, CompositeVideoInput{
			WorkflowID:        wfID,
			Channel:           newTestChannel(config.GatePolicyAutoRender, config.TimeoutActionExpireAndArchive),
			SceneClipS3Keys:   []string{clipKey},
			SceneDurationsSec: []float64{5.25},
			NarrationS3Key:    narrationKey,
			SubtitlesS3Key:    subtitlesKey,
			FinalVersion:      1,
		})
		var appErr *temporal.ApplicationError
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable(), "a safe-zone violation must not be retried")
		require.Equal(t, ErrTypeSafeZoneViolation, appErr.Type())
		compositeCalls, _ := deps.compositor.counters()
		require.Equal(t, 1, compositeCalls, "the compositor must have been consulted")
		deps.compositor.mu.Lock()
		gotSceneDurations := append([]float64(nil), deps.compositor.LastRequest.SceneDurationsSec...)
		deps.compositor.mu.Unlock()
		require.Equal(t, []float64{5.25}, gotSceneDurations, "aligned scene durations must be forwarded to compositor")
		require.Equal(t, 1800, DefaultVideoTimeoutSec)

		_, err = cpuActs.ReburnSubtitlesActivity(ctx, ReburnSubtitlesInput{
			WorkflowID:   wfID,
			NewVersion:   2,
			SubtitlesASS: "PlayResX: 720\nPlayResY: 1280\n",
		})
		appErr = nil
		require.Error(t, err)
		require.ErrorAs(t, err, &appErr)
		require.True(t, appErr.NonRetryable(), "a malformed ASS header must not be retried")
		require.Equal(t, ErrTypeSafeZoneViolation, appErr.Type())
	})

	t.Run("UpdateRunStateActivity_PersistsArtifacts", func(t *testing.T) {
		t.Parallel()

		cpuActs, _, deps := newUnitActivitySet(t, "")
		wfID := "short-history-20261215-abcdef123456"
		exp := time.Date(2026, 12, 16, 17, 0, 0, 0, time.UTC)
		topicID := int64(391)
		finalSize := int64(41604548)

		require.NoError(t, cpuActs.UpdateRunStateActivity(ctx, UpdateRunStateInput{
			WorkflowID:      wfID,
			ChannelID:       1,
			CreateIfMissing: true,
			State:           db.RunStateDiscovering,
			GateVersion:     1,
		}))

		activeJSON := json.RawMessage(`{"1":{"scene_number":1,"keyframe_version":1,"keyframe_s3_key":"runs/` + wfID + `/keyframes/scene_01_v1.png"}}`)
		require.NoError(t, cpuActs.UpdateRunStateActivity(ctx, UpdateRunStateInput{
			WorkflowID:          wfID,
			ChannelID:           1,
			TopicID:             &topicID,
			State:               db.RunStateAwaitingScriptGate,
			GateVersion:         1,
			ScriptS3Key:         "runs/" + wfID + "/script_v1.json",
			FinalSizeBytes:      &finalSize,
			ThumbnailS3Key:      "runs/" + wfID + "/thumbnail_v1.png",
			WordTimingsS3Key:    "runs/" + wfID + "/word_timings.json",
			ActiveSceneVersions: activeJSON,
			RenderProvenance:    "pending",
			ExpiresAt:           &exp,
		}))

		stored, err := deps.repo.GetRun(ctx, wfID)
		require.NoError(t, err)
		require.Equal(t, db.RunStateAwaitingScriptGate, stored.State)
		require.NotNil(t, stored.TopicID)
		require.Equal(t, topicID, *stored.TopicID)
		require.NotNil(t, stored.ScriptS3Key)
		require.Equal(t, "runs/"+wfID+"/script_v1.json", *stored.ScriptS3Key)
		require.NotNil(t, stored.ThumbnailS3Key)
		require.Equal(t, "runs/"+wfID+"/thumbnail_v1.png", *stored.ThumbnailS3Key)
		require.NotNil(t, stored.WordTimingsS3Key)
		require.Equal(t, "runs/"+wfID+"/word_timings.json", *stored.WordTimingsS3Key)
		require.NotNil(t, stored.FinalSizeBytes)
		require.Equal(t, finalSize, *stored.FinalSizeBytes)
		require.JSONEq(t, string(activeJSON), string(stored.ActiveSceneVersions))
		require.NotNil(t, stored.ExpiresAt)
	})

	t.Run("ParseAlignedSceneDurations", func(t *testing.T) {
		t.Parallel()

		t.Run("WordTimingsDocumentWrapper_ValidAndRounding", func(t *testing.T) {
			t.Parallel()
			payload := []byte(`{
				"schema_version": 1,
				"language": "en",
				"audio_duration_sec": 12.5,
				"model": "WAV2VEC2_ASR_BASE_960H",
				"words": [
					{"index": 0, "scene_number": 1, "word": "Hello", "start": 0.1234, "end": 0.9, "score": 0.98, "interpolated": false},
					{"index": 1, "scene_number": 1, "word": "world", "start": 1.1, "end": 3.4569, "score": 0.95, "interpolated": false},
					{"index": 2, "scene_number": 2, "word": "Second", "start": 4.0, "end": 6.1234, "score": 0.99, "interpolated": false}
				]
			}`)
			got := parseAlignedSceneDurations(payload)
			require.Equal(t, map[int]float64{
				1: 3.334,
				2: 2.123,
			}, got)
		})

		t.Run("TopLevelArrayShape", func(t *testing.T) {
			t.Parallel()
			payload := []byte(`[
				{"index": 0, "scene_number": 1, "word": "First", "start": 0.25, "end": 1.0},
				{"index": 1, "scene_number": 1, "word": "scene", "start": 1.2, "end": 2.75},
				{"index": 2, "scene_number": 3, "word": "Third", "start": 5.0, "end": 8.425}
			]`)
			got := parseAlignedSceneDurations(payload)
			require.Equal(t, map[int]float64{
				1: 2.5,
				3: 3.425,
			}, got)
		})

		t.Run("SkipsInvalidNegativeNonFiniteAndZeroSpans", func(t *testing.T) {
			t.Parallel()
			payload := []byte(`{
				"schema_version": 1,
				"language": "en",
				"audio_duration_sec": 15.0,
				"model": "WAV2VEC2",
				"words": [
					{"scene_number": 0, "word": "zero-scene", "start": 0.0, "end": 1.0},
					{"scene_number": -2, "word": "neg-scene", "start": 0.0, "end": 1.0},
					{"scene_number": 1, "word": "valid-a", "start": 0.5, "end": 1.5},
					{"scene_number": 1, "word": "bad-neg-span", "start": 5.0, "end": 2.0},
					{"scene_number": 1, "word": "bad-neg-start", "start": -0.5, "end": 10.0},
					{"scene_number": 1, "word": "valid-b", "start": 2.0, "end": 4.25},
					{"scene_number": 2, "word": "zero-span", "start": 3.0, "end": 3.0},
					{"scene_number": 3, "word": "neg-span", "start": 6.0, "end": 5.5},
					{"scene_number": 4, "word": "missing-end", "start": 1.0},
					{"scene_number": 5, "word": "nan-string", "start": "NaN", "end": 2.0},
					{"scene_number": 6, "word": "overflow-float", "start": 1e500, "end": 2e500},
					{"scene_number": 7, "word": "overflow-round", "start": 1e308, "end": 1.7e308},
					{"scene_number": 8, "word": "rounds-to-zero", "start": 1.0, "end": 1.0001}
				]
			}`)
			got := parseAlignedSceneDurations(payload)
			require.Equal(t, map[int]float64{
				1: 3.75,
			}, got)
		})

		t.Run("MalformedAndEmptyPayloadsReturnNil", func(t *testing.T) {
			t.Parallel()
			cases := [][]byte{
				nil,
				[]byte(""),
				[]byte("   "),
				[]byte("not-json"),
				[]byte("{}"),
				[]byte("[]"),
				[]byte(`{"words": []}`),
				[]byte(`{"words": [{"scene_number": 1, "start": NaN, "end": 1.0}]}`),
			}
			for _, tc := range cases {
				require.Nil(t, parseAlignedSceneDurations(tc))
			}
		})
	})

	t.Run("AlignSubtitlesActivity_ExtractsSceneDurationsBestEffort", func(t *testing.T) {
		t.Parallel()

		wfID := "short-tech-news-20261207-abcdef123456"
		wordTimingsKey, err := s3store.WordTimingsKey(wfID)
		require.NoError(t, err)

		t.Run("PopulatesSceneDurationsFromSeededWordTimings", func(t *testing.T) {
			t.Parallel()
			_, gpuActs, deps := newUnitActivitySet(t, "")
			deps.runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "large-v3-turbo+WAV2VEC2"}

			wordTimings := []byte(`{
				"schema_version": 1,
				"language": "en",
				"audio_duration_sec": 10.5,
				"model": "WAV2VEC2",
				"words": [
					{"index": 0, "scene_number": 1, "word": "One", "start": 0.1, "end": 2.4567},
					{"index": 1, "scene_number": 2, "word": "Two", "start": 2.5, "end": 6.125}
				]
			}`)
			_, putErr := deps.store.PutObject(ctx, wordTimingsKey, bytes.NewReader(wordTimings), "application/json", nil)
			require.NoError(t, putErr)

			out, actErr := gpuActs.AlignSubtitlesActivity(ctx, AlignSubtitlesInput{
				WorkflowID:  wfID,
				Attempt:     1,
				Version:     1,
				AudioS3Key:  "runs/" + wfID + "/narration_v1.wav",
				ScriptS3Key: "runs/" + wfID + "/script_v1.json",
			})
			require.NoError(t, actErr)
			require.Equal(t, wordTimingsKey, out.WordTimingsS3Key)
			require.Equal(t, map[int]float64{
				1: 2.357,
				2: 3.625,
			}, out.SceneDurationsSec)
		})

		t.Run("BestEffortMissDoesNotFailActivity", func(t *testing.T) {
			t.Parallel()
			_, gpuActs, deps := newUnitActivitySet(t, "")
			deps.runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "large-v3-turbo+WAV2VEC2"}
			deps.store.GetErr = s3store.ErrNotFound

			out, actErr := gpuActs.AlignSubtitlesActivity(ctx, AlignSubtitlesInput{
				WorkflowID:  wfID,
				Attempt:     1,
				Version:     1,
				AudioS3Key:  "runs/" + wfID + "/narration_v1.wav",
				ScriptS3Key: "runs/" + wfID + "/script_v1.json",
			})
			require.NoError(t, actErr)
			require.Equal(t, wordTimingsKey, out.WordTimingsS3Key)
			require.Empty(t, out.SceneDurationsSec)
		})
	})

	t.Run("RenderSceneVideoActivity_Float64DurationValidationAndSpec", func(t *testing.T) {
		t.Parallel()

		wfID := "short-tech-news-20261207-abcdef123456"

		t.Run("ForwardsPositiveFloatDurationAndOmitsZero", func(t *testing.T) {
			t.Parallel()
			gpuActs, runner, store := newContractGPUActivities(t)
			runner.Result = gpuexec.StageResult{ExitCode: 0, ModelUsed: "wan2.2-ti2v-5b"}

			_, err := gpuActs.RenderSceneVideoActivity(ctx, RenderSceneVideoInput{
				WorkflowID:      wfID,
				Attempt:         1,
				SceneNumber:     1,
				ClipVersion:     1,
				KeyframeS3Key:   "runs/" + wfID + "/keyframes/scene_01_v1.png",
				ModelTier:       VideoModelTier5B,
				DurationSec:     3.425,
				ForceRegenerate: true,
			})
			require.NoError(t, err)
			spec1 := decodeRecordedSpec(t, store, "runs/"+wfID+"/stages/video_1_spec.json")
			require.InDelta(t, 3.425, spec1["duration_sec"], 1e-9)

			_, err = gpuActs.RenderSceneVideoActivity(ctx, RenderSceneVideoInput{
				WorkflowID:      wfID,
				Attempt:         2,
				SceneNumber:     1,
				ClipVersion:     1,
				KeyframeS3Key:   "runs/" + wfID + "/keyframes/scene_01_v1.png",
				ModelTier:       VideoModelTier5B,
				DurationSec:     0,
				ForceRegenerate: true,
			})
			require.NoError(t, err)
			spec2 := decodeRecordedSpec(t, store, "runs/"+wfID+"/stages/video_2_spec.json")
			require.NotContains(t, spec2, "duration_sec")
		})

		t.Run("RejectsNegativeNaNAndInfDurations", func(t *testing.T) {
			t.Parallel()
			_, gpuActs, deps := newUnitActivitySet(t, "")
			badDurations := []float64{-0.001, -5.0, math.NaN(), math.Inf(1), math.Inf(-1)}
			for _, bad := range badDurations {
				_, err := gpuActs.RenderSceneVideoActivity(ctx, RenderSceneVideoInput{
					WorkflowID:      wfID,
					SceneNumber:     1,
					ClipVersion:     1,
					KeyframeS3Key:   "runs/" + wfID + "/keyframes/scene_01_v1.png",
					ModelTier:       VideoModelTier5B,
					DurationSec:     bad,
					ForceRegenerate: true,
				})
				require.ErrorIs(t, err, ErrInvalidInput)
			}
			runs, _ := deps.runner.calls()
			require.Equal(t, 0, runs)
		})
	})
}
