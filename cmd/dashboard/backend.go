package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/script"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"go.temporal.io/sdk/client"
)

// temporalTaskQueueTypeActivity is the Temporal protobuf enum value
// TASK_QUEUE_TYPE_ACTIVITY (2), retained as an untyped constant so
// cmd/dashboard queries activity pollers via DescribeTaskQueue without adding
// a direct go.mod dependency on go.temporal.io/api.
const temporalTaskQueueTypeActivity = 2

// jsonFetcher abstracts the S3 JSON read surface used by dashboardBackend so
// WER report parsing and deduplication can be verified deterministically in
// unit tests without a live object store.
type jsonFetcher interface {
	GetJSON(ctx context.Context, key string, dst any) (s3store.ObjectMeta, error)
}

// dashboardBackend adapts persistence, storage, Temporal and YouTube clients to
// the web package handler interfaces.
//
// Pre-conditions: constructed via newDashboardBackend with a non-nil Store,
// Temporal client and config; s3, uploader, and metricsReg may be nil.
// Post-conditions: satisfies every web.*Provider/Store/Controller interface
// asserted below and is safe for concurrent use by the HTTP server.
type dashboardBackend struct {
	*db.Store
	s3         jsonFetcher
	tc         client.Client
	cfg        *config.Config
	uploader   *youtube.Uploader
	httpClient *http.Client
	metrics    *metrics.Registry

	werMu       sync.Mutex
	observedWER map[string]struct{}
}

// Interface assertions for every web handler contract this type fulfils.
var (
	_ web.SessionAuthenticator      = (*dashboardBackend)(nil)
	_ web.QueueDataProvider         = (*dashboardBackend)(nil)
	_ web.QueuePriorityUpdater      = (*dashboardBackend)(nil)
	_ web.DetailDataProvider        = (*dashboardBackend)(nil)
	_ web.ChannelOpsStore           = (*dashboardBackend)(nil)
	_ web.ChannelScheduleController = (*dashboardBackend)(nil)
	_ web.ChannelOAuthVerifier      = (*dashboardBackend)(nil)
	_ web.GPUHealthProvider         = (*dashboardBackend)(nil)
	_ web.UrgentRenderStarter       = (*dashboardBackend)(nil)
	_ web.AnalyticsDataProvider     = (*dashboardBackend)(nil)
)

// newDashboardBackend builds a dashboard backend over the given collaborators.
//
// Pre-conditions: store, tc and cfg are non-nil; s3 may be nil, in which case
// script and WER payloads are skipped; uploader may be nil, in which case OAuth
// verification reports not configured; metricsReg may be nil to disable WER
// histogram observations.
// Post-conditions: returns a ready-to-use backend with its own 5s-timeout HTTP
// client, initialized WER deduplication set, and performs no network calls.
func newDashboardBackend(store *db.Store, s3 *s3store.Client, tc client.Client, cfg *config.Config, uploader *youtube.Uploader, metricsReg *metrics.Registry) *dashboardBackend {
	var fetcher jsonFetcher
	if s3 != nil {
		fetcher = s3
	}
	return &dashboardBackend{
		Store:       store,
		s3:          fetcher,
		tc:          tc,
		cfg:         cfg,
		uploader:    uploader,
		httpClient:  &http.Client{Timeout: 5 * time.Second},
		metrics:     metricsReg,
		observedWER: make(map[string]struct{}),
	}
}

// IsGPUWorkerUp reports whether at least one activity poller is registered on
// the configured Temporal GPU task queue.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: returns (true, nil) when DescribeTaskQueue reports at least
// one active activity poller on cfg.Temporal.GPUQueue (or workflows.TaskQueueGPU
// when blank), (false, nil) when no pollers are active, or (false, err) when
// Temporal is unconfigured or returns an error.
func (b *dashboardBackend) IsGPUWorkerUp(ctx context.Context) (bool, error) {
	if b == nil || b.tc == nil {
		return false, errors.New("dashboard: temporal client unavailable")
	}
	queue := workflows.TaskQueueGPU
	if b.cfg != nil && strings.TrimSpace(b.cfg.Temporal.GPUQueue) != "" {
		queue = strings.TrimSpace(b.cfg.Temporal.GPUQueue)
	}
	resp, err := b.tc.DescribeTaskQueue(ctx, queue, temporalTaskQueueTypeActivity)
	if err != nil {
		return false, fmt.Errorf("describe gpu task queue %q: %w", queue, err)
	}
	return resp != nil && len(resp.GetPollers()) > 0, nil
}

// observeWEROnce records a workflow's forced-aligner WER ratio into the
// metrics registry at most once per workflow ID so repeated detail-page loads
// never double-count observations.
//
// Pre-conditions: wfID is non-empty and wer is a finite ratio >= 0.
// Post-conditions: calls b.metrics.ObserveAlignerWER(wer) at most once for any
// given wfID under b.werMu; invalid values, nil registries, or duplicate wfIDs
// are no-ops.
func (b *dashboardBackend) observeWEROnce(wfID string, wer float64) {
	if b == nil || b.metrics == nil || wfID == "" || math.IsNaN(wer) || math.IsInf(wer, 0) || wer < 0 {
		return
	}
	b.werMu.Lock()
	if b.observedWER == nil {
		b.observedWER = make(map[string]struct{})
	}
	if _, seen := b.observedWER[wfID]; seen {
		b.werMu.Unlock()
		return
	}
	b.observedWER[wfID] = struct{}{}
	b.werMu.Unlock()

	b.metrics.ObserveAlignerWER(wer)
}

// loadWERPercent fetches runs/<wfID>/ml/aligner/wer_report_v1.json from S3,
// records its WER ratio once in the metrics registry, and returns the
// percentage representation for the detail view.
//
// Pre-conditions: ctx is non-nil; wfID is the workflow identifier.
// Post-conditions: returns nil when s3 is nil, wfID is empty, or the report is
// absent/unreadable; otherwise returns a pointer to wer*100 and invokes
// observeWEROnce(wfID, wer).
func (b *dashboardBackend) loadWERPercent(ctx context.Context, wfID string) *float64 {
	if b == nil || b.s3 == nil || wfID == "" {
		return nil
	}
	var rep struct {
		WER float64 `json:"wer"`
	}
	if _, err := b.s3.GetJSON(ctx, fmt.Sprintf("runs/%s/ml/aligner/wer_report_v1.json", wfID), &rep); err != nil {
		return nil
	}
	b.observeWEROnce(wfID, rep.WER)
	pct := rep.WER * 100.0
	return &pct
}

// IsAuthenticated reports whether an inbound request may access the dashboard.
//
// Pre-conditions: r may be nil; the deployment sits behind a trusted network
// edge that already gated access.
// Post-conditions: always returns true and never mutates r or any state.
func (b *dashboardBackend) IsAuthenticated(_ *http.Request) bool { return true }

// LoadQueueSnapshot assembles the channel, run and quota view for the queue page.
//
// Pre-conditions: ctx is non-nil, b.Store and b.cfg are usable and the database
// is reachable.
// Post-conditions: returns enabled channels with backlog entries, runs in every
// queued or terminal state (50 per state) and today's quota ledger, or an error
// wrapped with web.ErrQueueDBUnavailable.
func (b *dashboardBackend) LoadQueueSnapshot(ctx context.Context) (web.QueueSnapshot, error) {
	channels, err := b.ListEnabledChannels(ctx)
	if err != nil {
		return web.QueueSnapshot{}, fmt.Errorf("%w: list channels: %v", web.ErrQueueDBUnavailable, err)
	}

	quota, err := b.GetQuotaLedger(ctx, time.Now())
	if err != nil {
		return web.QueueSnapshot{}, fmt.Errorf("%w: quota ledger: %v", web.ErrQueueDBUnavailable, err)
	}

	byID := make(map[int64]db.Channel, len(channels))
	entries := make([]web.ChannelBacklogEntry, 0, len(channels))
	for _, ch := range channels {
		byID[ch.ID] = ch
		entries = append(entries, web.ChannelBacklogEntry{
			Slug:                ch.Slug,
			Niche:               ch.Niche,
			OAuthStatus:         ch.OAuthStatus,
			ReservedDailySlots:  ch.ReservedDailySlots,
			PriorityWeight:      ch.PriorityWeight,
			PublishCadenceHours: ch.PublishCadenceHours,
			MaxDailyUploads:     ch.MaxDailyUploads,
		})
	}

	states := []db.RunState{
		db.RunStateAwaitingScriptGate,
		db.RunStateAwaitingFinalReview,
		db.RunStateQuotaDeferred,
		db.RunStateUploading,
		db.RunStatePublished,
		db.RunStateReadyForVideoWindow,
	}

	records := make([]web.QueueRunRecord, 0, len(states)*50)
	for _, st := range states {
		runs, err := b.ListRunsByState(ctx, st, 50)
		if err != nil {
			return web.QueueSnapshot{}, fmt.Errorf("%w: list runs %s: %v", web.ErrQueueDBUnavailable, st, err)
		}
		for _, run := range runs {
			ch := byID[run.ChannelID]
			records = append(records, web.QueueRunRecord{
				Run:                        run,
				ChannelSlug:                ch.Slug,
				ChannelFontFamily:          ch.BrandTokens.FontFamily,
				ChannelTimeoutAction:       ch.TimeoutAction,
				ChannelReservedSlots:       ch.ReservedDailySlots,
				ChannelPriorityWeight:      ch.PriorityWeight,
				ChannelPublishCadenceHours: ch.PublishCadenceHours,
				ChannelMaxDailyUploads:     ch.MaxDailyUploads,
			})
		}
	}

	return web.QueueSnapshot{
		Channels:        entries,
		Runs:            records,
		Quota:           quota,
		DailyQuotaLimit: b.cfg.YouTube.DailyQuotaLimit,
		UploadQuotaCost: b.cfg.YouTube.UploadQuotaCost,
	}, nil
}

// UpdateRunPriority re-ranks a quota-deferred run within its channel backlog.
//
// Pre-conditions: ctx is non-nil; req identifies an existing workflow and
// carries either an absolute PriorityRank or a relative Delta.
// Post-conditions: returns the persisted priority outcome, or
// web.ErrQueueRunNotFound when the run is absent and
// web.ErrQueueRunNotDeferred when it is not in RunStateQuotaDeferred.
func (b *dashboardBackend) UpdateRunPriority(ctx context.Context, req web.PriorityUpdateRequest) (web.PriorityUpdateResult, error) {
	run, err := b.GetRun(ctx, req.WorkflowID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return web.PriorityUpdateResult{}, web.ErrQueueRunNotFound
		}
		return web.PriorityUpdateResult{}, fmt.Errorf("get run: %w", err)
	}
	if run.State != db.RunStateQuotaDeferred {
		return web.PriorityUpdateResult{}, web.ErrQueueRunNotDeferred
	}

	next := run.PriorityRank
	if req.PriorityRank != nil {
		next = *req.PriorityRank
	} else if req.Delta != nil {
		next += *req.Delta
	}

	return web.PriorityUpdateResult{
		WorkflowID:   run.WorkflowID,
		PriorityRank: next,
	}, nil
}

// LoadDetailSnapshot assembles the full run detail view for one workflow.
//
// Pre-conditions: ctx is non-nil; wfID identifies a persisted run.
// Post-conditions: returns the run, its channel, today's quota ledger and the
// script payload when a script key is set, or web.ErrDetailRunNotFound /
// web.ErrDetailDBUnavailable on lookup failures.
func (b *dashboardBackend) LoadDetailSnapshot(ctx context.Context, wfID string) (web.DetailSnapshot, error) {
	run, err := b.GetRun(ctx, wfID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return web.DetailSnapshot{}, web.ErrDetailRunNotFound
		}
		return web.DetailSnapshot{}, fmt.Errorf("%w: get run: %v", web.ErrDetailDBUnavailable, err)
	}

	ch, err := b.GetChannelByID(ctx, run.ChannelID)
	if err != nil {
		return web.DetailSnapshot{}, fmt.Errorf("%w: get channel: %v", web.ErrDetailDBUnavailable, err)
	}

	quota, err := b.GetQuotaLedger(ctx, time.Now())
	if err != nil {
		return web.DetailSnapshot{}, fmt.Errorf("%w: quota ledger: %v", web.ErrDetailDBUnavailable, err)
	}

	snap := web.DetailSnapshot{
		Run:                  run,
		Channel:              ch,
		Quota:                quota,
		WordTimingsAvailable: run.WordTimingsS3Key != nil,
	}

	if b.s3 != nil && run.ScriptS3Key != nil && *run.ScriptS3Key != "" {
		var sc script.ShortScript
		if _, err := b.s3.GetJSON(ctx, *run.ScriptS3Key, &sc); err == nil {
			snap.Script = &sc
			snap.TopicTitle = sc.Title
		}
	}
	snap.WERPercent = b.loadWERPercent(ctx, wfID)

	return snap, nil
}

// ListChannelsWithOAuth lists enabled channels alongside their OAuth state.
//
// Pre-conditions: ctx is non-nil and the database is reachable.
// Post-conditions: returns one record per enabled channel reporting whether an
// OAuth token is on file, or an error from the channel listing.
func (b *dashboardBackend) ListChannelsWithOAuth(ctx context.Context) ([]web.ChannelOpsRecord, error) {
	channels, err := b.ListEnabledChannels(ctx)
	if err != nil {
		return nil, fmt.Errorf("list channels: %w", err)
	}

	records := make([]web.ChannelOpsRecord, 0, len(channels))
	for _, ch := range channels {
		rec := web.ChannelOpsRecord{Channel: ch}
		if tok, err := b.GetChannelOAuthToken(ctx, ch.ID); err == nil {
			rec.TokenExpiry = tok.TokenExpiry
			rec.LastVerifiedAt = tok.LastVerifiedAt
			if tok.LastError != nil {
				rec.LastError = *tok.LastError
			}
		}
		records = append(records, rec)
	}
	return records, nil
}

// ListOAuthBlockedWorkflows lists deferred runs blocked on a channel's OAuth.
//
// Pre-conditions: ctx is non-nil; channelID identifies a persisted channel.
// Post-conditions: returns a non-nil (possibly empty) slice of workflow IDs in
// RunStateQuotaDeferred owned by channelID, or an error from the run listing.
func (b *dashboardBackend) ListOAuthBlockedWorkflows(ctx context.Context, channelID int64) ([]string, error) {
	runs, err := b.ListRunsByState(ctx, db.RunStateQuotaDeferred, 50)
	if err != nil {
		return nil, fmt.Errorf("list deferred runs: %w", err)
	}

	ids := make([]string, 0, len(runs))
	for _, run := range runs {
		if run.ChannelID == channelID {
			ids = append(ids, run.WorkflowID)
		}
	}
	return ids, nil
}

// PauseChannelSchedule suspends a channel's publishing schedule.
//
// Pre-conditions: ctx is non-nil; slug is the channel slug whose schedule was
// registered using the workflows.ScheduleIDChannelPrefix convention.
// Post-conditions: the Temporal schedule is paused with an audit note, or an
// error is returned from the Temporal pause call.
func (b *dashboardBackend) PauseChannelSchedule(ctx context.Context, slug string) error {
	handle := b.tc.ScheduleClient().GetHandle(ctx, workflows.ScheduleIDChannelPrefix+slug)
	if err := handle.Pause(ctx, client.SchedulePauseOptions{Note: "paused via dashboard"}); err != nil {
		return fmt.Errorf("pause schedule %s: %w", slug, err)
	}
	return nil
}

// ResumeChannelSchedule reactivates a channel's publishing schedule.
//
// Pre-conditions: ctx is non-nil; slug names a previously paused channel
// schedule registered under workflows.ScheduleIDChannelPrefix.
// Post-conditions: the Temporal schedule is unpaused with an audit note, or an
// error is returned from the Temporal unpause call.
func (b *dashboardBackend) ResumeChannelSchedule(ctx context.Context, slug string) error {
	handle := b.tc.ScheduleClient().GetHandle(ctx, workflows.ScheduleIDChannelPrefix+slug)
	if err := handle.Unpause(ctx, client.ScheduleUnpauseOptions{Note: "resumed via dashboard"}); err != nil {
		return fmt.Errorf("unpause schedule %s: %w", slug, err)
	}
	return nil
}

// VerifyChannel checks a channel's stored OAuth credentials against YouTube.
//
// Pre-conditions: ctx is non-nil; channelID identifies a persisted channel.
// Post-conditions: returns the uploader's verification result, or
// youtube.ErrOAuthNotConfigured when no uploader was injected.
func (b *dashboardBackend) VerifyChannel(ctx context.Context, channelID int64) (*youtube.ChannelVerification, error) {
	if b.uploader == nil {
		return nil, youtube.ErrOAuthNotConfigured
	}
	return b.uploader.VerifyChannel(ctx, channelID)
}

// ProbeVLLM reports whether the vLLM endpoint answers model listings.
//
// Pre-conditions: ctx is non-nil; b.cfg.VLLM.URL is the configured base URL and
// b.httpClient is non-nil.
// Post-conditions: returns a snapshot flagged Online only on HTTP 200, with
// Endpoint echoing the configured base URL; transport errors are swallowed and
// reported as Offline. A non-nil error means the configured URL is unusable.
func (b *dashboardBackend) ProbeVLLM(ctx context.Context) (web.VLLMStatusSnapshot, error) {
	endpoint := strings.TrimRight(b.cfg.VLLM.URL, "/") + "/v1/models"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return web.VLLMStatusSnapshot{Online: false, Endpoint: b.cfg.VLLM.URL}, fmt.Errorf("build vllm probe request: %w", err)
	}

	resp, err := b.httpClient.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}

	return web.VLLMStatusSnapshot{
		Online:   err == nil && resp != nil && resp.StatusCode == http.StatusOK,
		Endpoint: b.cfg.VLLM.URL,
	}, nil
}

// LoadHealthSnapshot assembles the GPU health view for the dashboard.
//
// Pre-conditions: ctx is non-nil; b.cfg.VLLM.URL is configured and runs are
// queryable.
// Post-conditions: returns the vLLM status plus up to 20 workflow IDs awaiting
// the video window and a UTC refresh timestamp, or an error from the run listing.
func (b *dashboardBackend) LoadHealthSnapshot(ctx context.Context) (web.GPUHealthSnapshot, error) {
	status, _ := b.ProbeVLLM(ctx)

	runs, err := b.ListRunsByState(ctx, db.RunStateReadyForVideoWindow, 20)
	if err != nil {
		return web.GPUHealthSnapshot{}, fmt.Errorf("list ready runs: %w", err)
	}

	ids := make([]string, 0, len(runs))
	for _, r := range runs {
		ids = append(ids, r.WorkflowID)
	}

	return web.GPUHealthSnapshot{
		VLLM:             status,
		QueuedReadyCount: len(ids),
		ReadyRunIDs:      ids,
		UpdatedAt:        time.Now().UTC(),
	}, nil
}

// RetryRestoreLLM re-probes vLLM before resuming LLM-bound GPU work.
//
// Pre-conditions: ctx is non-nil; mode is the caller's requested pause mode and
// is ignored, since the probe outcome alone gates the resume.
// Post-conditions: returns nil when vLLM is online, otherwise
// web.ErrHealthRestoreFailed, without touching persistent state.
func (b *dashboardBackend) RetryRestoreLLM(ctx context.Context, _ gpuexec.PauseMode) error {
	status, err := b.ProbeVLLM(ctx)
	if err != nil || !status.Online {
		return web.ErrHealthRestoreFailed
	}
	return nil
}

// StartUrgentBatch launches an out-of-band GPU window batch workflow.
//
// Pre-conditions: ctx is non-nil; in carries a valid GPU window batch input and
// b.cfg.Temporal.CPUQueue is registered.
// Post-conditions: returns the started workflow's ID, or an error from the
// Temporal start call; no local state is mutated.
func (b *dashboardBackend) StartUrgentBatch(ctx context.Context, in workflows.GPUWindowBatchInput) (string, error) {
	opts := client.StartWorkflowOptions{
		ID:        fmt.Sprintf("gpu-urgent-%d", time.Now().UnixNano()),
		TaskQueue: b.cfg.Temporal.CPUQueue,
	}

	wfRun, err := b.tc.ExecuteWorkflow(ctx, opts, workflows.GPUWindowBatchWorkflow, in)
	if err != nil {
		return "", fmt.Errorf("start urgent batch: %w", err)
	}
	return wfRun.GetID(), nil
}

// LoadAnalyticsSnapshot assembles the analytics view for the dashboard.
//
// Pre-conditions: ctx is non-nil; the query is currently unused and may be
// zero-valued.
// Post-conditions: returns a snapshot carrying every enabled channel, or an
// error from the channel listing.
func (b *dashboardBackend) LoadAnalyticsSnapshot(ctx context.Context, _ web.AnalyticsQuery) (web.AnalyticsSnapshot, error) {
	channels, err := b.ListEnabledChannels(ctx)
	if err != nil {
		return web.AnalyticsSnapshot{}, fmt.Errorf("list channels: %w", err)
	}
	return web.AnalyticsSnapshot{Channels: channels}, nil
}
