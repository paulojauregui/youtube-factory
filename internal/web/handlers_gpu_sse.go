package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

// HealthRoute is the canonical ops health page path.
//
// Pre-conditions: registered on a caller-owned *http.ServeMux.
// Post-conditions: requests resolve to HandleHealth.
const HealthRoute = "/health"

// HealthStreamRoute is the SSE stream path for health telemetry.
//
// Pre-conditions: registered on a caller-owned *http.ServeMux.
// Post-conditions: requests resolve to HandleHealthStream.
const HealthStreamRoute = "/api/health/stream"

// HealthUrgentRenderRoute is the POST endpoint that starts an urgent render batch.
//
// Pre-conditions: registered on a caller-owned *http.ServeMux.
// Post-conditions: requests resolve to HandleUrgentRender.
const HealthUrgentRenderRoute = "/api/health/urgent-render"

// HealthReprobeVLLMRoute is the POST endpoint that re-probes the VLLM service.
//
// Pre-conditions: registered on a caller-owned *http.ServeMux.
// Post-conditions: requests resolve to HandleReprobeVLLM.
const HealthReprobeVLLMRoute = "/api/health/reprobe"

// HealthRetryRestoreRoute is the POST endpoint that retries LLM restore.
//
// Pre-conditions: registered on a caller-owned *http.ServeMux.
// Post-conditions: requests resolve to HandleRetryRestoreLLM.
const HealthRetryRestoreRoute = "/api/health/retry-restore"

// DefaultSSEHeartbeatInterval is the fallback cadence for SSE heartbeat frames.
//
// Pre-conditions: none.
// Post-conditions: used when GPUSSEHandlerConfig.SSEInterval is non-positive.
const DefaultSSEHeartbeatInterval = 15 * time.Second

// SSEEventHealthSnapshot is the SSE event name for full health snapshots.
//
// Pre-conditions: none.
// Post-conditions: emitted as the SSE "event:" field value.
const SSEEventHealthSnapshot = "health_snapshot"

// SSEEventStageProgress is the SSE event name for per-stage progress frames.
//
// Pre-conditions: none.
// Post-conditions: emitted as the SSE "event:" field value.
const SSEEventStageProgress = "stage_progress"

// MaxUrgentTargetWorkflows caps target workflow count per urgent render request.
//
// Pre-conditions: none.
// Post-conditions: requests exceeding this count are rejected as invalid input.
const MaxUrgentTargetWorkflows = 6

// MaxHealthActionBodyBytes caps the decoded body size for health action endpoints.
//
// Pre-conditions: none.
// Post-conditions: request bodies are wrapped in http.MaxBytesReader with this limit.
const MaxHealthActionBodyBytes = int64(1 << 20)

// ErrHealthInvalidConfig signals an incomplete GPUSSEHandlerConfig.
//
// Pre-conditions: returned from NewGPUSSEHandler only.
// Post-conditions: no handler instance is returned.
var ErrHealthInvalidConfig = errors.New("web: invalid gpu health handler config")

// ErrHealthInvalidInput signals a malformed client health action payload.
//
// Pre-conditions: owned by the health action handlers.
// Post-conditions: mapped to HTTP 400 responses.
var ErrHealthInvalidInput = errors.New("web: invalid gpu health action input")

// ErrHealthProviderUnavailable signals the health provider is unreachable.
//
// Pre-conditions: owned by the health action handlers.
// Post-conditions: mapped to HTTP 503 responses.
var ErrHealthProviderUnavailable = errors.New("web: gpu health provider unavailable")

// ErrHealthRestoreFailed signals LLM restore could not be completed.
//
// Pre-conditions: owned by the health action handlers.
// Post-conditions: mapped to HTTP 500 responses.
var ErrHealthRestoreFailed = errors.New("web: gpu llm restore failed")

// GPUHealthProvider sources health telemetry and drives VLLM lifecycle actions.
//
// Pre-conditions: implementations must be safe for concurrent use.
// Post-conditions: all methods honour ctx cancellation.
type GPUHealthProvider interface {
	// LoadHealthSnapshot returns the current aggregated health state.
	//
	// Pre-conditions: ctx may be nil-free and already deadline-bound.
	// Post-conditions: a fully populated snapshot is returned on success.
	LoadHealthSnapshot(ctx context.Context) (GPUHealthSnapshot, error)

	// ProbeVLLM re-checks VLLM availability and returns the latest status.
	//
	// Pre-conditions: ctx may be nil-free and already deadline-bound.
	// Post-conditions: the returned status reflects the fresh probe result.
	ProbeVLLM(ctx context.Context) (VLLMStatusSnapshot, error)

	// RetryRestoreLLM attempts to restore the LLM service under the given pause mode.
	//
	// Pre-conditions: mode must be a supported gpuexec.PauseMode value.
	// Post-conditions: nil implies restore succeeded.
	RetryRestoreLLM(ctx context.Context, mode gpuexec.PauseMode) error
}

// UrgentRenderStarter launches an urgent GPU window render batch.
//
// Pre-conditions: implementations must be safe for concurrent use.
// Post-conditions: StartUrgentBatch returns the created batch workflow ID.
type UrgentRenderStarter interface {
	// StartUrgentBatch dispatches an urgent batch and returns its workflow ID.
	//
	// Pre-conditions: input must satisfy workflows.GPUWindowBatchInput invariants.
	// Post-conditions: a non-empty batch workflow ID is returned on success.
	StartUrgentBatch(ctx context.Context, input workflows.GPUWindowBatchInput) (string, error)
}

// VLLMStatusSnapshot mirrors the VLLM fields rendered by ops.html.
//
// Pre-conditions: populated by GPUHealthProvider implementations.
// Post-conditions: field names are consumed verbatim by the template.
type VLLMStatusSnapshot struct {
	Online          bool
	PausedForWindow bool
	PauseMode       gpuexec.PauseMode
	RestoreFailed   bool
	RestoreError    string
	MemAvailableGiB float64
	LockPath        string
	Endpoint        string
}

// WorkerQueueStatus mirrors a single worker queue row in ops.html.
//
// Pre-conditions: populated by GPUHealthProvider implementations.
// Post-conditions: field names are consumed verbatim by the template.
type WorkerQueueStatus struct {
	QueueName     string
	Online        bool
	ActivePollers int
	PendingTasks  int
	LastHeartbeat *time.Time
}

// BatchHistoryEntry mirrors a batch history row in ops.html.
//
// Pre-conditions: populated by GPUHealthProvider implementations.
// Post-conditions: field names are consumed verbatim by the template.
type BatchHistoryEntry struct {
	BatchWorkflowID string
	Phase           string
	StoppedReason   string
	DispatchedCount int
	CompletedCount  int
	StartedAt       time.Time
	UrgentOverride  bool
}

// GPUHealthSnapshot is the aggregate health state consumed by the health page.
//
// Pre-conditions: populated by GPUHealthProvider implementations.
// Post-conditions: UpdatedAt reflects the moment the snapshot was assembled.
type GPUHealthSnapshot struct {
	VLLM             VLLMStatusSnapshot
	WindowActive     bool
	QueuedReadyCount int
	Workers          []WorkerQueueStatus
	ActiveStage      *gpuexec.ProgressEvent
	ActiveRunID      string
	History          []BatchHistoryEntry
	ReadyRunIDs      []string
	UpdatedAt        time.Time
}

// UrgentRenderRequest is the JSON body accepted by HealthUrgentRenderRoute.
//
// Pre-conditions: decoded from a body limited to MaxHealthActionBodyBytes.
// Post-conditions: validated against MaxUrgentTargetWorkflows before dispatch.
type UrgentRenderRequest struct {
	ConfirmDaytimePause bool     `json:"confirm_daytime_pause"`
	TargetWorkflows     []string `json:"target_workflows"`
}

// GPUHealthActionResult is the JSON envelope for health action endpoints.
//
// Pre-conditions: produced by a health action handler.
// Post-conditions: exactly one of Message or ErrorCode is populated.
type GPUHealthActionResult struct {
	OK              bool   `json:"ok"`
	Action          string `json:"action"`
	BadgeKey        string `json:"badge_key,omitempty"`
	BatchWorkflowID string `json:"batch_workflow_id,omitempty"`
	Message         string `json:"message,omitempty"`
	ErrorCode       string `json:"error_code,omitempty"`
}

// StageProgressView is the template-facing projection of a progress event.
//
// Pre-conditions: built from a non-nil gpuexec.ProgressEvent.
// Post-conditions: formatted fields are locale-neutral strings.
type StageProgressView struct {
	RunID            string
	Stage            string
	Scene            int
	Step             int
	TotalSteps       int
	MemGiBFormatted  string
	ElapsedFormatted string
	Message          string
}

// WorkerQueueView is the template-facing projection of a worker queue row.
//
// Pre-conditions: built from a WorkerQueueStatus.
// Post-conditions: Badge carries the rendered status pill metadata.
type WorkerQueueView struct {
	QueueName              string
	Badge                  DetailBadge
	ActivePollers          int
	PendingTasks           int
	LastHeartbeatFormatted string
}

// BatchHistoryRowView is the template-facing projection of a batch history row.
//
// Pre-conditions: built from a BatchHistoryEntry.
// Post-conditions: StartedFormatted uses the handler Pacific location.
type BatchHistoryRowView struct {
	BatchWorkflowID  string
	Phase            string
	StoppedReason    string
	DispatchedCount  int
	CompletedCount   int
	StartedFormatted string
	UrgentOverride   bool
}

// GPUHealthPageData is the render model for templates/ops.html.
//
// Pre-conditions: assembled by the health page handler before Execute.
// Post-conditions: every field referenced by ops.html is present here.
type GPUHealthPageData struct {
	ActiveNav             string
	PageTitle             string
	QuotaUsed             int
	QuotaLimit            int
	GPUWindowLabel        string
	AlertCode             string
	AlertMessage          string
	AlertActionHref       string
	AlertActionLabel      string
	IsFragment            bool
	State                 string
	ErrorCode             string
	ErrorMessage          string
	VLLMBadge             DetailBadge
	VLLMOnline            bool
	PausedForWindow       bool
	PauseMode             string
	VLLMEndpoint          string
	MemAvailableFormatted string
	LockPath              string
	RestoreFailed         bool
	RestoreError          string
	WindowBadge           DetailBadge
	WindowActive          bool
	WindowScheduleLabel   string
	QueuedReadyCount      int
	HasActiveStage        bool
	ActiveStage           StageProgressView
	Workers               []WorkerQueueView
	History               []BatchHistoryRowView
	SSEEndpoint           string
	UrgentRenderEndpoint  string
	ReprobeEndpoint       string
	RetryRestoreEndpoint  string
	ReadyRunIDs           []string
}

// GPUSSEHandlerConfig carries the dependencies for NewGPUSSEHandler.
//
// Pre-conditions: Provider, UrgentStarter, and Auth must be non-nil.
// Post-conditions: Clock and SSEInterval receive defaults when unset.
type GPUSSEHandlerConfig struct {
	Provider      GPUHealthProvider
	UrgentStarter UrgentRenderStarter
	Auth          SessionAuthenticator
	Clock         func() time.Time
	SSEInterval   time.Duration
	MaxSSEEvents  int
}

// GPUSSEHandler serves the ops health page, its SSE stream, and action endpoints.
//
// Pre-conditions: construct via NewGPUSSEHandler.
// Post-conditions: a single instance is safe to register on one mux.
type GPUSSEHandler struct {
	provider      GPUHealthProvider
	urgentStarter UrgentRenderStarter
	auth          SessionAuthenticator
	clock         func() time.Time
	loc           *time.Location
	tmpl          *template.Template
	sseInterval   time.Duration
	maxSSEEvents  int
}

// NewGPUSSEHandler validates cfg and compiles the ops health templates.
//
// Pre-conditions: cfg.Provider, cfg.UrgentStarter, and cfg.Auth must be non-nil.
// Post-conditions: Clock defaults to time.Now, SSEInterval defaults to
// DefaultSSEHeartbeatInterval when non-positive, and templates base.html plus
// ops.html are parsed from TemplatesFS().
func NewGPUSSEHandler(cfg GPUSSEHandlerConfig) (*GPUSSEHandler, error) {
	if cfg.Provider == nil || cfg.UrgentStarter == nil || cfg.Auth == nil {
		return nil, ErrHealthInvalidConfig
	}

	tmplFS, err := TemplatesFS()
	if err != nil {
		return nil, err
	}

	tmpl, err := template.ParseFS(tmplFS, "base.html", "ops.html")
	if err != nil {
		return nil, err
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	interval := cfg.SSEInterval
	if interval <= 0 {
		interval = DefaultSSEHeartbeatInterval
	}

	return &GPUSSEHandler{
		provider:      cfg.Provider,
		urgentStarter: cfg.UrgentStarter,
		auth:          cfg.Auth,
		clock:         clock,
		loc:           loadPacificLocation(),
		tmpl:          tmpl,
		sseInterval:   interval,
		maxSSEEvents:  cfg.MaxSSEEvents,
	}, nil
}

// RegisterRoutes binds every health route to mux.
//
// Pre-conditions: mux must be non-nil and not already serving the health routes.
// Post-conditions: all five health routes are bound to this handler.
func (h *GPUSSEHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc(HealthRoute, h.HandleHealth)
	mux.HandleFunc(HealthStreamRoute, h.HandleHealthStream)
	mux.HandleFunc(HealthUrgentRenderRoute, h.HandleUrgentRender)
	mux.HandleFunc(HealthReprobeVLLMRoute, h.HandleReprobeVLLM)
	mux.HandleFunc(HealthRetryRestoreRoute, h.HandleRetryRestoreLLM)
}

// HandleHealth renders the five-state ops health page (full page or HX fragment).
//
// Pre-conditions: the request must pass h.auth session validation.
// Post-conditions: 200 with the rendered page, 200 with the loading skeleton for
// ?loading=1 (no provider call), 405 for non GET/HEAD, 401 unauthenticated, or
// 503 when the health provider is unavailable.
func (h *GPUSSEHandler) HandleHealth(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	isFragment := strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true")
	if isFragment {
		w.Header().Set("Cache-Control", "no-store")
	}

	now := h.clock().In(h.loc)

	if r.URL.Query().Get("loading") == "1" {
		loading := GPUHealthPageData{
			ActiveNav:            "health",
			PageTitle:            "GPU Health",
			QuotaLimit:           DailyUploadSlotLimit,
			GPUWindowLabel:       formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
			IsFragment:           isFragment,
			State:                "loading",
			SSEEndpoint:          HealthStreamRoute,
			UrgentRenderEndpoint: HealthUrgentRenderRoute,
			ReprobeEndpoint:      HealthReprobeVLLMRoute,
			RetryRestoreEndpoint: HealthRetryRestoreRoute,
		}
		h.renderHealthPage(w, loading, isFragment, http.StatusOK)
		return
	}

	snap, err := h.provider.LoadHealthSnapshot(r.Context())
	if err != nil {
		failed := GPUHealthPageData{
			ActiveNav:            "health",
			PageTitle:            "GPU Health",
			IsFragment:           isFragment,
			State:                "error",
			ErrorCode:            "HEALTH_PROVIDER_UNAVAILABLE",
			ErrorMessage:         "GPU health provider unavailable.",
			SSEEndpoint:          HealthStreamRoute,
			UrgentRenderEndpoint: HealthUrgentRenderRoute,
			ReprobeEndpoint:      HealthReprobeVLLMRoute,
			RetryRestoreEndpoint: HealthRetryRestoreRoute,
		}
		h.renderHealthPage(w, failed, isFragment, http.StatusServiceUnavailable)
		return
	}

	h.renderHealthPage(w, h.buildGPUHealthPageData(snap, now, isFragment), isFragment, http.StatusOK)
}

// buildGPUHealthPageData projects snap into the ops health render model.
//
// Pre-conditions: snap must be a fully populated provider snapshot.
// Post-conditions: State is one of error, degraded, empty or nominal, and every
// formatted field is rendered in h.loc.
func (h *GPUSSEHandler) buildGPUHealthPageData(snap GPUHealthSnapshot, now time.Time, isFragment bool) GPUHealthPageData {
	data := GPUHealthPageData{
		ActiveNav:             "health",
		PageTitle:             "GPU Health",
		QuotaLimit:            DailyUploadSlotLimit,
		IsFragment:            isFragment,
		VLLMOnline:            snap.VLLM.Online,
		PausedForWindow:       snap.VLLM.PausedForWindow,
		PauseMode:             string(snap.VLLM.PauseMode),
		VLLMEndpoint:          snap.VLLM.Endpoint,
		MemAvailableFormatted: fmt.Sprintf("%.1f GiB", snap.VLLM.MemAvailableGiB),
		LockPath:              snap.VLLM.LockPath,
		RestoreFailed:         snap.VLLM.RestoreFailed,
		RestoreError:          snap.VLLM.RestoreError,
		WindowActive:          snap.WindowActive,
		WindowScheduleLabel:   "00:30-05:45 PT",
		GPUWindowLabel:        formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{Active: snap.WindowActive, OverrideSet: true}),
		QueuedReadyCount:      snap.QueuedReadyCount,
		ReadyRunIDs:           snap.ReadyRunIDs,
		SSEEndpoint:           HealthStreamRoute,
		UrgentRenderEndpoint:  HealthUrgentRenderRoute,
		ReprobeEndpoint:       HealthReprobeVLLMRoute,
		RetryRestoreEndpoint:  HealthRetryRestoreRoute,
	}

	switch {
	case snap.VLLM.RestoreFailed:
		data.VLLMBadge = DetailBadge{State: "failed", Key: "VLLM_RESTORE_FAILED", Label: "VLLM RESTORE FAILED"}
	case snap.VLLM.PausedForWindow:
		data.VLLMBadge = DetailBadge{State: "pending", Key: "PAUSED_FOR_WINDOW", Label: "PAUSED FOR WINDOW"}
	case snap.VLLM.Online:
		data.VLLMBadge = DetailBadge{State: "approved", Key: "VLLM_ONLINE", Label: "ONLINE"}
	default:
		data.VLLMBadge = DetailBadge{State: "degraded", Key: "VLLM_CPU_FALLBACK", Label: "CPU FALLBACK"}
	}

	if snap.WindowActive {
		data.WindowBadge = DetailBadge{State: "generating", Key: "WINDOW_ACTIVE", Label: "ACTIVE"}
	} else {
		data.WindowBadge = DetailBadge{State: "pending", Key: "WINDOW_IDLE", Label: "IDLE"}
	}

	if snap.ActiveStage != nil {
		data.HasActiveStage = true
		data.ActiveStage = StageProgressView{
			RunID:            snap.ActiveRunID,
			Stage:            snap.ActiveStage.Stage,
			Scene:            snap.ActiveStage.Scene,
			Step:             snap.ActiveStage.Step,
			TotalSteps:       snap.ActiveStage.TotalSteps,
			MemGiBFormatted:  fmt.Sprintf("%.1f GiB", snap.ActiveStage.MemGiB),
			ElapsedFormatted: fmt.Sprintf("%.1fs", snap.ActiveStage.ElapsedSec),
			Message:          snap.ActiveStage.Message,
		}
	}

	data.Workers = make([]WorkerQueueView, 0, len(snap.Workers))
	for _, worker := range snap.Workers {
		view := WorkerQueueView{
			QueueName:     worker.QueueName,
			ActivePollers: worker.ActivePollers,
			PendingTasks:  worker.PendingTasks,
		}
		if worker.Online {
			view.Badge = DetailBadge{State: "approved", Key: "WORKER_ONLINE", Label: "ONLINE"}
		} else {
			view.Badge = DetailBadge{State: "failed", Key: "WORKER_OFFLINE", Label: "OFFLINE"}
		}
		if worker.LastHeartbeat != nil {
			view.LastHeartbeatFormatted = worker.LastHeartbeat.In(h.loc).Format("2006-01-02 15:04:05 PT")
		} else {
			view.LastHeartbeatFormatted = "--"
		}
		data.Workers = append(data.Workers, view)
	}

	data.History = make([]BatchHistoryRowView, 0, len(snap.History))
	for _, entry := range snap.History {
		data.History = append(data.History, BatchHistoryRowView{
			BatchWorkflowID:  entry.BatchWorkflowID,
			Phase:            entry.Phase,
			StoppedReason:    entry.StoppedReason,
			DispatchedCount:  entry.DispatchedCount,
			CompletedCount:   entry.CompletedCount,
			StartedFormatted: entry.StartedAt.In(h.loc).Format("2006-01-02 15:04:05 PT"),
			UrgentOverride:   entry.UrgentOverride,
		})
	}

	switch {
	case snap.VLLM.RestoreFailed:
		data.State = "error"
		data.ErrorCode = "VLLM_RESTORE_FAILED"
		data.ErrorMessage = "vLLM failed to restore on happy:8000."
		data.AlertCode = "VLLM_RESTORE_FAILED"
		if snap.VLLM.RestoreError != "" {
			data.AlertMessage = snap.VLLM.RestoreError
		} else {
			data.AlertMessage = "vLLM restore failed on happy:8000"
		}
	case !snap.VLLM.Online && !snap.VLLM.PausedForWindow:
		data.State = "degraded"
	case len(snap.History) == 0:
		data.State = "empty"
	default:
		data.State = "nominal"
	}

	return data
}

// renderHealthPage executes the fragment or full-page template into w.
//
// Pre-conditions: w must be writable and tmpl must contain both templates.
// Post-conditions: Content-Type is text/html; charset=utf-8 and status plus body
// are written in a single flush.
func (h *GPUSSEHandler) renderHealthPage(w http.ResponseWriter, data GPUHealthPageData, isFragment bool, status int) {
	name := "base"
	if isFragment {
		name = "ops_health_workspace"
	}

	var buf bytes.Buffer
	if err := h.tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		http.Error(w, "template render failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

// HandleHealthStream streams health snapshots and stage progress over SSE.
//
// Pre-conditions: the request must pass h.auth session validation and be a GET.
// Post-conditions: 200 text/event-stream with an immediate snapshot frame plus
// ticker cadence frames, terminated on client cancellation or MaxSSEEvents.
func (h *GPUSSEHandler) HandleHealthStream(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)

	emit := func() bool {
		snap, err := h.provider.LoadHealthSnapshot(r.Context())
		if err != nil {
			return false
		}

		b, err := json.Marshal(snap)
		if err != nil {
			return false
		}
		if _, err := w.Write([]byte("event: " + SSEEventHealthSnapshot + "\ndata: " + string(b) + "\n\n")); err != nil {
			return false
		}

		if snap.ActiveStage != nil {
			sb, err := json.Marshal(snap.ActiveStage)
			if err != nil {
				return false
			}
			if _, err := w.Write([]byte("event: " + SSEEventStageProgress + "\ndata: " + string(sb) + "\n\n")); err != nil {
				return false
			}
		}

		if flusher != nil {
			flusher.Flush()
		}
		return true
	}

	emitted := 1
	if !emit() {
		return
	}
	if h.maxSSEEvents > 0 && emitted >= h.maxSSEEvents {
		return
	}

	ticker := time.NewTicker(h.sseInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if !emit() {
				return
			}
			emitted++
			if h.maxSSEEvents > 0 && emitted >= h.maxSSEEvents {
				return
			}
		}
	}
}

// HandleUrgentRender starts an urgent GPU window render batch.
//
// Pre-conditions: POST body must decode into UrgentRenderRequest within MaxHealthActionBodyBytes.
// Post-conditions: 400 on missing confirmation or invalid targets, 502 on start failure,
// otherwise 202 with badge "generating" and the created batch id.
func (h *GPUSSEHandler) HandleUrgentRender(w http.ResponseWriter, r *http.Request) {
	if !h.prepareHealthPost(w, r) {
		return
	}
	raw, ok := readHealthActionBody(w, r)
	if !ok {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "urgent-render",
			BadgeKey:  "degraded",
			ErrorCode: "INVALID_REQUEST",
			Message:   "Request body is missing, unreadable or too large.",
		}, http.StatusBadRequest)
		return
	}
	req, code := parseUrgentRenderRequest(r, raw)
	if code != "" {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "urgent-render",
			BadgeKey:  "degraded",
			ErrorCode: code,
			Message:   "Urgent render request could not be decoded.",
		}, http.StatusBadRequest)
		return
	}
	if !req.ConfirmDaytimePause {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "urgent-render",
			BadgeKey:  "degraded",
			ErrorCode: "CONFIRMATION_REQUIRED",
			Message:   "confirm_daytime_pause must be true during daytime.",
		}, http.StatusBadRequest)
		return
	}
	targets, code := validateUrgentTargets(req.TargetWorkflows)
	if code != "" {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "urgent-render",
			BadgeKey:  "degraded",
			ErrorCode: code,
			Message:   "Urgent render targets are invalid.",
		}, http.StatusBadRequest)
		return
	}
	batchID, err := h.urgentStarter.StartUrgentBatch(r.Context(), workflows.GPUWindowBatchInput{
		Schedule:        workflows.DefaultGPUWindowSchedule(),
		UrgentOverride:  true,
		TargetWorkflows: targets,
	})
	if err != nil {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "urgent-render",
			BadgeKey:  "degraded",
			ErrorCode: "URGENT_RENDER_START_FAILED",
			Message:   "Urgent render batch could not be started: " + err.Error(),
		}, http.StatusBadGateway)
		return
	}
	h.writeHealthAction(w, r, GPUHealthActionResult{
		OK:              true,
		Action:          "urgent-render",
		BadgeKey:        "generating",
		BatchWorkflowID: batchID,
		Message:         "Urgent render batch started: " + batchID,
	}, http.StatusAccepted)
}

// HandleReprobeVLLM re-probes VLLM availability and reports the resulting badge.
//
// Pre-conditions: POST request authenticated via h.auth.
// Post-conditions: 502 on probe failure, otherwise 200 with badge "approved" when
// vLLM is online or "degraded" when offline/fallback.
func (h *GPUSSEHandler) HandleReprobeVLLM(w http.ResponseWriter, r *http.Request) {
	if !h.prepareHealthPost(w, r) {
		return
	}
	snap, err := h.provider.ProbeVLLM(r.Context())
	if err != nil {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "reprobe",
			BadgeKey:  "degraded",
			ErrorCode: "VLLM_PROBE_FAILED",
			Message:   "vLLM probe failed: " + err.Error(),
		}, http.StatusBadGateway)
		return
	}
	if snap.Online {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			OK:       true,
			Action:   "reprobe",
			BadgeKey: "approved",
			Message:  "vLLM on happy:8000 is online.",
		}, http.StatusOK)
		return
	}
	h.writeHealthAction(w, r, GPUHealthActionResult{
		OK:       true,
		Action:   "reprobe",
		BadgeKey: "degraded",
		Message:  "vLLM probe returned offline/fallback.",
	}, http.StatusOK)
}

// HandleRetryRestoreLLM retries restoring the LLM service after a failed pause.
//
// Pre-conditions: POST request authenticated via h.auth; optional bounded body may
// carry pause_mode as a form field or JSON member.
// Post-conditions: 400 on invalid pause_mode, 502 on restore failure, otherwise 200
// with badge "approved".
func (h *GPUSSEHandler) HandleRetryRestoreLLM(w http.ResponseWriter, r *http.Request) {
	if !h.prepareHealthPost(w, r) {
		return
	}
	var mode gpuexec.PauseMode
	raw, ok := readHealthActionBody(w, r)
	if !ok {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "retry-restore",
			BadgeKey:  "degraded",
			ErrorCode: "INVALID_REQUEST",
			Message:   "Request body is unreadable or too large.",
		}, http.StatusBadRequest)
		return
	}
	if len(raw) > 0 {
		var err error
		if isHealthFormRequest(r) {
			var values url.Values
			values, err = url.ParseQuery(string(raw))
			mode = gpuexec.PauseMode(strings.TrimSpace(values.Get("pause_mode")))
		} else {
			var payload struct {
				PauseMode string `json:"pause_mode"`
			}
			err = json.Unmarshal(raw, &payload)
			mode = gpuexec.PauseMode(strings.TrimSpace(payload.PauseMode))
		}
		if err != nil {
			h.writeHealthAction(w, r, GPUHealthActionResult{
				Action:    "retry-restore",
				BadgeKey:  "degraded",
				ErrorCode: "INVALID_PAUSE_MODE",
				Message:   "Request body could not be decoded.",
			}, http.StatusBadRequest)
			return
		}
		if mode != "" && !mode.Valid() {
			h.writeHealthAction(w, r, GPUHealthActionResult{
				Action:    "retry-restore",
				BadgeKey:  "degraded",
				ErrorCode: "INVALID_PAUSE_MODE",
				Message:   "Unknown pause_mode: " + string(mode),
			}, http.StatusBadRequest)
			return
		}
	}
	if err := h.provider.RetryRestoreLLM(r.Context(), mode); err != nil {
		h.writeHealthAction(w, r, GPUHealthActionResult{
			Action:    "retry-restore",
			BadgeKey:  "degraded",
			ErrorCode: "VLLM_RESTORE_FAILED",
			Message:   "vLLM restore failed: " + err.Error(),
		}, http.StatusBadGateway)
		return
	}
	h.writeHealthAction(w, r, GPUHealthActionResult{
		OK:       true,
		Action:   "retry-restore",
		BadgeKey: "approved",
		Message:  "vLLM restore succeeded.",
	}, http.StatusOK)
}

// prepareHealthPost applies the shared security headers and POST/auth gate for
// health action endpoints.
//
// Pre-conditions: w and r are non-nil; h.auth is wired.
// Post-conditions: returns true only for an authenticated POST; otherwise the
// response is fully written (405 or 401) and false is returned.
func (h *GPUSSEHandler) prepareHealthPost(w http.ResponseWriter, r *http.Request) bool {
	writeQueueSecurityHeaders(w)
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	if !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}

// readHealthActionBody reads the request body bounded by MaxHealthActionBodyBytes.
//
// Pre-conditions: w and r are non-nil; r.Body is non-nil (http.NoBody accepted).
// Post-conditions: returns the body bytes and true, or nil and false when the body
// is unreadable or exceeds MaxHealthActionBodyBytes.
func readHealthActionBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	limited := io.LimitReader(http.MaxBytesReader(w, r.Body, MaxHealthActionBodyBytes), MaxHealthActionBodyBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, false
	}
	if int64(len(raw)) > MaxHealthActionBodyBytes {
		return nil, false
	}
	return raw, true
}

// isHealthFormRequest reports whether the request carries a urlencoded form body.
//
// Pre-conditions: r is non-nil.
// Post-conditions: returns true only for application/x-www-form-urlencoded.
func isHealthFormRequest(r *http.Request) bool {
	base, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return false
	}
	return strings.EqualFold(base, "application/x-www-form-urlencoded")
}

// writeHealthAction renders a health action outcome as HTMX partial or JSON.
//
// Pre-conditions: res and status are already validated by the caller.
// Post-conditions: for HX-Request=true writes text/html via the
// ops_health_action_feedback template; otherwise writes JSON; status is sent once.
func (h *GPUSSEHandler) writeHealthAction(w http.ResponseWriter, r *http.Request, res GPUHealthActionResult, status int) {
	if h.tmpl != nil && strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true") {
		var buf bytes.Buffer
		if err := h.tmpl.ExecuteTemplate(&buf, "ops_health_action_feedback", res); err != nil {
			http.Error(w, "feedback render failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(status)
		_, _ = buf.WriteTo(w)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(res)
}

// parseUrgentRenderRequest decodes an urgent render request from form or JSON body.
//
// Pre-conditions: raw holds a complete body no larger than MaxHealthActionBodyBytes.
// Post-conditions: returns the decoded request and "" on success, or a zero request
// and a stable error code on malformed input.
func parseUrgentRenderRequest(r *http.Request, raw []byte) (UrgentRenderRequest, string) {
	if isHealthFormRequest(r) {
		values, err := url.ParseQuery(string(raw))
		if err != nil {
			return UrgentRenderRequest{}, "INVALID_REQUEST"
		}
		var req UrgentRenderRequest
		switch strings.ToLower(strings.TrimSpace(values.Get("confirm_daytime_pause"))) {
		case "true", "1", "on":
			req.ConfirmDaytimePause = true
		}
		if targets := strings.TrimSpace(values.Get("target_workflows")); targets != "" {
			req.TargetWorkflows = strings.Fields(strings.ReplaceAll(targets, ",", " "))
		}
		return req, ""
	}
	var req UrgentRenderRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return UrgentRenderRequest{}, "INVALID_REQUEST"
	}
	return req, ""
}

// validateUrgentTargets sanitizes, rejects and deduplicates urgent target ids.
//
// Pre-conditions: items are caller-supplied workflow identifiers, order significant.
// Post-conditions: returns the de-duplicated, order-preserving targets and "", or nil
// and INVALID_WORKFLOW_ID / TOO_MANY_TARGETS on rejection.
func validateUrgentTargets(items []string) ([]string, string) {
	targets := make([]string, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		id := strings.TrimSpace(item)
		if id == "" {
			continue
		}
		if strings.ContainsAny(id, " \t\n\v\f\r") || strings.Contains(id, "..") || strings.Contains(id, "/") {
			return nil, "INVALID_WORKFLOW_ID"
		}
		for i := 0; i < len(id); i++ {
			if id[i] < 0x20 || id[i] == 0x7f {
				return nil, "INVALID_WORKFLOW_ID"
			}
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		targets = append(targets, id)
	}
	if len(targets) > MaxUrgentTargetWorkflows {
		return nil, "TOO_MANY_TARGETS"
	}
	return targets, ""
}
