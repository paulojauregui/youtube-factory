// Package web: queue workspace HTTP handlers (Milestone M24).
//
// This file declares the full public contract of the Review Queue Rail, the
// Pacific Time quota strip and the five-state partial rendering model. It is
// the contract-stub layer (Focused Pass 1A): every exported symbol, sentinel
// error, view-model struct and interface defined here is consumed by
// internal/web/templates/queue.html and by handlers_queue_test.go.
//
// Behavioural assembly (snapshot loading, filter application, sort ordering,
// projection of tomorrow's slots through db.RankDRRCandidates and template
// execution) is layered on top of these declarations in later passes; the
// stubs in this file are intentionally minimal but contract-accurate so the
// package compiles and the signatures are frozen for downstream consumers.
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
	"strconv"
	"strings"
	"time"

	_ "time/tzdata"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
)

// -----------------------------------------------------------------------------
// Constants
// -----------------------------------------------------------------------------

// Queue tunables, PT GPU window defaults, priority delta bounds and route
// patterns for the review workspace.
//
// Pre-conditions:
//   - Values are compile-time literals; no caller input influences them.
//   - DailyUploadSlotLimit mirrors the six-slot daily upload rail and MUST stay
//     in sync with internal/web/templates/queue.html and with the quota ledger
//     maintained by internal/db.
//   - DefaultGPUWindow* values describe the default DGX Spark render window
//     [00:30, 05:45) America/Los_Angeles, evaluated on the PT wall clock.
//
// Post-conditions:
//   - BackpressureQueueThreshold is an exclusive threshold: the backpressure
//     banner activates only when TotalQueued is strictly greater than 18.
//   - MaxPriorityDeltaAbs bounds abs(Delta) accepted by HandleUpdatePriority.
//   - QueueRoute, QueueFragmentRoute and RunPriorityRoutePattern are the only
//     routes RegisterRoutes binds, and they match the handlers' own method
//     checks so direct (non-mux) unit-test invocations still yield 405.
const (
	// DailyUploadSlotLimit is the number of published/uploading slots rendered
	// in Tier 2A and projected in the tomorrow-slot rail.
	DailyUploadSlotLimit = 6
	// BackpressureQueueThreshold is the exclusive queued-run count above which
	// the generation backpressure banner is rendered.
	BackpressureQueueThreshold = 18
	// ExpiringWarningWindow is the remaining-time horizon at or below which a
	// triage row is flagged as expiring soon.
	ExpiringWarningWindow = 4 * time.Hour
	// DefaultGPUWindowStartHour is the default PT GPU window start hour.
	DefaultGPUWindowStartHour = 0
	// DefaultGPUWindowStartMin is the default PT GPU window start minute.
	DefaultGPUWindowStartMin = 30
	// DefaultGPUWindowEndHour is the default PT GPU window end hour.
	DefaultGPUWindowEndHour = 5
	// DefaultGPUWindowEndMin is the default PT GPU window end minute.
	DefaultGPUWindowEndMin = 45
	// DefaultPriorityDelta is the priority rank shift applied by the Move Up /
	// Move Down controls.
	DefaultPriorityDelta = 10
	// MaxPriorityDeltaAbs is the inclusive upper bound of abs(Delta) accepted
	// by the priority update endpoint.
	MaxPriorityDeltaAbs = 1000
	// QueueRoute is the canonical absolute path of the queue workspace page.
	QueueRoute = "/review"
	// QueueFragmentRoute is the absolute path of the HTMX polling fragment.
	QueueFragmentRoute = "/review/fragment"
	// RunPriorityRoutePattern is the net/http ServeMux pattern of the priority
	// update endpoint.
	RunPriorityRoutePattern = "/api/runs/{wf_id}/priority"
)

// -----------------------------------------------------------------------------
// Sentinel errors
// -----------------------------------------------------------------------------

// Sentinel errors returned (or wrapped) by the queue data provider and by
// QueueHandler. Handlers classify these into HTTP status codes and into the
// machine-readable error codes rendered inside the error partial.
//
// Pre-conditions:
//   - Callers compare with errors.Is so wrapped variants remain classifiable.
//   - Provider implementations MUST return these (wrapped) rather than bare
//     strings for the four classified failure modes.
//
// Post-conditions:
//   - ErrQueueDBUnavailable maps to code "DB_UNAVAILABLE" and HTTP 503.
//   - ErrQueueTemporalUnreachable maps to code "TEMPORAL_UNREACHABLE" and 503.
//   - ErrQueueOAuthExpired maps to code "YT_OAUTH_EXPIRED", HTTP 503 and
//     ShowOAuthRepairCTA = true.
//   - ErrQueueRunNotFound maps to 404, ErrQueueRunNotDeferred to 409 and
//     ErrQueueInvalidInput to 400; any unclassified error maps to 503.
var (
	// ErrQueueDBUnavailable signals the queue projection store is unreachable.
	ErrQueueDBUnavailable = errors.New("web: queue database unavailable")
	// ErrQueueTemporalUnreachable signals the Temporal frontend is unreachable.
	ErrQueueTemporalUnreachable = errors.New("web: queue temporal frontend unreachable")
	// ErrQueueOAuthExpired signals a channel whose YouTube OAuth grant lapsed.
	ErrQueueOAuthExpired = errors.New("web: youtube channel oauth expired")
	// ErrQueueRunNotFound signals an unknown workflow identifier.
	ErrQueueRunNotFound = errors.New("web: queue run not found")
	// ErrQueueRunNotDeferred signals a priority mutation attempted on a run
	// that is not in QUOTA_DEFERRED state.
	ErrQueueRunNotDeferred = errors.New("web: run is not in QUOTA_DEFERRED state")
	// ErrQueueInvalidInput signals malformed request input or an invalid
	// handler configuration.
	ErrQueueInvalidInput = errors.New("web: invalid queue request input")
)

// -----------------------------------------------------------------------------
// State enum
// -----------------------------------------------------------------------------

// QueueViewState enumerates the five mutually exclusive rendering states of
// the queue workspace, resolved in the precedence order Loading, Error,
// Degraded, Empty, Nominal.
//
// Pre-conditions:
//   - Exactly one value is assigned to QueuePageData.State before the template
//     is executed.
//
// Post-conditions:
//   - QueueStateLoading and QueueStateError render dedicated partials; the
//     remaining states render the two-tier workspace.
//   - QueueStateError is the only state answered with HTTP 503.
type QueueViewState string

// QueueViewState values.
//
// Pre-conditions:
//   - Compared only against QueuePageData.State.
//
// Post-conditions:
//   - Wire values are the lower-case tokens consumed by data-state attributes
//     and by the template's state dispatch.
const (
	// QueueStateEmpty renders the "Triage Queue Clear" empty state.
	QueueStateEmpty QueueViewState = "empty"
	// QueueStateLoading renders the skeleton workspace with aria-busy="true".
	QueueStateLoading QueueViewState = "loading"
	// QueueStateNominal renders the full two-tier workspace.
	QueueStateNominal QueueViewState = "nominal"
	// QueueStateDegraded renders the workspace plus a persistent degraded
	// banner.
	QueueStateDegraded QueueViewState = "degraded"
	// QueueStateError renders the alert-region error panel.
	QueueStateError QueueViewState = "error"
)

// -----------------------------------------------------------------------------
// Request filter & domain types
// -----------------------------------------------------------------------------

// QueueFilter is the normalized, user-supplied projection filter parsed from
// the queue page query string.
//
// Pre-conditions:
//   - Populated by the handler from the r.URL.Query() keys channel, gate,
//     provenance, q and state; zero values mean "no filter".
//   - Channel, Gate and Provenance are compared case-insensitively, so casing
//     from the client is acceptable.
//
// Post-conditions:
//   - Channel and Provenance equal to "" or "all" disable their respective
//     filters.
//   - Gate accepts "", "all", "script", "AWAITING_SCRIPT_GATE", "final" or
//     "AWAITING_FINAL_REVIEW".
//   - Query is matched case-insensitively as a substring against topic title,
//     channel slug and workflow identifier.
//   - ForceLoading is true only when ?state=loading is present, which short
//     circuits provider access.
type QueueFilter struct {
	// Channel is the normalized lowercase channel slug, or "" / "all".
	Channel string
	// Gate selects the script gate or final gate tier.
	Gate string
	// Provenance selects the render provenance class.
	Provenance string
	// Query is a trimmed substring query matched case-insensitively.
	Query string
	// ForceLoading renders the loading skeleton without loading a snapshot.
	ForceLoading bool
}

// QueueRunRecord is a single db.Run enriched with the channel and topic
// metadata required to render a triage, slot or deferred row.
//
// Pre-conditions:
//   - Provider implementations populate Run from a persisted internal/db.Run
//     and fill the channel fields from the owning channel row.
//   - Run.RenderProvenance carries one of "wan22_a14b", "wan22_ti2v_5b",
//     "stock_fallback", "mixed_degraded" or "".
//
// Post-conditions:
//   - ChannelSlug, ChannelPriorityWeight, ChannelReservedSlots,
//     ChannelPublishCadenceHours and ChannelMaxDailyUploads describe the
//     channel's dispatch policy and feed db.DRRCandidate projection.
//   - UploadsToday and Recent7DUploads are channel-scoped counters, not
//     queue-wide counters.
//   - ScheduledDispatchPT, when non-nil, is the authoritative PT dispatch
//     instant for the Today's Slots tier.
type QueueRunRecord struct {
	// Run is the underlying persisted workflow run.
	Run db.Run
	// TopicTitle is the human readable topic title.
	TopicTitle string
	// ChannelSlug is the normalized lowercase channel slug.
	ChannelSlug string
	// ChannelFontFamily is the channel's render font family label.
	ChannelFontFamily string
	// ChannelTimeoutAction is the channel's gate timeout policy.
	ChannelTimeoutAction config.TimeoutAction
	// ChannelReservedSlots is the channel's reserved daily slot count.
	ChannelReservedSlots int
	// ChannelPriorityWeight is the channel's DRR priority weight.
	ChannelPriorityWeight int
	// ChannelPublishCadenceHours is the channel's minimum publish cadence.
	ChannelPublishCadenceHours int
	// ChannelMaxDailyUploads is the channel's daily upload ceiling.
	ChannelMaxDailyUploads int
	// UploadsToday is the channel's upload count for the current PT day.
	UploadsToday int
	// Recent7DUploads is the channel's upload count over the last seven days.
	Recent7DUploads int
	// ScheduledDispatchPT is the planned PT dispatch instant, when scheduled.
	ScheduledDispatchPT *time.Time
	// DescriptionPreview is the truncated description shown in the row.
	DescriptionPreview string
}

// ChannelBacklogEntry is the per-channel backlog summary used by the rail and
// by the generation backpressure banner.
//
// Pre-conditions:
//   - Provider implementations emit one entry per active channel.
//
// Post-conditions:
//   - QueuedCount counts runs in the four queued states and drives the
//     backpressure total.
//   - OAuthStatus is db.OAuthStatusExpired for channels whose YouTube grant
//     lapsed, which triggers the non-fatal OAuth alert banner.
//   - SchedulePaused reflects the operator schedule-pause toggle consumed by
//     the banner's pause/resume actions.
type ChannelBacklogEntry struct {
	// Slug is the normalized lowercase channel slug.
	Slug string
	// Niche is the channel's niche label.
	Niche string
	// OAuthStatus is the channel's YouTube OAuth status.
	OAuthStatus db.OAuthStatus
	// QueuedCount is the number of runs awaiting generation or review.
	QueuedCount int
	// SchedulePaused reports whether the channel schedule is paused.
	SchedulePaused bool
	// ReservedDailySlots is the channel's reserved daily slot count.
	ReservedDailySlots int
	// PriorityWeight is the channel's DRR priority weight.
	PriorityWeight int
	// PublishCadenceHours is the channel's minimum publish cadence.
	PublishCadenceHours int
	// MaxDailyUploads is the channel's daily upload ceiling.
	MaxDailyUploads int
}

// GPUWindowTelemetry describes the DGX Spark GPU render window and the health
// of the live queue feed.
//
// Pre-conditions:
//   - Provider implementations read telemetry from the GPU window override
//     store and the feed heartbeat; zero values mean "no signal".
//
// Post-conditions:
//   - OverrideSet reports an operator override; when false the window label is
//     derived from the PT wall clock in [00:30, 05:45).
//   - FallbackActive or RefreshDelayed forces QueueStateDegraded.
//   - FallbackDetail carries the human readable fallback description and
//     RefreshDelayed drives the "retrying in 15s" degraded message.
type GPUWindowTelemetry struct {
	// Active reports whether the GPU window is currently serving renders.
	Active bool
	// OverrideSet reports whether an operator override pins the window.
	OverrideSet bool
	// FallbackActive reports the stock_fallback / Kokoro-82M CPU pipeline.
	FallbackActive bool
	// FallbackDetail describes the active fallback pipeline.
	FallbackDetail string
	// RefreshDelayed reports a stalled live queue feed.
	RefreshDelayed bool
}

// QueueSnapshot is the provider-supplied projection consumed by QueueHandler.
//
// Pre-conditions:
//   - Returned by QueueDataProvider.LoadQueueSnapshot or by its error variant.
//
// Post-conditions:
//   - DailyQuotaLimit and UploadQuotaCost fall back to
//     db.DefaultDailyQuotaLimit and db.DefaultUploadQuotaCost when <= 0.
//   - Quota carries the current PT-day ledger row; negative counters are
//     clamped to zero during view-model construction.
//   - NextDiscoveryPT, when non-nil, is the next discovery sweep instant in PT.
type QueueSnapshot struct {
	// Channels is the per-channel backlog summary list.
	Channels []ChannelBacklogEntry
	// Runs is the unfiltered set of queue-relevant run records.
	Runs []QueueRunRecord
	// Quota is the current PT-day quota ledger row.
	Quota db.QuotaLedger
	// DailyQuotaLimit is the daily unit budget, defaulting to the db default.
	DailyQuotaLimit int
	// UploadQuotaCost is the per-upload unit cost, defaulting to the db
	// default.
	UploadQuotaCost int
	// GPU carries the GPU window and feed health telemetry.
	GPU GPUWindowTelemetry
	// NextDiscoveryPT is the next discovery sweep instant, when known.
	NextDiscoveryPT *time.Time
}

// PriorityUpdateRequest is the validated payload of the priority endpoint.
//
// Pre-conditions:
//   - WorkflowID is non-empty and free of path traversal characters.
//   - Exactly one of Delta and PriorityRank is non-nil.
//   - When Delta is non-nil: Delta != 0 and abs(Delta) <= MaxPriorityDeltaAbs.
//   - When PriorityRank is non-nil: PriorityRank >= 0.
//
// Post-conditions:
//   - Delta is interpreted as a relative shift of Run.PriorityRank;
//     PriorityRank as an absolute assignment.
type PriorityUpdateRequest struct {
	// WorkflowID identifies the target run.
	WorkflowID string
	// Delta is the relative priority shift, when supplied.
	Delta *int
	// PriorityRank is the absolute priority rank, when supplied.
	PriorityRank *int
}

// PriorityUpdateResult is the authoritative post-mutation priority state
// echoed back to the caller.
//
// Pre-conditions:
//   - Returned by QueuePriorityUpdater.UpdateRunPriority.
//
// Post-conditions:
//   - PriorityRank is the persisted rank after the mutation, suitable for JSON
//     rendering and for re-sorting the deferred tier.
type PriorityUpdateResult struct {
	// WorkflowID identifies the mutated run.
	WorkflowID string
	// PriorityRank is the persisted priority rank after the mutation.
	PriorityRank int
}

// -----------------------------------------------------------------------------
// Consumer interfaces
// -----------------------------------------------------------------------------

// QueueDataProvider supplies the queue projection to QueueHandler.
//
// Pre-conditions:
//   - Implementations are safe for concurrent use by multiple goroutines.
//   - ctx carries the request deadline; implementations MUST honour ctx
//     cancellation.
//
// Post-conditions:
//   - On success a usable QueueSnapshot is returned with a nil error.
//   - On failure the returned snapshot is ignored and the error is classified
//     via ErrQueueDBUnavailable, ErrQueueTemporalUnreachable or
//     ErrQueueOAuthExpired.
type QueueDataProvider interface {
	// LoadQueueSnapshot loads the unfiltered queue projection.
	LoadQueueSnapshot(ctx context.Context) (QueueSnapshot, error)
}

// QueuePriorityUpdater mutates the priority rank of a QUOTA_DEFERRED run.
//
// Pre-conditions:
//   - Implementations are safe for concurrent use by multiple goroutines.
//   - req satisfies the PriorityUpdateRequest validation contract.
//
// Post-conditions:
//   - Success returns the persisted PriorityUpdateResult with a nil error.
//   - Unknown workflow identifiers yield ErrQueueRunNotFound; runs outside
//     QUOTA_DEFERRED yield ErrQueueRunNotDeferred; malformed requests yield
//     ErrQueueInvalidInput.
type QueuePriorityUpdater interface {
	// UpdateRunPriority applies a relative or absolute priority mutation.
	UpdateRunPriority(ctx context.Context, req PriorityUpdateRequest) (PriorityUpdateResult, error)
}

// QueueHandlerConfig is the dependency bundle for NewQueueHandler.
//
// Pre-conditions:
//   - cfg.Provider MUST be non-nil.
//   - cfg.PriorityUpdater MAY be nil, which disables priority mutations and
//     makes HandleUpdatePriority answer 503 Service Unavailable.
//   - cfg.Clock MAY be nil, in which case it defaults to time.Now.
//
// Post-conditions:
//   - The configuration is copied by value into the handler and is never
//     mutated afterwards.
type QueueHandlerConfig struct {
	// Provider loads the queue projection; required.
	Provider QueueDataProvider
	// PriorityUpdater mutates run priority; optional.
	PriorityUpdater QueuePriorityUpdater
	// Clock returns the current instant; defaults to time.Now when nil.
	Clock func() time.Time
}

// -----------------------------------------------------------------------------
// View models
// -----------------------------------------------------------------------------

// QuotaSlotSegment is one of the six rendered daily upload slot cells.
//
// Pre-conditions:
//   - Exactly DailyUploadSlotLimit segments are produced per page render, with
//     Index in [1, DailyUploadSlotLimit].
//
// Post-conditions:
//   - Used is true when Index <= UploadsUsed, with Status "USED"; otherwise
//     Used is false with Status "OPEN".
type QuotaSlotSegment struct {
	// Index is the 1-based slot position.
	Index int
	// Used reports whether the slot is consumed by today's ledger.
	Used bool
	// Status is the upper-case slot status label.
	Status string
}

// QuotaStripView is the PT quota and GPU window strip view model.
//
// Pre-conditions:
//   - Built from a QueueSnapshot and the handler clock.
//
// Post-conditions:
//   - UploadsUsed and UnitsConsumed are clamped to >= 0.
//   - SlotsOpen equals max(0, DailyUploadSlotLimit - UploadsUsed).
//   - UnitsConsumedFormatted, UnitsLimitFormatted and UploadCostFormatted are
//     comma-grouped strings rendered with the .tnum class.
//   - ResetCountdown is HH:MM:SS from youtube.TimeUntilResetPT (DST-safe) and
//     ResetLabel is "Resets in <countdown> (00:00 PT)".
//   - SlotSegments always carries DailyUploadSlotLimit entries.
type QuotaStripView struct {
	// UploadsUsed is today's consumed upload count.
	UploadsUsed int
	// UploadsLimit is the daily upload slot ceiling.
	UploadsLimit int
	// SlotsOpen is the remaining upload capacity for today.
	SlotsOpen int
	// UnitsConsumed is today's consumed quota units.
	UnitsConsumed int
	// UnitsLimit is the daily quota unit budget.
	UnitsLimit int
	// UploadCost is the per-upload unit cost.
	UploadCost int
	// UnitsConsumedFormatted is the comma-grouped consumed unit string.
	UnitsConsumedFormatted string
	// UnitsLimitFormatted is the comma-grouped unit budget string.
	UnitsLimitFormatted string
	// UploadCostFormatted is the comma-grouped upload cost string.
	UploadCostFormatted string
	// ResetCountdown is the HH:MM:SS countdown to 00:00 PT.
	ResetCountdown string
	// ResetLabel is the human readable PT reset label.
	ResetLabel string
	// NextDispatchLabel is the next dispatcher window label in PT.
	NextDispatchLabel string
	// SlotSegments is the six-cell daily slot rail.
	SlotSegments []QuotaSlotSegment
}

// BackpressureView is the generation backpressure banner view model.
//
// Pre-conditions:
//   - Computed over ALL snapshot runs before user filters are applied.
//
// Post-conditions:
//   - TotalQueued counts runs in AWAITING_SCRIPT_GATE,
//     READY_FOR_VIDEO_WINDOW, AWAITING_FINAL_REVIEW and QUOTA_DEFERRED.
//   - Cap is BackpressureQueueThreshold and Active is strictly
//     TotalQueued > Cap.
//   - Channels is sorted by QueuedCount DESC then Slug ASC and carries
//     precomputed schedule pause/resume action URLs.
type BackpressureView struct {
	// TotalQueued is the number of runs occupying the generation queue.
	TotalQueued int
	// Cap is the exclusive backpressure threshold.
	Cap int
	// Active reports whether the banner must render.
	Active bool
	// Channels is the sorted backlog summary driving per-channel actions.
	Channels []ChannelBacklogEntry
}

// OAuthAlertView is the OAuth expiry alert banner view model.
//
// Pre-conditions:
//   - Populated when a snapshot error classifies as ErrQueueOAuthExpired or
//     when snapshot.Channels contains channels with db.OAuthStatusExpired.
//
// Post-conditions:
//   - Code is "YT_OAUTH_EXPIRED" and ShowOAuthRepairCTA is true.
//   - ChannelSlugs lists the affected channels in stable order and is rendered
//     inside the assertive alert region.
type OAuthAlertView struct {
	// Code is the machine readable OAuth failure code.
	Code string
	// ChannelSlugs lists the affected channel slugs.
	ChannelSlugs []string
	// Message is the human readable alert message.
	Message string
	// ShowOAuthRepairCTA requests the "Repair OAuth" call to action.
	ShowOAuthRepairCTA bool
}

// TriageRowView is a Tier 1 "Needs Triage" row.
//
// Pre-conditions:
//   - Derived from runs in AWAITING_SCRIPT_GATE or AWAITING_FINAL_REVIEW after
//     applying QueueFilter, sorted by expiring first, then PriorityRank ASC,
//     StartedAt ASC, WorkflowID ASC.
//
// Post-conditions:
//   - GateLabel is "SCRIPT GATE" with GateParam "script", or "FINAL GATE" with
//     GateParam "final".
//   - IsDegradedProvenance is true for "wan22_ti2v_5b", "stock_fallback" and
//     "mixed_degraded"; DegradedReason carries the operator-facing detail.
//   - IsExpiringSoon is true iff ExpiresAt is non-nil and
//     ExpiresAt.Sub(now) <= ExpiringWarningWindow, with ExpiringBadgeLabel
//     "T-HH:MM EXPIRING" clamped at "00:00".
//   - TimeoutActionHint is a PT formatted auto-advance or auto-expire hint.
type TriageRowView struct {
	// WorkflowID identifies the run.
	WorkflowID string
	// ChannelSlug is the owning channel slug.
	ChannelSlug string
	// TopicTitle is the topic title shown in the row.
	TopicTitle string
	// GateLabel is the upper-case gate label.
	GateLabel string
	// GateParam is the lowercase gate filter token.
	GateParam string
	// RenderProvenance is the run's render provenance class.
	RenderProvenance string
	// IsDegradedProvenance reports a degraded render pipeline.
	IsDegradedProvenance bool
	// DegradedReason is the operator-facing degradation detail.
	DegradedReason string
	// IsExpiringSoon reports an imminent gate expiry.
	IsExpiringSoon bool
	// ExpiringBadgeLabel is the "T-HH:MM EXPIRING" badge label.
	ExpiringBadgeLabel string
	// TimeoutActionHint is the PT formatted timeout policy hint.
	TimeoutActionHint string
	// PriorityRank is the run's priority rank.
	PriorityRank int
	// ExpiresAt is the run's gate expiry instant, when set.
	ExpiresAt *time.Time
}

// TodaySlotView is one cell of the Tier 2A "Today's 6 Slots" rail.
//
// Pre-conditions:
//   - Exactly DailyUploadSlotLimit cells are produced per render, Index 1..6.
//
// Post-conditions:
//   - Assigned cells carry Status "PUBLISHED" with BadgeKey "approved", or
//     Status "UPLOADING" with BadgeKey "generating"; unassigned cells carry
//     Status "OPEN", BadgeKey "quota" and an empty WorkflowID.
//   - DispatchTimePT is a PT formatted dispatch label and DRRSummary is
//     "Res: <reserved> | Wt: <weight> | Max: <max>/d | Cadence: <cadence>h".
type TodaySlotView struct {
	// Index is the 1-based slot position.
	Index int
	// Status is the upper-case slot status label.
	Status string
	// BadgeKey is the status badge variant key.
	BadgeKey string
	// WorkflowID identifies the occupying run, empty for open slots.
	WorkflowID string
	// ChannelSlug is the owning channel slug, empty for open slots.
	ChannelSlug string
	// TopicTitle is the topic title, empty for open slots.
	TopicTitle string
	// DispatchTimePT is the PT formatted dispatch label.
	DispatchTimePT string
	// DRRSummary is the channel dispatch policy summary.
	DRRSummary string
}

// DeferredRowView is a Tier 2B "QUOTA_DEFERRED Backlog" row.
//
// Pre-conditions:
//   - Derived from runs in QUOTA_DEFERRED after applying the Channel and Query
//     filters.
//
// Post-conditions:
//   - Timer-freeze invariant: ExpiryFrozen is always true and
//     ExpiryStatusLabel is always "EXPIRY FROZEN"; no countdown or
//     "T-HH:MM EXPIRING" badge is ever rendered for these rows.
//   - NextEligiblePT is the PT formatted Run.QuotaDeferredUntil label,
//     falling back to "00:05 PT" when unset.
//   - ProjectedTomorrowSlot is 1..6 from db.RankDRRCandidates over all deferred
//     runs, with ProjectedSlotLabel "Tomorrow Slot 1".."Tomorrow Slot 6";
//     unranked rows carry slot 0 and an empty label.
//   - FinalSizeFormatted is the comma-grouped final MP4 size for the manual
//     Studio export dialog.
type DeferredRowView struct {
	// WorkflowID identifies the run.
	WorkflowID string
	// ChannelSlug is the owning channel slug.
	ChannelSlug string
	// TopicTitle is the topic title shown in the row.
	TopicTitle string
	// PriorityRank is the run's priority rank.
	PriorityRank int
	// ExpiryFrozen freezes the expiry countdown for deferred rows.
	ExpiryFrozen bool
	// ExpiryStatusLabel is the fixed "EXPIRY FROZEN" label.
	ExpiryStatusLabel string
	// NextEligiblePT is the PT formatted next eligible dispatch label.
	NextEligiblePT string
	// ProjectedTomorrowSlot is the projected tomorrow slot index, 0 when
	// unranked.
	ProjectedTomorrowSlot int
	// ProjectedSlotLabel is the "Tomorrow Slot N" label.
	ProjectedSlotLabel string
	// RenderProvenance is the run's render provenance class.
	RenderProvenance string
	// IsDegradedProvenance reports a degraded render pipeline.
	IsDegradedProvenance bool
	// FinalSizeFormatted is the comma-grouped final MP4 size label.
	FinalSizeFormatted string
}

// QueuePageData is the template view model executed by the queue templates.
//
// Pre-conditions:
//   - Built by the queue handlers from a QueueSnapshot, or from the synthetic
//     loading and error states, plus the handler clock.
//
// Post-conditions:
//   - ActiveNav is "review"; QuotaUsed and QuotaLimit are non-empty integer
//     strings so base.html never renders "--"; QuotaLimit is "6".
//   - GPUWindowLabel is "GPU WINDOW: ACTIVE (vLLM PAUSED)" when the window is
//     active, else "GPU WINDOW: IDLE (NEXT 00:30 PT)".
//   - State selects the rendered partial; IsFragment switches execution from
//     the "base" template to the "queue_workspace" partial.
//   - Filter echoes the normalized request filter so the controls survive HTMX
//     polling without losing input focus.
type QueuePageData struct {
	// ActiveNav is the active top-level navigation key, always "review".
	ActiveNav string
	// QuotaUsed is today's upload count as a non-empty decimal string.
	QuotaUsed string
	// QuotaLimit is the daily slot ceiling as a decimal string.
	QuotaLimit string
	// GPUWindowLabel is the topbar GPU window label.
	GPUWindowLabel string
	// State is the resolved workspace state.
	State QueueViewState
	// IsFragment reports whether only the queue_workspace partial renders.
	IsFragment bool
	// Filter is the normalized request filter.
	Filter QueueFilter
	// Quota is the PT quota and window strip view.
	Quota QuotaStripView
	// Backpressure is the generation backpressure banner view.
	Backpressure BackpressureView
	// OAuthAlert is the OAuth expiry alert view.
	OAuthAlert OAuthAlertView
	// TriageItems are the Tier 1 triage rows.
	TriageItems []TriageRowView
	// TodaySlots are the six Tier 2A slot cells.
	TodaySlots []TodaySlotView
	// DeferredItems are the Tier 2B deferred rows.
	DeferredItems []DeferredRowView
	// SlotsUsedCount is the number of occupied today slots, clamped to [0, 6].
	SlotsUsedCount int
	// SlotsOpenCount is DailyUploadSlotLimit - SlotsUsedCount.
	SlotsOpenCount int
	// CapacitySummary is the human readable slot and unit capacity line.
	CapacitySummary string
	// ErrorCode is the machine readable error code for QueueStateError.
	ErrorCode string
	// ErrorMessage is the operator-facing error description.
	ErrorMessage string
	// ShowOAuthRepairCTA requests the OAuth repair call to action.
	ShowOAuthRepairCTA bool
	// ShowBackpressure requests the backpressure banner.
	ShowBackpressure bool
	// ShowDegradedBanner requests the degraded banner.
	ShowDegradedBanner bool
	// DegradedMessages carries the degraded banner messages.
	DegradedMessages []string
	// NextDiscoveryLabel is the next discovery sweep PT label.
	NextDiscoveryLabel string
	// NowPT is the formatted current PT wall clock label.
	NowPT string
	// GeneratedAt is the render instant, useful for debugging.
	GeneratedAt time.Time
}

// -----------------------------------------------------------------------------
// Handler
// -----------------------------------------------------------------------------

// QueueHandler serves the review queue workspace, its HTMX fragment and the
// run priority endpoint.
//
// Pre-conditions:
//   - Built by NewQueueHandler; the zero value is not usable.
//   - provider is non-nil, updater may be nil, clock is non-nil and loc is the
//     America/Los_Angeles location (time.UTC only as an emergency fallback).
//
// Post-conditions:
//   - The handler is immutable after construction and safe for concurrent use.
//   - Every response carries the same security header set as
//     SecurityHeadersMiddleware, including StrictCSPHeader.
type QueueHandler struct {
	provider        QueueDataProvider
	updater         QueuePriorityUpdater
	clock           func() time.Time
	loc             *time.Location
	tmpl            *template.Template
	tmplInitialized bool
}

// NewQueueHandler validates cfg and builds a ready-to-serve QueueHandler.
//
// Pre-conditions:
//   - cfg.Provider MUST be non-nil.
//   - cfg.Clock MAY be nil, in which case time.Now is used.
//   - TemplatesFS() MUST expose parseable "base.html" and "queue.html".
//
// Post-conditions:
//   - On success a non-nil *QueueHandler holding an immutable parsed
//     *template.Template, a non-nil clock and the America/Los_Angeles location
//     is returned with a nil error.
//   - On failure a nil handler is returned, with ErrQueueInvalidInput wrapped
//     when cfg is invalid and the template loading or parse error otherwise.
func NewQueueHandler(cfg QueueHandlerConfig) (*QueueHandler, error) {
	if cfg.Provider == nil {
		return nil, fmt.Errorf("%w: provider must not be nil", ErrQueueInvalidInput)
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	loc := loadPacificLocation()

	tmplFS, err := TemplatesFS()
	if err != nil {
		return nil, err
	}

	tmpl, err := template.ParseFS(tmplFS, "base.html", "queue.html")
	if err != nil {
		return nil, fmt.Errorf("web: parse queue templates: %w", err)
	}

	return &QueueHandler{
		provider:        cfg.Provider,
		updater:         cfg.PriorityUpdater,
		clock:           clock,
		loc:             loc,
		tmpl:            tmpl,
		tmplInitialized: true,
	}, nil
}

// RegisterRoutes binds the queue routes to mux.
//
// Pre-conditions:
//   - h MUST be non-nil and mux MUST be non-nil; both are validated and the
//     call is ignored otherwise.
//
// Post-conditions:
//   - mux serves "GET /{$}" as a 302 redirect to QueueRoute wrapped in
//     SecurityHeadersMiddleware, plus QueueRoute, QueueFragmentRoute and
//     RunPriorityRoutePattern (with and without their method prefixes) bound
//     to HandleReview, HandleReviewFragment and HandleUpdatePriority.
//   - Each handler performs its own method validation, so unmatched methods
//     answer 405 Method Not Allowed with an explicit Allow header and the
//     security headers even when invoked directly without the mux.
func (h *QueueHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}

	// Registered without a method prefix so the handler-level guard is the
	// single source of the 405 + Allow + security header response.
	mux.Handle("/{$}", SecurityHeadersMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		http.Redirect(w, r, QueueRoute, http.StatusFound)
	})))

	mux.HandleFunc(QueueRoute, h.HandleReview)
	mux.HandleFunc(QueueFragmentRoute, h.HandleReviewFragment)
	mux.HandleFunc(RunPriorityRoutePattern, h.HandleUpdatePriority)
}

// HandleReview serves the full queue workspace page.
//
// Pre-conditions:
//   - Called with a non-nil ResponseWriter and Request; r.URL.Query() may
//     carry channel, gate, provenance, q and state.
//
// Post-conditions:
//   - Only GET and HEAD are served; other methods receive 405 with
//     "Allow: GET, HEAD".
//   - Security headers are set before the status code is written.
//   - ?state=loading renders the skeleton workspace without consulting the
//     provider; otherwise the snapshot is loaded with r.Context().
//   - "queue_workspace" executes when IsFragment is true (HX-Request: true),
//     otherwise "base"; Content-Type is "text/html; charset=utf-8", HEAD writes
//     headers only, and QueueStateError answers 503 while every other state
//     answers 200.
func (h *QueueHandler) HandleReview(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	isFragment := strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true")
	h.serveQueue(w, r, isFragment)
}

// HandleReviewFragment serves the HTMX polling fragment of the workspace.
//
// Pre-conditions:
//   - Called with a non-nil ResponseWriter and Request by the 15s poll; the
//     same query keys as HandleReview are honoured.
//
// Post-conditions:
//   - Only GET and HEAD are served; other methods receive 405 with
//     "Allow: GET, HEAD".
//   - Security headers and "Cache-Control: no-store" are set before the status
//     code is written.
//   - IsFragment is forced true so only "queue_workspace" renders, along with
//     the out-of-band quota-strip swap that refreshes the PT countdown and
//     quota counts without resetting input focus.
//   - QueueStateError answers 503, every other state answers 200.
func (h *QueueHandler) HandleReviewFragment(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	h.serveQueue(w, r, true)
}

// HandleUpdatePriority mutates the priority rank of a QUOTA_DEFERRED run.
//
// Pre-conditions:
//   - Called with a non-nil ResponseWriter and Request; the workflow
//     identifier arrives as the "wf_id" path value or, when invoked directly
//     without a ServeMux, is parsed from the
//     /api/runs/<wf_id>/priority path.
//   - The payload is either JSON {"delta": int?, "priority_rank": int?} or the
//     form values delta / priority_rank, carrying exactly one of the two.
//
// Post-conditions:
//   - Only POST is served; other methods receive 405 with "Allow: POST".
//   - Security headers are set before the status code is written.
//   - A nil updater, an empty or traversal-bearing workflow identifier, or a
//     payload violating the delta/rank bounds answers 503 or 400 respectively.
//   - Updater errors map ErrQueueRunNotFound to 404, ErrQueueRunNotDeferred to
//     409, ErrQueueInvalidInput to 400 and anything else to 503.
//   - Success answers 200 with the re-rendered "queue_workspace" fragment plus
//     "HX-Trigger: priorityUpdated" for HTMX callers, or with the
//     PriorityUpdateResult JSON for all other callers.
func (h *QueueHandler) HandleUpdatePriority(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if h.updater == nil {
		http.Error(w, "priority updater unavailable", http.StatusServiceUnavailable)
		return
	}

	wfID, ok := extractPriorityWorkflowID(r)
	if !ok {
		http.Error(w, "invalid workflow id", http.StatusBadRequest)
		return
	}

	req, err := decodePriorityUpdatePayload(r, wfID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	res, err := h.updater.UpdateRunPriority(r.Context(), req)
	if err != nil {
		writePriorityError(w, err)
		return
	}

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true") {
		w.Header().Set("HX-Trigger", "priorityUpdated")
		h.serveQueue(w, r, true)
		return
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(res); err != nil {
		http.Error(w, "encode priority result", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

// -----------------------------------------------------------------------------
// Private helpers
// -----------------------------------------------------------------------------

// writeQueueSecurityHeaders applies the queue response security header set.
//
// Pre-conditions:
//   - w MUST be non-nil and called before the status code is written.
//
// Post-conditions:
//   - Content-Security-Policy is StrictCSPHeader, X-Content-Type-Options is
//     "nosniff", X-Frame-Options is "DENY" and Referrer-Policy is
//     "no-referrer", matching SecurityHeadersMiddleware output.
func writeQueueSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", StrictCSPHeader)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
}

// serveQueue resolves the workspace view model and renders it.
//
// Pre-conditions:
//   - h and w and r MUST be non-nil; isFragment selects the partial render.
//
// Post-conditions:
//   - Fragments send "Cache-Control: no-store" before the status code.
//   - filter.ForceLoading renders the skeleton from an empty snapshot without
//     calling the provider; otherwise LoadQueueSnapshot runs with r.Context().
//   - Provider failures answer 503 with the classified error view and success
//     answers 200 with the buildQueuePageData projection.
func (h *QueueHandler) serveQueue(w http.ResponseWriter, r *http.Request, isFragment bool) {
	if isFragment {
		w.Header().Set("Cache-Control", "no-store")
	}

	filter := parseQueueFilter(r.URL.Query())
	now := h.clock()

	if filter.ForceLoading {
		data := QueuePageData{
			ActiveNav:      "review",
			QuotaUsed:      "0",
			QuotaLimit:     strconv.Itoa(DailyUploadSlotLimit),
			GPUWindowLabel: formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
			State:          QueueStateLoading,
			IsFragment:     isFragment,
			Filter:         filter,
			Quota:          buildQuotaStripView(now, h.loc, QueueSnapshot{}),
			NowPT:          now.In(h.loc).Format("15:04 PT"),
			GeneratedAt:    now,
		}
		h.renderQueueTemplate(w, r, http.StatusOK, data)
		return
	}

	snapshot, err := h.provider.LoadQueueSnapshot(r.Context())
	if err != nil {
		code, msg, repairCTA := classifyQueueError(err)
		data := QueuePageData{
			ActiveNav:          "review",
			QuotaUsed:          "0",
			QuotaLimit:         strconv.Itoa(DailyUploadSlotLimit),
			GPUWindowLabel:     formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
			State:              QueueStateError,
			IsFragment:         isFragment,
			Filter:             filter,
			Quota:              buildQuotaStripView(now, h.loc, QueueSnapshot{}),
			ErrorCode:          code,
			ErrorMessage:       msg,
			ShowOAuthRepairCTA: repairCTA,
			NowPT:              now.In(h.loc).Format("15:04 PT"),
			GeneratedAt:        now,
		}
		h.renderQueueTemplate(w, r, http.StatusServiceUnavailable, data)
		return
	}

	data := buildQueuePageData(snapshot, filter, now, h.loc, isFragment)
	h.renderQueueTemplate(w, r, http.StatusOK, data)
}

// classifyQueueError maps a provider failure onto an operator error code.
//
// Pre-conditions:
//   - err MUST be non-nil; wrapped errors are matched with errors.Is.
//
// Post-conditions:
//   - Returns (code, message, showOAuthRepairCTA) where the code is
//     DB_UNAVAILABLE, TEMPORAL_UNREACHABLE, YT_OAUTH_EXPIRED or the
//     QUEUE_BACKEND_ERROR fallback, and only the OAuth case requests the
//     repair call to action.
func classifyQueueError(err error) (string, string, bool) {
	switch {
	case errors.Is(err, ErrQueueDBUnavailable):
		return "DB_UNAVAILABLE", "Queue projection database unavailable", false
	case errors.Is(err, ErrQueueTemporalUnreachable):
		return "TEMPORAL_UNREACHABLE", "Temporal workflow frontend unreachable", false
	case errors.Is(err, ErrQueueOAuthExpired):
		return "YT_OAUTH_EXPIRED", "YouTube channel OAuth authorization expired", true
	default:
		return "QUEUE_BACKEND_ERROR", "Unable to load review queue", false
	}
}

// renderQueueTemplate executes the selected template and writes the response.
//
// Pre-conditions:
//   - w and r MUST be non-nil; status MUST be a valid HTTP status code and
//     data MUST be a fully populated QueuePageData.
//
// Post-conditions:
//   - Unavailable templates answer 503; "queue_workspace" renders for
//     IsFragment and "base" otherwise.
//   - Success sends "Content-Type: text/html; charset=utf-8" and the rendered
//     bytes, while HEAD writes the headers only.
func (h *QueueHandler) renderQueueTemplate(w http.ResponseWriter, r *http.Request, status int, data QueuePageData) {
	if h.tmpl == nil || !h.tmplInitialized {
		http.Error(w, "queue templates unavailable", http.StatusInternalServerError)
		return
	}

	name := "base"
	if data.IsFragment {
		name = "queue_workspace"
	}

	var buf bytes.Buffer
	if err := h.tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		http.Error(w, "template render failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(buf.Bytes())
	}
}

// extractPriorityWorkflowID resolves and hardens the target workflow id.
//
// Pre-conditions:
//   - r MUST be non-nil; the id comes from the "wf_id" path value or, when the
//     handler is invoked without a ServeMux, from the fixed
//     /api/runs/<wf_id>/priority shape.
//
// Post-conditions:
//   - Returns (id, true) only for a non-empty id free of separators, dot
//     segments, percent escapes and control characters; otherwise ("", false).
func extractPriorityWorkflowID(r *http.Request) (string, bool) {
	rawPath := strings.ToLower(r.URL.RawPath)
	if strings.Contains(rawPath, "%2e") || strings.Contains(rawPath, "%2f") || strings.Contains(rawPath, "%5c") {
		return "", false
	}

	wfID := r.PathValue("wf_id")
	if wfID == "" {
		if strings.HasPrefix(r.URL.Path, "/api/runs/") && strings.HasSuffix(r.URL.Path, "/priority") {
			wfID = strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/runs/"), "/priority")
		}
	}

	if wfID == "" || wfID == "." || wfID == ".." ||
		strings.Contains(wfID, "/") || strings.Contains(wfID, "\\") ||
		strings.Contains(wfID, "..") || strings.Contains(wfID, "%") {
		return "", false
	}
	for _, rn := range wfID {
		if rn <= ' ' {
			return "", false
		}
	}

	return wfID, true
}

// decodePriorityUpdatePayload builds the priority request from JSON or form.
//
// Pre-conditions:
//   - r MUST be non-nil and wfID MUST be a validated workflow identifier; the
//     body is read up to 64 KiB and treated as JSON only for the
//     "application/json" media type.
//
// Post-conditions:
//   - Returns a PriorityUpdateRequest carrying exactly one of Delta or
//     PriorityRank, with Delta non-zero and abs(Delta) <= MaxPriorityDeltaAbs
//     and PriorityRank >= 0; anything else yields an ErrQueueInvalidInput
//     wrapped error.
func decodePriorityUpdatePayload(r *http.Request, wfID string) (PriorityUpdateRequest, error) {
	var bodyBytes []byte
	if r.Body != nil {
		b, err := io.ReadAll(io.LimitReader(r.Body, 64*1024))
		if err != nil {
			return PriorityUpdateRequest{}, fmt.Errorf("%w: read body: %v", ErrQueueInvalidInput, err)
		}
		bodyBytes = b
	}

	var deltaPtr, rankPtr *int

	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaType == "application/json" {
		var payload struct {
			Delta        *int `json:"delta"`
			PriorityRank *int `json:"priority_rank"`
		}
		dec := json.NewDecoder(bytes.NewReader(bodyBytes))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&payload); err != nil {
			return PriorityUpdateRequest{}, fmt.Errorf("%w: decode json: %v", ErrQueueInvalidInput, err)
		}
		if err := dec.Decode(&struct{}{}); err != io.EOF {
			return PriorityUpdateRequest{}, fmt.Errorf("%w: unexpected trailing json", ErrQueueInvalidInput)
		}
		deltaPtr, rankPtr = payload.Delta, payload.PriorityRank
	} else {
		r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		if err := r.ParseForm(); err != nil {
			return PriorityUpdateRequest{}, fmt.Errorf("%w: parse form: %v", ErrQueueInvalidInput, err)
		}
		deltaStr := strings.TrimSpace(r.FormValue("delta"))
		rankStr := strings.TrimSpace(r.FormValue("priority_rank"))
		if deltaStr != "" {
			v, err := strconv.Atoi(deltaStr)
			if err != nil {
				return PriorityUpdateRequest{}, fmt.Errorf("%w: delta: %v", ErrQueueInvalidInput, err)
			}
			deltaPtr = &v
		}
		if rankStr != "" {
			v, err := strconv.Atoi(rankStr)
			if err != nil {
				return PriorityUpdateRequest{}, fmt.Errorf("%w: priority_rank: %v", ErrQueueInvalidInput, err)
			}
			rankPtr = &v
		}
	}

	if (deltaPtr == nil) == (rankPtr == nil) {
		return PriorityUpdateRequest{}, fmt.Errorf("%w: exactly one of delta or priority_rank is required", ErrQueueInvalidInput)
	}
	if deltaPtr != nil {
		if *deltaPtr == 0 || *deltaPtr < -MaxPriorityDeltaAbs || *deltaPtr > MaxPriorityDeltaAbs {
			return PriorityUpdateRequest{}, fmt.Errorf("%w: delta out of bounds", ErrQueueInvalidInput)
		}
	}
	if rankPtr != nil {
		if *rankPtr < 0 {
			return PriorityUpdateRequest{}, fmt.Errorf("%w: priority_rank out of bounds", ErrQueueInvalidInput)
		}
	}

	return PriorityUpdateRequest{WorkflowID: wfID, Delta: deltaPtr, PriorityRank: rankPtr}, nil
}

// writePriorityError maps an updater failure onto an HTTP status.
//
// Pre-conditions:
//   - w MUST be non-nil and called before any body bytes are written; err MUST
//     be non-nil.
//
// Post-conditions:
//   - ErrQueueRunNotFound answers 404, ErrQueueRunNotDeferred 409,
//     ErrQueueInvalidInput 400 and any other error 503, each with err.Error()
//     as the plain text body.
func writePriorityError(w http.ResponseWriter, err error) {
	status := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, ErrQueueRunNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ErrQueueRunNotDeferred):
		status = http.StatusConflict
	case errors.Is(err, ErrQueueInvalidInput):
		status = http.StatusBadRequest
	}
	http.Error(w, err.Error(), status)
}
