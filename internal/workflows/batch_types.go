package workflows

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	_ "time/tzdata"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
)

// Batch scheduling defaults: the single source of truth for the overnight GPU
// window, dispatcher cadence, schedule identities and operator error codes.
// Pre-conditions: none (constants only). Post-conditions: every constant is
// safe for concurrent use and matches the batch window specification defaults.
const (
	DefaultBatchTimezone        = db.PacificTimezone
	DefaultBatchStartHourPT     = 0
	DefaultBatchStartMinutePT   = 30
	DefaultBatchCutoffHourPT    = 5
	DefaultBatchCutoffMinutePT  = 30
	DefaultBatchHardEndHourPT   = 5
	DefaultBatchHardEndMinutePT = 45
	DefaultBatchMaxShorts       = 6
	DefaultBatchPollInterval    = 30 * time.Second
	DefaultBatchRunWaitTimeout  = 120 * time.Minute

	RestoreLLMScheduleToCloseTimeout = 15 * time.Minute
	RestoreLLMStartToCloseTimeout    = 7 * time.Minute
	RestoreLLMMaxAttempts            = 10
	PauseLLMStartToCloseTimeout      = 2 * time.Minute
	PauseLLMMaxAttempts              = 3

	DefaultDispatcherHourPT              = 0
	DefaultDispatcherMinutePT            = 5
	DefaultDispatcherMaxDispatches       = 6
	DefaultDispatcherCandidateCap        = 50
	DefaultPublishCadenceHours           = 6
	DefaultChannelScheduleStaggerMinutes = 20

	ScheduleIDGPUWindowBatch   = "gpu-window-batch-nightly"
	ScheduleIDUploadDispatcher = "upload-dispatcher-daily"
	ScheduleIDChannelPrefix    = "produce-short-"

	QueryBatchWindowStatus      = "batch_window_status"
	QueryUploadDispatcherStatus = "upload_dispatcher_status"

	ErrTypeOutsideGPUWindow = "OUTSIDE_GPU_WINDOW"
	ErrTypePauseLLMFailed   = "PAUSE_LLM_FAILED"
	ErrTypeRestoreLLMFailed = "RESTORE_LLM_FAILED"
)

// Sentinel errors for the batch window; compare with errors.Is, wrapping is
// expected so the chain is the contract.
// Pre-conditions: none (package level vars only). Post-conditions:
// ErrOutsideGPUWindow signals dispatch outside the overnight window and
// ErrRestoreLLMFailed signals vLLM was not returned to its serving state.
var (
	ErrOutsideGPUWindow = errors.New("workflows: outside overnight gpu window")
	ErrRestoreLLMFailed = errors.New("workflows: failed to restore vllm")
)

// GPUWindowSchedule describes the overnight window for GPU heavy work; hours
// and minutes are wall clock values in Timezone (start, cutoff, hard end).
// Pre-conditions: callers constructing this value directly MUST call Validate.
// Post-conditions: after Validate, hours are in [0,23], minutes in [0,59],
// Timezone resolves and start < cutoff <= hard end.
type GPUWindowSchedule struct {
	Timezone      string `json:"timezone"`
	StartHour     int    `json:"start_hour"`
	StartMinute   int    `json:"start_minute"`
	CutoffHour    int    `json:"cutoff_hour"`
	CutoffMinute  int    `json:"cutoff_minute"`
	HardEndHour   int    `json:"hard_end_hour"`
	HardEndMinute int    `json:"hard_end_minute"`
	MaxShorts     int    `json:"max_shorts"`
}

// DefaultGPUWindowSchedule returns the zero-configuration window used when the
// application config carries no overrides.
// Pre-conditions: none. Post-conditions: the value satisfies Validate, uses
// DefaultBatchTimezone and the Default* constants verbatim across all calls.
func DefaultGPUWindowSchedule() GPUWindowSchedule {
	return GPUWindowSchedule{
		Timezone: DefaultBatchTimezone, StartHour: DefaultBatchStartHourPT,
		StartMinute: DefaultBatchStartMinutePT, CutoffHour: DefaultBatchCutoffHourPT,
		CutoffMinute: DefaultBatchCutoffMinutePT, HardEndHour: DefaultBatchHardEndHourPT,
		HardEndMinute: DefaultBatchHardEndMinutePT, MaxShorts: DefaultBatchMaxShorts,
	}
}

// parseClockHM parses a strict "HH:MM" wall-clock token.
// Pre-conditions: value is untrusted caller input; field only phrases errors.
// Post-conditions: on success hour is in [0,23], minute in [0,59] and err is
// nil; on failure (0, 0) and an error wrapping ErrInvalidInput are returned.
func parseClockHM(field, value string) (int, int, error) {
	bad := func() (int, int, error) {
		return 0, 0, fmt.Errorf("%w: %s must be HH:MM, got %q", ErrInvalidInput, field, value)
	}
	v := strings.TrimSpace(value)
	if len(v) != 5 || v[2] != ':' {
		return bad()
	}
	for i := 0; i < 5; i++ {
		if i != 2 && (v[i] < '0' || v[i] > '9') {
			return bad()
		}
	}
	hour, minute := int(v[0]-'0')*10+int(v[1]-'0'), int(v[3]-'0')*10+int(v[4]-'0')
	if hour > 23 || minute > 59 {
		return bad()
	}
	return hour, minute, nil
}

// GPUWindowScheduleFromConfig projects a config supplied window onto the
// internal schedule, defaulting only the optional shorts budget.
// Pre-conditions: cfg is a value copy the caller MUST NOT mutate; Timezone,
// StartPT, CutoffPT and HardEndPT are non-blank strict "HH:MM" clocks.
// Post-conditions: success returns a schedule satisfying Validate and nil err;
// failure returns the zero schedule and an error wrapping ErrInvalidInput.
func GPUWindowScheduleFromConfig(cfg config.GPUWindowConfig) (GPUWindowSchedule, error) {
	blank := func(s string) bool { return strings.TrimSpace(s) == "" }
	if blank(cfg.Timezone) || blank(cfg.StartPT) || blank(cfg.CutoffPT) || blank(cfg.HardEndPT) {
		return GPUWindowSchedule{}, fmt.Errorf("%w: gpu window timezone, start_pt, cutoff_pt and hard_end_pt are required", ErrInvalidInput)
	}
	startHour, startMinute, err := parseClockHM("gpu window start_pt", cfg.StartPT)
	if err != nil {
		return GPUWindowSchedule{}, err
	}
	cutoffHour, cutoffMinute, err := parseClockHM("gpu window cutoff_pt", cfg.CutoffPT)
	if err != nil {
		return GPUWindowSchedule{}, err
	}
	hardEndHour, hardEndMinute, err := parseClockHM("gpu window hard_end_pt", cfg.HardEndPT)
	if err != nil {
		return GPUWindowSchedule{}, err
	}
	maxShorts := cfg.MaxShortsPerNight
	if maxShorts == 0 {
		maxShorts = DefaultBatchMaxShorts
	}
	if maxShorts < 0 || maxShorts > 24 {
		return GPUWindowSchedule{}, fmt.Errorf("%w: gpu window max_shorts_per_night %d outside 1..24", ErrInvalidInput, cfg.MaxShortsPerNight)
	}
	sched := GPUWindowSchedule{
		Timezone: strings.TrimSpace(cfg.Timezone), StartHour: startHour, StartMinute: startMinute,
		CutoffHour: cutoffHour, CutoffMinute: cutoffMinute,
		HardEndHour: hardEndHour, HardEndMinute: hardEndMinute, MaxShorts: maxShorts,
	}
	if err := sched.Validate(); err != nil {
		return GPUWindowSchedule{}, err
	}
	return sched, nil
}

// location resolves the schedule timezone to a *time.Location.
// Pre-conditions: none; s is a value receiver so the zero value is legal.
// Post-conditions: success returns a non-nil loc and nil err; failure returns
// nil loc and an error wrapping ErrInvalidInput. s is left unmodified.
func (s GPUWindowSchedule) location() (*time.Location, error) {
	tz := strings.TrimSpace(s.Timezone)
	if tz == "" {
		return nil, fmt.Errorf("%w: empty gpu window timezone", ErrInvalidInput)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, fmt.Errorf("%w: gpu window timezone %q: %v", ErrInvalidInput, s.Timezone, err)
	}
	return loc, nil
}

// Validate reports whether the schedule is internally consistent and usable.
// Pre-conditions: none; s is a value receiver so the zero value is legal.
// Post-conditions: nil is returned if and only if Timezone resolves, all three
// clocks are legal, start < cutoff <= hard_end and MaxShorts is in [1,24];
// otherwise the first violated rule is named by an error wrapping
// ErrInvalidInput and s is unchanged.
func (s GPUWindowSchedule) Validate() error {
	if _, err := s.location(); err != nil {
		return err
	}
	clockOK := func(h, m int) bool { return h >= 0 && h <= 23 && m >= 0 && m <= 59 }
	if !clockOK(s.StartHour, s.StartMinute) || !clockOK(s.CutoffHour, s.CutoffMinute) || !clockOK(s.HardEndHour, s.HardEndMinute) {
		return fmt.Errorf("%w: gpu window clocks must be inside 00:00..23:59", ErrInvalidInput)
	}
	startMin, cutoffMin := s.StartHour*60+s.StartMinute, s.CutoffHour*60+s.CutoffMinute
	hardEndMin := s.HardEndHour*60 + s.HardEndMinute
	if !(startMin < cutoffMin && cutoffMin <= hardEndMin) {
		return fmt.Errorf("%w: gpu window must satisfy start < cutoff <= hard_end, got %02d:%02d, %02d:%02d, %02d:%02d",
			ErrInvalidInput, s.StartHour, s.StartMinute, s.CutoffHour, s.CutoffMinute, s.HardEndHour, s.HardEndMinute)
	}
	if s.MaxShorts < 1 || s.MaxShorts > 24 {
		return fmt.Errorf("%w: gpu window max shorts %d outside 1..24", ErrInvalidInput, s.MaxShorts)
	}
	return nil
}

// atTime validates s and resolves hour:minute of now's calendar day in the
// schedule timezone.
// Pre-conditions: s MUST pass Validate; now MUST NOT be the zero time.Time;
// hour MUST be in [0,23] and minute MUST be in [0,59].
// Post-conditions: success returns a time carrying the schedule location with
// zero seconds and nanoseconds; failure returns the zero time and an error
// that MUST be surfaced rather than retried.
func (s GPUWindowSchedule) atTime(now time.Time, hour, minute int) (time.Time, error) {
	if err := s.Validate(); err != nil {
		return time.Time{}, err
	}
	loc, err := s.location()
	if err != nil {
		return time.Time{}, err
	}
	local := now.In(loc)
	return time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, loc), nil
}

// CutoffTime resolves the cutoff instant for the window owning now's local day.
// Pre-conditions: s MUST have passed Validate; now MUST NOT be zero.
// Post-conditions: success returns CutoffHour:CutoffMinute:00 of the owning day
// in s.Timezone with a nil err; failure returns the zero time and a non-nil err.
func (s GPUWindowSchedule) CutoffTime(now time.Time) (time.Time, error) {
	return s.atTime(now, s.CutoffHour, s.CutoffMinute)
}

// HardEndTime resolves the hard stop instant for the window owning now's day.
// Pre-conditions: s MUST have passed Validate; now MUST NOT be zero.
// Post-conditions: success returns a time in s.Timezone that is >=
// CutoffTime(now) with a nil err; failure returns the zero time and non-nil err.
func (s GPUWindowSchedule) HardEndTime(now time.Time) (time.Time, error) {
	return s.atTime(now, s.HardEndHour, s.HardEndMinute)
}

// CanDispatchNext decides whether one more short may be dispatched right now.
// Pre-conditions: s MUST have passed Validate; now MUST NOT be the zero
// time.Time; dispatchedCount MUST be >= 0; urgentOverride MUST only be set by
// an operator initiated action and never by an automated retry path.
// Post-conditions: returns (allowed, reason, err). With err nil, allowed is
// true only if dispatchedCount < MaxShorts and now is inside the window before
// the cutoff, or urgentOverride is true, and reason is then empty; otherwise
// reason is max_shorts_reached, before_window_start or cutoff_reached. With err
// non-nil, allowed is false, reason is empty and the decision MUST be treated
// as unknown rather than denied.
func (s GPUWindowSchedule) CanDispatchNext(now time.Time, dispatchedCount int, urgentOverride bool) (bool, string, error) {
	if err := s.Validate(); err != nil {
		return false, "", err
	}
	if dispatchedCount < 0 {
		return false, "", fmt.Errorf("%w: negative dispatched count", ErrInvalidInput)
	}
	if dispatchedCount >= s.MaxShorts {
		return false, "max_shorts_reached", nil
	}
	if urgentOverride {
		return true, "", nil
	}
	loc, err := s.location()
	if err != nil {
		return false, "", err
	}
	local := now.In(loc)
	curMin := local.Hour()*60 + local.Minute()
	if curMin < s.StartHour*60+s.StartMinute {
		return false, "before_window_start", nil
	}
	if curMin >= s.CutoffHour*60+s.CutoffMinute {
		return false, "cutoff_reached", nil
	}
	return true, "", nil
}

// RemainingUntilHardEnd reports the wall time left before the hard stop.
// Pre-conditions: s MUST have passed Validate; now MUST NOT be zero.
// Post-conditions: success returns a duration >= 0 while now is inside the
// window, or 0 once the hard stop passed for the owning day; failure returns 0
// and a non-nil err.
func (s GPUWindowSchedule) RemainingUntilHardEnd(now time.Time) (time.Duration, error) {
	hardEnd, err := s.HardEndTime(now)
	if err != nil {
		return 0, err
	}
	if d := hardEnd.Sub(now); d > 0 {
		return d, nil
	}
	return 0, nil
}

// DispatchPlanEntry is one planned short produced by the batch planner, a pure
// data contract persisted in the batch workflow result and read back by the
// upload dispatcher. Pre-conditions: callers MUST populate WorkflowID,
// ChannelID and ChannelSlug before persisting the entry. Post-conditions:
// PriorityRank and SlotWave are 1-based display ranks and ScheduledPublishAt,
// when non-nil, is the authoritative publish instant; the JSON tags are a wire
// contract and MUST NOT be renamed without a migration.
type DispatchPlanEntry struct {
	WorkflowID         string     `json:"workflow_id"`
	ChannelID          int64      `json:"channel_id"`
	ChannelSlug        string     `json:"channel_slug"`
	SlotWave           int        `json:"slot_wave"`
	PriorityRank       int        `json:"priority_rank"`
	ScheduledPublishAt *time.Time `json:"scheduled_publish_at,omitempty"`
}

// PlanDRRDispatches ranks daily-reel candidates and truncates the plan to the
// per-window dispatch budget.
// Pre-conditions: candidates MUST NOT alias a slice the caller mutates
// concurrently; now MUST NOT be the zero time.Time; maxDispatches MUST be >= 0;
// an empty candidates slice is legal.
// Post-conditions: on success the slice is in rank order with length
// min(len(valid), maxDispatches), err is nil, the input is unmodified, and
// every entry after a channel's first staggers ScheduledPublishAt by that
// channel's cadence from now; on failure the slice is nil and err wraps
// ErrInvalidInput.
func PlanDRRDispatches(candidates []db.DRRCandidate, now time.Time, maxDispatches int) ([]DispatchPlanEntry, error) {
	if maxDispatches < 0 {
		return nil, fmt.Errorf("%w: negative max dispatches", ErrInvalidInput)
	}
	if now.IsZero() {
		return nil, fmt.Errorf("%w: zero now", ErrInvalidInput)
	}
	if maxDispatches == 0 || len(candidates) == 0 {
		return nil, nil
	}
	valid := make([]db.DRRCandidate, 0, len(candidates))
	for _, c := range candidates {
		if strings.TrimSpace(c.WorkflowID) != "" && c.SlotWave > 0 {
			valid = append(valid, c)
		}
	}
	ranked := db.RankDRRCandidates(valid, maxDispatches)
	plan := make([]DispatchPlanEntry, 0, len(ranked))
	seenPerChannel := make(map[int64]int, len(ranked))
	for _, c := range ranked {
		k := seenPerChannel[c.ChannelID]
		seenPerChannel[c.ChannelID] = k + 1
		var pubAt *time.Time
		if k > 0 {
			cadence := c.PublishCadenceHours
			if cadence <= 0 {
				cadence = DefaultPublishCadenceHours
			}
			at := now.UTC().Add(time.Duration(k*cadence) * time.Hour)
			pubAt = &at
		}
		plan = append(plan, DispatchPlanEntry{
			WorkflowID: c.WorkflowID, ChannelID: c.ChannelID, ChannelSlug: c.ChannelSlug,
			SlotWave: c.SlotWave, PriorityRank: c.PriorityRank, ScheduledPublishAt: pubAt,
		})
	}
	return plan, nil
}

// ScheduleDefinition is a declarative description of one Temporal schedule; the
// batch bootstrap builds a desired set and reconciles it against the namespace,
// so equality is meaningful and Args must round-trip the JSON data converter.
// Pre-conditions: callers MUST populate ID, WorkflowName and TaskQueue before
// handing the value to the reconciler; Hour and Minute MUST be valid clocks.
// Post-conditions: Paused schedules are still reconciled but never fire,
// OverlapSkip suppresses a new action while the previous one runs, and a non-zero
// Interval expresses a cadence (shifted by Offset) rather than a daily clock time.
type ScheduleDefinition struct {
	ID           string        `json:"id"`
	WorkflowName string        `json:"workflow_name"`
	TaskQueue    string        `json:"task_queue"`
	Hour         int           `json:"hour"`
	Minute       int           `json:"minute"`
	Interval     time.Duration `json:"interval"`
	Offset       time.Duration `json:"offset,omitempty"`
	Timezone     string        `json:"timezone"`
	OverlapSkip  bool          `json:"overlap_skip"`
	Paused       bool          `json:"paused"`
	Note         string        `json:"note"`
	Args         []any         `json:"args,omitempty"`
}

// BuildCoreScheduleDefinitions derives the fixed, product level schedules
// (nightly batch window and upload dispatcher) from the application config.
// Pre-conditions: cfg MUST NOT be nil and MUST be fully loaded; the caller MUST
// NOT mutate cfg while the returned slice is in use.
// Post-conditions: on success err is nil, every definition has a unique
// non-empty ID, a resolvable Timezone and a non-empty TaskQueue, and the slice
// holds exactly one entry per core schedule; on failure the slice is nil and
// err wraps ErrInvalidInput.
func BuildCoreScheduleDefinitions(cfg *config.Config) ([]ScheduleDefinition, error) {
	if cfg == nil {
		return nil, fmt.Errorf("%w: nil config", ErrInvalidInput)
	}
	cpuQueue := strings.TrimSpace(cfg.Temporal.CPUQueue)
	if cpuQueue == "" {
		cpuQueue = TaskQueueCPU
	}
	gw := cfg.GPUWindow
	sched := DefaultGPUWindowSchedule()
	if strings.TrimSpace(gw.Timezone) != "" || strings.TrimSpace(gw.StartPT) != "" ||
		strings.TrimSpace(gw.CutoffPT) != "" || strings.TrimSpace(gw.HardEndPT) != "" || gw.MaxShortsPerNight != 0 {
		built, err := GPUWindowScheduleFromConfig(gw)
		if err != nil {
			return nil, err
		}
		sched = built
	}
	quotaTZ := strings.TrimSpace(cfg.YouTube.QuotaTimezone)
	if quotaTZ == "" {
		quotaTZ = DefaultBatchTimezone
	}
	if _, err := time.LoadLocation(quotaTZ); err != nil {
		return nil, fmt.Errorf("%w: quota timezone %q: %v", ErrInvalidInput, quotaTZ, err)
	}
	maxUploads := cfg.YouTube.MaxDailyUploads()
	if maxUploads <= 0 {
		maxUploads = DefaultDispatcherMaxDispatches
	}
	batch := ScheduleDefinition{
		ID: ScheduleIDGPUWindowBatch, WorkflowName: "GPUWindowBatchWorkflow", TaskQueue: cpuQueue,
		Hour: sched.StartHour, Minute: sched.StartMinute, Timezone: sched.Timezone,
		OverlapSkip: true, Args: []any{GPUWindowBatchInput{Schedule: sched}},
	}
	dispatcher := ScheduleDefinition{
		ID: ScheduleIDUploadDispatcher, WorkflowName: "UploadDispatcherWorkflow", TaskQueue: cpuQueue,
		Hour: DefaultDispatcherHourPT, Minute: DefaultDispatcherMinutePT, Timezone: quotaTZ,
		OverlapSkip: true, Args: []any{UploadDispatcherInput{MaxDispatches: maxUploads}},
	}
	return []ScheduleDefinition{batch, dispatcher}, nil
}

// channelConfigFromRow projects a persisted channel row onto the config shape
// consumed by ProduceShortWorkflow.
// Pre-conditions: ch MUST carry a non-blank slug; slug is the trimmed slug to
// publish under; enum fields MUST be members of their declared config sets.
// Post-conditions: the result mirrors every identity, gate, quota and brand
// field of ch verbatim with Slug set to slug; ch is left unmodified.
func channelConfigFromRow(ch db.Channel, slug string) config.ChannelConfig {
	return config.ChannelConfig{
		Slug: slug, Niche: ch.Niche, YTChannelID: ch.YTChannelID, VoicePreset: ch.VoicePreset,
		MusicGenre: ch.MusicGenre, GatePolicy: ch.GatePolicy,
		ScriptGateTimeoutHours: ch.ScriptGateTimeoutHours, FinalGateTimeoutHours: ch.FinalGateTimeoutHours,
		TimeoutAction: ch.TimeoutAction, ReservedDailySlots: ch.ReservedDailySlots,
		PriorityWeight: ch.PriorityWeight, PublishCadenceHours: ch.PublishCadenceHours,
		MaxDailyUploads: ch.MaxDailyUploads, Enabled: ch.Enabled, BrandTokens: ch.BrandTokens,
	}
}

// BuildChannelScheduleDefinitions fans out one per-channel produce-short
// schedule per entry in channels with deterministic stagger offsets.
// Pre-conditions: channels MUST NOT alias a concurrently mutated slice;
// taskQueue SHOULD be a registered Temporal task queue name (blank falls back
// to TaskQueueCPU); an empty channels slice is legal.
// Post-conditions: the result has one definition per channel with a non-blank
// slug, ordered by trimmed slug, each ID prefixed with ScheduleIDChannelPrefix,
// staggered by DefaultChannelScheduleStaggerMinutes per channel so schedules do
// not fire simultaneously, and unique for distinct slugs; disabled channels are
// emitted paused and the function never fails. The caller owns the slice and
// the input is unmodified.
func BuildChannelScheduleDefinitions(channels []db.Channel, taskQueue string) []ScheduleDefinition {
	return BuildChannelScheduleDefinitionsWithTier(channels, taskQueue, "")
}

// BuildChannelScheduleDefinitionsWithTier fans out one per-channel produce-short
// schedule per entry in channels with deterministic stagger offsets and an
// optional default preferred video model tier.
// Pre-conditions: channels MUST NOT alias a concurrently mutated slice;
// taskQueue SHOULD be a registered Temporal task queue name (blank falls back
// to TaskQueueCPU); preferredTier is empty or a valid VideoModelTier.
// Post-conditions: identical to BuildChannelScheduleDefinitions, additionally
// setting ProduceShortInput.PreferredVideoModelTier to preferredTier on each
// emitted definition. The caller owns the slice and the input is unmodified.
func BuildChannelScheduleDefinitionsWithTier(channels []db.Channel, taskQueue string, preferredTier VideoModelTier) []ScheduleDefinition {
	tq := strings.TrimSpace(taskQueue)
	if tq == "" {
		tq = TaskQueueCPU
	}
	rows := make([]db.Channel, len(channels))
	copy(rows, channels)
	sort.SliceStable(rows, func(i, j int) bool {
		return strings.TrimSpace(rows[i].Slug) < strings.TrimSpace(rows[j].Slug)
	})
	defs := make([]ScheduleDefinition, 0, len(rows))
	idx := 0
	for _, ch := range rows {
		slug := strings.TrimSpace(ch.Slug)
		if slug == "" {
			continue
		}
		cadence := ch.PublishCadenceHours
		if cadence <= 0 {
			cadence = DefaultPublishCadenceHours
		}
		interval := time.Duration(cadence) * time.Hour
		staggerMin := idx * DefaultChannelScheduleStaggerMinutes
		offset := (time.Duration(staggerMin) * time.Minute) % interval
		defs = append(defs, ScheduleDefinition{
			ID:           ScheduleIDChannelPrefix + slug,
			WorkflowName: "ProduceShortWorkflow",
			TaskQueue:    tq,
			Hour:         (staggerMin / 60) % 24,
			Minute:       staggerMin % 60,
			Interval:     interval,
			Offset:       offset,
			Timezone:     DefaultBatchTimezone,
			OverlapSkip:  true,
			Paused:       !ch.Enabled,
			Args: []any{ProduceShortInput{
				Channel:                 channelConfigFromRow(ch, slug),
				ChannelID:               ch.ID,
				PreferredVideoModelTier: preferredTier,
			}},
		})
		idx++
	}
	return defs
}
