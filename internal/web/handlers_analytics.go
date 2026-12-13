package web

// Analytics ops workspace (M27) contract surface. This file declares the route,
// constants, sentinel errors, provider seam, view models and HTTP handler
// surface for the /analytics page rendered by ops_analytics_workspace.
// Pass 1 is declaration-only: helpers are stubs and the handler answers 501
// until the behaviour passes land.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// Route pattern, filter vocabulary and tuning constants for analytics.
// Pre-conditions: values are compile-time literals and are never mutated.
// Post-conditions: every accepted filter value mirrors a <select> option in
// ops.html and AnalyticsStaleThreshold is the only staleness bound.
const (
	// AnalyticsRoute serves the analytics ops page.
	AnalyticsRoute = "/analytics"
	// AnalyticsRange7D selects the trailing seven day window.
	AnalyticsRange7D = "7d"
	// AnalyticsRange30D selects the trailing thirty day window.
	AnalyticsRange30D = "30d"
	// AnalyticsRange90D selects the trailing ninety day window.
	AnalyticsRange90D = "90d"
	// DefaultAnalyticsRange is used when the range filter is absent.
	DefaultAnalyticsRange = AnalyticsRange30D
	// AnalyticsSortViews orders rows by total views.
	AnalyticsSortViews = "views"
	// AnalyticsSortEngagedViews orders rows by engaged views.
	AnalyticsSortEngagedViews = "engaged_views"
	// AnalyticsSortAVD orders rows by average view duration in seconds.
	AnalyticsSortAVD = "avg_view_duration_sec"
	// AnalyticsSortVVSA orders rows by views-vs-subscribers-all ratio.
	AnalyticsSortVVSA = "vvsa_pct"
	// AnalyticsSortRPM orders rows by estimated revenue per mille.
	AnalyticsSortRPM = "estimated_rpm_micros"
	// AnalyticsStaleThreshold marks a snapshot degraded when its newest sync is
	// strictly older than this age.
	AnalyticsStaleThreshold = 48 * time.Hour
)

// Sentinel errors for the analytics ops workspace.
// Pre-conditions: callers classify failures with errors.Is, never string tests.
// Post-conditions: each sentinel is wrapped with context at the raise site so
// the HTTP layer can map it to the stable ANALYTICS_QUERY_FAILED code.
var (
	// ErrAnalyticsInvalidConfig signals an AnalyticsHandlerConfig missing deps.
	ErrAnalyticsInvalidConfig = errors.New("web: invalid analytics handler config")
	// ErrAnalyticsInvalidInput signals a malformed analytics query string.
	ErrAnalyticsInvalidInput = errors.New("web: invalid analytics query")
	// ErrAnalyticsQueryFailed signals a snapshot load failure.
	ErrAnalyticsQueryFailed = errors.New("web: analytics query failed")
)

// AnalyticsDataProvider loads the analytics snapshot backing one page render.
// Pre-conditions: implemented by the analytics sync store adapter.
// Post-conditions: LoadAnalyticsSnapshot is side-effect free, honours ctx
// cancellation, and never returns a partial snapshot alongside a nil error.
type AnalyticsDataProvider interface {
	LoadAnalyticsSnapshot(ctx context.Context, query AnalyticsQuery) (AnalyticsSnapshot, error)
}

// AnalyticsQuery is the normalised query string of an analytics request.
// Pre-conditions: built by ParseAnalyticsQuery from url.Values.
// Post-conditions: Range, SortBy and SortDir are declared constants, Channel is
// "all" or a valid slug, and ForceLoading forces State "loading".
type AnalyticsQuery struct {
	Range        string
	Channel      string
	SortBy       string
	SortDir      string
	ForceLoading bool
}

// AnalyticsVideoRecord is one published run joined with its metric snapshot.
// Pre-conditions: Metric belongs to a run in PUBLISHED or PUBLISHED_MANUAL.
// Post-conditions: ChannelSlug and TopicTitle are non-empty display values and
// RenderProvenance is the raw provenance string awaiting normalisation.
type AnalyticsVideoRecord struct {
	Metric           db.VideoMetric
	ChannelSlug      string
	TopicTitle       string
	RenderProvenance string
	RunState         db.RunState
}

// RejectionCount is one rejection taxonomy bucket for the selected range.
// Pre-conditions: ReasonCode is a declared db.ReasonCode value.
// Post-conditions: Count is strictly positive; zero-count buckets are dropped.
type RejectionCount struct {
	ReasonCode db.ReasonCode
	Count      int
}

// AnalyticsSnapshot is the provider payload backing one analytics render.
// Pre-conditions: produced only by AnalyticsDataProvider implementations.
// Post-conditions: Videos covers eligible published runs, Rejections is the
// taxonomy rollup, OAuthExcludedSlugs lists channels skipped for OAuth faults,
// and LastSyncedAt is the newest sync stamp or nil when never synced.
type AnalyticsSnapshot struct {
	Channels           []db.Channel
	Videos             []AnalyticsVideoRecord
	Rejections         []RejectionCount
	OAuthExcludedSlugs []string
	LastSyncedAt       *time.Time
}

// AnalyticsKPIView is the four-card KPI summary above the analytics tables.
// Pre-conditions: built by BuildAnalyticsPageData from a non-empty snapshot.
// Post-conditions: every Formatted field is locale-independent and VideoCount is
// the number of per-video rows aggregated into the totals.
type AnalyticsKPIView struct {
	TotalViewsFormatted        string
	TotalEngagedViewsFormatted string
	AvgViewDurationFormatted   string
	AvgVVSAPctFormatted        string
	AvgRPMFormatted            string
	VideoCount                 int
}

// ChannelAnalyticsRow is one channel rollup row of the breakdown table.
// Pre-conditions: ChannelSlug matches a slug present in the snapshot videos.
// Post-conditions: each Formatted column carries thousands separators, a
// duration suffix, a percent suffix or a currency prefix as appropriate.
type ChannelAnalyticsRow struct {
	ChannelSlug           string
	VideoCount            int
	ViewsFormatted        string
	EngagedViewsFormatted string
	AVDFormatted          string
	VVSAFormatted         string
	RPMFormatted          string
}

// VideoAnalyticsRow is one per-video performance row, pre-sorted for display.
// Pre-conditions: built from an AnalyticsVideoRecord joined to its channel.
// Post-conditions: ProvenanceBadge is a normalised DetailBadge,
// SnapshotFormatted is the snapshot date in the handler location, and no raw
// number is exposed to the template.
type VideoAnalyticsRow struct {
	WorkflowID            string
	ChannelSlug           string
	TopicTitle            string
	YTVideoID             string
	ViewsFormatted        string
	EngagedViewsFormatted string
	AVDFormatted          string
	AvgViewPctFormatted   string
	VVSAFormatted         string
	RPMFormatted          string
	ProvenanceBadge       DetailBadge
	RenderProvenance      string
	SnapshotFormatted     string
}

// RejectionRollupRow is one rejection taxonomy row with its share of all
// rejections in the selected range.
// Pre-conditions: Count is positive and the shares sum to roughly one hundred.
// Post-conditions: ReasonCode is the reason label shown verbatim in the table.
type RejectionRollupRow struct {
	ReasonCode     string
	Count          int
	ShareFormatted string
}

// AnalyticsPageData is the view model handed to ops_analytics_workspace.
// Pre-conditions: built by BuildAnalyticsPageData or by the loading and error
// short-circuits in HandleAnalytics; State is loading, empty, error or nominal.
// Post-conditions: ActiveNav selects the analytics workspace, IsFragment picks
// the fragment versus shell template, and every href is a relative path.
type AnalyticsPageData struct {
	ActiveNav           string
	PageTitle           string
	QuotaUsed           int
	QuotaLimit          int
	GPUWindowLabel      string
	AlertCode           string
	AlertMessage        string
	AlertActionHref     string
	AlertActionLabel    string
	IsFragment          bool
	State               string
	ErrorCode           string
	ErrorMessage        string
	Range               string
	SelectedChannel     string
	SortBy              string
	SortDir             string
	ChannelOptions      []string
	IsDegraded          bool
	DegradedMessage     string
	OAuthExcludedSlugs  []string
	LastSyncedFormatted string
	KPI                 AnalyticsKPIView
	Channels            []ChannelAnalyticsRow
	Videos              []VideoAnalyticsRow
	Rejections          []RejectionRollupRow
}

// AnalyticsHandlerConfig carries the injected seams of AnalyticsHandler.
// Pre-conditions: Provider and Auth must be non-nil; Clock may be nil.
// Post-conditions: the config is copied by value into the handler and never
// mutated afterwards.
type AnalyticsHandlerConfig struct {
	Provider AnalyticsDataProvider
	Auth     SessionAuthenticator
	Clock    func() time.Time
}

// AnalyticsHandler serves the analytics ops workspace.
// Pre-conditions: build it with NewAnalyticsHandler so templates are parsed.
// Post-conditions: it is safe for concurrent use; all mutable state lives in
// the injected seams.
type AnalyticsHandler struct {
	provider AnalyticsDataProvider
	auth     SessionAuthenticator
	clock    func() time.Time
	loc      *time.Location
	tmpl     *template.Template
}

// NewAnalyticsHandler validates cfg and parses the analytics template set.
// Pre-conditions: cfg must supply Provider and Auth; base.html and ops.html
// must exist in TemplatesFS.
// Post-conditions: on success the handler is ready to register routes, Clock
// defaults to time.Now, loc is the Pacific workspace location, and dependency
// or template faults return an error wrapping ErrAnalyticsInvalidConfig or the
// underlying parse failure.
func NewAnalyticsHandler(cfg AnalyticsHandlerConfig) (*AnalyticsHandler, error) {
	if cfg.Provider == nil || cfg.Auth == nil {
		return nil, fmt.Errorf("%w: provider and auth are required", ErrAnalyticsInvalidConfig)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	tmplFS, err := TemplatesFS()
	if err != nil {
		return nil, fmt.Errorf("web: analytics templates fs: %w", err)
	}
	tmpl, err := template.ParseFS(tmplFS, "base.html", "ops.html")
	if err != nil {
		return nil, fmt.Errorf("web: parse analytics templates: %w", err)
	}
	return &AnalyticsHandler{
		provider: cfg.Provider,
		auth:     cfg.Auth,
		clock:    clock,
		loc:      loadPacificLocation(),
		tmpl:     tmpl,
	}, nil
}

// RegisterRoutes attaches the analytics page endpoint to mux.
// Pre-conditions: mux is non-nil and AnalyticsRoute is still unclaimed.
// Post-conditions: a nil receiver or nil mux is a no-op and AnalyticsRoute maps
// to exactly HandleAnalytics.
func (h *AnalyticsHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mux.HandleFunc(AnalyticsRoute, h.HandleAnalytics)
}

// analyticsSlugPattern accepts the channel slug shapes accepted by the
// channel filter: a lowercase alnum head followed by up to 63 lowercase alnum,
// underscore or hyphen characters.
// Pre-conditions: used only against trimmed, non-empty, non-"all" channel
// filter values.
// Post-conditions: the pattern is anchored at both ends and bounded to 64
// characters total.
var analyticsSlugPattern = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,63}$")

// ParseAnalyticsQuery normalises and validates analytics request parameters.
// Pre-conditions: q may be nil or carry range, channel, sort, dir and loading.
// Post-conditions: absent filters default to the declared range, the "all"
// channel, views descending; supplied filters must match the declared
// constants or the slug pattern, and any unknown value is rejected with an
// error wrapping ErrAnalyticsInvalidInput.
func ParseAnalyticsQuery(q url.Values) (AnalyticsQuery, error) {
	out := AnalyticsQuery{
		Range:   DefaultAnalyticsRange,
		Channel: "all",
		SortBy:  AnalyticsSortViews,
		SortDir: "desc",
	}
	if q == nil {
		return out, nil
	}
	if r := strings.TrimSpace(q.Get("range")); r != "" {
		switch r {
		case AnalyticsRange7D, AnalyticsRange30D, AnalyticsRange90D:
			out.Range = r
		default:
			return AnalyticsQuery{}, fmt.Errorf("%w: invalid range %q", ErrAnalyticsInvalidInput, r)
		}
	}
	if ch := strings.TrimSpace(q.Get("channel")); ch != "" && ch != "all" {
		if !analyticsSlugPattern.MatchString(ch) {
			return AnalyticsQuery{}, fmt.Errorf("%w: invalid channel %q", ErrAnalyticsInvalidInput, ch)
		}
		out.Channel = ch
	}
	if s := strings.TrimSpace(q.Get("sort")); s != "" {
		switch s {
		case AnalyticsSortViews, AnalyticsSortEngagedViews, AnalyticsSortAVD, AnalyticsSortVVSA, AnalyticsSortRPM:
			out.SortBy = s
		default:
			return AnalyticsQuery{}, fmt.Errorf("%w: invalid sort %q", ErrAnalyticsInvalidInput, s)
		}
	}
	if d := strings.TrimSpace(q.Get("dir")); d != "" {
		switch d {
		case "asc", "desc":
			out.SortDir = d
		default:
			return AnalyticsQuery{}, fmt.Errorf("%w: invalid dir %q", ErrAnalyticsInvalidInput, d)
		}
	}
	out.ForceLoading = strings.TrimSpace(q.Get("loading")) == "1"
	return out, nil
}

// FormatRPMMicros renders revenue per mille micros as a whole-dollar amount.
// Pre-conditions: micros is expressed in micro-dollars, one million micros
// being one dollar.
// Post-conditions: the value is rounded half up to cents and rendered as a
// thousands-separated dollar string with two decimals; negative micros keep a
// leading minus sign.
func FormatRPMMicros(micros int64) string {
	sign := ""
	var mag uint64
	if micros < 0 {
		sign = "-"
		mag = uint64(-micros)
	} else {
		mag = uint64(micros)
	}
	cents := (mag + 5000) / 10000
	dollars := cents / 100
	rem := cents % 100
	return fmt.Sprintf("%s$%s.%02d", sign, formatCommaInt(int64(dollars)), rem)
}

// BuildAnalyticsPageData projects a snapshot into the analytics view model.
// Pre-conditions: query is the output of ParseAnalyticsQuery, now is the render
// instant and loc may be nil (Pacific by default).
// Post-conditions: KPI totals, channel rollups, deterministically sorted
// per-video rows and the rejection taxonomy are populated, and State is empty,
// degraded or nominal.
func BuildAnalyticsPageData(snap AnalyticsSnapshot, query AnalyticsQuery, now time.Time, loc *time.Location) AnalyticsPageData {
	if loc == nil {
		loc = loadPacificLocation()
	}
	if query.Range == "" {
		query.Range = DefaultAnalyticsRange
	}
	if query.Channel == "" {
		query.Channel = "all"
	}
	if query.SortBy == "" {
		query.SortBy = AnalyticsSortViews
	}
	if query.SortDir == "" {
		query.SortDir = "desc"
	}

	optSet := make(map[string]struct{}, len(snap.Channels)+len(snap.Videos))
	for _, ch := range snap.Channels {
		if s := strings.TrimSpace(ch.Slug); s != "" {
			optSet[s] = struct{}{}
		}
	}
	for _, v := range snap.Videos {
		if s := strings.TrimSpace(v.ChannelSlug); s != "" {
			optSet[s] = struct{}{}
		}
	}
	opts := make([]string, 0, len(optSet))
	for s := range optSet {
		opts = append(opts, s)
	}
	sort.Strings(opts)

	filtered := make([]AnalyticsVideoRecord, 0, len(snap.Videos))
	for _, v := range snap.Videos {
		if query.Channel != "" && query.Channel != "all" && v.ChannelSlug != query.Channel {
			continue
		}
		filtered = append(filtered, v)
	}

	data := AnalyticsPageData{
		ActiveNav: "analytics", PageTitle: "Analytics", QuotaLimit: DailyUploadSlotLimit,
		GPUWindowLabel:      formatGPUWindowLabel(now, loc, GPUWindowTelemetry{}),
		Range:               query.Range,
		SelectedChannel:     query.Channel,
		SortBy:              query.SortBy,
		SortDir:             query.SortDir,
		ChannelOptions:      opts,
		LastSyncedFormatted: "--",
	}
	if len(snap.Videos) == 0 && len(snap.Rejections) == 0 {
		data.State = "empty"
		return data
	}

	sortAnalyticsVideos(filtered, query.SortBy, query.SortDir)

	var totalViews, totalEngaged, avdSum, vvsaSum, rpmSum float64
	type channelAgg struct {
		slug                    string
		count                   int
		views, engaged          int64
		avdSum, vvsaSum, rpmSum float64
	}
	byChannel := make(map[string]*channelAgg)
	rows := make([]VideoAnalyticsRow, 0, len(filtered))
	for _, v := range filtered {
		weight := float64(v.Metric.Views)
		if v.Metric.Views <= 0 {
			weight = 1
		}
		totalViews += float64(v.Metric.Views)
		totalEngaged += float64(v.Metric.EngagedViews)
		avdSum += float64(v.Metric.AvgViewDurationSec) * weight
		vvsaSum += float64(v.Metric.VVSAPct) * weight
		rpmSum += float64(v.Metric.EstimatedRPMMicros) * weight

		agg := byChannel[v.ChannelSlug]
		if agg == nil {
			agg = &channelAgg{slug: v.ChannelSlug}
			byChannel[v.ChannelSlug] = agg
		}
		agg.count++
		agg.views += v.Metric.Views
		agg.engaged += v.Metric.EngagedViews
		agg.avdSum += float64(v.Metric.AvgViewDurationSec) * weight
		agg.vvsaSum += float64(v.Metric.VVSAPct) * weight
		agg.rpmSum += float64(v.Metric.EstimatedRPMMicros) * weight

		norm := normalizeProvenance(v.RenderProvenance)
		badge := DetailBadge{State: "approved", Key: "approved", Label: "PRIMARY"}
		if isDegradedProvenance(norm) {
			badge = DetailBadge{State: "degraded", Key: "degraded", Label: "DEGRADED"}
		}
		rows = append(rows, VideoAnalyticsRow{
			WorkflowID:            v.Metric.WorkflowID,
			ChannelSlug:           v.ChannelSlug,
			TopicTitle:            v.TopicTitle,
			YTVideoID:             v.Metric.YTVideoID,
			ViewsFormatted:        formatCommaInt(v.Metric.Views),
			EngagedViewsFormatted: formatCommaInt(v.Metric.EngagedViews),
			AVDFormatted:          fmt.Sprintf("%.1fs", float64(v.Metric.AvgViewDurationSec)),
			AvgViewPctFormatted:   fmt.Sprintf("%.1f%%", float64(v.Metric.AvgViewPct)),
			VVSAFormatted:         fmt.Sprintf("%.1f%%", float64(v.Metric.VVSAPct)),
			RPMFormatted:          FormatRPMMicros(v.Metric.EstimatedRPMMicros),
			ProvenanceBadge:       badge,
			RenderProvenance:      norm,
			SnapshotFormatted:     v.Metric.SnapshotDate.In(loc).Format("2006-01-02"),
		})
	}

	totalWeight := totalViews
	if totalWeight == 0 {
		totalWeight = 1
	}
	data.KPI = AnalyticsKPIView{
		TotalViewsFormatted:        formatCommaInt(int64(totalViews)),
		TotalEngagedViewsFormatted: formatCommaInt(int64(totalEngaged)),
		AvgViewDurationFormatted:   fmt.Sprintf("%.1fs", avdSum/totalWeight),
		AvgVVSAPctFormatted:        fmt.Sprintf("%.1f%%", vvsaSum/totalWeight),
		AvgRPMFormatted:            FormatRPMMicros(int64(rpmSum / totalWeight)),
		VideoCount:                 len(filtered),
	}
	data.Videos = rows

	channels := make([]ChannelAnalyticsRow, 0, len(byChannel))
	for _, agg := range byChannel {
		w := float64(agg.views)
		if w == 0 {
			w = 1
		}
		channels = append(channels, ChannelAnalyticsRow{
			ChannelSlug:           agg.slug,
			VideoCount:            agg.count,
			ViewsFormatted:        formatCommaInt(agg.views),
			EngagedViewsFormatted: formatCommaInt(agg.engaged),
			AVDFormatted:          fmt.Sprintf("%.1fs", agg.avdSum/w),
			VVSAFormatted:         fmt.Sprintf("%.1f%%", agg.vvsaSum/w),
			RPMFormatted:          FormatRPMMicros(int64(agg.rpmSum / w)),
		})
	}
	sort.SliceStable(channels, func(i, j int) bool { return channels[i].ChannelSlug < channels[j].ChannelSlug })
	data.Channels = channels

	data.Rejections = buildRejectionRollups(snap.Rejections)

	latest := snap.LastSyncedAt
	if latest == nil {
		for _, v := range snap.Videos {
			s := v.Metric.SyncedAt
			if !s.IsZero() && (latest == nil || s.After(*latest)) {
				latest = &s
			}
		}
	}
	stale := latest != nil && now.Sub(*latest) > AnalyticsStaleThreshold
	isDegraded := stale || len(snap.OAuthExcludedSlugs) > 0
	data.IsDegraded = isDegraded
	if isDegraded {
		var msgs []string
		if stale {
			msgs = append(msgs, fmt.Sprintf("analytics snapshot is %.0f hours old", now.Sub(*latest).Hours()))
		}
		if len(snap.OAuthExcludedSlugs) > 0 {
			msgs = append(msgs, "channels excluded for OAuth faults: "+strings.Join(snap.OAuthExcludedSlugs, ", "))
		}
		data.DegradedMessage = strings.Join(msgs, "; ")
		data.State = "degraded"
	} else {
		data.State = "nominal"
	}
	data.OAuthExcludedSlugs = snap.OAuthExcludedSlugs
	if latest != nil {
		data.LastSyncedFormatted = latest.In(loc).Format("2006-01-02 15:04 PT")
	}
	return data
}

// sortAnalyticsVideos orders video records by the requested metric.
// Pre-conditions: sortBy is a declared AnalyticsSort* constant, sortDir is
// "asc" or "desc", and items may be empty.
// Post-conditions: items is stably sorted by the metric in the requested
// direction, always tie-breaken ascending by WorkflowID for determinism.
func sortAnalyticsVideos(items []AnalyticsVideoRecord, sortBy string, sortDir string) {
	metric := func(v AnalyticsVideoRecord) float64 {
		switch sortBy {
		case AnalyticsSortEngagedViews:
			return float64(v.Metric.EngagedViews)
		case AnalyticsSortAVD:
			return float64(v.Metric.AvgViewDurationSec)
		case AnalyticsSortVVSA:
			return float64(v.Metric.VVSAPct)
		case AnalyticsSortRPM:
			return float64(v.Metric.EstimatedRPMMicros)
		default:
			return float64(v.Metric.Views)
		}
	}
	asc := sortDir == "asc"
	sort.SliceStable(items, func(i, j int) bool {
		aVal, bVal := metric(items[i]), metric(items[j])
		if aVal == bVal {
			return items[i].Metric.WorkflowID < items[j].Metric.WorkflowID
		}
		if asc {
			return aVal < bVal
		}
		return aVal > bVal
	})
}

// buildRejectionRollups aggregates rejection counts into share-bearing rows.
// Pre-conditions: items may be empty; counts are expected positive and
// non-positive counts are dropped.
// Post-conditions: rows are sorted by Count descending, tie-breaken by
// ReasonCode ascending, and ShareFormatted is the percentage of all counted
// rejections with one decimal.
func buildRejectionRollups(items []RejectionCount) []RejectionRollupRow {
	total := 0
	for _, r := range items {
		if r.Count > 0 {
			total += r.Count
		}
	}
	rows := make([]RejectionRollupRow, 0, len(items))
	if total == 0 {
		return rows
	}
	for _, r := range items {
		if r.Count <= 0 {
			continue
		}
		rows = append(rows, RejectionRollupRow{
			ReasonCode:     string(r.ReasonCode),
			Count:          r.Count,
			ShareFormatted: fmt.Sprintf("%.1f%%", float64(r.Count)*100.0/float64(total)),
		})
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Count != rows[j].Count {
			return rows[i].Count > rows[j].Count
		}
		return rows[i].ReasonCode < rows[j].ReasonCode
	})
	return rows
}

// HandleAnalytics responds to analytics page requests.
// Pre-conditions: TemplatesFS is readable and h.tmpl is parsed; h.provider is
// non-nil, and a nil h.auth must fail closed.
// Post-conditions: the queue security headers are always set; non-GET/HEAD
// requests answer 405 with an Allow header; unauthenticated requests answer
// 401; an invalid filter set answers 400 with ANALYTICS_QUERY_FAILED; loading
// forces a 200 loading render without calling the provider; a provider fault
// answers 503; every other request renders the nominal, degraded or empty view
// with 200. Fragments set Cache-Control no-store and render only the workspace
// partial.
func (h *AnalyticsHandler) HandleAnalytics(w http.ResponseWriter, r *http.Request) {
	writeQueueSecurityHeaders(w)

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.auth == nil || !h.auth.IsAuthenticated(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	isFragment := strings.EqualFold(strings.TrimSpace(r.Header.Get("HX-Request")), "true")
	if isFragment {
		w.Header().Set("Cache-Control", "no-store")
	}

	now := h.clock().In(h.loc)

	query, err := ParseAnalyticsQuery(r.URL.Query())
	if err != nil {
		renderErr := AnalyticsPageData{
			ActiveNav:      "analytics",
			PageTitle:      "Analytics",
			QuotaLimit:     DailyUploadSlotLimit,
			GPUWindowLabel: formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
			IsFragment:     isFragment,
			State:          "error",
			ErrorCode:      "ANALYTICS_QUERY_FAILED",
			ErrorMessage:   err.Error(),
		}
		h.renderAnalyticsPage(w, renderErr, isFragment, http.StatusBadRequest)
		return
	}

	if query.ForceLoading {
		loading := AnalyticsPageData{
			ActiveNav:       "analytics",
			PageTitle:       "Analytics",
			QuotaLimit:      DailyUploadSlotLimit,
			GPUWindowLabel:  formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
			IsFragment:      isFragment,
			State:           "loading",
			Range:           query.Range,
			SelectedChannel: query.Channel,
			SortBy:          query.SortBy,
			SortDir:         query.SortDir,
		}
		h.renderAnalyticsPage(w, loading, isFragment, http.StatusOK)
		return
	}

	snap, err := h.provider.LoadAnalyticsSnapshot(r.Context(), query)
	if err != nil {
		failed := AnalyticsPageData{
			ActiveNav:       "analytics",
			PageTitle:       "Analytics",
			QuotaLimit:      DailyUploadSlotLimit,
			GPUWindowLabel:  formatGPUWindowLabel(now, h.loc, GPUWindowTelemetry{}),
			IsFragment:      isFragment,
			State:           "error",
			ErrorCode:       "ANALYTICS_QUERY_FAILED",
			ErrorMessage:    "Analytics query failed; retry or reset filters.",
			Range:           query.Range,
			SelectedChannel: query.Channel,
			SortBy:          query.SortBy,
			SortDir:         query.SortDir,
		}
		h.renderAnalyticsPage(w, failed, isFragment, http.StatusServiceUnavailable)
		return
	}

	data := BuildAnalyticsPageData(snap, query, now, h.loc)
	data.IsFragment = isFragment
	h.renderAnalyticsPage(w, data, isFragment, http.StatusOK)
}

// renderAnalyticsPage renders one analytics view model to w.
// Pre-conditions: data is populated for its State; isFragment selects the
// ops_analytics_workspace partial over the base shell; status is the code to
// emit; h.tmpl is parsed.
// Post-conditions: on success w carries text/html; charset=utf-8, the given
// status and the rendered body; on template failure a 500 is written and no
// partial body leaks.
func (h *AnalyticsHandler) renderAnalyticsPage(w http.ResponseWriter, data AnalyticsPageData, isFragment bool, status int) {
	name := "base"
	if isFragment {
		name = "ops_analytics_workspace"
	}
	var buf bytes.Buffer
	if err := h.tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		http.Error(w, "analytics render failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}
