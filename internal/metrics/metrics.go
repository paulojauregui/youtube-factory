// Package metrics implements a zero-dependency, thread-safe Prometheus and
// OpenMetrics text-format (version 0.0.4) registry for youtube-factory control
// plane observability.
//
// Exported metric families:
//   - yt_factory_aligner_wer_ratio (histogram)
//   - yt_factory_discovery_errors_total (counter, labels: channel, source)
//   - yt_factory_gpu_worker_up (gauge)
//   - yt_factory_runs_by_state (gauge, labels: state)
//   - yt_factory_stage_duration_seconds (histogram, labels: stage)
package metrics

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// ContentType and exported metric names emitted in Prometheus text format.
//
// Pre-conditions: none; these are immutable compile-time protocol constants.
// Post-conditions: ContentType conforms to the Prometheus text exposition
// specification version 0.0.4 and every metric name matches Prometheus naming
// rules ([a-zA-Z_:][a-zA-Z0-9_:]*).
const (
	ContentType = "text/plain; version=0.0.4; charset=utf-8"

	MetricStageDurationSeconds = "yt_factory_stage_duration_seconds"
	MetricAlignerWERRatio      = "yt_factory_aligner_wer_ratio"
	MetricDiscoveryErrorsTotal = "yt_factory_discovery_errors_total"
	MetricRunsByState          = "yt_factory_runs_by_state"
	MetricGPUWorkerUp          = "yt_factory_gpu_worker_up"
)

const (
	helpStageDurationSeconds = "Duration of pipeline stages in seconds."
	helpAlignerWERRatio      = "Distribution of forced-aligner word error rate (WER) ratios."
	helpDiscoveryErrorsTotal = "Total number of discovery feed errors by channel and source."
	helpRunsByState          = "Current number of workflow runs in each lifecycle state."
	helpGPUWorkerUp          = "Health status of the GPU worker (1 when up, 0 when down)."
)

// DefaultStageDurationBuckets returns a fresh copy of the default histogram
// upper bounds (in seconds) for yt_factory_stage_duration_seconds.
//
// Pre-conditions: none.
// Post-conditions: returns a strictly ascending, positive finite slice owned
// by the caller; mutating the returned slice never affects package defaults.
func DefaultStageDurationBuckets() []float64 {
	return []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800}
}

// DefaultAlignerWERBuckets returns a fresh copy of the default histogram upper
// bounds for yt_factory_aligner_wer_ratio.
//
// Pre-conditions: none.
// Post-conditions: returns a strictly ascending, positive finite slice owned
// by the caller; mutating the returned slice never affects package defaults.
func DefaultAlignerWERBuckets() []float64 {
	return []float64{0.01, 0.02, 0.05, 0.1, 0.15, 0.2, 0.3, 0.5, 0.75, 1.0}
}

// RegistryOption customizes a Registry at construction time.
//
// Pre-conditions: passed only to NewRegistry.
// Post-conditions: options take effect prior to first observation and never
// mutate an already-constructed Registry.
type RegistryOption func(*registryConfig)

type registryConfig struct {
	stageBuckets []float64
	werBuckets   []float64
}

// WithStageDurationBuckets overrides the bucket boundaries used by
// yt_factory_stage_duration_seconds.
//
// Pre-conditions: buckets should contain finite non-negative upper bounds;
// invalid (NaN, Inf, negative) and duplicate bounds are filtered out. If no
// valid bounds remain, DefaultStageDurationBuckets is retained.
// Post-conditions: the supplied slice is copied defensively and never aliased.
func WithStageDurationBuckets(buckets []float64) RegistryOption {
	return func(cfg *registryConfig) {
		if norm := normalizeBuckets(buckets); len(norm) > 0 {
			cfg.stageBuckets = norm
		}
	}
}

// WithAlignerWERBuckets overrides the bucket boundaries used by
// yt_factory_aligner_wer_ratio.
//
// Pre-conditions: buckets should contain finite non-negative upper bounds;
// invalid (NaN, Inf, negative) and duplicate bounds are filtered out. If no
// valid bounds remain, DefaultAlignerWERBuckets is retained.
// Post-conditions: the supplied slice is copied defensively and never aliased.
func WithAlignerWERBuckets(buckets []float64) RegistryOption {
	return func(cfg *registryConfig) {
		if norm := normalizeBuckets(buckets); len(norm) > 0 {
			cfg.werBuckets = norm
		}
	}
}

// normalizeBuckets returns a strictly ascending, deduplicated copy of finite
// non-negative bucket bounds.
//
// Pre-conditions: raw may be nil or unsorted and may contain duplicates or
// non-finite values.
// Post-conditions: every element in the returned slice is finite, >= 0, and
// strictly greater than its predecessor.
func normalizeBuckets(raw []float64) []float64 {
	if len(raw) == 0 {
		return nil
	}
	filtered := make([]float64, 0, len(raw))
	for _, b := range raw {
		if math.IsNaN(b) || math.IsInf(b, 0) || b < 0 {
			continue
		}
		filtered = append(filtered, b)
	}
	if len(filtered) == 0 {
		return nil
	}
	slices.Sort(filtered)
	out := filtered[:1]
	for _, b := range filtered[1:] {
		if b != out[len(out)-1] {
			out = append(out, b)
		}
	}
	return out
}

type histogramData struct {
	bounds  []float64
	buckets []uint64
	count   uint64
	sum     float64
}

func newHistogramData(bounds []float64) *histogramData {
	return &histogramData{
		bounds:  bounds,
		buckets: make([]uint64, len(bounds)),
	}
}

func (h *histogramData) observe(v float64) {
	for i, bound := range h.bounds {
		if v <= bound {
			h.buckets[i]++
		}
	}
	h.count++
	h.sum += v
}

type discoveryErrorKey struct {
	channel string
	source  string
}

// Registry stores all youtube-factory Prometheus metrics in memory and
// renders them in deterministic Prometheus text exposition format 0.0.4.
//
// Pre-conditions: construct instances with NewRegistry; a zero-value Registry
// is not valid for use.
// Post-conditions: all exported methods are safe for concurrent use by
// multiple goroutines and produce deterministic, properly escaped output.
type Registry struct {
	mu sync.RWMutex

	stageBounds    []float64
	stageDurations map[string]*histogramData

	alignerWER *histogramData

	discoveryErrors map[discoveryErrorKey]uint64
	runsByState     map[string]int64
	gpuWorkerUp     int64
}

// NewRegistry constructs an initialized, concurrency-safe metrics Registry.
//
// Pre-conditions: opts may be empty or contain RegistryOption constructors.
// Post-conditions: returns a non-nil *Registry with sorted finite histogram
// buckets, zeroed aligner WER histogram, and gpu_worker_up initialized to 0.
func NewRegistry(opts ...RegistryOption) *Registry {
	cfg := registryConfig{
		stageBuckets: DefaultStageDurationBuckets(),
		werBuckets:   DefaultAlignerWERBuckets(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Registry{
		stageBounds:     cfg.stageBuckets,
		stageDurations:  make(map[string]*histogramData),
		alignerWER:      newHistogramData(cfg.werBuckets),
		discoveryErrors: make(map[discoveryErrorKey]uint64),
		runsByState:     make(map[string]int64),
		gpuWorkerUp:     0,
	}
}

// ObserveStageDuration records a single stage execution duration in seconds
// into yt_factory_stage_duration_seconds{stage="..."}.
//
// Pre-conditions: stage must be non-empty and seconds must be finite and >= 0.
// Post-conditions: valid observations increment matching cumulative buckets,
// total count, and sum; empty stage names or negative/non-finite durations are
// ignored without mutating state.
func (r *Registry) ObserveStageDuration(stage string, seconds float64) {
	if r == nil || stage == "" || math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.stageDurations[stage]
	if !ok {
		h = newHistogramData(r.stageBounds)
		r.stageDurations[stage] = h
	}
	h.observe(seconds)
}

// ObserveAlignerWER records a forced-aligner word error rate ratio into
// yt_factory_aligner_wer_ratio.
//
// Pre-conditions: ratio must be finite and >= 0.
// Post-conditions: valid observations increment matching cumulative buckets,
// total count, and sum; negative or non-finite values are ignored.
func (r *Registry) ObserveAlignerWER(ratio float64) {
	if r == nil || math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio < 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.alignerWER.observe(ratio)
}

// IncDiscoveryError increments yt_factory_discovery_errors_total{channel,source}
// by 1.
//
// Pre-conditions: channel and source should be non-empty label values.
// Post-conditions: delegates to AddDiscoveryErrors(channel, source, 1).
func (r *Registry) IncDiscoveryError(channel, source string) {
	r.AddDiscoveryErrors(channel, source, 1)
}

// AddDiscoveryErrors increments yt_factory_discovery_errors_total{channel,source}
// by delta.
//
// Pre-conditions: channel and source must be non-empty; delta is an unsigned
// increment.
// Post-conditions: adds delta to the monotonic counter for (channel, source);
// empty channel or source labels are ignored without mutating state.
func (r *Registry) AddDiscoveryErrors(channel, source string, delta uint64) {
	if r == nil || channel == "" || source == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	key := discoveryErrorKey{channel: channel, source: source}
	r.discoveryErrors[key] += delta
}

// SetRunsByState sets yt_factory_runs_by_state{state="..."} to count.
//
// Pre-conditions: state must be non-empty and count must be >= 0.
// Post-conditions: records count for state; empty state labels or negative
// counts are ignored without mutating state.
func (r *Registry) SetRunsByState(state string, count int64) {
	if r == nil || state == "" || count < 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runsByState[state] = count
}

// SetGPUWorkerUp updates the yt_factory_gpu_worker_up health gauge.
//
// Pre-conditions: none.
// Post-conditions: sets yt_factory_gpu_worker_up to 1 when up is true and 0
// when up is false.
func (r *Registry) SetGPUWorkerUp(up bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if up {
		r.gpuWorkerUp = 1
	} else {
		r.gpuWorkerUp = 0
	}
}

// EscapeLabelValue escapes a Prometheus label value per text exposition
// specification version 0.0.4.
//
// Pre-conditions: v may be any UTF-8 string including quotes, backslashes, and
// newlines.
// Post-conditions: returns v with '\' escaped as "\\", '"' as '\"', and '\n'
// as '\n' so the result is safe inside double-quoted Prometheus label values.
func EscapeLabelValue(v string) string {
	if !strings.ContainsAny(v, "\\\"\n") {
		return v
	}
	var b strings.Builder
	b.Grow(len(v) + 4)
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(v[i])
		}
	}
	return b.String()
}

// formatFloat renders a float64 in Prometheus text format.
//
// Pre-conditions: v is a float64 value.
// Post-conditions: returns "+Inf", "-Inf", "NaN", or a compact decimal/exp
// representation without trailing noise.
func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}

// Render returns the complete Prometheus text exposition snapshot of all
// registered metric families in deterministic sorted order.
//
// Pre-conditions: r is a Registry constructed via NewRegistry.
// Post-conditions: returns a UTF-8 string terminated by '\n' containing # HELP
// and # TYPE headers for all five exported metrics and lexicographically sorted
// label series. Safe for concurrent invocation with mutations.
func (r *Registry) Render() string {
	var buf bytes.Buffer
	_, _ = r.WriteTo(&buf)
	return buf.String()
}

// WriteTo writes the deterministic Prometheus text exposition payload to w.
//
// Pre-conditions: r is non-nil and w is a non-nil io.Writer.
// Post-conditions: holds a read lock only while snapshotting metrics into an
// internal buffer so slow writers never block concurrent metric updates;
// returns the number of bytes written to w and any write error.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	if r == nil || w == nil {
		return 0, fmt.Errorf("metrics: nil registry or writer")
	}

	var buf bytes.Buffer
	r.mu.RLock()
	r.writeAlignerWERLocked(&buf)
	r.writeDiscoveryErrorsLocked(&buf)
	r.writeGPUWorkerUpLocked(&buf)
	r.writeRunsByStateLocked(&buf)
	r.writeStageDurationsLocked(&buf)
	r.mu.RUnlock()

	n, err := w.Write(buf.Bytes())
	return int64(n), err
}

func (r *Registry) writeAlignerWERLocked(buf *bytes.Buffer) {
	writeHeader(buf, MetricAlignerWERRatio, helpAlignerWERRatio, "histogram")
	for i, bound := range r.alignerWER.bounds {
		fmt.Fprintf(buf, "%s_bucket{le=\"%s\"} %d\n", MetricAlignerWERRatio, formatFloat(bound), r.alignerWER.buckets[i])
	}
	fmt.Fprintf(buf, "%s_bucket{le=\"+Inf\"} %d\n", MetricAlignerWERRatio, r.alignerWER.count)
	fmt.Fprintf(buf, "%s_sum %s\n", MetricAlignerWERRatio, formatFloat(r.alignerWER.sum))
	fmt.Fprintf(buf, "%s_count %d\n", MetricAlignerWERRatio, r.alignerWER.count)
}

func (r *Registry) writeDiscoveryErrorsLocked(buf *bytes.Buffer) {
	writeHeader(buf, MetricDiscoveryErrorsTotal, helpDiscoveryErrorsTotal, "counter")
	keys := make([]discoveryErrorKey, 0, len(r.discoveryErrors))
	for k := range r.discoveryErrors {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b discoveryErrorKey) int {
		if c := strings.Compare(a.channel, b.channel); c != 0 {
			return c
		}
		return strings.Compare(a.source, b.source)
	})
	for _, k := range keys {
		fmt.Fprintf(
			buf,
			"%s{channel=\"%s\",source=\"%s\"} %d\n",
			MetricDiscoveryErrorsTotal,
			EscapeLabelValue(k.channel),
			EscapeLabelValue(k.source),
			r.discoveryErrors[k],
		)
	}
}

func (r *Registry) writeGPUWorkerUpLocked(buf *bytes.Buffer) {
	writeHeader(buf, MetricGPUWorkerUp, helpGPUWorkerUp, "gauge")
	fmt.Fprintf(buf, "%s %d\n", MetricGPUWorkerUp, r.gpuWorkerUp)
}

func (r *Registry) writeRunsByStateLocked(buf *bytes.Buffer) {
	writeHeader(buf, MetricRunsByState, helpRunsByState, "gauge")
	states := make([]string, 0, len(r.runsByState))
	for s := range r.runsByState {
		states = append(states, s)
	}
	slices.Sort(states)
	for _, s := range states {
		fmt.Fprintf(buf, "%s{state=\"%s\"} %d\n", MetricRunsByState, EscapeLabelValue(s), r.runsByState[s])
	}
}

func (r *Registry) writeStageDurationsLocked(buf *bytes.Buffer) {
	writeHeader(buf, MetricStageDurationSeconds, helpStageDurationSeconds, "histogram")
	stages := make([]string, 0, len(r.stageDurations))
	for s := range r.stageDurations {
		stages = append(stages, s)
	}
	slices.Sort(stages)
	for _, stage := range stages {
		h := r.stageDurations[stage]
		escapedStage := EscapeLabelValue(stage)
		for i, bound := range h.bounds {
			fmt.Fprintf(
				buf,
				"%s_bucket{stage=\"%s\",le=\"%s\"} %d\n",
				MetricStageDurationSeconds,
				escapedStage,
				formatFloat(bound),
				h.buckets[i],
			)
		}
		fmt.Fprintf(buf, "%s_bucket{stage=\"%s\",le=\"+Inf\"} %d\n", MetricStageDurationSeconds, escapedStage, h.count)
		fmt.Fprintf(buf, "%s_sum{stage=\"%s\"} %s\n", MetricStageDurationSeconds, escapedStage, formatFloat(h.sum))
		fmt.Fprintf(buf, "%s_count{stage=\"%s\"} %d\n", MetricStageDurationSeconds, escapedStage, h.count)
	}
}

func writeHeader(buf *bytes.Buffer, name, help, metricType string) {
	fmt.Fprintf(buf, "# HELP %s %s\n", name, help)
	fmt.Fprintf(buf, "# TYPE %s %s\n", name, metricType)
}

// Handler returns an http.Handler serving this Registry in Prometheus text
// exposition format 0.0.4.
//
// Pre-conditions: r is a Registry constructed via NewRegistry.
// Post-conditions:
//   - Accepts GET and HEAD requests and responds 200 OK with Content-Type
//     equal to ContentType and Cache-Control: no-store.
//   - Rejects all other HTTP methods with 405 Method Not Allowed and
//     Allow: GET, HEAD.
//   - HEAD responses emit headers and status without writing a response body.
//   - Safe for concurrent use across goroutines.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body := r.Render()
		w.Header().Set("Content-Type", ContentType)
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodHead {
			return
		}
		_, _ = io.WriteString(w, body)
	})
}
