package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"

	"github.com/paulojauregui/youtube-factory/internal/discovery"
	"github.com/paulojauregui/youtube-factory/internal/metrics"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

const (
	discoverTopicActivityName = "DiscoverTopicActivity"
	maxLabelValueLen          = 64
)

var (
	// channelTokenRe extracts a channel identifier from discovery error
	// messages such as "workflows: discover topic for channel 42: ..." or
	// "channel=history".
	channelTokenRe = regexp.MustCompile(`(?i)\bchannel(?:=|\s+)([a-z0-9][a-z0-9_-]{0,63})\b`)
	// rawURLRe locates embedded http/https URLs inside error strings so only
	// their sanitized hostname is extracted without userinfo, path, or query.
	rawURLRe = regexp.MustCompile(`https?://[^\s"'<>]+`)
	// safeHostRe validates extracted hostnames before using them as Prometheus
	// label values.
	safeHostRe = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,62}[a-z0-9]$`)
)

// knownDiscoverySources maps lowercase error substrings to canonical,
// low-cardinality Prometheus source labels without echoing arbitrary input.
var knownDiscoverySources = []struct {
	needle string
	label  string
}{
	{"nasa apod", "nasa_apod"},
	{"api.nasa.gov", "nasa_apod"},
	{"arxiv", "arxiv"},
	{"hackernews", "hackernews"},
	{"hacker-news.firebaseio.com", "hackernews"},
	{"techcrunch", "techcrunch"},
	{"congress.gov", "congress"},
	{"congress api", "congress"},
	{"api.congress.gov", "congress"},
	{"govinfo", "govinfo"},
	{"tmz", "tmz"},
	{"google trends", "google_trends"},
	{"trends.google.com", "google_trends"},
	{"wikipedia", "wikipedia"},
	{"wikimedia", "wikipedia"},
	{"stock market", "stock_market"},
	{"true crime", "true_crime"},
}

// MetricsInterceptorOption customizes a MetricsWorkerInterceptor at
// construction time.
//
// Pre-conditions: passed only to NewMetricsWorkerInterceptor.
// Post-conditions: options mutate only unexported configuration before the
// interceptor is published to a Temporal worker.
type MetricsInterceptorOption func(*MetricsWorkerInterceptor)

// WithMetricsClock overrides the clock used to measure activity wall-clock
// durations.
//
// Pre-conditions: fn may be nil, in which case time.Now is retained.
// Post-conditions: when non-nil, fn is invoked at activity start and end for
// deterministic duration measurements in tests.
func WithMetricsClock(fn func() time.Time) MetricsInterceptorOption {
	return func(m *MetricsWorkerInterceptor) {
		if fn != nil {
			m.now = fn
		}
	}
}

// MetricsWorkerInterceptor is a Temporal interceptor.WorkerInterceptor that
// records per-activity execution durations into yt_factory_stage_duration_seconds
// and increments yt_factory_discovery_errors_total on DiscoverTopicActivity
// failures.
//
// Pre-conditions: construct via NewMetricsWorkerInterceptor with a non-nil
// *metrics.Registry.
// Post-conditions: safe for concurrent use across all activity goroutines
// dispatched by the Temporal worker; never alters activity inputs, outputs, or
// errors and never leaks credentials into Prometheus labels.
type MetricsWorkerInterceptor struct {
	interceptor.WorkerInterceptorBase
	reg *metrics.Registry
	now func() time.Time
}

// Compile-time assertion confirming MetricsWorkerInterceptor satisfies
// Temporal's WorkerInterceptor contract.
var _ interceptor.WorkerInterceptor = (*MetricsWorkerInterceptor)(nil)

// NewMetricsWorkerInterceptor builds a Temporal worker interceptor bound to reg.
//
// Pre-conditions: reg must be non-nil; opts may be empty or contain nil entries.
// Post-conditions: returns a ready-to-register *MetricsWorkerInterceptor backed
// by time.Now unless overridden by WithMetricsClock, or a wrapped
// ErrCPUWorkerInvalidConfig when reg is nil.
func NewMetricsWorkerInterceptor(reg *metrics.Registry, opts ...MetricsInterceptorOption) (*MetricsWorkerInterceptor, error) {
	if reg == nil {
		return nil, fmt.Errorf("%w: metrics registry is nil", ErrCPUWorkerInvalidConfig)
	}
	m := &MetricsWorkerInterceptor{
		reg: reg,
		now: time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m, nil
}

// InterceptActivity wraps next with an activity inbound interceptor that times
// execution and classifies DiscoverTopicActivity failures.
//
// Pre-conditions: next is the downstream Temporal ActivityInboundInterceptor.
// Post-conditions: returns a non-nil ActivityInboundInterceptor chained to next.
func (m *MetricsWorkerInterceptor) InterceptActivity(
	_ context.Context,
	next interceptor.ActivityInboundInterceptor,
) interceptor.ActivityInboundInterceptor {
	in := &metricsActivityInboundInterceptor{
		reg: m.reg,
		now: m.now,
	}
	in.Next = next
	return in
}

// metricsActivityInboundInterceptor observes every inbound activity invocation.
type metricsActivityInboundInterceptor struct {
	interceptor.ActivityInboundInterceptorBase
	reg *metrics.Registry
	now func() time.Time
}

// ExecuteActivity measures the wall-clock duration of the downstream activity,
// records yt_factory_stage_duration_seconds, and increments
// yt_factory_discovery_errors_total when DiscoverTopicActivity returns an error.
//
// Pre-conditions: ctx is the Temporal activity context; a.Next is non-nil.
// Post-conditions: returns the downstream result and error verbatim; metrics
// recording never panics or mutates the error value.
func (a *metricsActivityInboundInterceptor) ExecuteActivity(
	ctx context.Context,
	in *interceptor.ExecuteActivityInput,
) (any, error) {
	start := a.now()
	res, err := a.Next.ExecuteActivity(ctx, in)
	elapsed := a.now().Sub(start).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}

	activityType := safeActivityType(ctx)
	a.reg.ObserveStageDuration(activityType, elapsed)

	if err != nil && isDiscoverTopicActivity(activityType) {
		channel, source := parseDiscoveryError(in, err)
		a.reg.IncDiscoveryError(channel, source)
	}

	return res, err
}

// safeActivityType extracts the Temporal ActivityType.Name from ctx without
// panicking if ctx lacks activity metadata.
//
// Pre-conditions: ctx may be any context.
// Post-conditions: returns the trimmed ActivityType.Name when available, or
// "unknown" otherwise.
func safeActivityType(ctx context.Context) (name string) {
	defer func() {
		if r := recover(); r != nil || strings.TrimSpace(name) == "" {
			name = "unknown"
		}
	}()
	if ctx == nil {
		return "unknown"
	}
	name = strings.TrimSpace(activity.GetInfo(ctx).ActivityType.Name)
	return name
}

// isDiscoverTopicActivity reports whether activityType refers to
// DiscoverTopicActivity (with or without a struct/package prefix).
//
// Pre-conditions: none.
// Post-conditions: returns true for "DiscoverTopicActivity" or names ending in
// ".DiscoverTopicActivity".
func isDiscoverTopicActivity(activityType string) bool {
	return activityType == discoverTopicActivityName || strings.HasSuffix(activityType, "."+discoverTopicActivityName)
}

// parseDiscoveryError extracts sanitized, low-cardinality (channel, source)
// Prometheus label values from a failed DiscoverTopicActivity invocation.
//
// Pre-conditions: err is non-nil; in may be nil or carry DiscoverTopicInput.
// Post-conditions: both returned labels are non-empty, ASCII-safe, bounded in
// length, and stripped of URL userinfo, paths, query strings, and credentials.
func parseDiscoveryError(in *interceptor.ExecuteActivityInput, err error) (string, string) {
	channel := extractDiscoveryChannel(in, err)
	source := extractDiscoverySource(err)
	return channel, source
}

// extractDiscoveryChannel resolves a safe channel label from activity input or
// error context.
//
// Pre-conditions: err is non-nil; in may be nil.
// Post-conditions: returns a non-empty sanitized channel label (such as
// "channel-42" or a channel slug/niche), defaulting to "unknown".
func extractDiscoveryChannel(in *interceptor.ExecuteActivityInput, err error) string {
	var fallbackNiche string
	if in != nil {
		for _, arg := range in.Args {
			switch v := arg.(type) {
			case workflows.DiscoverTopicInput:
				if v.ChannelID > 0 {
					return "channel-" + strconv.FormatInt(v.ChannelID, 10)
				}
				if s := sanitizeLabelToken(v.Niche); s != "" {
					fallbackNiche = s
				}
			case *workflows.DiscoverTopicInput:
				if v != nil {
					if v.ChannelID > 0 {
						return "channel-" + strconv.FormatInt(v.ChannelID, 10)
					}
					if s := sanitizeLabelToken(v.Niche); s != "" {
						fallbackNiche = s
					}
				}
			}
		}
	}

	if err != nil {
		if m := channelTokenRe.FindStringSubmatch(err.Error()); len(m) == 2 {
			tok := sanitizeLabelToken(m[1])
			if tok != "" {
				if isAllDigits(tok) {
					return "channel-" + tok
				}
				return tok
			}
		}
	}

	if fallbackNiche != "" {
		return fallbackNiche
	}
	return "unknown"
}

// extractDiscoverySource classifies a discovery failure into a safe,
// credential-free source label.
//
// Pre-conditions: err may be nil.
// Post-conditions: never echoes raw query parameters, URL paths, userinfo, or
// secret tokens; returns a canonical source name, sanitized hostname, sentinel
// category, or "unknown".
func extractDiscoverySource(err error) string {
	if err == nil {
		return "unknown"
	}
	lower := strings.ToLower(err.Error())
	for _, known := range knownDiscoverySources {
		if strings.Contains(lower, known.needle) {
			return known.label
		}
	}

	if rawURL := rawURLRe.FindString(err.Error()); rawURL != "" {
		trimmed := strings.TrimRight(rawURL, ".,;:)]}")
		if parsed, parseErr := url.Parse(trimmed); parseErr == nil {
			host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
			if len(host) <= maxLabelValueLen && safeHostRe.MatchString(host) {
				return host
			}
		}
	}

	switch {
	case errors.Is(err, discovery.ErrNoTopicsFound):
		return "no_topics"
	case errors.Is(err, discovery.ErrFeedDecode):
		return "feed_decode"
	case errors.Is(err, discovery.ErrFeedPayloadTooLarge):
		return "feed_payload_too_large"
	case errors.Is(err, discovery.ErrInvalidURL):
		return "invalid_url"
	case errors.Is(err, discovery.ErrInvalidNiche):
		return "invalid_niche"
	case errors.Is(err, discovery.ErrFeedUnavailable):
		return "feed_unavailable"
	default:
		return "unknown"
	}
}

// sanitizeLabelToken restricts a candidate label value to lowercase ASCII
// alphanumerics, hyphens, and underscores up to maxLabelValueLen bytes.
//
// Pre-conditions: none.
// Post-conditions: returned string contains only [a-z0-9_-] and has length <=
// maxLabelValueLen, or "" if no valid characters remain.
func sanitizeLabelToken(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if raw == "" {
		return ""
	}
	var b strings.Builder
	for i := 0; i < len(raw) && b.Len() < maxLabelValueLen; i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// isAllDigits reports whether s is non-empty and consists exclusively of ASCII
// decimal digits.
//
// Pre-conditions: none.
// Post-conditions: returns true iff len(s) > 0 and every byte is in ['0','9'].
func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
