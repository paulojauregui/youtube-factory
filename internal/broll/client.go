// Package broll provides a client for retrieving and storing stock video
// candidates used as B-roll footage in generated workflows.
package broll

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// Defaults for stock provider access and local storage guardrails.
//
// Pre-conditions: none; values are compile-time constants.
// Post-conditions: consumers that supply no overrides receive these exact
// limits, and every exported default is safe for production use without
// further adjustment.
const (
	DefaultPexelsBaseURL               = "https://api.pexels.com"
	DefaultPixabayBaseURL              = "https://pixabay.com"
	DefaultMaxCandidatesPerScene       = 3
	DefaultMaxClipBytes          int64 = 100 << 20
	DefaultMaxRetries                  = 2
	DefaultMaxRetryWait                = 5 * time.Second

	OrientationPortrait  = "portrait"
	OrientationLandscape = "landscape"
	OrientationSquare    = "square"

	ContentTypeMP4 = "video/mp4"
)

// Provider identifies a supported stock video vendor.
//
// Pre-conditions: values are only assigned from the declared constants.
// Post-conditions: a Provider string is safe to log and usable as a map key
// for rate-limit bookkeeping.
type Provider string

// The supported stock video providers.
//
// Pre-conditions: none.
// Post-conditions: every Client request targets exactly one of these values,
// and rate-limit state is keyed by these values only.
const (
	ProviderPexels  Provider = "pexels"
	ProviderPixabay Provider = "pixabay"
)

// Sentinel errors returned by this package. Callers should classify failures
// with errors.Is rather than string comparison.
//
// Pre-conditions: none.
// Post-conditions: no sentinel error text ever contains credentials, query
// strings, or provider request bodies.
var (
	ErrInvalidInput        = errors.New("broll: invalid input")
	ErrRateLimited         = errors.New("broll: provider rate limit exceeded")
	ErrNoCandidates        = errors.New("broll: no stock video candidates found")
	ErrClipTooLarge        = errors.New("broll: stock clip exceeds maximum byte limit")
	ErrProviderUnavailable = errors.New("broll: stock provider request failed")
)

// ObjectStore persists downloaded clips and inspects existing objects.
//
// Pre-conditions: implementations must be safe for concurrent use and must
// not retain the supplied body io.Reader after PutObject returns.
// Post-conditions: PutObject returns a populated s3store.PutResult or a
// non-nil error, and HeadObject returns metadata for an existing key or an
// error identifying the miss.
type ObjectStore interface {
	PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*s3store.PutResult, error)
	HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error)
}

// VideoCandidate is a single stock video returned by a provider search.
//
// Pre-conditions: DownloadURL is an absolute URL retrievable without extra
// redirect consent, and Width/Height describe the referenced rendition.
// Post-conditions: the JSON shape is stable and suitable for persistence and
// cross-process hand-off.
type VideoCandidate struct {
	Provider    Provider `json:"provider"`
	ExternalID  string   `json:"external_id"`
	DownloadURL string   `json:"download_url"`
	PageURL     string   `json:"page_url"`
	Width       int      `json:"width"`
	Height      int      `json:"height"`
	DurationSec int      `json:"duration_sec"`
	FileType    string   `json:"file_type"`
	Portrait    bool     `json:"portrait"`
}

// StoredCandidate records a clip persisted to the object store for a scene.
//
// Pre-conditions: S3Key and SHA256 reflect bytes actually accepted by
// ObjectStore, and ReusedExisting is true only when HeadObject confirmed a
// prior identical object.
// Post-conditions: the record is sufficient to rebuild a scene's clip manifest
// without re-querying the provider.
type StoredCandidate struct {
	SceneNumber    int      `json:"scene_number"`
	CandidateIndex int      `json:"candidate_index"`
	S3Key          string   `json:"s3_key"`
	SHA256         string   `json:"sha256"`
	SizeBytes      int64    `json:"size_bytes"`
	Provider       Provider `json:"provider"`
	ExternalID     string   `json:"external_id"`
	Width          int      `json:"width"`
	Height         int      `json:"height"`
	DurationSec    int      `json:"duration_sec"`
	Portrait       bool     `json:"portrait"`
	ReusedExisting bool     `json:"reused_existing"`
}

// SceneFetchRequest describes one scene's stock video search request.
//
// Pre-conditions: WorkflowID and SceneNumber identify the owning scene, and
// Count is clamped to DefaultMaxCandidatesPerScene by callers that lack an
// explicit budget.
// Post-conditions: Orientation and MinDuration fully qualify the desired
// rendition so no ambient state is required during fetch.
type SceneFetchRequest struct {
	WorkflowID   string `json:"workflow_id"`
	SceneNumber  int    `json:"scene_number"`
	Query        string `json:"query"`
	Count        int    `json:"count"`
	Orientation  string `json:"orientation"`
	MinDuration  int    `json:"min_duration"`
	SkipExisting bool   `json:"skip_existing"`
}

// RateLimitState captures the most recent provider quota observation.
//
// Pre-conditions: Limit and Remaining come from provider response headers,
// and ResetAt is derived using the caller-supplied clock.
// Post-conditions: a zero ResetAt means no reset window was advertised.
type RateLimitState struct {
	Limit     int       `json:"limit"`
	Remaining int       `json:"remaining"`
	ResetAt   time.Time `json:"reset_at"`
}

// clientOptions is the resolved, validated configuration for a Client.
//
// Pre-conditions: only set by NewClient via ClientOption closures.
// Post-conditions: every field is non-zero and safe for immediate use.
type clientOptions struct {
	httpClient     *http.Client
	pexelsBaseURL  string
	pixabayBaseURL string
	maxClipBytes   int64
	maxRetries     int
	maxRetryWait   time.Duration
	sleepFn        func(ctx context.Context, d time.Duration) error
	nowFn          func() time.Time
}

// ClientOption mutates the resolved configuration before Client validation.
//
// Pre-conditions: options are applied in the order supplied to NewClient.
// Post-conditions: later options win over earlier ones, and nil or invalid
// arguments are ignored rather than causing failure.
type ClientOption func(*clientOptions)

// WithHTTPClient overrides the HTTP client used for provider requests.
//
// Pre-conditions: hc must be usable; a nil hc is ignored and the default
// timeout-bound client is retained.
// Post-conditions: the Client issues all provider traffic through hc.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(o *clientOptions) {
		if hc == nil {
			return
		}
		o.httpClient = hc
	}
}

// WithPexelsBaseURL overrides the Pexels API base URL.
//
// Pre-conditions: rawURL must be an absolute http or https URL with a host;
// validation happens in NewClient.
// Post-conditions: trailing slashes are removed by validateBaseURL.
func WithPexelsBaseURL(rawURL string) ClientOption {
	return func(o *clientOptions) {
		o.pexelsBaseURL = rawURL
	}
}

// WithPixabayBaseURL overrides the Pixabay API base URL.
//
// Pre-conditions: rawURL must be an absolute http or https URL with a host;
// validation happens in NewClient.
// Post-conditions: trailing slashes are removed by validateBaseURL.
func WithPixabayBaseURL(rawURL string) ClientOption {
	return func(o *clientOptions) {
		o.pixabayBaseURL = rawURL
	}
}

// WithMaxClipBytes sets the accepted upper bound for a single clip.
//
// Pre-conditions: n must be positive; non-positive values are ignored.
// Post-conditions: downloads exceeding the bound fail with ErrClipTooLarge.
func WithMaxClipBytes(n int64) ClientOption {
	return func(o *clientOptions) {
		if n <= 0 {
			return
		}
		o.maxClipBytes = n
	}
}

// WithMaxRetries sets the retry budget for transient provider failures.
//
// Pre-conditions: n must be non-negative; negative values are ignored.
// Post-conditions: at most n additional attempts are made per request.
func WithMaxRetries(n int) ClientOption {
	return func(o *clientOptions) {
		if n < 0 {
			return
		}
		o.maxRetries = n
	}
}

// WithMaxRetryWait caps the wait between retry attempts.
//
// Pre-conditions: d must be positive; non-positive values are ignored.
// Post-conditions: no single retry sleep exceeds d, even when the provider
// advertises a longer Retry-After.
func WithMaxRetryWait(d time.Duration) ClientOption {
	return func(o *clientOptions) {
		if d <= 0 {
			return
		}
		o.maxRetryWait = d
	}
}

// WithSleepFunc overrides the backoff sleep implementation.
//
// Pre-conditions: fn must respect ctx cancellation and return ctx.Err() when
// cancelled; a nil fn is ignored.
// Post-conditions: all waiting in this package routes through fn, enabling
// deterministic tests.
func WithSleepFunc(fn func(ctx context.Context, d time.Duration) error) ClientOption {
	return func(o *clientOptions) {
		if fn == nil {
			return
		}
		o.sleepFn = fn
	}
}

// WithNowFunc overrides the clock used for rate-limit and retry timing.
//
// Pre-conditions: fn must be non-nil and side-effect free.
// Post-conditions: all time readings in this package come from fn.
func WithNowFunc(fn func() time.Time) ClientOption {
	return func(o *clientOptions) {
		if fn == nil {
			return
		}
		o.nowFn = fn
	}
}

// Client performs stock video searches and clip downloads.
//
// Pre-conditions: built only via NewClient; API keys are trimmed and
// non-empty for at least one provider.
// Post-conditions: the zero value is not usable, and a built Client is safe
// for concurrent use. Credentials never appear in errors or String output.
type Client struct {
	pexelsKey      string
	pixabayKey     string
	pexelsBaseURL  string
	pixabayBaseURL string
	httpClient     *http.Client
	maxClipBytes   int64
	maxRetries     int
	maxRetryWait   time.Duration
	sleepFn        func(ctx context.Context, d time.Duration) error
	nowFn          func() time.Time

	rateMu     sync.RWMutex
	rateLimits map[Provider]RateLimitState
}

// NewClient builds a Client from configuration and options.
//
// Pre-conditions: cfg must carry at least one non-empty (after trimming) API
// key; base URLs must be absolute http/https URLs with a host.
// Post-conditions: on success every field is populated and validated, the
// default HTTP client bounds each request to 60s, and errors wrap
// ErrInvalidInput without ever echoing credentials.
func NewClient(cfg config.BRollConfig, opts ...ClientOption) (*Client, error) {
	pexelsKey := strings.TrimSpace(cfg.PexelsAPIKey)
	pixabayKey := strings.TrimSpace(cfg.PixabayAPIKey)
	if pexelsKey == "" && pixabayKey == "" {
		return nil, fmt.Errorf("%w: at least one stock provider API key is required", ErrInvalidInput)
	}

	o := &clientOptions{
		pexelsBaseURL:  DefaultPexelsBaseURL,
		pixabayBaseURL: DefaultPixabayBaseURL,
		maxClipBytes:   DefaultMaxClipBytes,
		maxRetries:     DefaultMaxRetries,
		maxRetryWait:   DefaultMaxRetryWait,
		sleepFn:        defaultSleep,
		nowFn:          time.Now,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(o)
	}

	pexelsBase, err := validateBaseURL(o.pexelsBaseURL, "pexels base url")
	if err != nil {
		return nil, err
	}
	pixabayBase, err := validateBaseURL(o.pixabayBaseURL, "pixabay base url")
	if err != nil {
		return nil, err
	}

	httpClient := o.httpClient
	if httpClient == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.DialContext = (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext
		transport.TLSHandshakeTimeout = 10 * time.Second
		transport.ResponseHeaderTimeout = 20 * time.Second
		transport.IdleConnTimeout = 60 * time.Second
		httpClient = &http.Client{
			Timeout:   60 * time.Second,
			Transport: transport,
		}
	}

	return &Client{
		pexelsKey:      pexelsKey,
		pixabayKey:     pixabayKey,
		pexelsBaseURL:  pexelsBase,
		pixabayBaseURL: pixabayBase,
		httpClient:     httpClient,
		maxClipBytes:   o.maxClipBytes,
		maxRetries:     o.maxRetries,
		maxRetryWait:   o.maxRetryWait,
		sleepFn:        o.sleepFn,
		nowFn:          o.nowFn,
		rateLimits:     make(map[Provider]RateLimitState),
	}, nil
}

// String renders a credential-free status summary of the Client.
//
// Pre-conditions: c must not be the zero value.
// Post-conditions: the returned text reports key presence as booleans only
// and never contains an API key or query string.
func (c *Client) String() string {
	return fmt.Sprintf(
		"broll.Client{pexels=%t,pixabay=%t,pexelsBase=%s,pixabayBase=%s,maxClipBytes=%d,maxRetries=%d,maxRetryWait=%s}",
		c.pexelsKey != "",
		c.pixabayKey != "",
		c.pexelsBaseURL,
		c.pixabayBaseURL,
		c.maxClipBytes,
		c.maxRetries,
		c.maxRetryWait,
	)
}

// RateLimit returns the last observed quota for a provider.
//
// Pre-conditions: provider must be one of the declared Provider constants.
// Post-conditions: ok is true only when a prior response recorded state, and
// the read takes a short-lived read lock.
func (c *Client) RateLimit(provider Provider) (RateLimitState, bool) {
	c.rateMu.RLock()
	defer c.rateMu.RUnlock()
	state, ok := c.rateLimits[provider]
	return state, ok
}

// validateBaseURL normalises a provider base URL.
//
// Pre-conditions: raw must be parseable and name identifies the option in
// error text only.
// Post-conditions: the result is scheme://host with no trailing slash, or an
// error wrapping ErrInvalidInput.
func validateBaseURL(raw string, name string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: %s is empty", ErrInvalidInput, name)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %v", ErrInvalidInput, name, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("%w: %s scheme must be http or https", ErrInvalidInput, name)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%w: %s host is empty", ErrInvalidInput, name)
	}
	return strings.TrimRight(parsed.Scheme+"://"+parsed.Host, "/"), nil
}

// redactURL strips query and credential material from a URL string.
//
// Pre-conditions: raw may be empty or malformed.
// Post-conditions: the result never contains a query, fragment, or userinfo,
// falling back to manual trimming when parsing fails.
func redactURL(raw string) string {
	if raw == "" {
		return raw
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
			return raw[:idx]
		}
		return raw
	}
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.RawFragment = ""
	parsed.User = nil
	return parsed.String()
}

// sanitizeURLError removes secrets from URL errors before surfacing them.
//
// Pre-conditions: err may be nil or a chain containing url.Error values.
// Post-conditions: every *url.Error in the chain keeps its Op and Err but
// carries a redacted URL.
func sanitizeURLError(err error) error {
	if err == nil {
		return nil
	}
	var uErr *url.Error
	if errors.As(err, &uErr) {
		return &url.Error{
			Op:  uErr.Op,
			URL: redactURL(uErr.URL),
			Err: sanitizeURLError(uErr.Err),
		}
	}
	return err
}

// defaultSleep waits for d or until ctx is cancelled.
//
// Pre-conditions: ctx must not be nil.
// Post-conditions: returns nil after d elapsed, or ctx.Err() on cancellation,
// with the timer always stopped before returning.
func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// normalizeOrientation maps user input onto a canonical orientation value.
//
// Pre-conditions: o is case-insensitive free text from a request.
// Post-conditions: returns OrientationPortrait for empty input, one of the
// three orientation constants otherwise, or an error wrapping
// ErrInvalidInput.
func normalizeOrientation(o string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(o)) {
	case "":
		return OrientationPortrait, nil
	case OrientationPortrait:
		return OrientationPortrait, nil
	case OrientationLandscape:
		return OrientationLandscape, nil
	case OrientationSquare:
		return OrientationSquare, nil
	default:
		return "", fmt.Errorf("%w: unknown orientation %q", ErrInvalidInput, o)
	}
}

// isTypedNil reports whether v holds a nil pointer, map, slice, chan, func,
// or interface value.
//
// Pre-conditions: none; v may be an untyped nil.
// Post-conditions: true only for nil-able kinds whose value is nil, so a nil
// pointer inside a non-nil interface is detected.
func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func, reflect.Interface, reflect.UnsafePointer:
		return rv.IsNil()
	default:
		return false
	}
}

// parseRetryAfter converts a Retry-After header into a duration.
//
// Pre-conditions: header is the raw header value (possibly empty) and now is
// the current reference time for HTTP-date values.
// Post-conditions: the returned duration is never negative; an absent or
// unparseable header yields 0.
func parseRetryAfter(header string, now time.Time) time.Duration {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if secs < 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(trimmed); err == nil {
		if delta := when.Sub(now); delta > 0 {
			return delta
		}
		return 0
	}
	return 0
}

// SearchCandidates returns up to count stock video candidates for a query.
//
// Tier 1 queries Pexels when a key is configured; Tier 2 fills any shortfall
// from Pixabay. Candidates are de-duplicated by (Provider, ExternalID) and
// ordered by provider tier, preserving each provider's result order.
//
// Pre-conditions: ctx must not be nil, query must contain a non-space
// character, count must be >= 1, and orientation must normalise to one of the
// orientation constants. At least one provider API key must be configured.
// Post-conditions: on success returns between 1 and count candidates with no
// duplicate (Provider, ExternalID) pairs and a nil error. When nothing can be
// collected, the returned error wraps ErrRateLimited when every attempted
// provider was rate limited, ErrProviderUnavailable or ErrRateLimited when a
// provider failed, or ErrNoCandidates when providers succeeded but matched
// nothing. Credentials never appear in the error text.
func (c *Client) SearchCandidates(ctx context.Context, query, orientation string, count int) ([]VideoCandidate, error) {
	if isTypedNil(ctx) {
		return nil, fmt.Errorf("%w: ctx is nil", ErrInvalidInput)
	}
	trimmedQuery := strings.TrimSpace(query)
	if trimmedQuery == "" {
		return nil, fmt.Errorf("%w: query is empty", ErrInvalidInput)
	}
	if count < 1 {
		return nil, fmt.Errorf("%w: count must be >= 1, got %d", ErrInvalidInput, count)
	}
	normalized, err := normalizeOrientation(orientation)
	if err != nil {
		return nil, err
	}

	var collected []VideoCandidate
	var failures []error
	attempted := 0
	rateLimited := 0

	record := func(items []VideoCandidate, err error) {
		attempted++
		if err != nil {
			failures = append(failures, err)
			if errors.Is(err, ErrRateLimited) {
				rateLimited++
			}
			return
		}
		collected = append(collected, items...)
	}

	if c.pexelsKey != "" {
		perPage := clamp(count*2, 1, 80)
		items, searchErr := c.searchPexels(ctx, trimmedQuery, normalized, perPage)
		record(items, searchErr)
	}

	if len(collected) < count && c.pixabayKey != "" {
		needed := count - len(collected)
		perPage := clamp(needed*2, 3, 200)
		items, searchErr := c.searchPixabay(ctx, trimmedQuery, normalized, perPage)
		record(items, searchErr)
	}

	collected = dedupeCandidates(collected)
	if len(collected) > 0 {
		if len(collected) > count {
			collected = collected[:count]
		}
		return collected, nil
	}

	if attempted == 0 {
		return nil, fmt.Errorf("%w: no stock provider API key configured", ErrProviderUnavailable)
	}
	if rateLimited == attempted {
		return nil, fmt.Errorf("%w: all %d attempted provider(s) rate limited", ErrRateLimited, attempted)
	}
	if len(failures) > 0 {
		for _, failure := range failures {
			if !errors.Is(failure, ErrRateLimited) {
				return nil, failure
			}
		}
		return nil, failures[0]
	}
	return nil, fmt.Errorf("%w: %q matched no usable stock videos", ErrNoCandidates, trimmedQuery)
}

// doWithRetry executes a provider request with bounded exponential backoff.
//
// Pre-conditions: ctx must not be nil, buildReq must be non-nil and reusable
// across attempts, and c must be built by NewClient.
// Post-conditions: at most maxRetries+1 attempts are issued; every response
// updates rate-limit bookkeeping; the returned response is 2xx with an open
// body owned by the caller. Retryable failures return errors wrapping
// ErrRateLimited or ErrProviderUnavailable, and cancellation returns ctx.Err().
func (c *Client) doWithRetry(ctx context.Context, provider Provider, buildReq func() (*http.Request, error)) (*http.Response, error) {
	if isTypedNil(ctx) {
		return nil, fmt.Errorf("%w: ctx is nil", ErrInvalidInput)
	}
	if buildReq == nil {
		return nil, fmt.Errorf("%w: request builder is nil", ErrInvalidInput)
	}
	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	sleepFn := c.sleepFn
	if sleepFn == nil {
		sleepFn = defaultSleep
	}
	nowFn := c.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := buildReq()
		if err != nil {
			return nil, fmt.Errorf("%w: build %s request: %v", ErrInvalidInput, provider, sanitizeURLError(err))
		}
		if isTypedNil(req) {
			return nil, fmt.Errorf("%w: %s request is nil", ErrInvalidInput, provider)
		}
		if req.Context() == nil {
			req = req.WithContext(ctx)
		}

		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			lastErr = fmt.Errorf("%w: %s request failed: %v", ErrProviderUnavailable, provider, sanitizeURLError(doErr))
			continue
		}

		c.recordRateLimit(provider, resp.Header)

		if retryableStatus(resp.StatusCode) {
			status := resp.StatusCode
			_ = resp.Body.Close()
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), nowFn())
			if status == http.StatusTooManyRequests && retryAfter > c.maxRetryWait {
				return nil, fmt.Errorf("%w: %s rate limited (retry-after %s exceeds max %s)", ErrRateLimited, provider, retryAfter, c.maxRetryWait)
			}
			if attempt == c.maxRetries {
				if status == http.StatusTooManyRequests {
					return nil, fmt.Errorf("%w: %s rate limited after %d attempts", ErrRateLimited, provider, attempt+1)
				}
				return nil, fmt.Errorf("%w: %s returned HTTP %d after %d attempts", ErrProviderUnavailable, provider, status, attempt+1)
			}
			baseBackoff := (100 * time.Millisecond) << attempt
			wait := max(retryAfter, baseBackoff)
			wait = min(wait, c.maxRetryWait)
			if err := sleepFn(ctx, wait); err != nil {
				return nil, err
			}
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			status := resp.StatusCode
			_ = resp.Body.Close()
			return nil, fmt.Errorf("%w: %s returned HTTP %d for %s", ErrProviderUnavailable, provider, status, redactURL(req.URL.String()))
		}
		return resp, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("%w: %s request did not complete", ErrProviderUnavailable, provider)
	}
	return nil, lastErr
}

// retryableStatus reports whether a status code warrants a retry.
//
// Pre-conditions: none.
// Post-conditions: true only for 429, 502, 503, and 504.
func retryableStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// recordRateLimit stores quota headers observed on a provider response.
//
// Pre-conditions: provider is a declared Provider; header may be nil. Pexels
// advertises an absolute Unix-epoch reset, Pixabay a relative seconds count.
// Post-conditions: a subsequent RateLimit(provider) returns the recorded state
// when at least one quota header was present; the map write holds rateMu.
func (c *Client) recordRateLimit(provider Provider, header http.Header) {
	if isTypedNil(header) {
		return
	}
	nowFn := c.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	limit, _ := headerInt(header, "X-Ratelimit-Limit")
	remaining, _ := headerInt(header, "X-Ratelimit-Remaining")

	var resetAt time.Time
	if raw, ok := headerInt(header, "X-Ratelimit-Reset"); ok {
		switch provider {
		case ProviderPixabay:
			resetAt = nowFn().Add(time.Duration(raw) * time.Second)
		default:
			if raw > 0 {
				resetAt = time.Unix(int64(raw), 0).UTC()
			}
		}
	}

	if limit == 0 && remaining == 0 && resetAt.IsZero() {
		return
	}

	c.rateMu.Lock()
	defer c.rateMu.Unlock()
	if c.rateLimits == nil {
		c.rateLimits = make(map[Provider]RateLimitState)
	}
	c.rateLimits[provider] = RateLimitState{Limit: limit, Remaining: remaining, ResetAt: resetAt}
}

// headerInt reads an integer header value.
//
// Pre-conditions: header must not be nil; lookup is case-insensitive.
// Post-conditions: ok is true only when the header exists and parses as an
// integer.
func headerInt(header http.Header, key string) (int, bool) {
	raw := strings.TrimSpace(header.Get(key))
	if raw == "" {
		return 0, false
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}
	return value, true
}

// clamp constrains v to the inclusive [lo, hi] range.
//
// Pre-conditions: lo must be <= hi.
// Post-conditions: the result always satisfies lo <= result <= hi.
func clamp(v, lo, hi int) int {
	if lo > hi {
		lo, hi = hi, lo
	}
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// dedupeCandidates removes repeated (Provider, ExternalID) pairs.
//
// Pre-conditions: none; items may be empty or nil.
// Post-conditions: the first occurrence of each pair is kept and the relative
// order of the remaining candidates is unchanged.
func dedupeCandidates(items []VideoCandidate) []VideoCandidate {
	if len(items) < 2 {
		return items
	}
	seen := make(map[[2]string]struct{}, len(items))
	out := make([]VideoCandidate, 0, len(items))
	for _, item := range items {
		key := [2]string{string(item.Provider), item.ExternalID}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, item)
	}
	return out
}

// matchesOrientation reports whether a rendition honours the requested shape.
//
// Pre-conditions: orientation is a normalised orientation constant.
// Post-conditions: true for portrait when height > width, for landscape when
// width > height, and for square when width == height.
func matchesOrientation(width, height int, orientation string) bool {
	switch orientation {
	case OrientationPortrait:
		return height > width
	case OrientationLandscape:
		return width > height
	default:
		return width == height
	}
}

// meetsFullHD reports whether a rendition reaches the Full HD target for the
// requested orientation.
//
// Pre-conditions: orientation is a normalised orientation constant.
// Post-conditions: true when the dominant axis meets or exceeds the documented
// Full HD threshold for that orientation.
func meetsFullHD(width, height int, orientation string) bool {
	switch orientation {
	case OrientationPortrait:
		return height >= 1920
	case OrientationLandscape:
		return width >= 1920
	default:
		return width >= 1080
	}
}

// orientationTarget returns the ideal rendition size for an orientation.
//
// Pre-conditions: orientation is a normalised orientation constant.
// Post-conditions: returns 1080x1920 for portrait, 1920x1080 for landscape,
// and 1080x1080 for square.
func orientationTarget(orientation string) (int, int) {
	switch orientation {
	case OrientationPortrait:
		return 1080, 1920
	case OrientationLandscape:
		return 1920, 1080
	default:
		return 1080, 1080
	}
}

// manhattanDistance measures how far a rendition is from the orientation
// target.
//
// Pre-conditions: orientation is a normalised orientation constant.
// Post-conditions: the result is non-negative and zero only for an exact
// target match.
func manhattanDistance(width, height int, orientation string) int {
	targetW, targetH := orientationTarget(orientation)
	diffW := width - targetW
	if diffW < 0 {
		diffW = -diffW
	}
	diffH := height - targetH
	if diffH < 0 {
		diffH = -diffH
	}
	return diffW + diffH
}

// pexelsVideoFile is one rendition offered by the Pexels API.
//
// Pre-conditions: decoded from a Pexels search payload.
// Post-conditions: Link is usable only when FileType names an mp4 container.
type pexelsVideoFile struct {
	ID       int64  `json:"id"`
	Quality  string `json:"quality"`
	FileType string `json:"file_type"`
	Width    int    `json:"width"`
	Height   int    `json:"height"`
	Link     string `json:"link"`
}

// pexelsSearchResponse is the Pexels video search payload.
//
// Pre-conditions: decoded from a Pexels search response body.
// Post-conditions: unpopulated fields keep their zero values.
type pexelsSearchResponse struct {
	Videos []struct {
		ID         int64             `json:"id"`
		URL        string            `json:"url"`
		Width      int               `json:"width"`
		Height     int               `json:"height"`
		Duration   int               `json:"duration"`
		VideoFiles []pexelsVideoFile `json:"video_files"`
	} `json:"videos"`
}

// pexelsRenditionScore caches the comparison keys for one mp4 rendition.
//
// Pre-conditions: file is a usable mp4 rendition with a non-empty link.
// Post-conditions: the fields fully determine rendition preference order.
type pexelsRenditionScore struct {
	file     pexelsVideoFile
	matches  bool
	fullHD   bool
	distance int
}

// searchPexels queries the Pexels video search endpoint.
//
// Pre-conditions: c.pexelsKey is non-empty, ctx is live, query is trimmed and
// non-empty, orientation is normalised, perPage is >= 1.
// Post-conditions: on success returns one candidate per video that offers a
// usable mp4 rendition, with FileType video/mp4 and errors wrapping the
// package sentinels otherwise.
func (c *Client) searchPexels(ctx context.Context, query, orientation string, perPage int) ([]VideoCandidate, error) {
	endpoint := c.pexelsBaseURL + "/videos/search"
	params := url.Values{}
	params.Set("query", query)
	params.Set("orientation", orientation)
	params.Set("size", "medium")
	params.Set("per_page", strconv.Itoa(perPage))

	buildReq := func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+params.Encode(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Authorization", c.pexelsKey)
		return req, nil
	}

	resp, err := c.doWithRetry(ctx, ProviderPexels, buildReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	var payload pexelsSearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("%w: decode pexels search response: %v", ErrProviderUnavailable, err)
	}

	out := make([]VideoCandidate, 0, len(payload.Videos))
	for _, video := range payload.Videos {
		best, ok := selectPexelsRendition(video.VideoFiles, orientation)
		if !ok {
			continue
		}
		out = append(out, VideoCandidate{
			Provider:    ProviderPexels,
			ExternalID:  strconv.FormatInt(video.ID, 10),
			DownloadURL: best.Link,
			PageURL:     video.URL,
			Width:       best.Width,
			Height:      best.Height,
			DurationSec: video.Duration,
			FileType:    ContentTypeMP4,
			Portrait:    best.Height > best.Width,
		})
	}
	return out, nil
}

// selectPexelsRendition picks the best mp4 rendition for an orientation.
//
// Pre-conditions: orientation is a normalised orientation constant; files may
// be empty or contain non-mp4 entries.
// Post-conditions: ok is true only when a video/mp4 file with a non-empty
// link exists; the choice prefers orientation match, then Full HD, then the
// closest Manhattan distance, then a larger height, then a lower id.
func selectPexelsRendition(files []pexelsVideoFile, orientation string) (pexelsVideoFile, bool) {
	var best pexelsRenditionScore
	found := false
	for _, file := range files {
		if !strings.EqualFold(file.FileType, ContentTypeMP4) {
			continue
		}
		if strings.TrimSpace(file.Link) == "" {
			continue
		}
		candidate := pexelsRenditionScore{
			file:     file,
			matches:  matchesOrientation(file.Width, file.Height, orientation),
			fullHD:   meetsFullHD(file.Width, file.Height, orientation),
			distance: manhattanDistance(file.Width, file.Height, orientation),
		}
		if !found || betterPexelsRendition(candidate, best) {
			best = candidate
			found = true
		}
	}
	return best.file, found
}

// betterPexelsRendition reports whether a outranks b.
//
// Pre-conditions: both scores describe usable mp4 renditions.
// Post-conditions: the comparison is a strict weak ordering: orientation
// match, Full HD, smaller distance, larger height, lower id.
func betterPexelsRendition(a, b pexelsRenditionScore) bool {
	if a.matches != b.matches {
		return a.matches
	}
	if a.fullHD != b.fullHD {
		return a.fullHD
	}
	if a.distance != b.distance {
		return a.distance < b.distance
	}
	if a.file.Height != b.file.Height {
		return a.file.Height > b.file.Height
	}
	return a.file.ID < b.file.ID
}

// pixabayVariant is one rendition offered by the Pixabay API.
//
// Pre-conditions: decoded from a Pixabay search payload.
// Post-conditions: an empty URL marks the variant as unavailable.
type pixabayVariant struct {
	URL    string `json:"url"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	Size   int64  `json:"size"`
}

// pixabayVideoVariants groups the four Pixabay rendition tiers.
//
// Pre-conditions: decoded from a Pixabay search payload.
// Post-conditions: tier order is large, medium, small, tiny.
type pixabayVideoVariants struct {
	Large  pixabayVariant `json:"large"`
	Medium pixabayVariant `json:"medium"`
	Small  pixabayVariant `json:"small"`
	Tiny   pixabayVariant `json:"tiny"`
}

// pixabaySearchResponse is the Pixabay video search payload.
//
// Pre-conditions: decoded from a Pixabay search response body.
// Post-conditions: unpopulated fields keep their zero values.
type pixabaySearchResponse struct {
	Hits []struct {
		ID       int64                `json:"id"`
		PageURL  string               `json:"pageURL"`
		Duration int                  `json:"duration"`
		Videos   pixabayVideoVariants `json:"videos"`
	} `json:"hits"`
}

// searchPixabay queries the Pixabay video search endpoint.
//
// Pre-conditions: c.pixabayKey is non-empty, ctx is live, query is trimmed and
// non-empty, orientation is normalised, perPage is >= 1.
// Post-conditions: on success returns one candidate per hit that exposes a
// non-empty rendition, with FileType video/mp4 and errors wrapping the package
// sentinels otherwise.
func (c *Client) searchPixabay(ctx context.Context, query, orientation string, perPage int) ([]VideoCandidate, error) {
	endpoint := c.pixabayBaseURL + "/api/videos/"
	params := url.Values{}
	params.Set("key", c.pixabayKey)
	params.Set("q", query)
	params.Set("per_page", strconv.Itoa(perPage))
	params.Set("min_height", "1080")

	buildReq := func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+params.Encode(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		return req, nil
	}

	resp, err := c.doWithRetry(ctx, ProviderPixabay, buildReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	var payload pixabaySearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("%w: decode pixabay search response: %v", ErrProviderUnavailable, err)
	}

	out := make([]VideoCandidate, 0, len(payload.Hits))
	for _, hit := range payload.Hits {
		best, ok := selectPixabayVariant(hit.Videos, orientation)
		if !ok {
			continue
		}
		out = append(out, VideoCandidate{
			Provider:    ProviderPixabay,
			ExternalID:  strconv.FormatInt(hit.ID, 10),
			DownloadURL: best.URL,
			PageURL:     hit.PageURL,
			Width:       best.Width,
			Height:      best.Height,
			DurationSec: hit.Duration,
			FileType:    ContentTypeMP4,
			Portrait:    best.Height > best.Width,
		})
	}
	return out, nil
}

// selectPixabayVariant chooses the preferred non-empty Pixabay rendition.
//
// Pre-conditions: orientation is a normalised orientation constant.
// Post-conditions: ok is true only when at least one variant carries a
// non-empty URL; preference is orientation match, then Full HD, then the
// large, medium, small, tiny tier order.
func selectPixabayVariant(variants pixabayVideoVariants, orientation string) (pixabayVariant, bool) {
	ordered := []pixabayVariant{variants.Large, variants.Medium, variants.Small, variants.Tiny}

	var best pixabayVariant
	bestMatch := false
	bestFullHD := false
	found := false
	for _, variant := range ordered {
		if strings.TrimSpace(variant.URL) == "" {
			continue
		}
		match := matchesOrientation(variant.Width, variant.Height, orientation)
		fullHD := variantIsFullHD(variant.Width, variant.Height, orientation)
		if !found {
			best, bestMatch, bestFullHD, found = variant, match, fullHD, true
			continue
		}
		if match != bestMatch {
			if match {
				best, bestMatch, bestFullHD = variant, match, fullHD
			}
			continue
		}
		if fullHD != bestFullHD && fullHD {
			best, bestMatch, bestFullHD = variant, match, fullHD
		}
	}
	return best, found
}

// variantIsFullHD reports whether a Pixabay rendition reaches the Full HD bar.
//
// Pre-conditions: orientation is a normalised orientation constant.
// Post-conditions: true when height >= 1080, or for landscape and square also
// when width >= 1080.
func variantIsFullHD(width, height int, orientation string) bool {
	if height >= 1080 {
		return true
	}
	if orientation == OrientationPortrait {
		return false
	}
	return width >= 1080
}

// metadataInt reads an optional integer entry from object metadata.
//
// Pre-conditions: meta may be nil; key names the lowercase metadata entry.
// Post-conditions: returns the parsed value, or 0 when the entry is absent,
// blank, or unparseable.
func metadataInt(meta map[string]string, key string) int {
	if meta == nil {
		return 0
	}
	raw := strings.TrimSpace(meta[key])
	if raw == "" {
		return 0
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return value
}

// metadataBool reads an optional boolean entry from object metadata.
//
// Pre-conditions: meta may be nil; key names the lowercase metadata entry.
// Post-conditions: returns the parsed value, or false when the entry is absent,
// blank, or unparseable.
func metadataBool(meta map[string]string, key string) bool {
	if meta == nil {
		return false
	}
	raw := strings.TrimSpace(meta[key])
	if raw == "" {
		return false
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false
	}
	return value
}

// candidateMetadata renders a candidate into the lowercase metadata map stored
// alongside its clip.
//
// Pre-conditions: cand describes a provider result with a usable DownloadURL.
// Post-conditions: the map always carries provider, external_id, width, height,
// duration_sec and portrait entries and never contains credentials.
func candidateMetadata(cand VideoCandidate) map[string]string {
	return map[string]string{
		"provider":     string(cand.Provider),
		"external_id":  cand.ExternalID,
		"width":        strconv.Itoa(cand.Width),
		"height":       strconv.Itoa(cand.Height),
		"duration_sec": strconv.Itoa(cand.DurationSec),
		"portrait":     strconv.FormatBool(cand.Portrait),
	}
}

// DownloadClip fetches the raw bytes for a single stock clip.
//
// Pre-conditions: ctx must not be nil and downloadURL must be a non-empty http
// or https URL with a host; c must be built by NewClient.
// Post-conditions: on success returns between 1 and maxClipBytes bytes plus the
// response Content-Type (ContentTypeMP4 when the header is blank) and a nil
// error. The response body is always closed. Failures wrap ErrInvalidInput for
// bad input, ErrRateLimited for HTTP 429, ErrClipTooLarge for oversized bodies,
// and ErrProviderUnavailable for transport, status, read, or empty-body faults.
// URLs in errors are redacted and never carry credentials.
func (c *Client) DownloadClip(ctx context.Context, downloadURL string) ([]byte, string, error) {
	if isTypedNil(ctx) {
		return nil, "", fmt.Errorf("%w: ctx is nil", ErrInvalidInput)
	}
	trimmedURL := strings.TrimSpace(downloadURL)
	parsed, err := url.Parse(trimmedURL)
	if err != nil {
		return nil, "", fmt.Errorf("%w: parse download url: %v", ErrInvalidInput, sanitizeURLError(err))
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, "", fmt.Errorf("%w: download url scheme must be http or https", ErrInvalidInput)
	}
	if parsed.Host == "" {
		return nil, "", fmt.Errorf("%w: download url host is empty", ErrInvalidInput)
	}

	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, trimmedURL, nil)
	if err != nil {
		return nil, "", fmt.Errorf("%w: build download request: %v", ErrInvalidInput, sanitizeURLError(err))
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("%w: download %s: %v", ErrProviderUnavailable, redactURL(trimmedURL), sanitizeURLError(err))
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, "", fmt.Errorf("%w: download %s returned HTTP 429", ErrRateLimited, redactURL(trimmedURL))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("%w: download %s returned HTTP %d", ErrProviderUnavailable, redactURL(trimmedURL), resp.StatusCode)
	}

	data, readErr := io.ReadAll(io.LimitReader(resp.Body, c.maxClipBytes+1))
	if readErr != nil {
		return nil, "", fmt.Errorf("%w: read download %s: %v", ErrProviderUnavailable, redactURL(trimmedURL), readErr)
	}
	if int64(len(data)) > c.maxClipBytes {
		return nil, "", fmt.Errorf("%w: %s exceeded %d bytes", ErrClipTooLarge, redactURL(trimmedURL), c.maxClipBytes)
	}
	if len(data) == 0 {
		return nil, "", fmt.Errorf("%w: empty response body from %s", ErrProviderUnavailable, redactURL(trimmedURL))
	}

	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = ContentTypeMP4
	}
	return data, contentType, nil
}

// FetchSceneCandidates fills a scene's stock candidate slots.
//
// Existing objects are reused when req.SkipExisting is set, otherwise every
// slot is (re)downloaded. Provider results come from SearchCandidates with a
// small over-fetch, filtered by req.MinDuration, and each accepted clip is
// stored under its StockCandidateKey with lowercase descriptive metadata.
//
// Pre-conditions: ctx must not be nil, store must be non-nil,
// req.SceneNumber must be >= 1, req.Query must contain a non-space character,
// req.MinDuration must be >= 0, req.Orientation must normalise, and req.Count
// must be 0 (default) or within [1, DefaultMaxCandidatesPerScene].
// Post-conditions: returns between 1 and count StoredCandidate records ordered by
// CandidateIndex ascending, each carrying the persisted S3Key, SHA256 and size,
// with ReusedExisting true only for HeadObject-confirmed objects. When nothing
// could be stored or reused the error is the last underlying failure, or
// ErrNoCandidates, and input violations wrap ErrInvalidInput. A PutObject
// failure aborts immediately and returns that error.
func (c *Client) FetchSceneCandidates(ctx context.Context, store ObjectStore, req SceneFetchRequest) ([]StoredCandidate, error) {
	if isTypedNil(ctx) {
		return nil, fmt.Errorf("%w: ctx is nil", ErrInvalidInput)
	}
	if isTypedNil(store) {
		return nil, fmt.Errorf("%w: object store is nil", ErrInvalidInput)
	}
	if req.SceneNumber < 1 {
		return nil, fmt.Errorf("%w: scene number must be >= 1, got %d", ErrInvalidInput, req.SceneNumber)
	}
	trimmedQuery := strings.TrimSpace(req.Query)
	if trimmedQuery == "" {
		return nil, fmt.Errorf("%w: query is empty", ErrInvalidInput)
	}
	if req.MinDuration < 0 {
		return nil, fmt.Errorf("%w: min duration must be >= 0, got %d", ErrInvalidInput, req.MinDuration)
	}
	orientation, err := normalizeOrientation(req.Orientation)
	if err != nil {
		return nil, err
	}

	count := req.Count
	if count == 0 {
		count = DefaultMaxCandidatesPerScene
	}
	if count < 0 || count > DefaultMaxCandidatesPerScene {
		return nil, fmt.Errorf("%w: count must be within [1, %d], got %d", ErrInvalidInput, DefaultMaxCandidatesPerScene, count)
	}

	keys := make([]string, count)
	for slot := 1; slot <= count; slot++ {
		key, keyErr := s3store.StockCandidateKey(req.WorkflowID, req.SceneNumber, slot)
		if keyErr != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidInput, keyErr)
		}
		keys[slot-1] = key
	}

	var stored []StoredCandidate
	var missingSlots []int

	if req.SkipExisting {
		for slot := 1; slot <= count; slot++ {
			key := keys[slot-1]
			meta, headErr := store.HeadObject(ctx, key)
			if headErr == nil && meta.Size > 0 {
				stored = append(stored, StoredCandidate{
					SceneNumber:    req.SceneNumber,
					CandidateIndex: slot,
					S3Key:          key,
					SHA256:         meta.SHA256,
					SizeBytes:      meta.Size,
					Provider:       Provider(meta.Metadata["provider"]),
					ExternalID:     meta.Metadata["external_id"],
					Width:          metadataInt(meta.Metadata, "width"),
					Height:         metadataInt(meta.Metadata, "height"),
					DurationSec:    metadataInt(meta.Metadata, "duration_sec"),
					Portrait:       metadataBool(meta.Metadata, "portrait"),
					ReusedExisting: true,
				})
				continue
			}
			if headErr != nil && !errors.Is(headErr, s3store.ErrNotFound) {
				return nil, headErr
			}
			missingSlots = append(missingSlots, slot)
		}
	} else {
		missingSlots = make([]int, 0, count)
		for slot := 1; slot <= count; slot++ {
			missingSlots = append(missingSlots, slot)
		}
	}

	var lastErr error

	if len(missingSlots) > 0 {
		candidates, searchErr := c.SearchCandidates(ctx, trimmedQuery, orientation, len(missingSlots)+2)
		if searchErr != nil {
			lastErr = searchErr
		}
		filtered := make([]VideoCandidate, 0, len(candidates))
		for _, cand := range candidates {
			if req.MinDuration > 0 && cand.DurationSec > 0 && cand.DurationSec < req.MinDuration {
				continue
			}
			filtered = append(filtered, cand)
		}

		for _, cand := range filtered {
			if len(missingSlots) == 0 {
				break
			}
			data, _, dlErr := c.DownloadClip(ctx, cand.DownloadURL)
			if dlErr != nil {
				lastErr = dlErr
				continue
			}
			slot := missingSlots[0]
			key := keys[slot-1]

			putRes, putErr := store.PutObject(ctx, key, bytes.NewReader(data), ContentTypeMP4, candidateMetadata(cand))
			if putErr != nil {
				return nil, putErr
			}

			sha := ""
			size := int64(len(data))
			if putRes != nil {
				if putRes.SHA256 != "" {
					sha = putRes.SHA256
				}
				if putRes.Size > 0 {
					size = putRes.Size
				}
			}
			if sha == "" {
				sum := sha256.Sum256(data)
				sha = hex.EncodeToString(sum[:])
			}

			stored = append(stored, StoredCandidate{
				SceneNumber:    req.SceneNumber,
				CandidateIndex: slot,
				S3Key:          key,
				SHA256:         sha,
				SizeBytes:      size,
				Provider:       cand.Provider,
				ExternalID:     cand.ExternalID,
				Width:          cand.Width,
				Height:         cand.Height,
				DurationSec:    cand.DurationSec,
				Portrait:       cand.Portrait,
				ReusedExisting: false,
			})
			missingSlots = missingSlots[1:]
		}
	}

	if len(stored) == 0 {
		if lastErr != nil {
			return nil, lastErr
		}
		return nil, ErrNoCandidates
	}

	sort.Slice(stored, func(i, j int) bool {
		return stored[i].CandidateIndex < stored[j].CandidateIndex
	})
	return stored, nil
}
