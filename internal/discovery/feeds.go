// Package discovery implements 7-niche topic discovery for the YouTube factory
// pipelines. It fetches candidate topics from public upstream sources (RSS 2.0,
// Atom 1.0 and JSON REST endpoints), normalizes them into RawCandidate values
// and, together with dedup.go, persists deduplicated topics into PostgreSQL.
//
// Only the Go standard library (plus internal/db from dedup.go) is permitted.
// All exported symbols follow Design by Contract: each carries explicit
// Pre-conditions and Post-conditions. Source secrets (CongressAPIKey,
// NASAAPIKey) never appear in errors, logs or formatted output.
package discovery

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// Section 3.1 Constants
// ---------------------------------------------------------------------------

// Discovery tuning constants.
//
// Pre-conditions: none (compile-time constants).
// Post-conditions: values are immutable and safe for concurrent use.
const (
	// DefaultUserAgent is sent as the User-Agent header on every request.
	DefaultUserAgent = "HeadlessYouTubeFactory/1.0 (+https://github.com/paulojauregui)"
	// DefaultFetchLimit is the generic per-niche candidate cap.
	DefaultFetchLimit = 6
	// DefaultHistoryFetchLimit is the cap for the history niche.
	DefaultHistoryFetchLimit = 8
	// DefaultTrueCrimeFetchLimit is the cap for the true-crime niche.
	DefaultTrueCrimeFetchLimit = 5
	// DefaultMaxSummaryRunes bounds every Summary to a rune count.
	DefaultMaxSummaryRunes = 500
	// DefaultMaxBodyBytes bounds the number of bytes read from any response.
	DefaultMaxBodyBytes int64 = 4 << 20
	// DefaultHTTPTimeout is the default *http.Client timeout.
	DefaultHTTPTimeout = 15 * time.Second
	// DefaultNASAAPIKey is used when FetcherConfig.NASAAPIKey is blank.
	DefaultNASAAPIKey = "DEMO_KEY"
)

// Sentinel errors for the discovery package. Callers test with errors.Is.
//
// Pre-conditions: none (package level sentinels).
// Post-conditions: never mutated after initialization; messages contain no
// secrets and no upstream query parameters.
var (
	// ErrInvalidNiche signals a Niche outside the 7 supported values.
	ErrInvalidNiche = errors.New("discovery: unsupported niche")
	// ErrInvalidInput signals a caller contract violation (nil receiver, negative limit, ...).
	ErrInvalidInput = errors.New("discovery: invalid input")
	// ErrInvalidURL signals a malformed or unsupported URL.
	ErrInvalidURL = errors.New("discovery: invalid source url")
	// ErrFeedUnavailable signals a non-2xx upstream HTTP status or transport error.
	ErrFeedUnavailable = errors.New("discovery: upstream feed unavailable")
	// ErrFeedDecode signals malformed or unrecognized feed payloads.
	ErrFeedDecode = errors.New("discovery: failed to decode feed payload")
	// ErrFeedPayloadTooLarge signals a body larger than FetcherConfig.MaxBodyBytes.
	ErrFeedPayloadTooLarge = errors.New("discovery: feed payload exceeds size limit")
	// ErrNoTopicsFound signals that no topic is available for a channel.
	ErrNoTopicsFound = errors.New("discovery: no topics found")
)

// ---------------------------------------------------------------------------
// Section 3.2 Niche enum
// ---------------------------------------------------------------------------

// Niche enumerates the 7 content verticals declared in config/channels.yaml.
//
// Pre-conditions: constructed only from the declared constants below or from
// strings validated with Valid.
// Post-conditions: values are immutable, comparable and safe for concurrent use.
type Niche string

// Supported niches.
//
// Pre-conditions: none (compile-time constants).
// Post-conditions: AllNiches returns exactly these values in this order.
const (
	NicheHistory      Niche = "history"
	NicheTechNews     Niche = "tech-news"
	NicheStockMarket  Niche = "stock-market"
	NicheCelebrity    Niche = "celebrity"
	NichePoliticsLaws Niche = "politics-laws"
	NicheScience      Niche = "science"
	NicheTrueCrime    Niche = "true-crime"
)

// allNiches is the deterministic ordering used by AllNiches. It is never
// returned directly so that callers cannot mutate package state.
var allNiches = []Niche{
	NicheHistory,
	NicheTechNews,
	NicheStockMarket,
	NicheCelebrity,
	NichePoliticsLaws,
	NicheScience,
	NicheTrueCrime,
}

// AllNiches returns a fresh slice copy of the 7 supported niches.
//
// Pre-conditions: none.
// Post-conditions: length is exactly 7 in the order history, tech-news,
// stock-market, celebrity, politics-laws, science, true-crime; mutating the
// returned slice never affects package state.
func AllNiches() []Niche {
	out := make([]Niche, len(allNiches))
	copy(out, allNiches)
	return out
}

// Valid reports whether n is one of the 7 declared niches.
//
// Pre-conditions: none.
// Post-conditions: true if and only if n equals a declared Niche constant.
func (n Niche) Valid() bool {
	switch n {
	case NicheHistory, NicheTechNews, NicheStockMarket, NicheCelebrity,
		NichePoliticsLaws, NicheScience, NicheTrueCrime:
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Section 3.3 Domain & configuration types
// ---------------------------------------------------------------------------

// RawCandidate is a single un-deduplicated topic discovered from an upstream source.
//
// Pre-conditions: produced by Fetcher adapters; Niche must be Valid and Title
// non-blank before ranking.
// Post-conditions: value type, immutable once handed to callers; Summary is
// already HTML-stripped, entity-decoded, whitespace-collapsed and rune-truncated.
type RawCandidate struct {
	Niche         Niche     `json:"niche"`
	Title         string    `json:"title"`
	Summary       string    `json:"summary"`
	SourceURL     string    `json:"source_url"`
	SourceName    string    `json:"source_name"`
	Upvotes       int       `json:"upvotes"`
	Comments      int       `json:"comments"`
	HasEngagement bool      `json:"has_engagement"`
	PublishedAt   time.Time `json:"published_at"`
}

// Endpoints holds every upstream base URL used by the fetcher. Blank fields
// (except TrueCrimeFallbackRSSURL) fall back to DefaultEndpoints.
//
// Pre-conditions: non-empty fields must parse as http or https URLs with a
// non-empty host; validated by NewFetcher.
// Post-conditions: copied by value into Fetcher, so later caller mutation of a
// locally built Endpoints cannot affect a constructed Fetcher.
type Endpoints struct {
	WikipediaBaseURL         string // default: "https://en.wikipedia.org"
	HackerNewsBaseURL        string // default: "https://hacker-news.firebaseio.com"
	HackerNewsItemWebBaseURL string // default: "https://news.ycombinator.com"
	TechCrunchRSSURL         string // default: "https://techcrunch.com/feed/"
	RedditBaseURL            string // default: "https://www.reddit.com"
	YahooFinanceRSSURL       string // default: "https://finance.yahoo.com/news/rssindex"
	TMZRSSURL                string // default: "https://www.tmz.com/rss.xml"
	GoogleTrendsRSSURL       string // default: "https://trends.google.com/trending/rss?geo=US"
	CongressBaseURL          string // default: "https://api.congress.gov"
	GovInfoBillsRSSURL       string // default: "https://www.govinfo.gov/rss/bills.xml"
	NASABaseURL              string // default: "https://api.nasa.gov"
	ArXivAtomURL             string // default: "https://export.arxiv.org/api/query?search_query=cat:cs.AI+OR+cat:physics.pop-ph&sortBy=submittedDate&sortOrder=descending&max_results=5"
	CourtListenerBaseURL     string // default: "https://www.courtlistener.com"
	TrueCrimeFallbackRSSURL  string // default: "" (optional fallback RSS when set)
}

// DefaultEndpoints returns a fresh Endpoints populated with the production URLs.
//
// Pre-conditions: none.
// Post-conditions: every field is set except TrueCrimeFallbackRSSURL, which is
// intentionally empty because the true-crime fallback is optional.
func DefaultEndpoints() Endpoints {
	return Endpoints{
		WikipediaBaseURL:         "https://en.wikipedia.org",
		HackerNewsBaseURL:        "https://hacker-news.firebaseio.com",
		HackerNewsItemWebBaseURL: "https://news.ycombinator.com",
		TechCrunchRSSURL:         "https://techcrunch.com/feed/",
		RedditBaseURL:            "https://www.reddit.com",
		YahooFinanceRSSURL:       "https://finance.yahoo.com/news/rssindex",
		TMZRSSURL:                "https://www.tmz.com/rss.xml",
		GoogleTrendsRSSURL:       "https://trends.google.com/trending/rss?geo=US",
		CongressBaseURL:          "https://api.congress.gov",
		GovInfoBillsRSSURL:       "https://www.govinfo.gov/rss/bills.xml",
		NASABaseURL:              "https://api.nasa.gov",
		ArXivAtomURL:             "https://export.arxiv.org/api/query?search_query=cat:cs.AI+OR+cat:physics.pop-ph&sortBy=submittedDate&sortOrder=descending&max_results=5",
		CourtListenerBaseURL:     "https://www.courtlistener.com",
		TrueCrimeFallbackRSSURL:  "",
	}
}

// FetcherConfig configures a Fetcher.
//
// Pre-conditions: Endpoints fields must be empty or valid http(s) URLs;
// MaxBodyBytes <= 0 selects DefaultMaxBodyBytes; blank UserAgent and
// NASAAPIKey select their documented defaults.
// Post-conditions: copied by value at construction time. CongressAPIKey and
// NASAAPIKey carry json:"-" so they are never serialized.
type FetcherConfig struct {
	Endpoints      Endpoints `json:"endpoints"`
	CongressAPIKey string    `json:"-"`
	NASAAPIKey     string    `json:"-"`
	UserAgent      string    `json:"user_agent"`
	MaxBodyBytes   int64     `json:"max_body_bytes"`
}

// FetcherOption mutates a Fetcher during construction only.
//
// Pre-conditions: options must only touch unexported Fetcher fields and must
// not retain caller-owned mutable state other than the injected client/clock.
// Post-conditions: after NewFetcher returns, a Fetcher is immutable.
type FetcherOption func(*Fetcher)

// WithHTTPClient overrides the default *http.Client.
//
// Pre-conditions: hc may be nil (ignored).
// Post-conditions: when hc is non-nil the Fetcher uses it for every request;
// the caller keeps ownership of hc.
func WithHTTPClient(hc *http.Client) FetcherOption {
	return func(f *Fetcher) {
		if hc != nil {
			f.httpClient = hc
		}
	}
}

// WithNowFunc overrides the clock function.
//
// Pre-conditions: fn may be nil (ignored).
// Post-conditions: when fn is non-nil every timestamp derivation uses it;
// fn must be safe for concurrent use.
func WithNowFunc(fn func() time.Time) FetcherOption {
	return func(f *Fetcher) {
		if fn != nil {
			f.now = fn
		}
	}
}

// FeedFetcher is the consumer interface consumed by Service.
//
// Pre-conditions: implementations must be safe for concurrent use.
// Post-conditions: Fetch returns at most limit candidates (0 means the
// implementation default) and never returns a nil error together with a
// non-empty slice.
type FeedFetcher interface {
	Fetch(ctx context.Context, niche Niche, limit int) ([]RawCandidate, error)
}

// Compile-time proof that *Fetcher satisfies FeedFetcher.
var _ FeedFetcher = (*Fetcher)(nil)

// Fetcher retrieves RawCandidate values for the 7 niches. It is immutable
// after construction and safe for concurrent use.
//
// Pre-conditions: build with NewFetcher; never copy a Fetcher by value and
// never mutate its fields after construction.
// Post-conditions: all fields are read-only after NewFetcher returns, so
// concurrent Fetch calls are race free.
type Fetcher struct {
	endpoints      Endpoints
	congressAPIKey string
	nasaAPIKey     string
	userAgent      string
	maxBodyBytes   int64
	httpClient     *http.Client
	now            func() time.Time
}

// NewFetcher builds a Fetcher from cfg, filling blanks with documented defaults.
//
// Pre-conditions: every non-empty Endpoints field must parse as an http or
// https URL with a non-empty host; TrueCrimeFallbackRSSURL may be empty.
// Post-conditions: returns a non-nil *Fetcher with a non-nil http.Client and
// clock; blank Endpoints fields (except TrueCrimeFallbackRSSURL) equal
// DefaultEndpoints, blank UserAgent equals DefaultUserAgent, MaxBodyBytes <= 0
// becomes DefaultMaxBodyBytes and blank NASAAPIKey becomes DefaultNASAAPIKey.
// On invalid input it returns a nil Fetcher and a wrapped ErrInvalidURL or
// ErrInvalidInput, and the error text never contains the API keys.
func NewFetcher(cfg FetcherConfig, opts ...FetcherOption) (*Fetcher, error) {
	defaults := DefaultEndpoints()
	ep := cfg.Endpoints

	if strings.TrimSpace(ep.WikipediaBaseURL) == "" {
		ep.WikipediaBaseURL = defaults.WikipediaBaseURL
	}
	if strings.TrimSpace(ep.HackerNewsBaseURL) == "" {
		ep.HackerNewsBaseURL = defaults.HackerNewsBaseURL
	}
	if strings.TrimSpace(ep.HackerNewsItemWebBaseURL) == "" {
		ep.HackerNewsItemWebBaseURL = defaults.HackerNewsItemWebBaseURL
	}
	if strings.TrimSpace(ep.TechCrunchRSSURL) == "" {
		ep.TechCrunchRSSURL = defaults.TechCrunchRSSURL
	}
	if strings.TrimSpace(ep.RedditBaseURL) == "" {
		ep.RedditBaseURL = defaults.RedditBaseURL
	}
	if strings.TrimSpace(ep.YahooFinanceRSSURL) == "" {
		ep.YahooFinanceRSSURL = defaults.YahooFinanceRSSURL
	}
	if strings.TrimSpace(ep.TMZRSSURL) == "" {
		ep.TMZRSSURL = defaults.TMZRSSURL
	}
	if strings.TrimSpace(ep.GoogleTrendsRSSURL) == "" {
		ep.GoogleTrendsRSSURL = defaults.GoogleTrendsRSSURL
	}
	if strings.TrimSpace(ep.CongressBaseURL) == "" {
		ep.CongressBaseURL = defaults.CongressBaseURL
	}
	if strings.TrimSpace(ep.GovInfoBillsRSSURL) == "" {
		ep.GovInfoBillsRSSURL = defaults.GovInfoBillsRSSURL
	}
	if strings.TrimSpace(ep.NASABaseURL) == "" {
		ep.NASABaseURL = defaults.NASABaseURL
	}
	if strings.TrimSpace(ep.ArXivAtomURL) == "" {
		ep.ArXivAtomURL = defaults.ArXivAtomURL
	}
	if strings.TrimSpace(ep.CourtListenerBaseURL) == "" {
		ep.CourtListenerBaseURL = defaults.CourtListenerBaseURL
	}

	if err := validateEndpoints(ep); err != nil {
		return nil, err
	}

	userAgent := strings.TrimSpace(cfg.UserAgent)
	if userAgent == "" {
		userAgent = DefaultUserAgent
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultMaxBodyBytes
	}
	nasaKey := strings.TrimSpace(cfg.NASAAPIKey)
	if nasaKey == "" {
		nasaKey = DefaultNASAAPIKey
	}

	f := &Fetcher{
		endpoints:      ep,
		congressAPIKey: strings.TrimSpace(cfg.CongressAPIKey),
		nasaAPIKey:     nasaKey,
		userAgent:      userAgent,
		maxBodyBytes:   maxBody,
		httpClient:     newDefaultHTTPClient(),
		now:            time.Now,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(f)
		}
	}
	if f.httpClient == nil {
		f.httpClient = newDefaultHTTPClient()
	}
	if f.now == nil {
		f.now = time.Now
	}
	return f, nil
}

// validateEndpoints asserts every non-empty Endpoints field is an http(s) URL
// with a host.
//
// Pre-conditions: ep is a fully defaulted Endpoints value.
// Post-conditions: returns nil when all URLs are valid, otherwise a wrapped
// ErrInvalidURL naming the offending field only (never any secret).
func validateEndpoints(ep Endpoints) error {
	fields := []struct {
		name string
		val  string
	}{
		{"WikipediaBaseURL", ep.WikipediaBaseURL},
		{"HackerNewsBaseURL", ep.HackerNewsBaseURL},
		{"HackerNewsItemWebBaseURL", ep.HackerNewsItemWebBaseURL},
		{"TechCrunchRSSURL", ep.TechCrunchRSSURL},
		{"RedditBaseURL", ep.RedditBaseURL},
		{"YahooFinanceRSSURL", ep.YahooFinanceRSSURL},
		{"TMZRSSURL", ep.TMZRSSURL},
		{"GoogleTrendsRSSURL", ep.GoogleTrendsRSSURL},
		{"CongressBaseURL", ep.CongressBaseURL},
		{"GovInfoBillsRSSURL", ep.GovInfoBillsRSSURL},
		{"NASABaseURL", ep.NASABaseURL},
		{"ArXivAtomURL", ep.ArXivAtomURL},
		{"CourtListenerBaseURL", ep.CourtListenerBaseURL},
		{"TrueCrimeFallbackRSSURL", ep.TrueCrimeFallbackRSSURL},
	}
	for _, fd := range fields {
		if strings.TrimSpace(fd.val) == "" {
			continue
		}
		if err := validateHTTPURL(fd.val); err != nil {
			return fmt.Errorf("%w: endpoints.%s", ErrInvalidURL, fd.name)
		}
	}
	return nil
}

// validateHTTPURL checks that raw parses as an http or https URL with a host.
//
// Pre-conditions: raw may be any string.
// Post-conditions: returns nil for http(s) URLs with a non-empty host,
// otherwise a wrapped ErrInvalidURL containing only the offending raw value.
func validateHTTPURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("%w: %s", ErrInvalidURL, sanitizeURLString(raw))
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: %s", ErrInvalidURL, sanitizeURLString(raw))
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return fmt.Errorf("%w: %s", ErrInvalidURL, sanitizeURLString(raw))
	}
	return nil
}

// newDefaultHTTPClient builds the bounded default transport/client pair.
//
// Pre-conditions: none.
// Post-conditions: returned client has Timeout DefaultHTTPTimeout and a
// transport with 10s dial and TLS handshake timeouts, 15s response header
// timeout and 60s idle connection timeout.
func newDefaultHTTPClient() *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		IdleConnTimeout:       60 * time.Second,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   8,
	}
	return &http.Client{
		Timeout:   DefaultHTTPTimeout,
		Transport: transport,
	}
}

// ---------------------------------------------------------------------------
// Section 3.4 Fetch dispatch
// ---------------------------------------------------------------------------

// Fetch dispatches to the adapter for niche.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), niche must be
// Valid (ErrInvalidNiche otherwise) and limit must be >= 0 (ErrInvalidInput
// otherwise). ctx must be non-nil.
// Post-conditions: returns at most limit candidates (limit == 0 selects each
// niche's default); a non-nil error is always a discovery sentinel or a wrap of
// one, and never leaks API keys.
func (f *Fetcher) Fetch(ctx context.Context, niche Niche, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	if !niche.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidNiche, string(niche))
	}
	switch niche {
	case NicheHistory:
		return f.FetchHistory(ctx, time.Time{}, limit)
	case NicheTechNews:
		return f.FetchTechNews(ctx, limit)
	case NicheStockMarket:
		return f.FetchStockMarket(ctx, limit)
	case NicheCelebrity:
		return f.FetchCelebrity(ctx, limit)
	case NichePoliticsLaws:
		return f.FetchPoliticsLaws(ctx, limit)
	case NicheScience:
		return f.FetchScience(ctx, limit)
	case NicheTrueCrime:
		return f.FetchTrueCrime(ctx, limit)
	default:
		return nil, fmt.Errorf("%w: %q", ErrInvalidNiche, string(niche))
	}
}

// resolveLimit normalizes a caller supplied limit.
//
// Pre-conditions: limit >= 0; def must be > 0.
// Post-conditions: returns limit when > 0, otherwise def.
func resolveLimit(limit, def int) int {
	if limit <= 0 {
		if def <= 0 {
			return DefaultFetchLimit
		}
		return def
	}
	return limit
}

// ---------------------------------------------------------------------------
// HTTP helpers (bounded, secret safe)
// ---------------------------------------------------------------------------

// redactSecrets removes api_key query parameters and configured keys from s.
//
// Pre-conditions: s may be any string, including a *url.Error text.
// Post-conditions: the returned string never contains "api_key=" nor the
// configured Congress or NASA API keys.
func (f *Fetcher) redactSecrets(s string) string {
	if s == "" {
		return s
	}
	out := stripAPIKeyParams(s)
	if f != nil {
		if f.congressAPIKey != "" {
			out = strings.ReplaceAll(out, f.congressAPIKey, "[redacted]")
		}
		if f.nasaAPIKey != "" {
			out = strings.ReplaceAll(out, f.nasaAPIKey, "[redacted]")
		}
	}
	return out
}

// stripAPIKeyParams redacts every api_key=<value> occurrence in s.
//
// Pre-conditions: s may be any string.
// Post-conditions: no "api_key=" substring with a non-empty value survives;
// the value is replaced by "[redacted]".
func stripAPIKeyParams(s string) string {
	if !strings.Contains(strings.ToLower(s), "api_key=") {
		return s
	}
	return apiKeyPattern.ReplaceAllString(s, "api_key=[redacted]")
}

// apiKeyPattern matches api_key query parameters inside arbitrary strings.
var apiKeyPattern = regexp.MustCompile(`(?i)api_key=[^\s&"'\\]+`)

// htmlTagPattern matches HTML/XML tags for summary sanitization.
var htmlTagPattern = regexp.MustCompile(`<[^>]+>`)

// wsPattern matches runs of whitespace for collapsing.
var wsPattern = regexp.MustCompile(`\s+`)

// sanitizeURLString redacts secrets and trims overly long URLs for error text.
//
// Pre-conditions: raw may be any string.
// Post-conditions: result contains no api_key value and is at most 256 bytes.
func sanitizeURLString(raw string) string {
	s := stripAPIKeyParams(strings.TrimSpace(raw))
	if len(s) > 256 {
		s = s[:256] + "..."
	}
	return s
}

// wrapURLError converts a transport error into a discovery sentinel error
// without leaking query parameters.
//
// Pre-conditions: err must be non-nil; f must be non-nil.
// Post-conditions: returns a wrapped ErrFeedUnavailable whose message is the
// redacted error text (never containing "api_key=" or an API key value).
func (f *Fetcher) wrapURLError(err error) error {
	return fmt.Errorf("%w: %s", ErrFeedUnavailable, f.redactSecrets(err.Error()))
}

// doJSON performs a GET request and decodes the JSON body into out.
//
// Pre-conditions: f must be non-nil, endpoint must be a valid absolute URL,
// ctx must be non-nil and out must be a non-nil pointer.
// Post-conditions: on success out is populated from a body of at most
// maxBodyBytes bytes; on failure a wrapped ErrFeedUnavailable,
// ErrFeedPayloadTooLarge or ErrFeedDecode is returned with redacted text.
func (f *Fetcher) doJSON(ctx context.Context, endpoint string, out interface{}) error {
	body, err := f.get(ctx, endpoint)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%w: %s", ErrFeedDecode, f.redactSecrets(err.Error()))
	}
	return nil
}

// get performs a bounded GET request and returns the response body.
//
// Pre-conditions: f must be non-nil, endpoint must be a valid absolute URL and
// ctx must be non-nil.
// Post-conditions: returns the body (<= maxBodyBytes bytes) on a 2xx status;
// the response body is always closed. Non-2xx, oversized or transport failures
// return wrapped ErrFeedUnavailable / ErrFeedPayloadTooLarge / ErrFeedDecode
// with secret-free messages.
func (f *Fetcher) get(ctx context.Context, endpoint string) ([]byte, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if strings.TrimSpace(endpoint) == "" {
		return nil, fmt.Errorf("%w: empty endpoint", ErrInvalidInput)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrInvalidURL, f.redactSecrets(endpoint))
	}
	req.Header.Set("User-Agent", f.userAgent)
	req.Header.Set("Accept", "application/json, application/rss+xml, application/atom+xml, application/xml;q=0.9, */*;q=0.8")

	resp, err := f.httpClient.Do(req)
	if err != nil {
		return nil, f.wrapURLError(err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("%w: status %d for %s", ErrFeedUnavailable, resp.StatusCode, f.redactSecrets(endpoint))
	}

	limited := io.LimitReader(resp.Body, f.maxBodyBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		return nil, f.wrapURLError(err)
	}
	if int64(len(body)) > f.maxBodyBytes {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrFeedPayloadTooLarge, f.maxBodyBytes)
	}
	return body, nil
}

// fetchFeed retrieves and parses an RSS 2.0 or Atom 1.0 document.
//
// Pre-conditions: f must be non-nil, feedURL must be a valid absolute http(s)
// URL, niche must be Valid, limit must be >= 0 (0 selects defLimit) and ctx
// must be non-nil.
// Post-conditions: returns at most limit candidates tagged with sourceName; a
// transport/size failure returns a wrapped ErrFeedUnavailable or
// ErrFeedPayloadTooLarge, malformed XML returns wrapped ErrFeedDecode.
func (f *Fetcher) fetchFeed(ctx context.Context, feedURL string, niche Niche, sourceName string, limit int) ([]RawCandidate, error) {
	if err := validateHTTPURL(feedURL); err != nil {
		return nil, err
	}
	body, err := f.get(ctx, feedURL)
	if err != nil {
		return nil, err
	}
	return ParseFeedXML(strings.NewReader(string(body)), niche, sourceName, feedURL, limit)
}

// joinBaseURL appends path to base, honoring absolute URLs in path.
//
// Pre-conditions: base must be a valid http(s) URL; path may be empty or an
// absolute URL.
// Post-conditions: returns a single-slash-joined absolute URL; blank path
// yields base.
func joinBaseURL(base, path string) string {
	base = strings.TrimRight(strings.TrimSpace(base), "/")
	path = strings.TrimSpace(path)
	if path == "" {
		return base
	}
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		return path
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return base + path
}

// cleanText strips HTML tags, decodes entities, collapses whitespace and
// truncates s to DefaultMaxSummaryRunes runes.
//
// Pre-conditions: s may be any string.
// Post-conditions: the result contains no '<' '>' tag markup, no HTML entity
// references, no runs of whitespace, and never exceeds DefaultMaxSummaryRunes
// runes.
func cleanText(s string) string {
	s = htmlTagPattern.ReplaceAllString(s, " ")
	s = html.UnescapeString(s)
	s = strings.ReplaceAll(s, "\x00", " ")
	s = wsPattern.ReplaceAllString(strings.TrimSpace(s), " ")
	return truncateRunes(s, DefaultMaxSummaryRunes)
}

// truncateRunes truncates s to at most max runes.
//
// Pre-conditions: max >= 0.
// Post-conditions: result contains at most max runes of s.
func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max])
}

// firstNonEmpty returns the first non-blank string.
//
// Pre-conditions: values may be empty.
// Post-conditions: returns the first value whose TrimSpace is non-empty, or ""
// when none qualify.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// parseDate tries the documented date layouts in order.
//
// Pre-conditions: value may be any string; layouts must be non-empty.
// Post-conditions: returns the first successful parse (UTC normalized) or the
// zero time when no layout matches.
func parseDate(value string, layouts ...string) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, value); err == nil {
			return t
		}
	}
	return time.Time{}
}

// feedDateLayouts lists every timestamp layout accepted by ParseFeedXML.
var feedDateLayouts = []string{
	time.RFC1123Z,
	time.RFC1123,
	time.RFC822Z,
	time.RFC822,
	time.RFC3339,
	time.RFC3339Nano,
	"2006-01-02",
	"Mon, 2 Jan 2006 15:04:05 -0700",
	"Mon, 2 Jan 2006 15:04:05 MST",
}

// ---------------------------------------------------------------------------
// Section 3.4.1 History (Wikipedia On This Day)
// ---------------------------------------------------------------------------

// wikipediaSelectedResponse models the OnThisDay "selected" feed.
//
// Pre-conditions: decoded from the Wikipedia REST feed only.
// Post-conditions: read-only value used to build RawCandidate values.
type wikipediaSelectedResponse struct {
	Selected []struct {
		Text  string `json:"text"`
		Year  int    `json:"year"`
		Years []struct {
			Text string `json:"text"`
			Year int    `json:"year"`
		} `json:"years"`
		Pages []struct {
			Title       string `json:"title"`
			Description string `json:"description"`
			Extract     string `json:"extract"`
			URL         string `json:"url"`
			ContentURLs struct {
				Desktop struct {
					Page string `json:"page"`
				} `json:"desktop"`
			} `json:"content_urls"`
		} `json:"pages"`
	} `json:"selected"`
}

// FetchHistory returns historical "On This Day" events for date.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil. A zero date selects
// f.now().UTC().
// Post-conditions: returns at most limit candidates (default
// DefaultHistoryFetchLimit) tagged SourceName "wikipedia-onthisday", each with
// a bracketed year title when the event year is known, a cleaned summary
// truncated to DefaultMaxSummaryRunes, a page or request SourceURL and
// PublishedAt at midnight UTC of the requested day. On upstream failure a
// wrapped ErrFeedUnavailable, ErrFeedPayloadTooLarge or ErrFeedDecode is
// returned.
func (f *Fetcher) FetchHistory(ctx context.Context, date time.Time, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	if date.IsZero() {
		date = f.now().UTC()
	}
	limit = resolveLimit(limit, DefaultHistoryFetchLimit)

	endpoint := fmt.Sprintf("%s/api/rest_v1/feed/onthisday/selected/%02d/%02d",
		strings.TrimRight(f.endpoints.WikipediaBaseURL, "/"),
		int(date.Month()), date.Day())

	var payload wikipediaSelectedResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, err
	}

	published := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, time.UTC)
	out := make([]RawCandidate, 0, limit)
	for _, ev := range payload.Selected {
		if len(out) >= limit {
			break
		}
		text := cleanText(ev.Text)
		if text == "" && len(ev.Years) > 0 {
			text = cleanText(ev.Years[0].Text)
		}
		if text == "" {
			continue
		}
		title := text
		if ev.Year != 0 {
			title = fmt.Sprintf("[%d] %s", ev.Year, text)
		}

		summary := ""
		sourceURL := ""
		if len(ev.Pages) > 0 {
			summary = cleanText(ev.Pages[0].Extract)
			sourceURL = strings.TrimSpace(ev.Pages[0].ContentURLs.Desktop.Page)
		}
		if summary == "" {
			summary = text
		}
		summary = truncateRunes(summary, DefaultMaxSummaryRunes)
		if sourceURL == "" {
			sourceURL = endpoint
		}

		out = append(out, RawCandidate{
			Niche:       NicheHistory,
			Title:       title,
			Summary:     summary,
			SourceURL:   sourceURL,
			SourceName:  "wikipedia-onthisday",
			PublishedAt: published,
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Section 3.4.2 Tech news (Hacker News, TechCrunch fallback)
// ---------------------------------------------------------------------------

// hnItem models a Hacker News Firebase item.
//
// Pre-conditions: decoded from /v0/item/<id>.json only.
// Post-conditions: read-only value used to build RawCandidate values.
type hnItem struct {
	ID          int64    `json:"id"`
	Title       string   `json:"title"`
	URL         string   `json:"url"`
	Score       int      `json:"score"`
	Descendants int      `json:"descendants"`
	Time        int64    `json:"time"`
	Deleted     bool     `json:"deleted"`
	Dead        bool     `json:"dead"`
	Type        string   `json:"type"`
	Text        string   `json:"text"`
	Parents     []int64  `json:"parents"`
	Kids        []int64  `json:"kids"`
	Parts       []int64  `json:"parts"`
	By          string   `json:"by"`
	Tags        []string `json:"tags"`
}

// FetchTechNews returns trending technology stories.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// from Hacker News tagged "hackernews" with engagement populated, or from the
// TechCrunch RSS fallback tagged "techcrunch-rss". Blank or deleted items are
// skipped; when every Hacker News item fails the TechCrunch fallback runs, and
// if it fails too a joined error combining both causes is returned. Messages
// never contain credentials.
func (f *Fetcher) FetchTechNews(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	candidates, primaryErr := f.fetchHackerNews(ctx, limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.TechCrunchRSSURL, NicheTechNews, "techcrunch-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: hackernews returned no candidates", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: techcrunch returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}

// fetchHackerNews retrieves the top limit stories from the Hacker News API.
//
// Pre-conditions: f must be non-nil, limit > 0, ctx must be non-nil.
// Post-conditions: returns candidates tagged "hackernews" in feed order with
// Upvotes, Comments and HasEngagement set; blank titles and deleted/missing
// items are skipped. Errors only when the top-stories list fails or every item
// request failed.
func (f *Fetcher) fetchHackerNews(ctx context.Context, limit int) ([]RawCandidate, error) {
	base := strings.TrimRight(f.endpoints.HackerNewsBaseURL, "/")
	var ids []int64
	if err := f.doJSON(ctx, base+"/v0/topstories.json", &ids); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: hackernews returned no story ids", ErrFeedUnavailable)
	}
	if len(ids) > limit {
		ids = ids[:limit]
	}

	out := make([]RawCandidate, 0, len(ids))
	itemFailures := 0
	for _, id := range ids {
		var item hnItem
		if err := f.doJSON(ctx, fmt.Sprintf("%s/v0/item/%d.json", base, id), &item); err != nil {
			itemFailures++
			continue
		}
		title := cleanText(item.Title)
		if title == "" || item.Deleted || item.Dead {
			continue
		}
		sourceURL := strings.TrimSpace(item.URL)
		if sourceURL == "" {
			sourceURL = fmt.Sprintf("%s/item?id=%d", strings.TrimRight(f.endpoints.HackerNewsItemWebBaseURL, "/"), id)
		}
		cand := RawCandidate{
			Niche:         NicheTechNews,
			Title:         title,
			Summary:       cleanText(fmt.Sprintf("Hacker News trending story (%d points, %d comments): %s", item.Score, item.Descendants, title)),
			SourceURL:     sourceURL,
			SourceName:    "hackernews",
			Upvotes:       item.Score,
			Comments:      item.Descendants,
			HasEngagement: true,
		}
		if item.Time > 0 {
			cand.PublishedAt = time.Unix(item.Time, 0).UTC()
		}
		out = append(out, cand)
	}
	if len(out) == 0 && itemFailures > 0 {
		return nil, fmt.Errorf("%w: hackernews items unavailable", ErrFeedUnavailable)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Section 3.4.3 Stock market (Reddit r/wallstreetbets, Yahoo Finance fallback)
// ---------------------------------------------------------------------------

// redditListing models a Reddit listing JSON document.
//
// Pre-conditions: decoded from /r/<sub>/hot.json only.
// Post-conditions: read-only value used to build RawCandidate values.
type redditListing struct {
	Data struct {
		Children []struct {
			Kind string         `json:"kind"`
			Data redditPostData `json:"data"`
		} `json:"children"`
	} `json:"data"`
}

// redditPostData models a single Reddit post.
//
// Pre-conditions: decoded from a Reddit listing only.
// Post-conditions: read-only value used to build RawCandidate values.
type redditPostData struct {
	ID          string  `json:"id"`
	Title       string  `json:"title"`
	Selftext    string  `json:"selftext"`
	Permalink   string  `json:"permalink"`
	URL         string  `json:"url"`
	Ups         int     `json:"ups"`
	NumComments int     `json:"num_comments"`
	CreatedUTC  float64 `json:"created_utc"`
	Stickied    bool    `json:"stickied"`
	Author      string  `json:"author"`
	Subreddit   string  `json:"subreddit"`
	Score       int     `json:"score"`
}

// FetchStockMarket returns market discussion candidates.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// from r/wallstreetbets tagged "reddit-wsb" with stickied and blank-title posts
// skipped and engagement populated, or from the Yahoo Finance RSS fallback
// tagged "yahoo-finance-rss" when Reddit errors or yields nothing usable. A
// joined error is returned only when both sources fail.
func (f *Fetcher) FetchStockMarket(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	candidates, primaryErr := f.fetchRedditWallStreetBets(ctx, limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.YahooFinanceRSSURL, NicheStockMarket, "yahoo-finance-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: reddit returned no non-stickied candidates", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: yahoo finance returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}

// fetchRedditWallStreetBets retrieves hot r/wallstreetbets posts.
//
// Pre-conditions: f must be non-nil, limit > 0, ctx must be non-nil.
// Post-conditions: returns at most limit non-stickied candidates tagged
// "reddit-wsb" in feed order; transport failures are returned wrapped as
// ErrFeedUnavailable.
func (f *Fetcher) fetchRedditWallStreetBets(ctx context.Context, limit int) ([]RawCandidate, error) {
	base := strings.TrimRight(f.endpoints.RedditBaseURL, "/")
	endpoint := fmt.Sprintf("%s/r/wallstreetbets/hot.json?limit=%d", base, limit)

	var listing redditListing
	if err := f.doJSON(ctx, endpoint, &listing); err != nil {
		return nil, err
	}

	out := make([]RawCandidate, 0, limit)
	for _, child := range listing.Data.Children {
		if len(out) >= limit {
			break
		}
		post := child.Data
		if post.Stickied {
			continue
		}
		title := cleanText(post.Title)
		if title == "" {
			continue
		}
		summary := cleanText(post.Selftext)
		if summary == "" {
			summary = title
		}
		summary = truncateRunes(summary, DefaultMaxSummaryRunes)

		sourceURL := firstNonEmpty(post.Permalink, post.URL)
		joined := joinBaseURL(f.endpoints.RedditBaseURL, sourceURL)
		if joined == "" {
			joined = endpoint
		}

		cand := RawCandidate{
			Niche:         NicheStockMarket,
			Title:         title,
			Summary:       summary,
			SourceURL:     joined,
			SourceName:    "reddit-wsb",
			Upvotes:       post.Ups,
			Comments:      post.NumComments,
			HasEngagement: true,
		}
		if post.CreatedUTC > 0 {
			cand.PublishedAt = time.Unix(int64(post.CreatedUTC), 0).UTC()
		}
		out = append(out, cand)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Section 3.4.4 Celebrity (TMZ, Google Trends fallback)
// ---------------------------------------------------------------------------

// FetchCelebrity returns celebrity news candidates.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// from the TMZ RSS feed tagged "tmz-rss", or from the Google Trends RSS
// fallback tagged "google-trends-rss" when TMZ errors or yields nothing. A
// joined error is returned only when both sources fail.
func (f *Fetcher) FetchCelebrity(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	candidates, primaryErr := f.fetchFeed(ctx, f.endpoints.TMZRSSURL, NicheCelebrity, "tmz-rss", limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.GoogleTrendsRSSURL, NicheCelebrity, "google-trends-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: tmz returned no candidates", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: google trends returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}

// ---------------------------------------------------------------------------
// Section 3.4.5 Politics & laws (Congress.gov, GovInfo fallback)
// ---------------------------------------------------------------------------

// congressResponse models the Congress.gov /v3/bill listing.
//
// Pre-conditions: decoded from the Congress.gov REST API only.
// Post-conditions: read-only value used to build RawCandidate values; it never
// carries the API key.
type congressResponse struct {
	Bills []struct {
		Title        string `json:"title"`
		Type         string `json:"type"`
		Number       string `json:"number"`
		URL          string `json:"url"`
		UpdateDate   string `json:"updateDate"`
		LatestAction struct {
			Text       string `json:"text"`
			ActionDate string `json:"actionDate"`
		} `json:"latestAction"`
	} `json:"bills"`
}

// FetchPoliticsLaws returns legislative candidates.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: when a CongressAPIKey is configured the Congress.gov REST
// API is queried first (candidates tagged "congress-gov"); otherwise, or when
// it errors or yields nothing, the GovInfo bills RSS feed is used and tagged
// "govinfo-bills-rss". Returns at most limit candidates (default
// DefaultFetchLimit). No returned error, message or wrapped cause ever contains
// the Congress API key.
func (f *Fetcher) FetchPoliticsLaws(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	var primaryErr error
	if strings.TrimSpace(f.congressAPIKey) != "" {
		candidates, err := f.fetchCongressBills(ctx, limit)
		if err == nil && len(candidates) > 0 {
			return candidates, nil
		}
		primaryErr = err
		if primaryErr == nil {
			primaryErr = fmt.Errorf("%w: congress.gov returned no candidates", ErrFeedUnavailable)
		}
	}

	fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.GovInfoBillsRSSURL, NichePoliticsLaws, "govinfo-bills-rss", limit)
	if fallbackErr == nil && len(fallback) > 0 {
		return fallback, nil
	}
	if primaryErr == nil {
		primaryErr = fmt.Errorf("%w: congress api key not configured", ErrFeedUnavailable)
	}
	if fallbackErr == nil {
		fallbackErr = fmt.Errorf("%w: govinfo returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(primaryErr, fallbackErr)
}

// fetchCongressBills queries the Congress.gov bill listing.
//
// Pre-conditions: f must be non-nil, f.congressAPIKey must be non-blank,
// limit > 0 and ctx must be non-nil.
// Post-conditions: returns at most limit candidates tagged "congress-gov";
// every error is returned via the redacting wrapper so the configured API key
// can never appear in the message.
func (f *Fetcher) fetchCongressBills(ctx context.Context, limit int) ([]RawCandidate, error) {
	endpoint := fmt.Sprintf("%s/v3/bill?api_key=%s&limit=%d&format=json",
		strings.TrimRight(f.endpoints.CongressBaseURL, "/"),
		url.QueryEscape(f.congressAPIKey), limit)

	var payload congressResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, f.redactError(err)
	}

	out := make([]RawCandidate, 0, limit)
	for _, b := range payload.Bills {
		if len(out) >= limit {
			break
		}
		title := strings.TrimSpace(b.Title)
		if title == "" {
			continue
		}
		if bt := strings.TrimSpace(b.Type); bt != "" {
			if num := strings.TrimSpace(b.Number); num != "" {
				title = strings.TrimSpace(fmt.Sprintf("%s %s: %s", bt, num, title))
			} else {
				title = strings.TrimSpace(fmt.Sprintf("%s: %s", bt, title))
			}
		} else if num := strings.TrimSpace(b.Number); num != "" {
			title = strings.TrimSpace(fmt.Sprintf("%s: %s", num, title))
		}

		actionText := cleanText(b.LatestAction.Text)
		var summary string
		if actionText != "" {
			summary = truncateRunes("Latest Action: "+actionText, DefaultMaxSummaryRunes)
		} else {
			summary = truncateRunes(title, DefaultMaxSummaryRunes)
		}

		sourceURL := strings.TrimSpace(b.URL)
		if sourceURL == "" {
			sourceURL = "https://www.congress.gov"
		}

		cand := RawCandidate{
			Niche:      NichePoliticsLaws,
			Title:      title,
			Summary:    summary,
			SourceURL:  sourceURL,
			SourceName: "congress-gov",
		}
		if t := parseDate(b.LatestAction.ActionDate, "2006-01-02"); !t.IsZero() {
			cand.PublishedAt = t.UTC()
		} else if t := parseDate(b.UpdateDate, "2006-01-02", time.RFC3339); !t.IsZero() {
			cand.PublishedAt = t.UTC()
		}
		out = append(out, cand)
	}
	return out, nil
}

// redactError scrubs every secret from err's message while preserving its
// sentinel identity.
//
// Pre-conditions: err may be nil.
// Post-conditions: the returned error's Error() text contains neither
// "api_key=" nor a configured API key value; nil stays nil. When err wraps one
// of ErrFeedUnavailable, ErrFeedDecode, ErrFeedPayloadTooLarge, ErrInvalidURL
// or ErrInvalidInput, the returned error still satisfies errors.Is for that
// sentinel (the sentinel is re-wrapped around the cleaned detail), so redaction
// never degrades errors.Is based control flow.
func (f *Fetcher) redactError(err error) error {
	if err == nil || f == nil {
		return err
	}
	cleaned := f.redactSecrets(err.Error())
	if cleaned == err.Error() {
		return err
	}
	for _, sentinel := range []error{
		ErrFeedUnavailable,
		ErrFeedDecode,
		ErrFeedPayloadTooLarge,
		ErrInvalidURL,
		ErrInvalidInput,
	} {
		if !errors.Is(err, sentinel) {
			continue
		}
		detail := strings.TrimPrefix(cleaned, sentinel.Error()+": ")
		if detail == "" {
			return sentinel
		}
		return fmt.Errorf("%w: %s", sentinel, detail)
	}
	return errors.New(cleaned)
}

// ---------------------------------------------------------------------------
// Section 3.4.6 Science (NASA APOD + arXiv)
// ---------------------------------------------------------------------------

// nasaAPODResponse models the NASA APOD document.
//
// Pre-conditions: decoded from /planetary/apod only.
// Post-conditions: read-only value used to build RawCandidate values; it never
// carries the API key.
type nasaAPODResponse struct {
	Title       string `json:"title"`
	Explanation string `json:"explanation"`
	HDURL       string `json:"hdurl"`
	URL         string `json:"url"`
	Date        string `json:"date"`
	Copyright   string `json:"copyright"`
	MediaType   string `json:"media_type"`
}

// FetchScience returns science candidates from NASA APOD and arXiv.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default DefaultFetchLimit)
// combining NASA APOD ("nasa-apod") and arXiv ("arxiv-atom") results. Partial
// success is resilient: if one source fails but the other yields at least one
// candidate, those candidates are returned with a nil error. An error is
// returned only when both sources fail or yield nothing, and no returned error
// ever contains the NASA API key.
func (f *Fetcher) FetchScience(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	apod, apodErr := f.fetchNASAPOD(ctx)
	arxiv, arxivErr := f.fetchFeed(ctx, f.endpoints.ArXivAtomURL, NicheScience, "arxiv-atom", limit)

	out := make([]RawCandidate, 0, limit)
	if apodErr == nil {
		out = append(out, apod...)
	}
	if arxivErr == nil {
		out = append(out, arxiv...)
	}
	if len(out) > limit {
		out = out[:limit]
	}
	if len(out) > 0 {
		return out, nil
	}
	if apodErr == nil {
		apodErr = fmt.Errorf("%w: nasa apod returned no candidates", ErrFeedUnavailable)
	}
	if arxivErr == nil {
		arxivErr = fmt.Errorf("%w: arxiv returned no candidates", ErrFeedUnavailable)
	}
	return nil, errors.Join(apodErr, arxivErr)
}

// fetchNASAPOD retrieves the current Astronomy Picture of the Day.
//
// Pre-conditions: f must be non-nil, ctx must be non-nil.
// Post-conditions: returns zero or one candidate tagged "nasa-apod" with a
// "NASA APOD: " prefixed title; all errors are secret redacted.
func (f *Fetcher) fetchNASAPOD(ctx context.Context) ([]RawCandidate, error) {
	endpoint := fmt.Sprintf("%s/planetary/apod?api_key=%s",
		strings.TrimRight(f.endpoints.NASABaseURL, "/"),
		url.QueryEscape(f.nasaAPIKey))

	var payload nasaAPODResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, f.redactError(err)
	}
	title := cleanText(payload.Title)
	if title == "" {
		return nil, nil
	}
	summary := cleanText(payload.Explanation)
	if summary == "" {
		summary = title
	}
	summary = truncateRunes(summary, DefaultMaxSummaryRunes)

	sourceURL := firstNonEmpty(payload.HDURL, payload.URL)
	if sourceURL == "" {
		sourceURL = "https://apod.nasa.gov"
	}

	cand := RawCandidate{
		Niche:      NicheScience,
		Title:      "NASA APOD: " + title,
		Summary:    summary,
		SourceURL:  sourceURL,
		SourceName: "nasa-apod",
	}
	if t := parseDate(payload.Date, "2006-01-02", time.RFC3339); !t.IsZero() {
		cand.PublishedAt = t.UTC()
	}
	return []RawCandidate{cand}, nil
}

// ---------------------------------------------------------------------------
// Section 3.4.7 True crime (CourtListener opinions, optional RSS fallback)
// ---------------------------------------------------------------------------

// courtListenerResponse models the CourtListener search v4 document.
//
// Pre-conditions: decoded from /api/rest/v4/search/ only.
// Post-conditions: read-only value used to build RawCandidate values.
type courtListenerResponse struct {
	Count   int `json:"count"`
	Results []struct {
		CaseName    string `json:"caseName"`
		Snippet     string `json:"snippet"`
		AbsoluteURL string `json:"absolute_url"`
		DateFiled   string `json:"dateFiled"`
		DateArgued  string `json:"dateArgued"`
		Court       string `json:"court"`
		Type        string `json:"type"`
		ClusterID   int64  `json:"cluster_id"`
	} `json:"results"`
}

// FetchTrueCrime returns criminal opinion candidates.
//
// Pre-conditions: f must be non-nil (ErrInvalidInput otherwise), limit must be
// >= 0 (ErrInvalidInput otherwise) and ctx must be non-nil.
// Post-conditions: returns at most limit candidates (default
// DefaultTrueCrimeFetchLimit) from CourtListener tagged "courtlistener" with
// HTML-stripped snippets; when CourtListener fails or yields nothing and
// Endpoints.TrueCrimeFallbackRSSURL is configured, that feed is parsed and
// tagged "true-crime-rss". Otherwise the primary error is returned.
func (f *Fetcher) FetchTrueCrime(ctx context.Context, limit int) ([]RawCandidate, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil fetcher", ErrInvalidInput)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultTrueCrimeFetchLimit)

	candidates, primaryErr := f.fetchCourtListener(ctx, limit)
	if primaryErr == nil && len(candidates) > 0 {
		return candidates, nil
	}

	if strings.TrimSpace(f.endpoints.TrueCrimeFallbackRSSURL) != "" {
		fallback, fallbackErr := f.fetchFeed(ctx, f.endpoints.TrueCrimeFallbackRSSURL, NicheTrueCrime, "true-crime-rss", limit)
		if fallbackErr == nil && len(fallback) > 0 {
			return fallback, nil
		}
		if primaryErr == nil {
			primaryErr = fmt.Errorf("%w: courtlistener returned no candidates", ErrFeedUnavailable)
		}
		if fallbackErr == nil {
			fallbackErr = fmt.Errorf("%w: true crime fallback returned no candidates", ErrFeedUnavailable)
		}
		return nil, errors.Join(primaryErr, fallbackErr)
	}
	return nil, primaryErr
}

// fetchCourtListener queries notable criminal opinions.
//
// Pre-conditions: f must be non-nil, limit > 0, ctx must be non-nil.
// Post-conditions: returns at most limit candidates tagged "courtlistener"
// ordered as returned by the API, with cleaned snippets and dates parsed from
// dateFiled.
func (f *Fetcher) fetchCourtListener(ctx context.Context, limit int) ([]RawCandidate, error) {
	endpoint := fmt.Sprintf("%s/api/rest/v4/search/?q=criminal+homicide&type=o",
		strings.TrimRight(f.endpoints.CourtListenerBaseURL, "/"))

	var payload courtListenerResponse
	if err := f.doJSON(ctx, endpoint, &payload); err != nil {
		return nil, err
	}

	out := make([]RawCandidate, 0, limit)
	for _, r := range payload.Results {
		if len(out) >= limit {
			break
		}
		title := cleanText(r.CaseName)
		if title == "" {
			title = "Notable Court Opinion"
		}
		summary := cleanText(r.Snippet)
		if summary == "" {
			summary = title
		}
		summary = truncateRunes(summary, DefaultMaxSummaryRunes)

		cand := RawCandidate{
			Niche:      NicheTrueCrime,
			Title:      title,
			Summary:    summary,
			SourceURL:  joinBaseURL(f.endpoints.CourtListenerBaseURL, r.AbsoluteURL),
			SourceName: "courtlistener",
		}
		if t := parseDate(r.DateFiled, "2006-01-02", time.RFC3339); !t.IsZero() {
			cand.PublishedAt = t.UTC()
		}
		out = append(out, cand)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Section 3.5 Shared RSS 2.0 & Atom 1.0 parser
// ---------------------------------------------------------------------------

// feedRSS models an RSS 2.0 document.
//
// Pre-conditions: decoded from <rss> only.
// Post-conditions: read-only intermediate representation.
type feedRSS struct {
	Channel feedRSSChannel `xml:"channel"`
}

// feedRSSChannel models an RSS channel.
//
// Pre-conditions: decoded from <channel> only.
// Post-conditions: read-only intermediate representation.
type feedRSSChannel struct {
	Title string        `xml:"title"`
	Items []feedRSSItem `xml:"item"`
}

// feedRSSItem models an RSS item.
//
// Pre-conditions: decoded from <item> only.
// Post-conditions: read-only intermediate representation.
type feedRSSItem struct {
	Title          string `xml:"title"`
	Link           string `xml:"link"`
	Description    string `xml:"description"`
	Content        string `xml:"content"`
	ContentEncoded string `xml:"encoded"`
	Author         string `xml:"author"`
	PubDate        string `xml:"pubDate"`
	Date           string `xml:"date"`
	GUID           string `xml:"guid"`
}

// feedAtom models an Atom 1.0 document.
//
// Pre-conditions: decoded from <feed> only.
// Post-conditions: read-only intermediate representation.
type feedAtom struct {
	Title   string          `xml:"title"`
	Entries []feedAtomEntry `xml:"entry"`
}

// feedAtomEntry models an Atom entry.
//
// Pre-conditions: decoded from <entry> only.
// Post-conditions: read-only intermediate representation.
type feedAtomEntry struct {
	Title     string         `xml:"title"`
	ID        string         `xml:"id"`
	Links     []feedAtomLink `xml:"link"`
	Summary   string         `xml:"summary"`
	Content   string         `xml:"content"`
	Author    string         `xml:"author>name"`
	Published string         `xml:"published"`
	Updated   string         `xml:"updated"`
}

// feedAtomLink models an Atom link element.
//
// Pre-conditions: decoded from <link> only.
// Post-conditions: read-only intermediate representation.
type feedAtomLink struct {
	Rel  string `xml:"rel,attr"`
	Href string `xml:"href,attr"`
	Type string `xml:"type,attr"`
}

// ParseFeedXML parses an RSS 2.0 or Atom 1.0 document into RawCandidates.
//
// Pre-conditions: r must be non-nil (ErrInvalidInput otherwise), niche must be
// Valid (ErrInvalidNiche otherwise) and limit must be >= 0 (ErrInvalidInput
// otherwise, 0 selects DefaultFetchLimit).
// Post-conditions: returns at most limit candidates tagged with niche and
// sourceName, ordered as in the document, with blank-title entries skipped.
// Every Summary is HTML-stripped, entity-decoded, whitespace-collapsed and
// truncated to DefaultMaxSummaryRunes runes, falling back to the Title when
// empty. Atom links prefer rel="alternate" or an empty rel, then the first
// non-empty href, then <id>, then fallbackURL. Malformed or unknown-root XML
// returns a wrapped ErrFeedDecode.
func ParseFeedXML(r io.Reader, niche Niche, sourceName, fallbackURL string, limit int) ([]RawCandidate, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrInvalidInput)
	}
	if !niche.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidNiche, string(niche))
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	raw, err := io.ReadAll(io.LimitReader(r, DefaultMaxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
	}
	if int64(len(raw)) > DefaultMaxBodyBytes {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrFeedPayloadTooLarge, DefaultMaxBodyBytes)
	}

	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty payload", ErrFeedDecode)
	}

	var probe struct {
		XMLName xml.Name
	}
	if err := xml.Unmarshal([]byte(trimmed), &probe); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
	}

	switch strings.ToLower(probe.XMLName.Local) {
	case "rss":
		var doc feedRSS
		if err := xml.Unmarshal([]byte(trimmed), &doc); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
		}
		items := doc.Channel.Items
		out := make([]RawCandidate, 0, len(items))
		for _, it := range items {
			if len(out) >= limit {
				break
			}
			title := cleanText(it.Title)
			if title == "" {
				continue
			}
			summary := firstNonEmpty(cleanText(it.Description), cleanText(it.ContentEncoded), cleanText(it.Content))
			sourceURL := firstNonEmpty(it.Link, it.GUID, fallbackURL)
			out = append(out, buildFeedCandidate(niche, sourceName, title, summary, sourceURL,
				firstNonEmpty(it.PubDate, it.Date)))
		}
		return out, nil
	case "feed":
		var doc feedAtom
		if err := xml.Unmarshal([]byte(trimmed), &doc); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
		}
		entries := doc.Entries
		out := make([]RawCandidate, 0, len(entries))
		for _, en := range entries {
			if len(out) >= limit {
				break
			}
			title := cleanText(en.Title)
			if title == "" {
				continue
			}
			summary := firstNonEmpty(cleanText(en.Summary), cleanText(en.Content))
			sourceURL := pickAtomLink(en.Links, en.ID, fallbackURL)
			out = append(out, buildFeedCandidate(niche, sourceName, title, summary, sourceURL,
				firstNonEmpty(en.Published, en.Updated)))
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: unsupported root element %q", ErrFeedDecode, probe.XMLName.Local)
	}
}

// buildFeedCandidate assembles a normalized candidate from feed fields.
//
// Pre-conditions: niche must be Valid; title must be non-blank after cleaning.
// Post-conditions: returns a candidate whose Summary is cleaned, truncated to
// DefaultMaxSummaryRunes runes and never blank (Title is used when empty) and
// whose PublishedAt is the first parseable date among dateValue or is zero.
func buildFeedCandidate(niche Niche, sourceName, title, summary, sourceURL, dateValue string) RawCandidate {
	if strings.TrimSpace(summary) == "" {
		summary = title
	}
	summary = truncateRunes(cleanText(summary), DefaultMaxSummaryRunes)
	cand := RawCandidate{
		Niche:      niche,
		Title:      title,
		Summary:    summary,
		SourceURL:  strings.TrimSpace(sourceURL),
		SourceName: sourceName,
	}
	if t := parseDate(dateValue, feedDateLayouts...); !t.IsZero() {
		cand.PublishedAt = t.UTC()
	}
	return cand
}

// pickAtomLink resolves the canonical URL of an Atom entry.
//
// Pre-conditions: links may be empty; id and fallbackURL may be blank.
// Post-conditions: prefers a rel="alternate" or empty-rel href, then the first
// non-empty href, then id, then fallbackURL.
func pickAtomLink(links []feedAtomLink, id, fallbackURL string) string {
	for _, l := range links {
		rel := strings.ToLower(strings.TrimSpace(l.Rel))
		if (rel == "alternate" || rel == "") && strings.TrimSpace(l.Href) != "" {
			return strings.TrimSpace(l.Href)
		}
	}
	for _, l := range links {
		if strings.TrimSpace(l.Href) != "" {
			return strings.TrimSpace(l.Href)
		}
	}
	return firstNonEmpty(id, fallbackURL)
}
