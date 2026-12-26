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
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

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

	// EnvStockMarketPrimaryRSSURL overrides Endpoints.StockMarketPrimaryRSSURL.
	EnvStockMarketPrimaryRSSURL = "DISCOVERY_STOCK_MARKET_PRIMARY_URL"
	// EnvStockMarketFallbackRSSURL overrides Endpoints.StockMarketFallbackRSSURL.
	EnvStockMarketFallbackRSSURL = "DISCOVERY_STOCK_MARKET_FALLBACK_URL"
	// EnvTrueCrimePrimaryRSSURL overrides Endpoints.TrueCrimePrimaryRSSURL.
	EnvTrueCrimePrimaryRSSURL = "DISCOVERY_TRUE_CRIME_PRIMARY_URL"
	// EnvTrueCrimeFallbackRSSURL overrides Endpoints.TrueCrimeFallbackRSSURL.
	EnvTrueCrimeFallbackRSSURL = "DISCOVERY_TRUE_CRIME_FALLBACK_URL"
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
// fall back to environment overrides (where supported) and then
// DefaultEndpoints.
//
// Pre-conditions: non-empty fields must parse as http or https URLs with a
// non-empty host; validated by NewFetcher.
// Post-conditions: copied by value into Fetcher, so later caller mutation of a
// locally built Endpoints cannot affect a constructed Fetcher.
type Endpoints struct {
	WikipediaBaseURL          string // default: "https://en.wikipedia.org"
	HackerNewsBaseURL         string // default: "https://hacker-news.firebaseio.com"
	HackerNewsItemWebBaseURL  string // default: "https://news.ycombinator.com"
	TechCrunchRSSURL          string // default: "https://techcrunch.com/feed/"
	StockMarketPrimaryRSSURL  string // default: CNBC Finance RSS
	StockMarketFallbackRSSURL string // default: SEC Press Releases RSS
	RedditBaseURL             string // deprecated; retained for struct compatibility
	YahooFinanceRSSURL        string // deprecated; retained for struct compatibility
	TMZRSSURL                 string // default: "https://www.tmz.com/rss.xml"
	GoogleTrendsRSSURL        string // default: "https://trends.google.com/trending/rss?geo=US"
	CongressBaseURL           string // default: "https://api.congress.gov"
	GovInfoBillsRSSURL        string // default: "https://www.govinfo.gov/rss/bills.xml"
	NASABaseURL               string // default: "https://api.nasa.gov"
	ArXivAtomURL              string // default: arXiv cs.AI + physics.pop-ph Atom query
	TrueCrimePrimaryRSSURL    string // default: DOJ Press Releases RSS
	CourtListenerBaseURL      string // deprecated; retained for struct compatibility
	TrueCrimeFallbackRSSURL   string // default: Law & Crime RSS
}

// DefaultEndpoints returns a fresh Endpoints populated with the production URLs.
//
// Pre-conditions: none.
// Post-conditions: every active feed field is populated with a verified
// unauthenticated http(s) URL; deprecated legacy fields remain empty.
func DefaultEndpoints() Endpoints {
	return Endpoints{
		WikipediaBaseURL:          "https://en.wikipedia.org",
		HackerNewsBaseURL:         "https://hacker-news.firebaseio.com",
		HackerNewsItemWebBaseURL:  "https://news.ycombinator.com",
		TechCrunchRSSURL:          "https://techcrunch.com/feed/",
		StockMarketPrimaryRSSURL:  "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664",
		StockMarketFallbackRSSURL: "https://www.sec.gov/news/pressreleases.rss",
		TMZRSSURL:                 "https://www.tmz.com/rss.xml",
		GoogleTrendsRSSURL:        "https://trends.google.com/trending/rss?geo=US",
		CongressBaseURL:           "https://api.congress.gov",
		GovInfoBillsRSSURL:        "https://www.govinfo.gov/rss/bills.xml",
		NASABaseURL:               "https://api.nasa.gov",
		ArXivAtomURL:              "https://export.arxiv.org/api/query?search_query=cat:cs.AI+OR+cat:physics.pop-ph&sortBy=submittedDate&sortOrder=descending&max_results=5",
		TrueCrimePrimaryRSSURL:    "https://www.justice.gov/news/rss?type=press_release&m=1",
		TrueCrimeFallbackRSSURL:   "https://lawandcrime.com/feed/",
	}
}

// EndpointsFromEnv reads optional feed URL overrides from lookup.
//
// Pre-conditions: lookup may be nil, in which case an empty Endpoints is
// returned.
// Post-conditions: only environment variables that are present and non-blank
// after trimming are populated; unset variables stay empty so callers can
// merge them with explicit config and DefaultEndpoints.
func EndpointsFromEnv(lookup func(string) (string, bool)) Endpoints {
	if lookup == nil {
		return Endpoints{}
	}
	read := func(key string) string {
		if v, ok := lookup(key); ok {
			return strings.TrimSpace(v)
		}
		return ""
	}
	return Endpoints{
		StockMarketPrimaryRSSURL:  read(EnvStockMarketPrimaryRSSURL),
		StockMarketFallbackRSSURL: read(EnvStockMarketFallbackRSSURL),
		TrueCrimePrimaryRSSURL:    read(EnvTrueCrimePrimaryRSSURL),
		TrueCrimeFallbackRSSURL:   read(EnvTrueCrimeFallbackRSSURL),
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

// WithEnvLookup overrides the environment lookup function used to resolve
// optional endpoint overrides during NewFetcher.
//
// Pre-conditions: fn may be nil (ignored, keeping os.LookupEnv).
// Post-conditions: when fn is non-nil, NewFetcher resolves blank endpoint
// overrides through fn without reading process environment state.
func WithEnvLookup(fn func(string) (string, bool)) FetcherOption {
	return func(f *Fetcher) {
		if fn != nil {
			f.envLookup = fn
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
	envLookup      func(string) (string, bool)
}

// NewFetcher builds a Fetcher from cfg, applying environment overrides for
// blank feed fields and falling back to documented defaults.
//
// Pre-conditions: every non-empty Endpoints field (from cfg or env) must parse
// as an http or https URL with a non-empty host.
// Post-conditions: returns a non-nil *Fetcher with a non-nil http.Client and
// clock; blank Endpoints fields resolve from env overrides then
// DefaultEndpoints, blank UserAgent equals DefaultUserAgent, MaxBodyBytes <= 0
// becomes DefaultMaxBodyBytes and blank NASAAPIKey becomes DefaultNASAAPIKey.
// On invalid input it returns a nil Fetcher and a wrapped ErrInvalidURL or
// ErrInvalidInput, and the error text never contains the API keys.
func NewFetcher(cfg FetcherConfig, opts ...FetcherOption) (*Fetcher, error) {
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
		congressAPIKey: strings.TrimSpace(cfg.CongressAPIKey),
		nasaAPIKey:     nasaKey,
		userAgent:      userAgent,
		maxBodyBytes:   maxBody,
		httpClient:     newDefaultHTTPClient(),
		now:            time.Now,
		envLookup:      os.LookupEnv,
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
	if f.envLookup == nil {
		f.envLookup = os.LookupEnv
	}

	ep := mergeEndpoints(cfg.Endpoints, EndpointsFromEnv(f.envLookup), DefaultEndpoints())
	if err := validateEndpoints(ep); err != nil {
		return nil, err
	}
	f.endpoints = ep
	return f, nil
}

// mergeEndpoints combines explicit endpoints, env overrides and defaults.
//
// Pre-conditions: explicit, envOverrides and defaults are value copies.
// Post-conditions: each field prefers explicit, then envOverrides, then defaults.
func mergeEndpoints(explicit, envOverrides, defaults Endpoints) Endpoints {
	pick := func(a, b, c string) string {
		if v := strings.TrimSpace(a); v != "" {
			return v
		}
		if v := strings.TrimSpace(b); v != "" {
			return v
		}
		return strings.TrimSpace(c)
	}
	return Endpoints{
		WikipediaBaseURL:          pick(explicit.WikipediaBaseURL, envOverrides.WikipediaBaseURL, defaults.WikipediaBaseURL),
		HackerNewsBaseURL:         pick(explicit.HackerNewsBaseURL, envOverrides.HackerNewsBaseURL, defaults.HackerNewsBaseURL),
		HackerNewsItemWebBaseURL:  pick(explicit.HackerNewsItemWebBaseURL, envOverrides.HackerNewsItemWebBaseURL, defaults.HackerNewsItemWebBaseURL),
		TechCrunchRSSURL:          pick(explicit.TechCrunchRSSURL, envOverrides.TechCrunchRSSURL, defaults.TechCrunchRSSURL),
		StockMarketPrimaryRSSURL:  pick(explicit.StockMarketPrimaryRSSURL, envOverrides.StockMarketPrimaryRSSURL, defaults.StockMarketPrimaryRSSURL),
		StockMarketFallbackRSSURL: pick(explicit.StockMarketFallbackRSSURL, envOverrides.StockMarketFallbackRSSURL, defaults.StockMarketFallbackRSSURL),
		RedditBaseURL:             pick(explicit.RedditBaseURL, envOverrides.RedditBaseURL, defaults.RedditBaseURL),
		YahooFinanceRSSURL:        pick(explicit.YahooFinanceRSSURL, envOverrides.YahooFinanceRSSURL, defaults.YahooFinanceRSSURL),
		TMZRSSURL:                 pick(explicit.TMZRSSURL, envOverrides.TMZRSSURL, defaults.TMZRSSURL),
		GoogleTrendsRSSURL:        pick(explicit.GoogleTrendsRSSURL, envOverrides.GoogleTrendsRSSURL, defaults.GoogleTrendsRSSURL),
		CongressBaseURL:           pick(explicit.CongressBaseURL, envOverrides.CongressBaseURL, defaults.CongressBaseURL),
		GovInfoBillsRSSURL:        pick(explicit.GovInfoBillsRSSURL, envOverrides.GovInfoBillsRSSURL, defaults.GovInfoBillsRSSURL),
		NASABaseURL:               pick(explicit.NASABaseURL, envOverrides.NASABaseURL, defaults.NASABaseURL),
		ArXivAtomURL:              pick(explicit.ArXivAtomURL, envOverrides.ArXivAtomURL, defaults.ArXivAtomURL),
		TrueCrimePrimaryRSSURL:    pick(explicit.TrueCrimePrimaryRSSURL, envOverrides.TrueCrimePrimaryRSSURL, defaults.TrueCrimePrimaryRSSURL),
		CourtListenerBaseURL:      pick(explicit.CourtListenerBaseURL, envOverrides.CourtListenerBaseURL, defaults.CourtListenerBaseURL),
		TrueCrimeFallbackRSSURL:   pick(explicit.TrueCrimeFallbackRSSURL, envOverrides.TrueCrimeFallbackRSSURL, defaults.TrueCrimeFallbackRSSURL),
	}
}

// validateEndpoints asserts every non-empty Endpoints field is an http(s) URL
// with a host.
//
// Pre-conditions: ep is a fully merged Endpoints value.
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
		{"StockMarketPrimaryRSSURL", ep.StockMarketPrimaryRSSURL},
		{"StockMarketFallbackRSSURL", ep.StockMarketFallbackRSSURL},
		{"RedditBaseURL", ep.RedditBaseURL},
		{"YahooFinanceRSSURL", ep.YahooFinanceRSSURL},
		{"TMZRSSURL", ep.TMZRSSURL},
		{"GoogleTrendsRSSURL", ep.GoogleTrendsRSSURL},
		{"CongressBaseURL", ep.CongressBaseURL},
		{"GovInfoBillsRSSURL", ep.GovInfoBillsRSSURL},
		{"NASABaseURL", ep.NASABaseURL},
		{"ArXivAtomURL", ep.ArXivAtomURL},
		{"TrueCrimePrimaryRSSURL", ep.TrueCrimePrimaryRSSURL},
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

// redactError scrubs every secret from err's message while preserving its
// sentinel identity.
//
// Pre-conditions: err may be nil.
// Post-conditions: the returned error's Error() text contains neither
// "api_key=" nor a configured API key value; nil stays nil. When err wraps one
// of ErrFeedUnavailable, ErrFeedDecode, ErrFeedPayloadTooLarge, ErrInvalidURL
// or ErrInvalidInput, the returned error still satisfies errors.Is for that
// sentinel.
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
// Post-conditions: returns the first successful parse or the zero time when no
// layout matches.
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
