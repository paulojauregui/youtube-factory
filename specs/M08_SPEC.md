# Milestone M08 Specification: 7-Niche Topic Discovery & PG Deduplication

**Target Worktree:** `/tmp/agy-worktrees/youtube-factory-M08`
**Branch:** `agy-wt/M08` (isolated worktree; do NOT switch branches)
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/discovery/feeds.go`
- `internal/discovery/dedup.go`
- `internal/discovery/feeds_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/discovery && go vet ./internal/discovery/... && go test -v -race ./internal/discovery/...
```

---

## 1. Module & Dependency Contract

- Module path: `github.com/paulojauregui/youtube-factory` (`go 1.27`).
- Package: `package discovery` in `internal/discovery/`.
- Dependencies: **Go standard library + `github.com/paulojauregui/youtube-factory/internal/db` ONLY.**
- Do NOT modify `go.mod` or `go.sum`.
- Zero external XML, RSS, HTTP, or mock/test libraries (`testify`, `gomock`, `gofeed`, etc. are prohibited).

---

## 2. General Engineering Invariants

1. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
2. **Zero Emojis:** Strict ASCII only. No emojis anywhere in source code, comments, error messages, or tests.
3. **Secret Hygiene:** `CongressAPIKey` and `NASAAPIKey` MUST carry `json:"-"` struct tags and MUST NEVER appear in any error message, log string, or formatted output. Strip or redact raw `*url.Error` (and any query parameter containing `api_key=...`) before wrapping and returning HTTP errors to callers.
4. **Bounded HTTP I/O & Timeouts:**
   - Default `*http.Client` uses a configured `*http.Transport` with `DialContext` timeout `10s`, `TLSHandshakeTimeout: 10s`, `ResponseHeaderTimeout: 15s`, `IdleConnTimeout: 60s`, and `Timeout: DefaultHTTPTimeout` (`15s`).
   - Every HTTP request MUST be constructed via `http.NewRequestWithContext` and include the `User-Agent` header (`FetcherConfig.UserAgent`, defaulting to `DefaultUserAgent`).
   - Every HTTP response body MUST be bounded with `io.LimitReader(resp.Body, maxBodyBytes+1)` (default `DefaultMaxBodyBytes = 4 << 20`, returning a wrapped `ErrFeedPayloadTooLarge` if `len(body) > maxBodyBytes`) and always closed via `defer resp.Body.Close()`.
5. **Concurrency Safety:** `*Fetcher` and `*Service` MUST be immutable after construction and safe for concurrent calls under `-race`.

---

## 3. Contract for `internal/discovery/feeds.go`

### 3.1 Constants & Sentinel Errors

```go
const (
	DefaultUserAgent               = "HeadlessYouTubeFactory/1.0 (+https://github.com/paulojauregui)"
	DefaultFetchLimit              = 6
	DefaultHistoryFetchLimit       = 8
	DefaultTrueCrimeFetchLimit     = 5
	DefaultMaxSummaryRunes         = 500
	DefaultMaxBodyBytes      int64 = 4 << 20
	DefaultHTTPTimeout             = 15 * time.Second
	DefaultNASAAPIKey              = "DEMO_KEY"
)

var (
	ErrInvalidNiche        = errors.New("discovery: unsupported niche")
	ErrInvalidInput        = errors.New("discovery: invalid input")
	ErrInvalidURL          = errors.New("discovery: invalid source url")
	ErrFeedUnavailable     = errors.New("discovery: upstream feed unavailable")
	ErrFeedDecode          = errors.New("discovery: failed to decode feed payload")
	ErrFeedPayloadTooLarge = errors.New("discovery: feed payload exceeds size limit")
	ErrNoTopicsFound       = errors.New("discovery: no topics found")
)
```

### 3.2 Niche Enum (7 Channels from `config/channels.yaml`)

```go
type Niche string

const (
	NicheHistory      Niche = "history"
	NicheTechNews     Niche = "tech-news"
	NicheStockMarket  Niche = "stock-market"
	NicheCelebrity    Niche = "celebrity"
	NichePoliticsLaws Niche = "politics-laws"
	NicheScience      Niche = "science"
	NicheTrueCrime    Niche = "true-crime"
)
```

- `AllNiches() []Niche`: returns a fresh slice copy of all 7 niches in deterministic order (`history`, `tech-news`, `stock-market`, `celebrity`, `politics-laws`, `science`, `true-crime`).
- `(n Niche) Valid() bool`: returns `true` if and only if `n` equals one of the 7 declared `Niche` constants.

### 3.3 Domain & Configuration Types

- `RawCandidate`:
```go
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
```

- `Endpoints` (all base URLs injectable for `httptest.Server` mocks; zero-valued fields fall back to `DefaultEndpoints()`):
```go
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
```
- `DefaultEndpoints() Endpoints`: returns a fresh `Endpoints` populated with all documented default URLs (with `TrueCrimeFallbackRSSURL` empty).

- `FetcherConfig`:
```go
type FetcherConfig struct {
	Endpoints      Endpoints `json:"endpoints"`
	CongressAPIKey string    `json:"-"`
	NASAAPIKey     string    `json:"-"`
	UserAgent      string    `json:"user_agent"`
	MaxBodyBytes   int64     `json:"max_body_bytes"`
}
```

- `FetcherOption` (`type FetcherOption func(*Fetcher)`):
  - `WithHTTPClient(hc *http.Client) FetcherOption`: overrides default `*http.Client` when `hc != nil`.
  - `WithNowFunc(fn func() time.Time) FetcherOption`: overrides clock function when `fn != nil`.

- `FeedFetcher` consumer interface + compile-time assertion:
```go
type FeedFetcher interface {
	Fetch(ctx context.Context, niche Niche, limit int) ([]RawCandidate, error)
}

var _ FeedFetcher = (*Fetcher)(nil)
```

- `NewFetcher(cfg FetcherConfig, opts ...FetcherOption) (*Fetcher, error)`:
  - Fills any blank `Endpoints` field (except `TrueCrimeFallbackRSSURL`) from `DefaultEndpoints()`.
  - Defaults `UserAgent` to `DefaultUserAgent` if blank, `MaxBodyBytes` to `DefaultMaxBodyBytes` if `<= 0`, `NASAAPIKey` to `DefaultNASAAPIKey` if blank, and `now` to `time.Now`.
  - Validates that every non-empty URL in `Endpoints` parses as an `http` or `https` URL with a non-empty host; otherwise returns a wrapped `ErrInvalidURL`.

### 3.4 Seven Niche Adapters

- `(f *Fetcher) Fetch(ctx context.Context, niche Niche, limit int) ([]RawCandidate, error)`:
  - Validates `f != nil` and `limit >= 0` (`ErrInvalidInput` on violation) and `niche.Valid()` (`ErrInvalidNiche` on violation).
  - Dispatches to the corresponding niche method (`limit == 0` uses each niche's default).
- Exported per-niche methods:
  1. `(f *Fetcher) FetchHistory(ctx context.Context, date time.Time, limit int) ([]RawCandidate, error)`:
     - Uses `f.now().UTC()` if `date.IsZero()`. Default `limit` is `DefaultHistoryFetchLimit` (`8`).
     - Requests `<WikipediaBaseURL>/api/rest_v1/feed/onthisday/selected/<MM>/<DD>`.
     - Parses `selected[]`: `Title` is `fmt.Sprintf("[%d] %s", ev.Year, text)` when `ev.Year != 0` else `text`; `Summary` is `cleanText(pages[0].Extract)` (fallback `cleanText(text)`, truncated to `DefaultMaxSummaryRunes`); `SourceURL` is `pages[0].ContentURLs.Desktop.Page` (fallback request URL); `SourceName` is `"wikipedia-onthisday"`.
     - Sets `PublishedAt` to `time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, time.UTC)`.
  2. `(f *Fetcher) FetchTechNews(ctx context.Context, limit int) ([]RawCandidate, error)`:
     - Default `limit` is `DefaultFetchLimit` (`6`).
     - Primary: GET `<HackerNewsBaseURL>/v0/topstories.json` (slice first `limit` IDs), then GET `<HackerNewsBaseURL>/v0/item/<id>.json`.
       - Extracts `Title` (skips items with blank title or deleted/missing item without aborting the batch unless all fail).
       - Sets `Upvotes: item.Score`, `Comments: item.Descendants`, `HasEngagement: true`.
       - Sets `PublishedAt: time.Unix(item.Time, 0).UTC()` when `item.Time > 0`.
       - Sets `Summary: fmt.Sprintf("Hacker News trending story (%d points, %d comments): %s", item.Score, item.Descendants, title)`.
       - Sets `SourceURL: item.URL` (fallback `<HackerNewsItemWebBaseURL>/item?id=<id>`).
       - Sets `SourceName: "hackernews"`.
     - Fallback (when primary errors or yields 0 valid candidates): fetch and parse RSS/Atom from `<TechCrunchRSSURL>` with `SourceName: "techcrunch-rss"`. If fallback also fails, return wrapped/joined error.
  3. `(f *Fetcher) FetchStockMarket(ctx context.Context, limit int) ([]RawCandidate, error)`:
     - Default `limit` is `DefaultFetchLimit` (`6`).
     - Primary: GET `<RedditBaseURL>/r/wallstreetbets/hot.json?limit=<limit>`.
       - Skips `stickied == true` or blank `title`.
       - Sets `Upvotes: post.Ups`, `Comments: post.NumComments`, `HasEngagement: true`.
       - Sets `PublishedAt: time.Unix(int64(post.CreatedUTC), 0).UTC()` when `post.CreatedUTC > 0`.
       - Sets `Summary: cleanText(post.Selftext)` (fallback `title`, truncated to `DefaultMaxSummaryRunes`).
       - Sets `SourceURL: joinBaseURL(RedditBaseURL, post.Permalink)` (or absolute URL if `permalink` already has scheme).
       - Sets `SourceName: "reddit-wsb"`.
     - Fallback (when primary errors or yields 0 non-stickied candidates): fetch and parse RSS/Atom from `<YahooFinanceRSSURL>` with `SourceName: "yahoo-finance-rss"`.
  4. `(f *Fetcher) FetchCelebrity(ctx context.Context, limit int) ([]RawCandidate, error)`:
     - Default `limit` is `DefaultFetchLimit` (`6`).
     - Primary: fetch and parse RSS/Atom from `<TMZRSSURL>` with `SourceName: "tmz-rss"`.
     - Fallback (when primary errors or yields 0 candidates): fetch and parse RSS/Atom from `<GoogleTrendsRSSURL>` with `SourceName: "google-trends-rss"`.
  5. `(f *Fetcher) FetchPoliticsLaws(ctx context.Context, limit int) ([]RawCandidate, error)`:
     - Default `limit` is `DefaultFetchLimit` (`6`).
     - Primary (only when `strings.TrimSpace(f.congressAPIKey) != ""`): GET `<CongressBaseURL>/v3/bill?api_key=<key>&limit=<limit>&format=json`.
       - NEVER include `CongressAPIKey` in any returned error.
       - Parses `bills[]`: `Title: strings.TrimSpace(fmt.Sprintf("%s %s: %s", b.Type, b.Number, b.Title))` (if both `Type` and `Number` empty, just `b.Title`); `Summary: "Latest Action: " + cleanText(b.LatestAction.Text)` (fallback `Title`); `SourceURL: b.URL` (fallback `"https://www.congress.gov"`); `PublishedAt` parsed from `latestAction.actionDate` (`2006-01-02`) or `updateDate`; `SourceName: "congress-gov"`.
     - Fallback (when `CongressAPIKey == ""` or primary errors or yields 0 candidates): fetch and parse RSS/Atom from `<GovInfoBillsRSSURL>` with `SourceName: "govinfo-bills-rss"`.
  6. `(f *Fetcher) FetchScience(ctx context.Context, limit int) ([]RawCandidate, error)`:
     - Default `limit` is `DefaultFetchLimit` (`6` total combined).
     - Queries two independent sources:
       - NASA APOD: GET `<NASABaseURL>/planetary/apod?api_key=<NASAAPIKey>`. NEVER include `NASAAPIKey` in any returned error. Parses `Title: "NASA APOD: " + title`, `Summary: cleanText(explanation)` (truncated to `DefaultMaxSummaryRunes`), `SourceURL: hdurl` -> `url` -> `"https://apod.nasa.gov"`, `PublishedAt` parsed from `date` (`2006-01-02`), `SourceName: "nasa-apod"`.
       - arXiv Atom: fetch and parse RSS/Atom from `<ArXivAtomURL>` with `SourceName: "arxiv-atom"`.
     - Resilient partial success: if one source fails and the other succeeds with `>= 1` candidate, return the succeeded candidates capped at `limit`. Return wrapped error only if BOTH sources fail (or yield error + 0 results).
  7. `(f *Fetcher) FetchTrueCrime(ctx context.Context, limit int) ([]RawCandidate, error)`:
     - Default `limit` is `DefaultTrueCrimeFetchLimit` (`5`).
     - Primary: GET `<CourtListenerBaseURL>/api/rest/v4/search/?q=criminal+homicide&type=o`.
       - Parses `results[]` (up to `limit`): `Title: caseName` (fallback `"Notable Court Opinion"`); `Summary: cleanText(snippet)` (fallback `Title`, truncated to `DefaultMaxSummaryRunes`); `SourceURL: joinBaseURL(CourtListenerBaseURL, absolute_url)`; `PublishedAt` parsed from `dateFiled` (`2006-01-02`); `SourceName: "courtlistener"`.
     - Optional fallback: if primary fails or returns 0 candidates AND `f.endpoints.TrueCrimeFallbackRSSURL != ""`, fetch and parse RSS/Atom from `TrueCrimeFallbackRSSURL` with `SourceName: "true-crime-rss"`.

### 3.5 Shared RSS 2.0 & Atom 1.0 Parser

- `ParseFeedXML(r io.Reader, niche Niche, sourceName, fallbackURL string, limit int) ([]RawCandidate, error)`:
  - Validates `r != nil`, `niche.Valid()`, `limit >= 0` (`limit == 0` uses `DefaultFetchLimit`).
  - Decodes `<rss>` (`<channel><item>`) or `<feed>` (`<entry>`) using `encoding/xml`. Returns wrapped `ErrFeedDecode` on malformed XML or unknown root element.
  - Strips HTML tags (`<[^>]+>`), decodes HTML entities (`html.UnescapeString`), collapses whitespace, and truncates `Summary` to `DefaultMaxSummaryRunes` runes (falling back to `Title` if empty).
  - For Atom `<link>`, prefers `rel="alternate"` or empty `rel` `href` attribute; falls back to first non-empty `href`, then `<id>`, then `fallbackURL`.
  - Parses `pubDate` / `published` / `updated` across standard layouts: `time.RFC1123Z`, `time.RFC1123`, `time.RFC822Z`, `time.RFC822`, `time.RFC3339`, `time.RFC3339Nano`, `"2006-01-02"`, `"Mon, 2 Jan 2006 15:04:05 -0700"`, `"Mon, 2 Jan 2006 15:04:05 MST"`.
  - Skips entries whose trimmed title is empty; caps output at `limit`.

---

## 4. Contract for `internal/discovery/dedup.go`

### 4.1 Constants

```go
const (
	TopicStatusDiscovered = "DISCOVERED"
	DefaultScoreUpvotes   = 50
	DefaultScoreComments  = 10
	DefaultScoreAgeHours  = 4.0
	DefaultDiscoveryLimit = 10
)
```

### 4.2 Consumer Store Interface

```go
type TopicStore interface {
	UpsertTopic(ctx context.Context, topic db.Topic) (db.Topic, bool, error)
	ListPendingTopics(ctx context.Context, channelID int64, limit int) ([]db.Topic, error)
}

var _ TopicStore = (*db.Store)(nil)
```

### 4.3 URL Normalization & SHA-256 Hashing

- `NormalizeURL(rawURL string) (string, error)`:
  - Trims whitespace and parses via `url.Parse`.
  - Requires `http` or `https` scheme (case-insensitive) and non-empty hostname; otherwise returns wrapped `ErrInvalidURL`.
  - Lowercases scheme and host; strips default port (`:80` for `http`, `:443` for `https`).
  - Clears `Fragment`.
  - Strips tracking query parameters (`utm_*` case-insensitive, `fbclid`, `gclid`, `ref`, `mc_cid`, `mc_eid`, `si`) and re-encodes remaining query parameters deterministically (`q.Encode()`).
  - Normalizes empty path to `/` and trims trailing `/` on non-root paths (`/a/b/` -> `/a/b`, `/` remains `/`).
- `ComputeSourceURLHash(rawURL string) (string, error)`:
  - Calls `NormalizeURL(rawURL)` and returns the lowercase 64-character hex SHA-256 digest of the canonical URL string.

### 4.4 Trending Score & Candidate Ranking

- `ComputeTrendingScore(title string, upvotes, comments int, ageHours float64) float64`:
  - Clamps `upvotes < 0` to `0`, `comments < 0` to `0`, and `ageHours < 0` or `math.IsNaN(ageHours)` to `0`.
  - `engagement = math.Min(100.0, 20.0 * math.Log1p(float64(upvotes) + 2.0*float64(comments)))`
  - `recency = 0.0` if `math.IsInf(ageHours, 1)` else `100.0 * math.Exp(-ageHours / 24.0)`
  - Specificity $B_{\text{specificity}}$:
    - `100.0` if `title` matches concrete numbers/years/dollar amounts/percentages: use regex `(?:^|[\s(\["'])\$\d[\d,.]*|\b\d{4}\b|\b\d+(?:\.\d+)?%` so `"$500"`, `"$1.2B"`, `"1969"`, `"42%"`, `"3.5%"` all match cleanly in Go RE2 (avoid `\b\$` since space + `$` has no word boundary!).
    - `75.0` else if `title` matches conflict/action verbs (`\b(?i:bans?|banned|sues?|sued|warns?|warned|crashes?|crashed|collapses?|collapsed|arrested|indicted|vetoes?|vetoed|strikes?|struck|exposes?|exposed|surges?|surged|plunges?|plunged|overturns?|overturned|breaks?|broke)\b`).
    - `40.0` otherwise.
  - Score = `math.Round((0.55*engagement + 0.30*recency + 0.15*specificity)*100) / 100`, clamped to `[0.0, 100.0]`.

- `ScoreCandidate(c RawCandidate, now time.Time) float64`:
  - Uses `c.Upvotes` and `c.Comments` when `c.HasEngagement` is true; otherwise defaults to `DefaultScoreUpvotes` (`50`) and `DefaultScoreComments` (`10`).
  - Computes `ageHours = now.Sub(c.PublishedAt).Hours()` when `!c.PublishedAt.IsZero()` (clamped `>= 0`); otherwise defaults to `DefaultScoreAgeHours` (`4.0`).
  - Delegates to `ComputeTrendingScore`.

- `RankedCandidate`:
```go
type RankedCandidate struct {
	RawCandidate
	CanonicalURL  string  `json:"canonical_url"`
	SourceURLHash string  `json:"source_url_hash"`
	TrendingScore float64 `json:"trending_score"`
}
```

- `RankCandidates(candidates []RawCandidate, now time.Time) (ranked []RankedCandidate, skipped int)`:
  - Trims `Title` and `Summary`; skips any candidate with blank `Title` or invalid `SourceURL` (incrementing `skipped`).
  - Normalizes `SourceURL`, computes `SourceURLHash` and `TrendingScore` via `ScoreCandidate`.
  - Deduplicates in-batch by `SourceURLHash` (retaining higher `TrendingScore`; tie-break: longer `Summary`, then earlier candidate).
  - Sorts descending by `TrendingScore`, then `PublishedAt` descending, then `SourceURLHash` ascending.

### 4.5 PostgreSQL Deduplicating Service

- `DiscoveryResult`:
```go
type DiscoveryResult struct {
	ChannelID  int64      `json:"channel_id"`
	Niche      Niche      `json:"niche"`
	Fetched    int        `json:"fetched"`
	Ranked     int        `json:"ranked"`
	Inserted   int        `json:"inserted"`
	Duplicates int        `json:"duplicates"`
	Skipped    int        `json:"skipped"`
	NewTopics  []db.Topic `json:"new_topics"`
	AllTopics  []db.Topic `json:"all_topics"`
}
```

- `ServiceOption` (`type ServiceOption func(*Service)`):
  - `WithServiceNowFunc(fn func() time.Time) ServiceOption`

- `Service` & `NewService(fetcher FeedFetcher, store TopicStore, opts ...ServiceOption) (*Service, error)`:
  - Rejects nil `fetcher` or nil `store` with wrapped `ErrInvalidInput`.

- `(s *Service) DiscoverChannel(ctx context.Context, channelID int64, niche Niche, limit int) (DiscoveryResult, error)`:
  - Validates `s != nil`, `channelID > 0`, `limit >= 0` (`ErrInvalidInput`), and `niche.Valid()` (`ErrInvalidNiche`).
  - When `limit == 0`, uses `DefaultDiscoveryLimit`.
  - Calls `s.fetcher.Fetch(ctx, niche, limit)`.
  - Calls `RankCandidates(raw, now)`.
  - For each ranked candidate in descending score order, calls `s.store.UpsertTopic(ctx, db.Topic{ChannelID: channelID, SourceURLHash: rc.SourceURLHash, Title: rc.Title, Summary: rc.Summary, SourceURL: rc.CanonicalURL, TrendingScore: rc.TrendingScore, Status: TopicStatusDiscovered, DiscoveredAt: now})`.
  - Propagates store errors immediately; tallies `Inserted`, `Duplicates`, `NewTopics`, `AllTopics`.

- `(s *Service) SelectTopTopic(ctx context.Context, channelID int64, niche Niche, limit int) (db.Topic, error)`:
  - Calls `DiscoverChannel(ctx, channelID, niche, limit)`.
  - If `len(res.NewTopics) > 0`, returns `res.NewTopics[0]`.
  - Otherwise calls `s.store.ListPendingTopics(ctx, channelID, 1)`; if non-empty returns `pending[0]`; otherwise returns `ErrNoTopicsFound`.

---

## 5. Unit & Mock Tests Contract (`internal/discovery/feeds_test.go`)

All tests MUST be 100% offline and deterministic using `net/http/httptest` and an in-memory `TopicStore` test double (ZERO live internet calls, ZERO third-party mock libraries):
1. All 7 niches nominal `httptest.Server` tests + fallback paths:
   - `history` (Wikipedia OnThisDay JSON, date formatting, page extract, missing page fallback).
   - `tech-news` (Hacker News `/v0/topstories.json` + `/v0/item/{id}.json` + engagement fields + item URL fallback + TechCrunch RSS fallback when HN fails).
   - `stock-market` (Reddit `r/wallstreetbets/hot.json` skipping stickied posts + Yahoo Finance RSS fallback when Reddit returns 429/500).
   - `celebrity` (TMZ RSS + Google Trends RSS fallback when TMZ fails).
   - `politics-laws` (Congress.gov REST JSON when `CongressAPIKey` set + GovInfo Bills RSS fallback when key empty or Congress returns 500 + assertion that `CongressAPIKey` is NEVER leaked in error text or JSON marshal).
   - `science` (NASA APOD JSON + arXiv Atom XML combined + partial resilience when NASA fails but arXiv succeeds + error when both fail + assertion that `NASAAPIKey` is NEVER leaked in error text).
   - `true-crime` (CourtListener REST v4 JSON with HTML snippet stripping + optional RSS fallback).
2. `ParseFeedXML` tests: RSS 2.0, Atom 1.0 (`rel="alternate"`), HTML stripping & entity unescaping, summary rune truncation, multiple date formats, malformed XML -> `ErrFeedDecode`.
3. Oversized payload protection (`MaxBodyBytes` exceeded -> `ErrFeedPayloadTooLarge`) and `NewFetcher` invalid endpoint URL / invalid niche / negative limit validation.
4. `NormalizeURL` & `ComputeSourceURLHash` table tests: scheme/host case folding, default port stripping (`:80`, `:443`), fragment stripping, tracking param removal (`utm_source`, `utm_medium`, `fbclid`, `gclid`, `ref`, `mc_cid`, `mc_eid`, `si`), query param order invariance, meaningful param preservation (`?id=42`), trailing slash normalization, invalid URL rejection (`ErrInvalidURL`).
5. `ComputeTrendingScore` & `ScoreCandidate` tests: bounds `[0, 100]`, monotonic engagement, monotonic recency decay, specificity tiers (`$500`, `$1.2B`, `1969`, `42%` -> `100`; conflict verb `"Senate Bans..."` -> `75`; plain title -> `40`), negative/NaN/+Inf clamping, default priors when `HasEngagement == false`.
6. `RankCandidates` tests: in-batch deduplication on equivalent URLs keeping higher score, invalid/blank title skipping, deterministic sorting and tie-breaking.
7. `Service.DiscoverChannel` & `Service.SelectTopTopic` tests with fake `TopicStore`:
   - First run inserts all ranked unique topics, returns highest-ranked topic.
   - Second run with same feed yields `Inserted == 0`, `Duplicates == N`, and `SelectTopTopic` falls back to `ListPendingTopics`.
   - Empty feed + empty pending queue -> `ErrNoTopicsFound`.
   - Store error propagation.
8. Concurrency test under `-race`: concurrent `Fetcher.Fetch` and `Service.DiscoverChannel` across all 7 niches simultaneously against an `httptest.Server`.
