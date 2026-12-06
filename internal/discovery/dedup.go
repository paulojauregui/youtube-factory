package discovery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"net"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// Discovery tuning and status constants shared by the discovery pipeline.
//
// Pre-conditions: none (compile-time declarations).
// Post-conditions: each constant is an immutable, ASCII-only literal usable as a
// default by callers that do not supply their own values.
const (
	// TopicStatusDiscovered is the initial persisted status of a topic that has
	// been discovered but not yet selected, scripted, or produced.
	TopicStatusDiscovered = "DISCOVERED"
	// DefaultScoreUpvotes is the upvote count assumed when a candidate carries no
	// reported engagement.
	DefaultScoreUpvotes = 50
	// DefaultScoreComments is the comment count assumed when a candidate carries
	// no reported engagement.
	DefaultScoreComments = 10
	// DefaultScoreAgeHours is the age in hours assumed when a candidate exposes no
	// publish timestamp.
	DefaultScoreAgeHours = 4.0
	// DefaultDiscoveryLimit is the number of pending topics returned when a caller
	// requests a non-positive limit.
	DefaultDiscoveryLimit = 10
)

// TopicStore is the persistence contract the discovery service depends on.
//
// Pre-conditions: implementations are safe for concurrent use and treat topic
// identity as (channel, source_url_hash).
// Post-conditions: UpsertTopic is idempotent for identical canonical sources and
// ListPendingTopics returns only topics awaiting production, ordered deterministically.
type TopicStore interface {
	// UpsertTopic inserts or updates a topic and reports whether it was created.
	//
	// Pre-conditions: ctx is non-nil; topic carries a non-empty Title, CanonicalURL
	// and SourceURLHash.
	// Post-conditions: returns the persisted topic and true when a new row was
	// created, or the existing row and false when an equivalent row already existed;
	// returns a non-nil error and an unusable topic on failure.
	UpsertTopic(ctx context.Context, topic db.Topic) (db.Topic, bool, error)

	// ListPendingTopics returns up to limit topics queued for the given channel.
	//
	// Pre-conditions: ctx is non-nil; channelID identifies an existing channel;
	// limit, when positive, bounds the result size.
	// Post-conditions: returns a deterministic slice of length at most limit, or a
	// non-nil error and a nil slice on failure.
	ListPendingTopics(ctx context.Context, channelID int64, limit int) ([]db.Topic, error)
}

// Compile-time proof that the production store satisfies TopicStore.
//
// Pre-conditions: db.Store exposes the TopicStore method set.
// Post-conditions: compilation fails if TopicStore and db.Store drift apart.
var _ TopicStore = (*db.Store)(nil)

// trackingQueryParams lists query parameters stripped from every canonical URL
// because they carry attribution or tracking state rather than content identity.
// Keys are compared case-insensitively.
//
// Pre-conditions: the map is only read after package initialization.
// Post-conditions: lookups are exact-key (lowercase) matches; utm_* prefixes are
// handled separately by NormalizeURL.
var trackingQueryParams = map[string]struct{}{
	"fbclid": {},
	"gclid":  {},
	"ref":    {},
	"mc_cid": {},
	"mc_eid": {},
	"si":     {},
}

// Signals used by ComputeTrendingScore to grade title specificity. A concrete
// monetary, numeric or year token scores highest; a breaking-news verb is the mid
// tier; everything else falls to the baseline.
//
// Pre-conditions: patterns are compiled once at initialization and never mutated.
// Post-conditions: MatchString is side-effect free for any input title.
var (
	specificNumericRe = regexp.MustCompile(`(?:^|[\s(\["'])\$\d[\d,.]*|\b\d{4}\b|\b\d+(?:\.\d+)?%`)
	specificVerbRe    = regexp.MustCompile(`\b(?i:bans?|banned|sues?|sued|warns?|warned|crashes?|crashed|collapses?|collapsed|arrested|indicted|vetoes?|vetoed|strikes?|struck|exposes?|exposed|surges?|surged|plunges?|plunged|overturns?|overturned|breaks?|broke)\b`)
)

// NormalizeURL reduces a raw URL to a canonical, dedup-friendly form.
//
// Pre-conditions: rawURL is a candidate URL string; surrounding whitespace is
// tolerated. The URL must parse and use the http or https scheme with a non-empty
// hostname.
// Post-conditions: on success the returned URL has a lowercased scheme and host, no
// default port, no fragment, tracking query parameters removed with the remainder
// sorted, and a path without duplicated or trailing slash ("/" stays "/"). On failure
// an empty string and an error wrapping ErrInvalidURL are returned.
func NormalizeURL(rawURL string) (string, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", fmt.Errorf("%w: url is empty", ErrInvalidURL)
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidURL, err)
	}

	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("%w: unsupported scheme %q", ErrInvalidURL, u.Scheme)
	}
	if u.Hostname() == "" {
		return "", fmt.Errorf("%w: missing host", ErrInvalidURL)
	}
	u.Scheme = scheme
	u.Host = strings.ToLower(u.Host)

	host := u.Hostname()
	port := u.Port()
	if port == "80" && u.Scheme == "http" {
		port = ""
	}
	if port == "443" && u.Scheme == "https" {
		port = ""
	}
	if port == "" {
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
		u.Host = host
	} else {
		u.Host = net.JoinHostPort(host, port)
	}

	u.Fragment = ""
	u.RawFragment = ""

	q := u.Query()
	for key := range q {
		lower := strings.ToLower(key)
		if strings.HasPrefix(lower, "utm_") {
			q.Del(key)
			continue
		}
		if _, ok := trackingQueryParams[lower]; ok {
			q.Del(key)
		}
	}
	u.RawQuery = q.Encode()
	u.ForceQuery = false

	path := u.Path
	if path == "" {
		path = "/"
	}
	if path != "/" {
		path = strings.TrimRight(path, "/")
		if path == "" {
			path = "/"
		}
	}
	u.Path = path
	u.RawPath = ""

	return u.String(), nil
}

// ComputeSourceURLHash returns the stable SHA-256 identity of a source URL.
//
// Pre-conditions: rawURL satisfies the NormalizeURL pre-conditions.
// Post-conditions: returns a lowercase 64 character hex digest of the canonical URL so
// that URLs differing only by scheme case, default port, fragment, tracking parameters
// or trailing slash share one hash; returns an empty string and a wrapping error when
// normalization fails.
func ComputeSourceURLHash(rawURL string) (string, error) {
	normalized, err := NormalizeURL(rawURL)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:]), nil
}

// ComputeTrendingScore blends engagement, recency and title specificity into a
// comparable score.
//
// Pre-conditions: title is a candidate title; upvotes and comments are raw counts,
// negative values being treated as zero; ageHours is the age at scoring time and any
// negative or NaN value is treated as zero.
// Post-conditions: returns a score rounded to two decimals inside the inclusive range
// [0.0, 100.0], weighted 55 percent engagement, 30 percent recency and 15 percent
// specificity, and never panics for any numeric input.
func ComputeTrendingScore(title string, upvotes, comments int, ageHours float64) float64 {
	if upvotes < 0 {
		upvotes = 0
	}
	if comments < 0 {
		comments = 0
	}
	if ageHours < 0 || math.IsNaN(ageHours) {
		ageHours = 0.0
	}

	engagement := math.Min(100.0, 20.0*math.Log1p(float64(upvotes)+2.0*float64(comments)))

	var recency float64
	if math.IsInf(ageHours, 1) {
		recency = 0.0
	} else {
		recency = 100.0 * math.Exp(-ageHours/24.0)
	}

	specificity := 40.0
	switch {
	case specificNumericRe.MatchString(title):
		specificity = 100.0
	case specificVerbRe.MatchString(title):
		specificity = 75.0
	}

	score := math.Round((0.55*engagement+0.30*recency+0.15*specificity)*100) / 100
	if score < 0.0 {
		score = 0.0
	}
	if score > 100.0 {
		score = 100.0
	}
	return score
}

// ScoreCandidate scores a raw candidate at a fixed point in time.
//
// Pre-conditions: now is the scoring instant; a zero now means "use the current UTC
// time". Candidates without reported engagement fall back to the DefaultScore*
// constants, and candidates without a publish timestamp fall back to
// DefaultScoreAgeHours.
// Post-conditions: returns exactly ComputeTrendingScore over the resolved inputs, so
// the same candidate and instant always yield the same score.
func ScoreCandidate(c RawCandidate, now time.Time) float64 {
	upvotes := DefaultScoreUpvotes
	comments := DefaultScoreComments
	if c.HasEngagement {
		upvotes = c.Upvotes
		comments = c.Comments
	}

	if now.IsZero() {
		now = time.Now().UTC()
	}

	ageHours := DefaultScoreAgeHours
	if !c.PublishedAt.IsZero() {
		ageHours = now.Sub(c.PublishedAt).Hours()
		if ageHours < 0 {
			ageHours = 0.0
		}
	}

	return ComputeTrendingScore(c.Title, upvotes, comments, ageHours)
}

// RankedCandidate is a RawCandidate enriched with the canonical identity and score
// used for persistence and ranking.
//
// Pre-conditions: CanonicalURL and SourceURLHash were produced from the embedded
// candidate's SourceURL by NormalizeURL and ComputeSourceURLHash, and TrendingScore
// was produced by ScoreCandidate.
// Post-conditions: the value is safe to serialize; the JSON keys canonical_url,
// source_url_hash and trending_score are stable contract surface.
type RankedCandidate struct {
	RawCandidate

	CanonicalURL  string  `json:"canonical_url"`
	SourceURLHash string  `json:"source_url_hash"`
	TrendingScore float64 `json:"trending_score"`
}

// isBetterRankedCandidate reports whether candidate a outranks candidate b within one
// in-batch dedup group.
//
// Pre-conditions: a and b share a SourceURLHash; indexA and indexB are the positions
// of a and b within the working slice at call time.
// Post-conditions: returns true only when a wins the documented order (higher score,
// then longer summary, then earlier position); ties return false so the incumbent
// candidate is retained.
func isBetterRankedCandidate(a RankedCandidate, indexA int, b RankedCandidate, indexB int) bool {
	if a.TrendingScore != b.TrendingScore {
		return a.TrendingScore > b.TrendingScore
	}
	if len(a.Summary) != len(b.Summary) {
		return len(a.Summary) > len(b.Summary)
	}
	return indexA < indexB
}

// RankCandidates cleans, canonicalizes, scores, deduplicates and orders candidates.
//
// Pre-conditions: candidates may be nil or empty and may contain duplicate or invalid
// sources; now is the scoring instant, zero meaning the current UTC time.
// Post-conditions: every returned candidate has a trimmed Title and Summary, a
// non-empty CanonicalURL, a valid SourceURLHash and a TrendingScore; entries sharing a
// SourceURLHash collapse to their best representative (higher score, then longer
// summary, then earlier input position); the slice is ordered by descending
// TrendingScore, then descending PublishedAt, then ascending SourceURLHash; skipped
// counts the discarded blank-title and invalid-URL entries.
func RankCandidates(candidates []RawCandidate, now time.Time) ([]RankedCandidate, int) {
	ranked := make([]RankedCandidate, 0, len(candidates))
	if len(candidates) == 0 {
		return ranked, 0
	}

	skipped := 0
	// bestSlotByHash maps a source hash to the index in ranked holding its current
	// representative, so dedup keeps the "earlier candidate" tie-break stable even
	// after a later entry replaces it.
	bestSlotByHash := make(map[string]int, len(candidates))

	for i := range candidates {
		c := candidates[i]
		c.Title = strings.TrimSpace(c.Title)
		c.Summary = strings.TrimSpace(c.Summary)

		if c.Title == "" {
			skipped++
			continue
		}

		canonical, err := NormalizeURL(c.SourceURL)
		if err != nil {
			skipped++
			continue
		}
		hash, err := ComputeSourceURLHash(c.SourceURL)
		if err != nil || hash == "" {
			skipped++
			continue
		}

		c.SourceURL = canonical
		placed := RankedCandidate{
			RawCandidate:  c,
			CanonicalURL:  canonical,
			SourceURLHash: hash,
			TrendingScore: ScoreCandidate(c, now),
		}

		slot, seen := bestSlotByHash[hash]
		if !seen {
			bestSlotByHash[hash] = len(ranked)
			ranked = append(ranked, placed)
			continue
		}
		// The incumbent keeps its original input position, so only a strict
		// improvement may displace it.
		if isBetterRankedCandidate(placed, len(ranked), ranked[slot], slot) {
			ranked[slot] = placed
		}
	}

	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].TrendingScore != ranked[j].TrendingScore {
			return ranked[i].TrendingScore > ranked[j].TrendingScore
		}
		if !ranked[i].PublishedAt.Equal(ranked[j].PublishedAt) {
			return ranked[i].PublishedAt.After(ranked[j].PublishedAt)
		}
		return ranked[i].SourceURLHash < ranked[j].SourceURLHash
	})

	return ranked, skipped
}

// DiscoveryResult reports the outcome of one discovery pass for a single channel.
//
// Pre-conditions: the value is produced by Service.DiscoverChannel and is never
// mutated by callers; NewTopics and AllTopics hold rows already persisted by the
// TopicStore.
// Post-conditions: Fetched counts raw fetcher output, Ranked counts surviving
// candidates, and Inserted+Duplicates equals Ranked; NewTopics is a subset of
// AllTopics and both are ordered by descending TrendingScore.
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

// ServiceOption customizes a Service during construction.
//
// Pre-conditions: the option is only invoked by NewService on a freshly built,
// not-yet-published Service value.
// Post-conditions: an option mutates only unexported Service fields; it must not
// start goroutines or perform I/O.
type ServiceOption func(*Service)

// WithServiceNowFunc returns a ServiceOption overriding the Service clock.
//
// Pre-conditions: fn is a function returning the current instant, or nil.
// Post-conditions: when fn is non-nil the Service uses fn instead of time.Now,
// enabling deterministic scoring in tests; when fn is nil the Service keeps its
// default UTC clock and is left untouched.
func WithServiceNowFunc(fn func() time.Time) ServiceOption {
	return func(s *Service) {
		if fn != nil {
			s.now = fn
		}
	}
}

// Service orchestrates feed fetching, ranking and topic persistence for a channel.
//
// Pre-conditions: fetcher and store are non-nil, safe for concurrent use and never
// replaced after construction; now is non-nil.
// Post-conditions: the value is immutable after NewService returns and is safe for
// concurrent calls; every method derives its own state and mutates no shared fields.
type Service struct {
	fetcher FeedFetcher
	store   TopicStore
	now     func() time.Time
}

// isNilInterface reports whether x is a nil interface value or a typed nil pointer,
// map, slice, func, channel or interface stored inside a non-nil interface.
//
// Pre-conditions: x may be any value, including an untyped nil.
// Post-conditions: returns true exactly when calling methods through x would panic
// or when x carries no usable referent; non-nil concrete values return false.
func isNilInterface(x any) bool {
	if x == nil {
		return true
	}
	v := reflect.ValueOf(x)
	switch v.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return v.IsNil()
	default:
		return false
	}
}

// NewService builds a Service from the given fetcher and store.
//
// Pre-conditions: fetcher and store must be non-nil (typed nils are rejected too);
// opts entries may be nil, in which case they are ignored.
// Post-conditions: on success returns a non-nil, immutable Service whose now field
// defaults to time.Now in UTC unless overridden by WithServiceNowFunc; on failure
// returns a nil Service and an error wrapping ErrInvalidInput.
func NewService(fetcher FeedFetcher, store TopicStore, opts ...ServiceOption) (*Service, error) {
	if isNilInterface(fetcher) {
		return nil, fmt.Errorf("%w: fetcher must not be nil", ErrInvalidInput)
	}
	if isNilInterface(store) {
		return nil, fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}

	s := &Service{
		fetcher: fetcher,
		store:   store,
		now:     func() time.Time { return time.Now().UTC() },
	}

	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}

	return s, nil
}

// DiscoverChannel fetches, ranks and persists topics for one channel in a single pass.
//
// Pre-conditions: s is non-nil, ctx is non-nil, channelID > 0, niche.Valid() is true
// and limit >= 0; a zero limit means DefaultDiscoveryLimit. The fetcher and store
// must honour ctx cancellation and return contract-compliant values.
// Post-conditions: candidates are persisted in descending TrendingScore order; on any
// store failure a zero DiscoveryResult and the originating error are returned;
// otherwise Inserted+Duplicates equals Ranked, Skipped counts discarded raw inputs,
// NewTopics lists freshly created rows and AllTopics lists every persisted row, both
// ordered by descending TrendingScore.
func (s *Service) DiscoverChannel(ctx context.Context, channelID int64, niche Niche, limit int) (DiscoveryResult, error) {
	if s == nil {
		return DiscoveryResult{}, fmt.Errorf("%w: service must not be nil", ErrInvalidInput)
	}
	if ctx == nil {
		return DiscoveryResult{}, fmt.Errorf("%w: ctx must not be nil", ErrInvalidInput)
	}
	if channelID <= 0 {
		return DiscoveryResult{}, fmt.Errorf("%w: channelID must be > 0", ErrInvalidInput)
	}
	if limit < 0 {
		return DiscoveryResult{}, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	if !niche.Valid() {
		return DiscoveryResult{}, fmt.Errorf("%w: %s", ErrInvalidNiche, niche)
	}
	if limit == 0 {
		limit = DefaultDiscoveryLimit
	}

	raw, err := s.fetcher.Fetch(ctx, niche, limit)
	if err != nil {
		return DiscoveryResult{}, err
	}

	now := s.now().UTC()
	ranked, skipped := RankCandidates(raw, now)

	res := DiscoveryResult{
		ChannelID: channelID,
		Niche:     niche,
		Fetched:   len(raw),
		Ranked:    len(ranked),
		Skipped:   skipped,
	}

	for i := range ranked {
		rc := ranked[i]
		persisted, inserted, upsertErr := s.store.UpsertTopic(ctx, db.Topic{
			ChannelID:     channelID,
			SourceURLHash: rc.SourceURLHash,
			Title:         rc.Title,
			Summary:       rc.Summary,
			SourceURL:     rc.CanonicalURL,
			TrendingScore: rc.TrendingScore,
			Status:        TopicStatusDiscovered,
			DiscoveredAt:  now,
		})
		if upsertErr != nil {
			return DiscoveryResult{}, upsertErr
		}

		if inserted {
			res.Inserted++
			res.NewTopics = append(res.NewTopics, persisted)
		} else {
			res.Duplicates++
		}
		res.AllTopics = append(res.AllTopics, persisted)
	}

	return res, nil
}

// SelectTopTopic discovers topics for a channel and returns the single best candidate.
//
// Pre-conditions: same as DiscoverChannel; the store's ListPendingTopics returns
// topics ordered by descending relevance for the given channel.
// Post-conditions: returns the highest-scoring newly inserted topic when one exists,
// otherwise the first pending topic from the store; returns db.Topic{} with the
// underlying error on failure, or db.Topic{} with ErrNoTopicsFound when discovery and
// the pending queue both yield nothing.
func (s *Service) SelectTopTopic(ctx context.Context, channelID int64, niche Niche, limit int) (db.Topic, error) {
	res, err := s.DiscoverChannel(ctx, channelID, niche, limit)
	if err != nil {
		return db.Topic{}, err
	}

	if len(res.NewTopics) > 0 {
		return res.NewTopics[0], nil
	}

	pending, err := s.store.ListPendingTopics(ctx, channelID, 1)
	if err != nil {
		return db.Topic{}, err
	}
	if len(pending) > 0 {
		return pending[0], nil
	}

	return db.Topic{}, ErrNoTopicsFound
}
