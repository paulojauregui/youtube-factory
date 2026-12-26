package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// testClock is the fixed instant injected into every test Fetcher.
var testClock = func() time.Time { return time.Date(2026, time.July, 20, 12, 0, 0, 0, time.UTC) }

// fakeTopicStore is an in-memory TopicStore double guarded by a mutex.
//
// Pre-conditions: the zero value is usable; callers must not mutate the
// exported error fields concurrently with method calls.
// Post-conditions: UpsertTopic is idempotent per SourceURLHash and
// ListPendingTopics only returns DISCOVERED rows for the requested channel,
// ordered by descending TrendingScore then descending DiscoveredAt.
type fakeTopicStore struct {
	mu        sync.Mutex
	topics    map[string]db.Topic
	nextID    int64
	upsertErr error
	listErr   error
}

var _ TopicStore = (*fakeTopicStore)(nil)

// UpsertTopic stores topic keyed by SourceURLHash.
//
// Pre-conditions: ctx is non-nil; topic carries a SourceURLHash.
// Post-conditions: returns (existing, false, nil) on a hash hit, else assigns
// an incrementing ID and returns (topic, true, nil); upsertErr short-circuits.
func (s *fakeTopicStore) UpsertTopic(_ context.Context, topic db.Topic) (db.Topic, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.upsertErr != nil {
		return db.Topic{}, false, s.upsertErr
	}
	if existing, ok := s.topics[topic.SourceURLHash]; ok {
		return existing, false, nil
	}
	if s.topics == nil {
		s.topics = make(map[string]db.Topic)
	}
	s.nextID++
	topic.ID = s.nextID
	if topic.Status == "" {
		topic.Status = TopicStatusDiscovered
	}
	s.topics[topic.SourceURLHash] = topic
	return topic, true, nil
}

// ListPendingTopics returns up to limit DISCOVERED topics for channelID.
//
// Pre-conditions: ctx is non-nil; limit >= 0.
// Post-conditions: results are sorted by descending TrendingScore then
// descending DiscoveredAt and truncated to limit; listErr short-circuits.
func (s *fakeTopicStore) ListPendingTopics(_ context.Context, channelID int64, limit int) ([]db.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	matches := make([]db.Topic, 0, len(s.topics))
	for _, topic := range s.topics {
		if topic.ChannelID == channelID && topic.Status == TopicStatusDiscovered {
			matches = append(matches, topic)
		}
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].TrendingScore != matches[j].TrendingScore {
			return matches[i].TrendingScore > matches[j].TrendingScore
		}
		return matches[i].DiscoveredAt.After(matches[j].DiscoveredAt)
	})
	if limit > 0 && limit < len(matches) {
		matches = matches[:limit]
	}
	return matches, nil
}

// newTestFetcher builds a Fetcher whose endpoints all resolve to srv.
//
// Pre-conditions: t and srv must be non-nil; cfgModifier may be nil.
// Post-conditions: every endpoint is derived from srv.URL so no live network
// call is possible, and the clock is pinned to testClock.
func newTestFetcher(t *testing.T, srv *httptest.Server, cfgModifier func(*FetcherConfig)) *Fetcher {
	t.Helper()
	if srv == nil {
		t.Fatal("newTestFetcher: srv must not be nil")
	}
	base := srv.URL
	cfg := FetcherConfig{Endpoints: Endpoints{
		WikipediaBaseURL:          base,
		HackerNewsBaseURL:         base,
		HackerNewsItemWebBaseURL:  base,
		TechCrunchRSSURL:          base + "/techcrunch/feed",
		StockMarketPrimaryRSSURL:  base + "/stock-market/primary",
		StockMarketFallbackRSSURL: base + "/stock-market/fallback",
		TMZRSSURL:                 base + "/tmz/feed",
		GoogleTrendsRSSURL:        base + "/google-trends/feed",
		CongressBaseURL:           base,
		GovInfoBillsRSSURL:        base + "/govinfo/feed",
		NASABaseURL:               base,
		ArXivAtomURL:              base + "/arxiv/atom",
		TrueCrimePrimaryRSSURL:    base + "/true-crime/primary",
		TrueCrimeFallbackRSSURL:   base + "/true-crime/fallback",
	}}
	if cfgModifier != nil {
		cfgModifier(&cfg)
	}
	f, err := NewFetcher(cfg, WithNowFunc(testClock), WithEnvLookup(func(string) (string, bool) { return "", false }))
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	return f
}

// writeJSON marshals payload as the response body with a JSON content type.
//
// Pre-conditions: t and w must be non-nil; payload must be marshalable.
// Post-conditions: the client always receives status 200 and valid JSON.
func writeJSON(t *testing.T, w http.ResponseWriter, payload interface{}) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

// writeRaw writes body verbatim under the supplied content type.
//
// Pre-conditions: w must be non-nil; contentType may be empty.
// Post-conditions: body is written unchanged with status 200.
func writeRaw(w http.ResponseWriter, contentType, body string) {
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	_, _ = w.Write([]byte(body))
}

// rssFeedItem is one item element of a minimal RSS 2.0 document.
type rssFeedItem struct {
	Title       string
	Link        string
	Description string
	PubDate     string
}

// buildRSS renders a minimal RSS 2.0 document.
//
// Pre-conditions: channelTitle is plain text; items entries need a Title.
// Post-conditions: the result parses under ParseFeedXML with one candidate per
// item, blank Description/Link/PubDate fields being omitted from the markup.
func buildRSS(channelTitle string, items []rssFeedItem) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>`)
	b.WriteString("<title>" + channelTitle + "</title>")
	for _, it := range items {
		b.WriteString("<item><title>" + it.Title + "</title>")
		if it.Link != "" {
			b.WriteString("<link>" + it.Link + "</link>")
		}
		if it.Description != "" {
			b.WriteString("<description>" + it.Description + "</description>")
		}
		if it.PubDate != "" {
			b.WriteString("<pubDate>" + it.PubDate + "</pubDate>")
		}
		b.WriteString("</item>")
	}
	b.WriteString("</channel></rss>")
	return b.String()
}

func TestFetchHistory(t *testing.T) {
	const path = "/api/rest_v1/feed/onthisday/selected/07/20"
	payload := `{"selected":[` +
		`{"text":"Apollo 11 lands on the Moon","year":1969,"pages":[{"title":"Apollo 11",` +
		`"extract":"First crewed lunar landing.","url":"https://example.invalid/apollo",` +
		`"content_urls":{"desktop":{"page":"https://en.wikipedia.org/wiki/Apollo_11"}}}]},` +
		`{"text":"Undated observance","year":0,"pages":[]}]}`

	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		writeRaw(w, "application/json", payload)
	}))
	defer srv.Close()

	f := newTestFetcher(t, srv, nil)
	got, err := f.FetchHistory(context.Background(), time.Date(2026, time.July, 20, 9, 30, 0, 0, time.UTC), 0)
	if err != nil {
		t.Fatalf("FetchHistory: unexpected error: %v", err)
	}
	if gotPath != path {
		t.Errorf("request path = %q, want %q", gotPath, path)
	}
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2", len(got))
	}

	wantPublished := time.Date(2026, time.July, 20, 0, 0, 0, 0, time.UTC)
	first := got[0]
	if first.Title != "[1969] Apollo 11 lands on the Moon" {
		t.Errorf("Title = %q, want %q", first.Title, "[1969] Apollo 11 lands on the Moon")
	}
	if first.Summary != "First crewed lunar landing." {
		t.Errorf("Summary = %q, want %q", first.Summary, "First crewed lunar landing.")
	}
	if first.SourceURL != "https://en.wikipedia.org/wiki/Apollo_11" {
		t.Errorf("SourceURL = %q, want the page URL", first.SourceURL)
	}
	if first.SourceName != "wikipedia-onthisday" || first.Niche != NicheHistory {
		t.Errorf("tags = %q/%q, want wikipedia-onthisday/history", first.SourceName, first.Niche)
	}
	if !first.PublishedAt.Equal(wantPublished) {
		t.Errorf("PublishedAt = %v, want %v", first.PublishedAt, wantPublished)
	}

	second := got[1]
	if second.Title != "Undated observance" || second.Summary != "Undated observance" {
		t.Errorf("undated event = %q/%q, want the raw text twice", second.Title, second.Summary)
	}
	if want := srv.URL + path; second.SourceURL != want {
		t.Errorf("fallback SourceURL = %q, want %q", second.SourceURL, want)
	}
	if !second.PublishedAt.Equal(wantPublished) {
		t.Errorf("undated PublishedAt = %v, want %v", second.PublishedAt, wantPublished)
	}
}

func TestFetchTechNews(t *testing.T) {
	t.Run("nominal hackernews", func(t *testing.T) {
		items := map[string]interface{}{
			"/v0/item/101.json": map[string]interface{}{
				"id": 101, "title": "Ship faster", "url": "https://example.invalid/go",
				"score": 42, "descendants": 7, "time": 1700000000, "type": "story",
			},
			"/v0/item/102.json": map[string]interface{}{
				"id": 102, "title": "Removed post", "deleted": true, "score": 1,
			},
			"/v0/item/103.json": map[string]interface{}{
				"id": 103, "title": "Ask HN: best editor", "score": 5, "descendants": 2, "type": "story",
			},
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v0/topstories.json" {
				writeJSON(t, w, []int64{101, 102, 103})
				return
			}
			item, ok := items[r.URL.Path]
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeJSON(t, w, item)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchTechNews(context.Background(), 5)
		if err != nil {
			t.Fatalf("FetchTechNews: unexpected error: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len(got) = %d, want 2 (deleted item skipped)", len(got))
		}
		first := got[0]
		if first.Title != "Ship faster" || first.SourceName != "hackernews" || first.Niche != NicheTechNews {
			t.Errorf("first = %+v, want Ship faster/hackernews/tech-news", first)
		}
		if first.SourceURL != "https://example.invalid/go" {
			t.Errorf("SourceURL = %q, want the item url", first.SourceURL)
		}
		if !first.HasEngagement || first.Upvotes != 42 || first.Comments != 7 {
			t.Errorf("engagement = %v/%d/%d, want true/42/7", first.HasEngagement, first.Upvotes, first.Comments)
		}
		third := got[1]
		wantURL := fmt.Sprintf("%s/item?id=103", srv.URL)
		if third.SourceURL != wantURL {
			t.Errorf("self-text SourceURL = %q, want %q", third.SourceURL, wantURL)
		}
		if !third.HasEngagement || third.Upvotes != 5 || third.Comments != 2 {
			t.Errorf("ask engagement = %v/%d/%d, want true/5/2", third.HasEngagement, third.Upvotes, third.Comments)
		}
	})

	t.Run("techcrunch fallback", func(t *testing.T) {
		rss := buildRSS("TechCrunch", []rssFeedItem{{
			Title: "Startups raise big", Link: "https://techcrunch.example/big",
			Description: "Funding rounds accelerate.", PubDate: "Mon, 20 Jul 2026 08:00:00 +0000",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v0/topstories.json", "/v0/item/101.json":
				http.Error(w, "upstream boom", http.StatusInternalServerError)
			case "/techcrunch/feed":
				writeRaw(w, "application/rss+xml", rss)
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchTechNews(context.Background(), 3)
		if err != nil {
			t.Fatalf("FetchTechNews fallback: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		if got[0].SourceName != "techcrunch-rss" || got[0].Title != "Startups raise big" {
			t.Errorf("fallback = %+v, want techcrunch-rss/Startups raise big", got[0])
		}
	})
}

func TestFetchStockMarket(t *testing.T) {
	t.Run("nominal cnbc finance rss", func(t *testing.T) {
		rss := buildRSS("CNBC Finance", []rssFeedItem{{
			Title: "NVDA surges on earnings beat", Link: "https://cnbc.example/nvda",
			Description: "Chipmaker tops quarterly revenue forecasts.", PubDate: "Mon, 20 Jul 2026 08:00:00 +0000",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/stock-market/primary" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeRaw(w, "application/rss+xml", rss)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchStockMarket(context.Background(), 5)
		if err != nil {
			t.Fatalf("FetchStockMarket: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		post := got[0]
		if post.Title != "NVDA surges on earnings beat" || post.SourceName != "cnbc-finance-rss" || post.Niche != NicheStockMarket {
			t.Errorf("post = %+v, want NVDA surges/cnbc-finance-rss/stock-market", post)
		}
		if post.SourceURL != "https://cnbc.example/nvda" {
			t.Errorf("SourceURL = %q, want %q", post.SourceURL, "https://cnbc.example/nvda")
		}
	})

	t.Run("sec press releases fallback", func(t *testing.T) {
		rss := buildRSS("SEC Press Releases", []rssFeedItem{{
			Title: "SEC announces enforcement action", Link: "https://sec.example/press-1",
			Description: "Agency charges market participants with disclosure failures.",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/stock-market/primary":
				http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
			case "/stock-market/fallback":
				writeRaw(w, "application/rss+xml", rss)
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchStockMarket(context.Background(), 3)
		if err != nil {
			t.Fatalf("FetchStockMarket fallback: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		if got[0].SourceName != "sec-press-releases-rss" || got[0].Title != "SEC announces enforcement action" {
			t.Errorf("fallback = %+v, want sec-press-releases-rss/SEC announces enforcement action", got[0])
		}
	})
}

func TestFetchCelebrity(t *testing.T) {
	t.Run("nominal tmz", func(t *testing.T) {
		rss := buildRSS("TMZ", []rssFeedItem{{
			Title: "Star signs tour", Link: "https://tmz.example/tour",
			Description: "Arena dates announced.", PubDate: "Mon, 20 Jul 2026 08:00:00 +0000",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/tmz/feed" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeRaw(w, "application/rss+xml", rss)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchCelebrity(context.Background(), 4)
		if err != nil {
			t.Fatalf("FetchCelebrity: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		item := got[0]
		if item.SourceName != "tmz-rss" || item.Niche != NicheCelebrity {
			t.Errorf("tags = %q/%q, want tmz-rss/celebrity", item.SourceName, item.Niche)
		}
		if item.Title != "Star signs tour" || item.Summary != "Arena dates announced." {
			t.Errorf("item = %q/%q, want TMZ copy", item.Title, item.Summary)
		}
		if item.SourceURL != "https://tmz.example/tour" {
			t.Errorf("SourceURL = %q, want the item link", item.SourceURL)
		}
		if want := time.Date(2026, time.July, 20, 8, 0, 0, 0, time.UTC); !item.PublishedAt.Equal(want) {
			t.Errorf("PublishedAt = %v, want %v", item.PublishedAt, want)
		}
	})

	t.Run("google trends fallback", func(t *testing.T) {
		rss := buildRSS("Google Trends", []rssFeedItem{{
			Title: "Festival trending", Link: "https://trends.example/festival",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/tmz/feed":
				http.Error(w, "upstream boom", http.StatusInternalServerError)
			case "/google-trends/feed":
				writeRaw(w, "application/rss+xml", rss)
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchCelebrity(context.Background(), 4)
		if err != nil {
			t.Fatalf("FetchCelebrity fallback: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		if got[0].SourceName != "google-trends-rss" || got[0].Title != "Festival trending" {
			t.Errorf("fallback = %+v, want google-trends-rss/Festival trending", got[0])
		}
	})
}

// TestFetchPoliticsLaws covers the Congress.gov primary path, the GovInfo bills
// RSS fallback and the API-key redaction guarantees of FetchPoliticsLaws.
//
// Pre-conditions: none beyond the offline httptest servers built per subtest.
// Post-conditions: bill titles/summaries/tags match the documented contract,
// the fallback triggers on a blank key or a failing primary, and no error text
// nor serialized FetcherConfig ever exposes a configured API key.
func TestFetchPoliticsLaws(t *testing.T) {
	const congressKey = "super-secret-congress-key"

	billsPayload := `{"bills":[` +
		`{"type":"HR","number":"42","title":"AI Safety Act",` +
		`"latestAction":{"text":"Passed House","actionDate":"2026-07-19"},` +
		`"url":"https://congress.gov/bill/42"},` +
		`{"type":"S","number":"99","title":"Energy Grid Bill",` +
		`"latestAction":{"text":""}}]}`

	t.Run("nominal congress", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v3/bill" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeRaw(w, "application/json", billsPayload)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, func(cfg *FetcherConfig) { cfg.CongressAPIKey = congressKey })
		got, err := f.FetchPoliticsLaws(context.Background(), 4)
		if err != nil {
			t.Fatalf("FetchPoliticsLaws: unexpected error: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len(got) = %d, want 2", len(got))
		}
		first, second := got[0], got[1]
		if first.Title != "HR 42: AI Safety Act" || first.Summary != "Latest Action: Passed House" {
			t.Errorf("bill 1 = %q/%q, want %q/%q", first.Title, first.Summary,
				"HR 42: AI Safety Act", "Latest Action: Passed House")
		}
		if first.SourceName != "congress-gov" || first.Niche != NichePoliticsLaws {
			t.Errorf("bill 1 tags = %q/%q, want congress-gov/politics-laws", first.SourceName, first.Niche)
		}
		if first.SourceURL != "https://congress.gov/bill/42" && first.SourceURL != srv.URL+"/bill/42" {
			t.Errorf("bill 1 SourceURL = %q, want the upstream bill url", first.SourceURL)
		}
		if second.Title != "S 99: Energy Grid Bill" || second.Summary != "S 99: Energy Grid Bill" {
			t.Errorf("bill 2 = %q/%q, want %q/%q", second.Title, second.Summary,
				"S 99: Energy Grid Bill", "S 99: Energy Grid Bill")
		}
	})

	t.Run("govinfo fallback", func(t *testing.T) {
		rss := buildRSS("GovInfo Bills", []rssFeedItem{{
			Title: "H.R. 7: Public Lands Act", Link: "https://govinfo.example/bill-7",
			Description: "Referred to committee.",
		}})
		newServer := func(billStatus int) *httptest.Server {
			return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v3/bill":
					if billStatus != http.StatusOK {
						http.Error(w, "upstream boom", billStatus)
						return
					}
					writeRaw(w, "application/json", billsPayload)
				case "/govinfo/feed":
					writeRaw(w, "application/rss+xml", rss)
				default:
					http.Error(w, "not found", http.StatusNotFound)
				}
			}))
		}

		cases := []struct {
			name       string
			billStatus int
			modify     func(*FetcherConfig)
		}{
			{name: "blank key", billStatus: http.StatusOK, modify: func(cfg *FetcherConfig) { cfg.CongressAPIKey = "" }},
			{name: "primary 500", billStatus: http.StatusInternalServerError, modify: func(cfg *FetcherConfig) { cfg.CongressAPIKey = congressKey }},
		}
		for _, tc := range cases {
			srv := newServer(tc.billStatus)
			f := newTestFetcher(t, srv, tc.modify)
			got, err := f.FetchPoliticsLaws(context.Background(), 4)
			if err != nil {
				srv.Close()
				t.Fatalf("%s: FetchPoliticsLaws: unexpected error: %v", tc.name, err)
			}
			if len(got) != 1 {
				srv.Close()
				t.Fatalf("%s: len(got) = %d, want 1", tc.name, len(got))
			}
			if got[0].SourceName != "govinfo-bills-rss" || got[0].Title != "H.R. 7: Public Lands Act" {
				t.Errorf("%s: fallback = %+v, want govinfo-bills-rss/H.R. 7: Public Lands Act", tc.name, got[0])
			}
			srv.Close()
		}
	})

	t.Run("secret redaction", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "upstream boom", http.StatusInternalServerError)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, func(cfg *FetcherConfig) { cfg.CongressAPIKey = congressKey })
		got, err := f.FetchPoliticsLaws(context.Background(), 4)
		if err == nil {
			t.Fatalf("FetchPoliticsLaws: got %d candidates and nil error, want an error", len(got))
		}
		if !errors.Is(err, ErrFeedUnavailable) {
			t.Errorf("errors.Is(err, ErrFeedUnavailable) = false for %v", err)
		}
		if strings.Contains(err.Error(), congressKey) {
			t.Errorf("error leaks congress key: %v", err)
		}

		blob, mErr := json.Marshal(FetcherConfig{CongressAPIKey: "s1", NASAAPIKey: "s2"})
		if mErr != nil {
			t.Fatalf("json.Marshal: %v", mErr)
		}
		if strings.Contains(string(blob), "s1") || strings.Contains(string(blob), "s2") {
			t.Errorf("FetcherConfig JSON leaks keys: %s", blob)
		}
	})
}

// TestFetchScience covers the combined NASA APOD plus arXiv path, partial
// resilience and NASA key redaction of FetchScience.
//
// Pre-conditions: all upstreams are offline httptest servers.
// Post-conditions: both sources combine under their documented tags, a single
// failing source still yields candidates with a nil error, and a total failure
// returns ErrFeedUnavailable without the NASA key.
func TestFetchScience(t *testing.T) {
	const nasaKey = "super-secret-nasa-key"

	apodPayload := `{"title":"Orion Nebula","explanation":"Bright nebula.",` +
		`"hdurl":"https://apod.example/hd.jpg","date":"2026-07-20"}`
	atomPayload := `<?xml version="1.0" encoding="UTF-8"?>` +
		`<feed xmlns="http://www.w3.org/2005/Atom"><title>arXiv cs.AI</title>` +
		`<entry><title>Attention Sparsity Study</title>` +
		`<id>https://arxiv.example/abs/1</id>` +
		`<link rel="alternate" href="https://arxiv.example/abs/1"/>` +
		`<summary>Sparse attention revisited.</summary>` +
		`<updated>2026-07-19T00:00:00Z</updated></entry>` +
		`<entry><title>Robotics Benchmarks</title>` +
		`<id>https://arxiv.example/abs/2</id>` +
		`<link rel="alternate" href="https://arxiv.example/abs/2"/>` +
		`<summary>Survey of manipulation benchmarks.</summary>` +
		`<updated>2026-07-19T06:00:00Z</updated></entry></feed>`

	newServer := func(apodStatus, arxivStatus int) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/planetary/apod":
				if apodStatus != http.StatusOK {
					http.Error(w, "upstream boom", apodStatus)
					return
				}
				writeRaw(w, "application/json", apodPayload)
			case "/arxiv/atom":
				if arxivStatus != http.StatusOK {
					http.Error(w, "upstream boom", arxivStatus)
					return
				}
				writeRaw(w, "application/atom+xml", atomPayload)
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		}))
	}

	findBySource := func(items []RawCandidate, sourceName string) (RawCandidate, bool) {
		for _, it := range items {
			if it.SourceName == sourceName {
				return it, true
			}
		}
		return RawCandidate{}, false
	}

	t.Run("combined", func(t *testing.T) {
		srv := newServer(http.StatusOK, http.StatusOK)
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchScience(context.Background(), 2)
		if err != nil {
			t.Fatalf("FetchScience: unexpected error: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len(got) = %d, want 2", len(got))
		}
		apod, ok := findBySource(got, "nasa-apod")
		if !ok {
			t.Fatalf("no nasa-apod candidate in %+v", got)
		}
		if apod.Title != "NASA APOD: Orion Nebula" {
			t.Errorf("apod Title = %q, want %q", apod.Title, "NASA APOD: Orion Nebula")
		}
		if apod.Niche != NicheScience {
			t.Errorf("apod Niche = %q, want science", apod.Niche)
		}
		if _, ok := findBySource(got, "arxiv-atom"); !ok {
			t.Fatalf("no arxiv-atom candidate in %+v", got)
		}
	})

	t.Run("partial resilience", func(t *testing.T) {
		srv := newServer(http.StatusInternalServerError, http.StatusOK)
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchScience(context.Background(), 3)
		if err != nil {
			t.Fatalf("FetchScience partial: unexpected error: %v", err)
		}
		arxiv, ok := findBySource(got, "arxiv-atom")
		if !ok {
			t.Fatalf("no arxiv-atom candidate in %+v", got)
		}
		if arxiv.Niche != NicheScience {
			t.Errorf("arxiv Niche = %q, want science", arxiv.Niche)
		}
	})

	t.Run("both fail hides key", func(t *testing.T) {
		srv := newServer(http.StatusInternalServerError, http.StatusInternalServerError)
		defer srv.Close()

		f := newTestFetcher(t, srv, func(cfg *FetcherConfig) { cfg.NASAAPIKey = nasaKey })
		got, err := f.FetchScience(context.Background(), 3)
		if err == nil {
			t.Fatalf("FetchScience: got %d candidates and nil error, want an error", len(got))
		}
		if !errors.Is(err, ErrFeedUnavailable) {
			t.Errorf("errors.Is(err, ErrFeedUnavailable) = false for %v", err)
		}
		if strings.Contains(err.Error(), nasaKey) {
			t.Errorf("error leaks nasa key: %v", err)
		}
	})
}

// TestFetchTrueCrime covers the DOJ Press Releases RSS primary path and the
// fallback RSS path of FetchTrueCrime.
//
// Pre-conditions: all upstreams are offline httptest servers.
// Post-conditions: DOJ items carry HTML-stripped summaries tagged
// "doj-news-rss", and a failing primary falls back to the "true-crime-rss" feed.
func TestFetchTrueCrime(t *testing.T) {
	t.Run("nominal doj rss", func(t *testing.T) {
		rss := buildRSS("DOJ Press Releases", []rssFeedItem{{
			Title:       "Federal indictment unsealed in fraud scheme",
			Link:        "https://justice.example/opa/pr/fraud-scheme",
			Description: "&lt;p&gt;Defendant charged with &lt;em&gt;wire fraud&lt;/em&gt;.&lt;/p&gt;",
			PubDate:     "Mon, 20 Jul 2026 08:00:00 +0000",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/true-crime/primary" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeRaw(w, "application/rss+xml", rss)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchTrueCrime(context.Background(), 3)
		if err != nil {
			t.Fatalf("FetchTrueCrime: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		item := got[0]
		if item.SourceName != "doj-news-rss" || item.Niche != NicheTrueCrime {
			t.Errorf("tags = %q/%q, want doj-news-rss/true-crime", item.SourceName, item.Niche)
		}
		if item.Title != "Federal indictment unsealed in fraud scheme" {
			t.Errorf("Title = %q, want expected DOJ title", item.Title)
		}
		if item.SourceURL != "https://justice.example/opa/pr/fraud-scheme" {
			t.Errorf("SourceURL = %q, want DOJ link", item.SourceURL)
		}
	})

	t.Run("fallback rss", func(t *testing.T) {
		rss := buildRSS("True Crime Weekly", []rssFeedItem{{
			Title: "Verdict in Mill Street case", Link: "https://crime.example/mill-street",
			Description: "Jury returns a guilty finding.",
		}})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/true-crime/primary":
				http.Error(w, "upstream boom", http.StatusInternalServerError)
			case "/true-crime/fallback":
				writeRaw(w, "application/rss+xml", rss)
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		got, err := f.FetchTrueCrime(context.Background(), 3)
		if err != nil {
			t.Fatalf("FetchTrueCrime fallback: unexpected error: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("len(got) = %d, want 1", len(got))
		}
		if got[0].SourceName != "true-crime-rss" || got[0].Title != "Verdict in Mill Street case" {
			t.Errorf("fallback = %+v, want true-crime-rss/Verdict in Mill Street case", got[0])
		}
	})
}

// TestDiscoveryDefaultsAndEnvOverrides verifies that DefaultEndpoints contains
// no broken legacy URLs and that NewFetcher honours environment overrides.
func TestDiscoveryDefaultsAndEnvOverrides(t *testing.T) {
	t.Parallel()

	defaults := DefaultEndpoints()
	for _, broken := range []string{"reddit.com", "finance.yahoo.com", "courtlistener.com"} {
		for _, urlStr := range []string{
			defaults.StockMarketPrimaryRSSURL,
			defaults.StockMarketFallbackRSSURL,
			defaults.TrueCrimePrimaryRSSURL,
			defaults.TrueCrimeFallbackRSSURL,
		} {
			if strings.Contains(urlStr, broken) {
				t.Errorf("DefaultEndpoints still references broken host %q in %q", broken, urlStr)
			}
		}
	}

	rss := buildRSS("Env Override", []rssFeedItem{{
		Title: "Override Story", Link: "https://override.example/story",
		Description: "Served from env override.",
	}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/env-stock":
			writeRaw(w, "application/rss+xml", rss)
		case "/env-crime":
			writeRaw(w, "application/rss+xml", rss)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := map[string]string{
		EnvStockMarketPrimaryRSSURL: srv.URL + "/env-stock",
		EnvTrueCrimePrimaryRSSURL:   srv.URL + "/env-crime",
	}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	f, err := NewFetcher(FetcherConfig{}, WithEnvLookup(lookup))
	if err != nil {
		t.Fatalf("NewFetcher(env overrides): %v", err)
	}
	stock, err := f.FetchStockMarket(context.Background(), 2)
	if err != nil || len(stock) != 1 || stock[0].Title != "Override Story" {
		t.Fatalf("FetchStockMarket(env override) = (%+v, %v), want 1 Override Story", stock, err)
	}
	crime, err := f.FetchTrueCrime(context.Background(), 2)
	if err != nil || len(crime) != 1 || crime[0].Title != "Override Story" {
		t.Fatalf("FetchTrueCrime(env override) = (%+v, %v), want 1 Override Story", crime, err)
	}

	badLookup := func(k string) (string, bool) {
		if k == EnvStockMarketPrimaryRSSURL {
			return "ftp://invalid.example/rss", true
		}
		return "", false
	}
	if _, err := NewFetcher(FetcherConfig{}, WithEnvLookup(badLookup)); !errors.Is(err, ErrInvalidURL) {
		t.Fatalf("NewFetcher(invalid env override) err = %v, want ErrInvalidURL", err)
	}
}

// TestParseFeedXML covers the pure XML parsing entry point: RSS 2.0
// normalization plus truncation, Atom link precedence and decode failures.
//
// Pre-conditions: none; the tests are offline and use only in-memory readers.
// Post-conditions: every assertion is checked with t.Errorf/t.Fatalf and no
// network access is performed.
func TestParseFeedXML(t *testing.T) {
	const fallback = "https://fallback.example/rss"

	t.Run("rss normalization and truncation", func(t *testing.T) {
		longDescription := strings.Repeat("a", 600)
		doc := `<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>Tech</title>` +
			`<item><title>Alpha</title><link>https://example.com/alpha</link>` +
			`<description><![CDATA[<p>Hello &amp;   &quot;World&#39;</p>]]></description>` +
			`<pubDate>Mon, 20 Jul 2026 08:00:00 +0000</pubDate></item>` +
			`<item><title>Beta</title><link>https://example.com/beta</link>` +
			`<description>` + longDescription + `</description>` +
			`<pubDate>2026-07-19T15:04:05Z</pubDate></item>` +
			`<item><title>Gamma</title><link></link><description></description>` +
			`<pubDate>2026-07-18</pubDate></item>` +
			`<item><title></title><link>https://example.com/blank</link>` +
			`<description>ignored</description></item>` +
			`</channel></rss>`

		got, err := ParseFeedXML(strings.NewReader(doc), NicheTechNews, "custom-rss", fallback, 10)
		if err != nil {
			t.Fatalf("ParseFeedXML: unexpected error: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("len(got) = %d, want 3 (blank title skipped)", len(got))
		}

		if want := "Hello & \"World'"; got[0].Summary != want {
			t.Errorf("item 1 Summary = %q, want %q", got[0].Summary, want)
		}
		wantFirst := time.Date(2026, time.July, 20, 8, 0, 0, 0, time.UTC)
		if !got[0].PublishedAt.Equal(wantFirst) {
			t.Errorf("item 1 PublishedAt = %v, want %v", got[0].PublishedAt, wantFirst)
		}
		if got[0].Niche != NicheTechNews || got[0].SourceName != "custom-rss" {
			t.Errorf("item 1 tags = %q/%q, want tech-news/custom-rss", got[0].Niche, got[0].SourceName)
		}

		if n := len([]rune(got[1].Summary)); n != DefaultMaxSummaryRunes {
			t.Errorf("item 2 Summary runes = %d, want %d", n, DefaultMaxSummaryRunes)
		}
		wantSecond := time.Date(2026, time.July, 19, 15, 4, 5, 0, time.UTC)
		if !got[1].PublishedAt.Equal(wantSecond) {
			t.Errorf("item 2 PublishedAt = %v, want %v", got[1].PublishedAt, wantSecond)
		}

		if got[2].Summary != got[2].Title {
			t.Errorf("item 3 Summary = %q, want Title %q", got[2].Summary, got[2].Title)
		}
		if got[2].SourceURL != fallback {
			t.Errorf("item 3 SourceURL = %q, want fallback %q", got[2].SourceURL, fallback)
		}
	})

	t.Run("atom link precedence", func(t *testing.T) {
		doc := `<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom">` +
			`<title>Atom Feed</title>` +
			`<entry><title>Alternate wins</title>` +
			`<link rel="self" href="https://example.com/self"/>` +
			`<link rel="alternate" href="https://example.com/alt"/>` +
			`<summary>Alternate summary.</summary></entry>` +
			`<entry><title>ID fallback</title><id>https://example.com/id2</id>` +
			`<summary>ID summary.</summary></entry>` +
			`</feed>`

		got, err := ParseFeedXML(strings.NewReader(doc), NicheTechNews, "atom-rss", fallback, 10)
		if err != nil {
			t.Fatalf("ParseFeedXML: unexpected error: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("len(got) = %d, want 2", len(got))
		}
		if got[0].SourceURL != "https://example.com/alt" {
			t.Errorf("entry 1 SourceURL = %q, want the alternate link", got[0].SourceURL)
		}
		if got[1].SourceURL != "https://example.com/id2" {
			t.Errorf("entry 2 SourceURL = %q, want the entry id", got[1].SourceURL)
		}
	})

	t.Run("decode errors", func(t *testing.T) {
		cases := map[string]string{
			"malformed":    "<rss><unclosed",
			"empty":        "",
			"unknown root": "<opml><body/></opml>",
		}
		for name, doc := range cases {
			got, err := ParseFeedXML(strings.NewReader(doc), NicheTechNews, "custom-rss", fallback, 5)
			if err == nil {
				t.Errorf("%s: err = nil, want ErrFeedDecode", name)
			} else if !errors.Is(err, ErrFeedDecode) {
				t.Errorf("%s: err = %v, want errors.Is ErrFeedDecode", name, err)
			}
			if got != nil {
				t.Errorf("%s: got = %v, want nil", name, got)
			}
		}
	})
}

// TestFetcherValidationAndMaxBodyBytes covers the response size cap and the
// input validation performed by NewFetcher and Fetch.
//
// Pre-conditions: all HTTP traffic is served by an in-process
// httptest.Server; no external network access is permitted.
// Post-conditions: each failure mode is asserted via errors.Is against the
// documented sentinel error.
func TestFetcherValidationAndMaxBodyBytes(t *testing.T) {
	ctx := context.Background()

	t.Run("oversized response", func(t *testing.T) {
		body := "{" + strings.Repeat(" ", 126) + "}"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if len(body) != 128 {
				t.Errorf("payload size = %d, want 128", len(body))
			}
			writeRaw(w, "application/json", body)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, func(cfg *FetcherConfig) { cfg.MaxBodyBytes = 64 })
		got, err := f.FetchHistory(ctx, testClock(), 1)
		if !errors.Is(err, ErrFeedPayloadTooLarge) {
			t.Errorf("FetchHistory err = %v, want errors.Is ErrFeedPayloadTooLarge", err)
		}
		if got != nil {
			t.Errorf("FetchHistory got = %v, want nil", got)
		}
	})

	t.Run("invalid endpoint url", func(t *testing.T) {
		for _, bad := range []string{"ftp://bad.local", "https://"} {
			cfg := FetcherConfig{Endpoints: DefaultEndpoints()}
			cfg.Endpoints.WikipediaBaseURL = bad
			if _, err := NewFetcher(cfg); !errors.Is(err, ErrInvalidURL) {
				t.Errorf("NewFetcher(%q) err = %v, want errors.Is ErrInvalidURL", bad, err)
			}
		}
	})

	t.Run("fetch validation", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Errorf("unexpected request to %s", r.URL.Path)
		}))
		defer srv.Close()

		f := newTestFetcher(t, srv, nil)
		if _, err := f.Fetch(ctx, Niche("unknown"), 1); !errors.Is(err, ErrInvalidNiche) {
			t.Errorf("Fetch unknown niche err = %v, want errors.Is ErrInvalidNiche", err)
		}
		if _, err := f.Fetch(ctx, NicheHistory, -1); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("Fetch negative limit err = %v, want errors.Is ErrInvalidInput", err)
		}
	})
}

// TestNormalizeURLAndHash covers canonical URL normalization and the stable
// source URL hash.
//
// Pre-conditions: package-level NormalizeURL/ComputeSourceURLHash are pure and
// depend on no network, clock or filesystem state.
// Post-conditions: every accepted URL canonicalizes to the documented form,
// every rejected URL wraps ErrInvalidURL, and equivalent URLs share one 64-char
// lowercase hex digest.
func TestNormalizeURLAndHash(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{"https fold default port fragment trailing slash", "HTTPS://Example.COM:443/News/Item/#top", "https://example.com/News/Item"},
		{"http fold default port empty path", "http://Example.com:80", "http://example.com/"},
		{"non default port preserved", "https://example.com:8443/a/", "https://example.com:8443/a"},
		{"ipv6 default port stripped", "https://[::1]:443/feed/", "https://[::1]/feed"},
		{"tracking params stripped, rest sorted", "https://example.com/p?id=42&utm_source=x&FBCLID=1&b=2&a=1", "https://example.com/p?a=1&b=2&id=42"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := NormalizeURL(tc.in)
			if err != nil {
				t.Fatalf("NormalizeURL(%q) err = %v, want nil", tc.in, err)
			}
			if got != tc.want {
				t.Errorf("NormalizeURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	// Every tracking param must be dropped regardless of letter case.
	tracking := []string{"utm_source", "UTM_MEDIUM", "fbclid", "gclid", "ref", "mc_cid", "mc_eid", "si"}
	for _, key := range tracking {
		key := key
		t.Run("strip "+key, func(t *testing.T) {
			t.Parallel()
			got, err := NormalizeURL("https://example.com/x?" + key + "=1&keep=7")
			if err != nil {
				t.Fatalf("NormalizeURL err = %v, want nil", err)
			}
			if want := "https://example.com/x?keep=7"; got != want {
				t.Errorf("NormalizeURL tracking param %q = %q, want %q", key, got, want)
			}
		})
	}

	invalid := []string{"", "ftp://example.com/x", "/relative/path", "https://"}
	for i, raw := range invalid {
		raw, name := raw, fmt.Sprintf("invalid #%d", i)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := NormalizeURL(raw)
			if !errors.Is(err, ErrInvalidURL) {
				t.Errorf("NormalizeURL(%q) err = %v, want errors.Is ErrInvalidURL", raw, err)
			}
			if got != "" {
				t.Errorf("NormalizeURL(%q) = %q, want empty string on error", raw, got)
			}
		})
	}

	a, err := ComputeSourceURLHash("HTTPS://Example.COM:443/Story/?UTM_SOURCE=nl&si=9&id=7#frag")
	if err != nil {
		t.Fatalf("ComputeSourceURLHash first err = %v, want nil", err)
	}
	b, err := ComputeSourceURLHash("https://example.com/Story?id=7&utm_source=nl&si=9")
	if err != nil {
		t.Fatalf("ComputeSourceURLHash second err = %v, want nil", err)
	}
	if a != b {
		t.Errorf("equivalent URLs hashed differently: %q vs %q", a, b)
	}
	if len(a) != 64 {
		t.Errorf("hash length = %d, want 64", len(a))
	}
	for _, r := range a {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			t.Fatalf("hash %q is not lowercase hex at %q", a, r)
		}
	}
}

// TestTrendingScoreAndPriors covers the bounds, monotonicity, specificity tiers
// and default priors of the trending score.
//
// Pre-conditions: ComputeTrendingScore and ScoreCandidate are pure functions of
// their arguments; ScoreCandidate is called with an explicit now.
// Post-conditions: scores stay finite inside [0, 100], engagement and recency
// are monotonic, specificity tiers differ by the documented weighted deltas and
// engagement-less candidates use the DefaultScore* priors.
func TestTrendingScoreAndPriors(t *testing.T) {
	t.Parallel()

	inRange := func(name string, got float64) {
		t.Helper()
		if math.IsNaN(got) || math.IsInf(got, 0) {
			t.Fatalf("%s score = %v, want finite", name, got)
		}
		if got < 0.0 || got > 100.0 {
			t.Errorf("%s score = %v, want within [0, 100]", name, got)
		}
	}

	extremes := []struct {
		name     string
		upvotes  int
		comments int
		ageHours float64
	}{
		{"huge", 1000000, 100000, 0},
		{"negative", -5, -2, -1},
		{"nan age", 50, 10, math.NaN()},
		{"inf age", 50, 10, math.Inf(1)},
	}
	for _, tc := range extremes {
		tc := tc
		t.Run("bounds "+tc.name, func(t *testing.T) {
			t.Parallel()
			inRange(tc.name, ComputeTrendingScore("Fed Cuts Rate by 42%", tc.upvotes, tc.comments, tc.ageHours))
		})
	}

	high := ComputeTrendingScore("Fed Cuts Rate by 42%", 100, 20, 4)
	mid := ComputeTrendingScore("Fed Cuts Rate by 42%", 50, 10, 4)
	low := ComputeTrendingScore("Fed Cuts Rate by 42%", 0, 0, 4)
	if !(high > mid) {
		t.Errorf("engagement not monotonic: (100,20)=%v !> (50,10)=%v", high, mid)
	}
	if !(mid > low) {
		t.Errorf("engagement not monotonic: (50,10)=%v !> (0,0)=%v", mid, low)
	}

	fresh := ComputeTrendingScore("Fed Cuts Rate by 42%", 50, 10, 1)
	older := ComputeTrendingScore("Fed Cuts Rate by 42%", 50, 10, 12)
	stale := ComputeTrendingScore("Fed Cuts Rate by 42%", 50, 10, 72)
	if !(fresh > older && older > stale) {
		t.Errorf("recency not monotonic: got %v, %v, %v", fresh, older, stale)
	}

	specificTitles := []string{"Startup Raises $1.2B", "Deal Worth $500", "Moon Landing in 1969"}
	for _, title := range specificTitles {
		title := title
		t.Run("specificity numeric "+title, func(t *testing.T) {
			t.Parallel()
			if got := ComputeTrendingScore(title, 50, 10, 4.0); got != mid {
				t.Errorf("score(%q) = %v, want %v (same numeric tier)", title, got, mid)
			}
		})
	}

	conflict := ComputeTrendingScore("Senate Bans New Exports", 50, 10, 4.0)
	plain := ComputeTrendingScore("Morning Market Update", 50, 10, 4.0)
	if !(mid > conflict && conflict > plain) {
		t.Errorf("specificity tiers wrong: mid=%v conflict=%v plain=%v", mid, conflict, plain)
	}
	if got, want := mid-plain, 9.0; math.Abs(got-want) > 1e-9 {
		t.Errorf("mid - plain = %v, want %v", got, want)
	}
	if got, want := conflict-plain, 5.25; math.Abs(got-want) > 1e-9 {
		t.Errorf("conflict - plain = %v, want %v", got, want)
	}

	now := time.Date(2026, time.July, 20, 12, 0, 0, 0, time.UTC)
	got := ScoreCandidate(RawCandidate{Title: "Morning Market Update", HasEngagement: false}, now)
	want := ComputeTrendingScore("Morning Market Update", DefaultScoreUpvotes, DefaultScoreComments, DefaultScoreAgeHours)
	if got != want {
		t.Errorf("ScoreCandidate priors = %v, want %v", got, want)
	}
	inRange("priors", got)
}

// TestRankCandidates verifies skipping, in-batch dedup, tie-breaking and ordering.
//
// Pre-conditions: testClock returns a deterministic time; candidate slice covers
// blank titles, invalid URLs, equivalent URLs and score ties.
// Post-conditions: skipped counts rejected candidates, ranked is sorted by
// descending TrendingScore and dedup keeps the higher-scoring / longer-summary entry.
func TestRankCandidates(t *testing.T) {
	candidates := []RawCandidate{
		{Title: "   ", SourceURL: "https://example.com/blank"},
		{Title: "Valid Title", SourceURL: "not-a-url"},
		{
			Title: "Alpha Story", SourceURL: "https://example.com/a?utm_source=x",
			Upvotes: 10, Comments: 1, HasEngagement: true,
			PublishedAt: testClock().Add(-2 * time.Hour),
		},
		{
			Title: "Alpha Story Updated", SourceURL: "HTTPS://Example.COM:443/a/#frag",
			Upvotes: 200, Comments: 50, HasEngagement: true,
			PublishedAt: testClock().Add(-2 * time.Hour),
		},
		{
			Title: "Tie Story", SourceURL: "https://example.com/tie", Summary: "short",
			Upvotes: 20, Comments: 5, HasEngagement: true,
			PublishedAt: testClock().Add(-3 * time.Hour),
		},
		{
			Title: "Tie Story", SourceURL: "https://example.com/tie", Summary: "much longer summary wins tie",
			Upvotes: 20, Comments: 5, HasEngagement: true,
			PublishedAt: testClock().Add(-3 * time.Hour),
		},
		{
			Title: "Deal Worth $500M in 2026", SourceURL: "https://example.com/top",
			Upvotes: 500, Comments: 100, HasEngagement: true,
			PublishedAt: testClock().Add(-1 * time.Hour),
		},
	}

	ranked, skipped := RankCandidates(candidates, testClock())
	if skipped != 2 {
		t.Fatalf("skipped = %d, want 2", skipped)
	}
	if len(ranked) != 3 {
		t.Fatalf("len(ranked) = %d, want 3: %+v", len(ranked), ranked)
	}
	if ranked[0].CanonicalURL != "https://example.com/top" {
		t.Errorf("ranked[0].CanonicalURL = %q, want %q", ranked[0].CanonicalURL, "https://example.com/top")
	}
	if !(ranked[0].TrendingScore >= ranked[1].TrendingScore && ranked[1].TrendingScore >= ranked[2].TrendingScore) {
		t.Errorf("scores not descending: %v, %v, %v",
			ranked[0].TrendingScore, ranked[1].TrendingScore, ranked[2].TrendingScore)
	}

	byURL := map[string]RankedCandidate{}
	for _, rc := range ranked {
		byURL[rc.CanonicalURL] = rc
	}
	if got, want := byURL["https://example.com/tie"].Summary, "much longer summary wins tie"; got != want {
		t.Errorf("tie summary = %q, want %q", got, want)
	}
	if got, want := byURL["https://example.com/a"].Title, "Alpha Story Updated"; got != want {
		t.Errorf("alpha title = %q, want %q", got, want)
	}
}

// hnMockStory is one Hacker News story replayed by hnMockServer.
//
// Pre-conditions: id is positive, title and url are non-empty.
// Post-conditions: read-only value consumed once while building the handler.
type hnMockStory struct {
	id       int64
	title    string
	url      string
	score    int
	comments int
}

// hnMockServer starts a fully offline Hacker News API double.
//
// Pre-conditions: t must be non-nil; stories must each carry a unique positive id.
// Post-conditions: /v0/topstories.json replies with the story ids and
// /v0/item/<id>.json replies with the matching hnItem payload, all stamped with the
// same testClock-relative timestamp so recency priors cancel out; unknown paths
// reply 404 and the server is closed through t.Cleanup.
func hnMockServer(t *testing.T, stories []hnMockStory) *httptest.Server {
	t.Helper()
	ids := make([]int64, 0, len(stories))
	byID := make(map[int64]hnMockStory, len(stories))
	for _, story := range stories {
		ids = append(ids, story.id)
		byID[story.id] = story
	}
	storyTime := testClock().Add(-time.Hour).Unix()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		segments := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		last := segments[len(segments)-1]
		if last == "topstories.json" {
			writeJSON(t, w, ids)
			return
		}
		if len(segments) < 3 || segments[len(segments)-2] != "item" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var id int64
		if _, err := fmt.Sscanf(strings.TrimSuffix(last, ".json"), "%d", &id); err != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		story, ok := byID[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeJSON(t, w, hnItem{
			ID: story.id, Type: "story", Title: story.title, URL: story.url,
			Score: story.score, Descendants: story.comments, Time: storyTime,
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

// emptyFeedFetcher is a FeedFetcher double that yields no candidates and no error.
//
// Pre-conditions: the zero value is the only usable form; it holds no state.
// Post-conditions: Fetch never performs I/O and always returns (nil, nil).
type emptyFeedFetcher struct{}

var _ FeedFetcher = emptyFeedFetcher{}

// Fetch reports an empty feed.
//
// Pre-conditions: ctx should be non-nil, niche should be Valid and limit >= 0;
// none of these are inspected by this stateless double.
// Post-conditions: returns a nil slice and a nil error deterministically.
func (emptyFeedFetcher) Fetch(_ context.Context, _ Niche, _ int) ([]RawCandidate, error) {
	return nil, nil
}

// TestServiceDiscoverAndSelectTopTopic covers Service input validation, the
// insert/dedup/pending-fallback paths of DiscoverChannel and SelectTopTopic, the
// empty-queue terminal case and store error propagation.
//
// Pre-conditions: none; every dependency is an in-package double or a local
// httptest.Server, so no live network access is required.
// Post-conditions: the test fails on any deviation from the documented Service
// contracts and shares no state between subtests.
func TestServiceDiscoverAndSelectTopTopic(t *testing.T) {
	ctx := context.Background()
	stories := []hnMockStory{
		{id: 1, title: "Alpha Story", url: "https://example.com/hn/1", score: 500, comments: 40},
		{id: 2, title: "Beta Story", url: "https://example.com/hn/2", score: 10, comments: 1},
	}

	t.Run("validation", func(t *testing.T) {
		srv := hnMockServer(t, stories)
		f := newTestFetcher(t, srv, nil)

		if _, err := NewService(nil, &fakeTopicStore{}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("NewService(nil, store) error = %v, want ErrInvalidInput", err)
		}
		if _, err := NewService(f, nil); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("NewService(fetcher, nil) error = %v, want ErrInvalidInput", err)
		}

		svc, err := NewService(f, &fakeTopicStore{}, WithServiceNowFunc(testClock))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}

		cases := []struct {
			name      string
			channelID int64
			niche     Niche
			limit     int
			want      error
		}{
			{name: "zero channel", channelID: 0, niche: NicheTechNews, limit: 5, want: ErrInvalidInput},
			{name: "bad niche", channelID: 1, niche: Niche("bad"), limit: 5, want: ErrInvalidNiche},
			{name: "negative limit", channelID: 1, niche: NicheTechNews, limit: -1, want: ErrInvalidInput},
		}
		for _, tc := range cases {
			if _, err := svc.DiscoverChannel(ctx, tc.channelID, tc.niche, tc.limit); !errors.Is(err, tc.want) {
				t.Errorf("%s: DiscoverChannel error = %v, want %v", tc.name, err, tc.want)
			}
		}
	})

	t.Run("insert dedup and fallback", func(t *testing.T) {
		srv := hnMockServer(t, stories)
		store := &fakeTopicStore{}
		svc, err := NewService(newTestFetcher(t, srv, nil), store, WithServiceNowFunc(testClock))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}

		run1, err := svc.DiscoverChannel(ctx, 7, NicheTechNews, 5)
		if err != nil {
			t.Fatalf("DiscoverChannel run 1: %v", err)
		}
		if run1.Inserted != 2 || run1.Duplicates != 0 {
			t.Errorf("run 1: Inserted = %d, Duplicates = %d, want 2 and 0", run1.Inserted, run1.Duplicates)
		}
		if len(run1.NewTopics) != 2 {
			t.Fatalf("run 1: len(NewTopics) = %d, want 2", len(run1.NewTopics))
		}
		for i, topic := range run1.NewTopics {
			if topic.Status != TopicStatusDiscovered {
				t.Errorf("run 1: NewTopics[%d].Status = %q, want %q", i, topic.Status, TopicStatusDiscovered)
			}
		}
		if run1.NewTopics[0].TrendingScore < run1.NewTopics[1].TrendingScore {
			t.Errorf("run 1: NewTopics not score-ordered: %v < %v",
				run1.NewTopics[0].TrendingScore, run1.NewTopics[1].TrendingScore)
		}

		run2, err := svc.DiscoverChannel(ctx, 7, NicheTechNews, 5)
		if err != nil {
			t.Fatalf("DiscoverChannel run 2: %v", err)
		}
		if run2.Inserted != 0 || run2.Duplicates != 2 {
			t.Errorf("run 2: Inserted = %d, Duplicates = %d, want 0 and 2", run2.Inserted, run2.Duplicates)
		}
		if len(run2.NewTopics) != 0 || len(run2.AllTopics) != 2 {
			t.Errorf("run 2: len(NewTopics) = %d, len(AllTopics) = %d, want 0 and 2",
				len(run2.NewTopics), len(run2.AllTopics))
		}

		top, err := svc.SelectTopTopic(ctx, 7, NicheTechNews, 5)
		if err != nil {
			t.Fatalf("SelectTopTopic on populated store: %v", err)
		}
		if top.Title != "Alpha Story" || top.SourceURL != "https://example.com/hn/1" {
			t.Errorf("SelectTopTopic fallback = (%q, %q), want the 500-point Alpha Story", top.Title, top.SourceURL)
		}

		fresh := &fakeTopicStore{}
		svcFresh, err := NewService(newTestFetcher(t, srv, nil), fresh, WithServiceNowFunc(testClock))
		if err != nil {
			t.Fatalf("NewService(fresh): %v", err)
		}
		inserted, err := svcFresh.SelectTopTopic(ctx, 7, NicheTechNews, 5)
		if err != nil {
			t.Fatalf("SelectTopTopic on fresh store: %v", err)
		}
		if inserted.Title != "Alpha Story" {
			t.Errorf("SelectTopTopic on fresh store = %q, want NewTopics[0] %q", inserted.Title, "Alpha Story")
		}
		if len(fresh.topics) != 2 {
			t.Errorf("fresh store topics = %d, want 2 inserted candidates", len(fresh.topics))
		}
	})

	t.Run("empty feed and empty queue", func(t *testing.T) {
		svc, err := NewService(emptyFeedFetcher{}, &fakeTopicStore{}, WithServiceNowFunc(testClock))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		res, err := svc.DiscoverChannel(ctx, 3, NicheTechNews, 5)
		if err != nil {
			t.Fatalf("DiscoverChannel with empty feed: %v", err)
		}
		if res.Fetched != 0 || res.Ranked != 0 || res.Inserted != 0 || res.Duplicates != 0 {
			t.Errorf("empty feed result = %+v, want zero counters", res)
		}
		if _, err := svc.SelectTopTopic(ctx, 3, NicheTechNews, 5); !errors.Is(err, ErrNoTopicsFound) {
			t.Errorf("SelectTopTopic empty queue error = %v, want ErrNoTopicsFound", err)
		}
	})

	t.Run("store error propagation", func(t *testing.T) {
		srv := hnMockServer(t, stories)

		writeStore := &fakeTopicStore{upsertErr: errors.New("db write boom")}
		writeSvc, err := NewService(newTestFetcher(t, srv, nil), writeStore, WithServiceNowFunc(testClock))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if _, err := writeSvc.DiscoverChannel(ctx, 9, NicheTechNews, 5); err == nil ||
			!strings.Contains(err.Error(), "db write boom") {
			t.Errorf("DiscoverChannel error = %v, want it to contain %q", err, "db write boom")
		}

		readStore := &fakeTopicStore{}
		readSvc, err := NewService(newTestFetcher(t, srv, nil), readStore, WithServiceNowFunc(testClock))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if _, err := readSvc.DiscoverChannel(ctx, 9, NicheTechNews, 5); err != nil {
			t.Fatalf("DiscoverChannel to populate store: %v", err)
		}
		readStore.listErr = errors.New("db read boom")
		if _, err := readSvc.SelectTopTopic(ctx, 9, NicheTechNews, 5); err == nil ||
			!strings.Contains(err.Error(), "db read boom") {
			t.Errorf("SelectTopTopic error = %v, want it to contain %q", err, "db read boom")
		}
	})
}

// TestConcurrentDiscoveryRace drives Fetcher.Fetch and Service.DiscoverChannel
// from 14 goroutines (2 iterations x 7 niches) against one shared
// httptest.Server and one shared fakeTopicStore.
//
// Pre-conditions: none; all 7 niche upstreams are served locally by a single
// httptest.Server, so no live network access is ever attempted.
// Post-conditions: every Fetch returns a nil error and a non-empty slice, every
// DiscoverChannel returns a nil error and Fetched > 0, and errCh is drained and
// closed before the test returns; any contract violation fails the test.
func TestConcurrentDiscoveryRace(t *testing.T) {
	const (
		wikiJSON = `{"selected":[{"text":"Event","year":1969,"pages":[{"title":"Moon","extract":"Landing.","url":"https://example.com/moon","content_urls":{"desktop":{"page":"https://example.com/moon"}}}]}]}`
		hnIDs    = `[1]`
		hnItem   = `{"id":1,"type":"story","title":"HN","url":"https://example.com/hn","score":50,"descendants":10,"time":1784545200}`
		stockXML = `<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>Markets</title><item><title>CNBC Rally</title><link>https://example.com/cnbc</link><description>Stocks climb.</description><pubDate>Mon, 20 Jul 2026 10:00:00 +0000</pubDate></item></channel></rss>`
		tmxXML   = `<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>Celeb</title><item><title>TMZ</title><link>https://example.com/tmz</link><description>Rumor.</description><pubDate>Mon, 20 Jul 2026 10:00:00 +0000</pubDate></item></channel></rss>`
		govXML   = `<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>Bills</title><item><title>Bill</title><link>https://example.com/bill</link><description>Act.</description><pubDate>Mon, 20 Jul 2026 10:00:00 +0000</pubDate></item></channel></rss>`
		apodJSON = `{"title":"APOD","url":"https://example.com/apod","explanation":"Sky.","media_type":"image","date":"2026-07-20"}`
		arxivXML = `<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom"><title>arXiv</title><entry><title>Paper</title><id>oai:arXiv.org:1</id><link rel="alternate" href="https://example.com/arxiv"/><updated>2026-07-20T10:00:00Z</updated><summary>Study.</summary></entry></feed>`
		crimeXML = `<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>DOJ</title><item><title>Indictment</title><link>https://example.com/doj</link><description>Prosecution filed.</description><pubDate>Mon, 20 Jul 2026 10:00:00 +0000</pubDate></item></channel></rss>`
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		xmlDoc := false
		switch path := r.URL.Path; {
		case strings.HasPrefix(path, "/api/rest_v1/feed/onthisday/selected/"):
			body = wikiJSON
		case path == "/v0/topstories.json":
			body = hnIDs
		case strings.HasPrefix(path, "/v0/item/"):
			body = hnItem
		case path == "/stock-market/primary":
			body, xmlDoc = stockXML, true
		case path == "/tmz/feed":
			body, xmlDoc = tmxXML, true
		case path == "/govinfo/feed":
			body, xmlDoc = govXML, true
		case path == "/planetary/apod":
			body = apodJSON
		case path == "/arxiv/atom":
			body, xmlDoc = arxivXML, true
		case path == "/true-crime/primary":
			body, xmlDoc = crimeXML, true
		default:
			t.Errorf("unexpected request path %q", path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if xmlDoc {
			w.Header().Set("Content-Type", "application/rss+xml")
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Errorf("write %q: %v", r.URL.Path, err)
		}
	}))
	defer srv.Close()

	f := newTestFetcher(t, srv, nil)
	store := &fakeTopicStore{}
	svc, err := NewService(f, store, WithServiceNowFunc(testClock))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	ctx := context.Background()
	niches := AllNiches()
	errCh := make(chan error, 28)
	var wg sync.WaitGroup
	for iteration := 0; iteration < 2; iteration++ {
		for idx, niche := range niches {
			wg.Add(1)
			go func(iteration int, idx int, niche Niche) {
				defer wg.Done()
				raw, ferr := f.Fetch(ctx, niche, 3)
				if ferr != nil {
					errCh <- fmt.Errorf("iteration %d: Fetch(%s): %w", iteration, niche, ferr)
					return
				}
				if len(raw) == 0 {
					errCh <- fmt.Errorf("iteration %d: Fetch(%s): no candidates", iteration, niche)
					return
				}
				res, derr := svc.DiscoverChannel(ctx, int64(idx+1), niche, 3)
				if derr != nil {
					errCh <- fmt.Errorf("iteration %d: DiscoverChannel(%s): %w", iteration, niche, derr)
					return
				}
				if res.Fetched == 0 {
					errCh <- fmt.Errorf("iteration %d: DiscoverChannel(%s): Fetched = 0", iteration, niche)
				}
			}(iteration, idx, niche)
		}
	}
	wg.Wait()
	close(errCh)
	for serr := range errCh {
		t.Error(serr)
	}
}
