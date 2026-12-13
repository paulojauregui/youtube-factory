package web

// Analytics ops workspace coverage (M27) pass 2A: dependency doubles, config guards, the query
// parser and RPM formatter, plus the five-state and staleness render matrix for /analytics.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// testAnalyticsNow is the fixed clock shared by every analytics fixture.
// Pre-conditions: no analytics handler reads wall-clock time directly.
// Post-conditions: every staleness-boundary assertion is deterministic.
var testAnalyticsNow = time.Date(2026, time.March, 14, 16, 0, 0, 0, time.UTC)

// fakeAnalyticsAuth is a SessionAuthenticator double.
// Pre-conditions: ok is scripted before the mux serves.
// Post-conditions: IsAuthenticated reports ok and mutates nothing.
type fakeAnalyticsAuth struct {
	mu sync.Mutex
	ok bool
}

// IsAuthenticated returns the scripted session verdict.
// Pre-conditions: r may be any request. Post-conditions: no state changes.
func (a *fakeAnalyticsAuth) IsAuthenticated(_ *http.Request) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ok
}

// fakeAnalyticsProvider is an AnalyticsDataProvider double recording every call.
// Pre-conditions: snap and err are scripted before the mux serves.
// Post-conditions: calls counts the loads and lastQuery replays the newest query.
type fakeAnalyticsProvider struct {
	mu        sync.Mutex
	snap      AnalyticsSnapshot
	err       error
	calls     int
	lastQuery AnalyticsQuery
}

// LoadAnalyticsSnapshot returns the scripted snapshot or error.
// Pre-conditions: ctx is unused. Post-conditions: calls increments once and lastQuery stores query.
func (p *fakeAnalyticsProvider) LoadAnalyticsSnapshot(_ context.Context, query AnalyticsQuery) (AnalyticsSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.lastQuery = query
	return p.snap, p.err
}

// newAnalyticsFixture wires an AnalyticsHandler over the fake seams onto a fresh mux.
// Pre-conditions: t is a live testing.T and the ops templates are readable.
// Post-conditions: the handler runs on testAnalyticsNow, auth starts authenticated and /analytics
// is registered on the returned mux with a nominal snapshot scripted into the provider.
func newAnalyticsFixture(t *testing.T) (*http.ServeMux, *fakeAnalyticsAuth, *fakeAnalyticsProvider) {
	t.Helper()
	auth := &fakeAnalyticsAuth{ok: true}
	prov := &fakeAnalyticsProvider{snap: nominalAnalyticsSnap()}
	h, err := NewAnalyticsHandler(AnalyticsHandlerConfig{Provider: prov, Auth: auth, Clock: func() time.Time { return testAnalyticsNow }})
	if err != nil {
		t.Fatalf("NewAnalyticsHandler: %v", err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux, auth, prov
}

// nominalAnalyticsSnap builds the snapshot backing every nominal analytics render.
// Pre-conditions: none.
// Post-conditions: one published video, one channel, three rejection buckets and a sync stamp one
// hour behind testAnalyticsNow so the snapshot reads fresh.
func nominalAnalyticsSnap() AnalyticsSnapshot {
	synced := testAnalyticsNow.Add(-time.Hour)
	return AnalyticsSnapshot{
		Channels: []db.Channel{{ID: 7, Slug: "history", Niche: "history"}},
		Videos: []AnalyticsVideoRecord{{
			Metric: db.VideoMetric{ID: 1, WorkflowID: "wf-1", YTVideoID: "vid_1", SnapshotDate: synced.Add(-24 * time.Hour),
				Views: 1234, EngagedViews: 1000, AvgViewDurationSec: 210.5, AvgViewPct: 42.5, VVSAPct: 18.25,
				EstimatedRPMMicros: 1250000, SyncedAt: synced},
			ChannelSlug: "history", TopicTitle: "Fall of Rome", RenderProvenance: "deterministic", RunState: db.RunStatePublished,
		}},
		Rejections: []RejectionCount{
			{ReasonCode: db.ReasonHallucination, Count: 3},
			{ReasonCode: db.ReasonVisualArtifact, Count: 2},
			{ReasonCode: db.ReasonLowHook, Count: 1},
		},
		LastSyncedAt: &synced,
	}
}

// TestAnalyticsHandlers exercises the analytics config guards, parser and formatter contracts, and
// the five-state plus staleness render matrix.
// Pre-conditions: the fake seams script every dependency verdict and the ops templates are parsed
// from TemplatesFS.
// Post-conditions: dependency faults report ErrAnalyticsInvalidConfig, route guards answer
// 401/405, the parser defaults and rejects per contract, FormatRPMMicros renders cents, and every
// workspace state renders its markers under StrictCSPHeader.
func TestAnalyticsHandlers(t *testing.T) {
	t.Parallel()

	t.Run("ConfigGuardsAndParsers", func(t *testing.T) {
		t.Parallel()
		base := AnalyticsHandlerConfig{Provider: &fakeAnalyticsProvider{}, Auth: &fakeAnalyticsAuth{ok: true}}
		for name, drop := range map[string]func(*AnalyticsHandlerConfig){
			"provider": func(c *AnalyticsHandlerConfig) { c.Provider = nil },
			"auth":     func(c *AnalyticsHandlerConfig) { c.Auth = nil },
		} {
			cfg := base
			drop(&cfg)
			if _, err := NewAnalyticsHandler(cfg); !errors.Is(err, ErrAnalyticsInvalidConfig) {
				t.Errorf("nil %s: NewAnalyticsHandler err = %v, want ErrAnalyticsInvalidConfig", name, err)
			}
		}
		mux, auth, _ := newAnalyticsFixture(t)
		auth.ok = false
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/analytics", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("unauth GET /analytics code = %d, want 401", rec.Code)
		}
		assertAnalyticsCSP(t, "unauth GET", rec)
		auth.ok = true
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/analytics", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST /analytics code = %d, want 405", rec.Code)
		}
		if allow := rec.Header().Get("Allow"); !strings.Contains(allow, "GET") {
			t.Errorf("POST /analytics Allow = %q, want it to contain GET", allow)
		}
		assertAnalyticsCSP(t, "POST", rec)

		nominal := AnalyticsQuery{Range: "30d", Channel: "all", SortBy: "views", SortDir: "desc"}
		parserCases := []struct {
			name    string
			values  url.Values
			want    AnalyticsQuery
			wantErr bool
		}{
			{name: "empty", values: url.Values{}, want: nominal},
			{name: "range7d", values: url.Values{"range": []string{"7d"}}, want: AnalyticsQuery{Range: "7d", Channel: "all", SortBy: "views", SortDir: "desc"}},
			{name: "range90d", values: url.Values{"range": []string{"90d"}}, want: AnalyticsQuery{Range: "90d", Channel: "all", SortBy: "views", SortDir: "desc"}},
			{name: "dirAsc", values: url.Values{"dir": []string{"asc"}}, want: AnalyticsQuery{Range: "30d", Channel: "all", SortBy: "views", SortDir: "asc"}},
			{name: "channel", values: url.Values{"channel": []string{"history"}}, want: AnalyticsQuery{Range: "30d", Channel: "history", SortBy: "views", SortDir: "desc"}},
			{name: "loading", values: url.Values{"loading": []string{"1"}}, want: AnalyticsQuery{Range: "30d", Channel: "all", SortBy: "views", SortDir: "desc", ForceLoading: true}},
			{name: "badRange", values: url.Values{"range": []string{"14d"}}, wantErr: true},
			{name: "badSort", values: url.Values{"sort": []string{"bogus"}}, wantErr: true},
			{name: "badDir", values: url.Values{"dir": []string{"sideways"}}, wantErr: true},
			{name: "badChannel", values: url.Values{"channel": []string{"../bad"}}, wantErr: true},
		}
		for _, tc := range parserCases {
			got, err := ParseAnalyticsQuery(tc.values)
			if tc.wantErr {
				if !errors.Is(err, ErrAnalyticsInvalidInput) {
					t.Errorf("%s: ParseAnalyticsQuery err = %v, want ErrAnalyticsInvalidInput", tc.name, err)
				}
				continue
			}
			if err != nil || got != tc.want {
				t.Errorf("%s: ParseAnalyticsQuery = %+v/%v, want %+v/nil", tc.name, got, err, tc.want)
			}
		}

		for _, tc := range []struct {
			micros int64
			want   string
		}{
			{micros: 0, want: "$0.00"}, {micros: 1250000, want: "$1.25"}, {micros: 5000, want: "$0.01"},
			{micros: 4999, want: "$0.00"}, {micros: -1250000, want: "-$1.25"},
		} {
			if got := FormatRPMMicros(tc.micros); got != tc.want {
				t.Errorf("FormatRPMMicros(%d) = %q, want %q", tc.micros, got, tc.want)
			}
		}
	})

	t.Run("FiveStateAndStaleness", func(t *testing.T) {
		t.Parallel()
		mux, _, prov := newAnalyticsFixture(t)
		get := func(target string, hdrs map[string]string) *httptest.ResponseRecorder {
			t.Helper()
			req := httptest.NewRequest(http.MethodGet, target, nil)
			for k, v := range hdrs {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			assertAnalyticsCSP(t, target, rec)
			return rec
		}
		stamp := func(d time.Duration) *time.Time { at := testAnalyticsNow.Add(d); return &at }
		snapshotAt := func(age time.Duration) *AnalyticsSnapshot {
			snap := nominalAnalyticsSnap()
			snap.LastSyncedAt = stamp(-age)
			return &snap
		}

		rec := get("/analytics?loading=1", nil)
		if rec.Code != http.StatusOK {
			t.Errorf("loading: code = %d, want 200", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `data-state="loading"`) || !strings.Contains(body, `aria-busy="true"`) {
			t.Errorf("loading: body missing loading state or aria-busy marker")
		}
		if prov.calls != 0 {
			t.Errorf("loading: provider calls = %d, want 0", prov.calls)
		}

		empty := nominalAnalyticsSnap()
		empty.Channels, empty.Videos, empty.Rejections = nil, nil, nil
		oauth := nominalAnalyticsSnap()
		oauth.OAuthExcludedSlugs = []string{"history"}

		cases := []struct {
			name       string
			target     string
			hdrs       map[string]string
			snap       *AnalyticsSnapshot
			err        error
			status     int
			wantState  string
			wants      []string
			wantAbsent []string
			wantCache  string
		}{
			{name: "badQuery", target: "/analytics?range=14d", status: http.StatusBadRequest, wantState: "error",
				wants: []string{"ANALYTICS_QUERY_FAILED", "Reset Filters and Retry"}},
			{name: "providerFault", target: "/analytics", err: fmt.Errorf("%w: upstream", ErrAnalyticsQueryFailed),
				status: http.StatusServiceUnavailable, wantState: "error", wants: []string{"ANALYTICS_QUERY_FAILED"}},
			{name: "empty", target: "/analytics", snap: &empty, status: http.StatusOK, wantState: "empty",
				wants: []string{"No published YouTube analytics yet", `href="/review"`}},
			{name: "staleBoundary", target: "/analytics", snap: snapshotAt(48 * time.Hour),
				status: http.StatusOK, wantState: "nominal"},
			{name: "staleBeyond", target: "/analytics", snap: snapshotAt(48*time.Hour + time.Minute),
				status: http.StatusOK, wantState: "degraded", wants: []string{`href="/channels"`}},
			{name: "oauthExcluded", target: "/analytics", snap: &oauth, status: http.StatusOK, wantState: "degraded",
				wants: []string{"history", `href="/channels"`}},
			{name: "hxFragment", target: "/analytics", hdrs: map[string]string{"HX-Request": "true"}, status: http.StatusOK,
				wants: []string{"ops-analytics-workspace"}, wantAbsent: []string{"<!DOCTYPE html>"}, wantCache: "no-store"},
		}
		for _, tc := range cases {
			prov.mu.Lock()
			prov.err = tc.err
			if tc.snap != nil {
				prov.snap = *tc.snap
			} else {
				prov.snap = nominalAnalyticsSnap()
			}
			prov.mu.Unlock()
			rec := get(tc.target, tc.hdrs)
			if rec.Code != tc.status {
				t.Errorf("%s: code = %d, want %d", tc.name, rec.Code, tc.status)
			}
			if tc.wantCache != "" {
				if got := rec.Header().Get("Cache-Control"); got != tc.wantCache {
					t.Errorf("%s: Cache-Control = %q, want %q", tc.name, got, tc.wantCache)
				}
			}
			body := rec.Body.String()
			if tc.wantState != "" && !strings.Contains(body, `data-state="`+tc.wantState+`"`) {
				t.Errorf("%s: body missing data-state=%q", tc.name, tc.wantState)
			}
			for _, want := range tc.wants {
				if !strings.Contains(body, want) {
					t.Errorf("%s: body missing %q", tc.name, want)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(body, absent) {
					t.Errorf("%s: body must not contain %q", tc.name, absent)
				}
			}
		}
	})

	t.Run("SortingAndRejectionRollup", func(t *testing.T) {
		t.Parallel()
		synced := testAnalyticsNow.Add(-time.Hour)
		video := func(id string, views, engaged int64, avd, vvsa float32, rpm int64) AnalyticsVideoRecord {
			return AnalyticsVideoRecord{
				Metric: db.VideoMetric{ID: views, WorkflowID: id, YTVideoID: "vid_" + id,
					SnapshotDate: synced.Add(-24 * time.Hour), Views: views, EngagedViews: engaged,
					AvgViewDurationSec: avd, AvgViewPct: 40, VVSAPct: vvsa, EstimatedRPMMicros: rpm, SyncedAt: synced},
				ChannelSlug: "history", TopicTitle: "Topic " + id, RenderProvenance: "deterministic", RunState: db.RunStatePublished,
			}
		}
		snap := AnalyticsSnapshot{
			Channels: []db.Channel{{ID: 7, Slug: "history", Niche: "history"}},
			Videos: []AnalyticsVideoRecord{
				video("wf-b", 500, 400, 20, 30, 200000),
				video("wf-a", 500, 300, 30, 10, 300000),
				video("wf-c", 900, 100, 10, 20, 100000),
			},
			Rejections: []RejectionCount{
				{ReasonCode: db.ReasonHallucination, Count: 3},
				{ReasonCode: db.ReasonVisualArtifact, Count: 1},
			},
			LastSyncedAt: &synced,
		}
		for _, sortBy := range []string{AnalyticsSortViews, AnalyticsSortEngagedViews, AnalyticsSortAVD, AnalyticsSortVVSA, AnalyticsSortRPM} {
			for _, dir := range []string{"desc", "asc"} {
				data := BuildAnalyticsPageData(snap, AnalyticsQuery{Range: "30d", Channel: "all", SortBy: sortBy, SortDir: dir}, testAnalyticsNow, time.UTC)
				label := sortBy + "/" + dir
				if len(data.Videos) != 3 {
					t.Fatalf("%s: len(Videos) = %d, want 3", label, len(data.Videos))
				}
				for i, v := range data.Videos {
					if v.ViewsFormatted == "" || v.RPMFormatted == "" {
						t.Errorf("%s: row %d views=%q rpm=%q, want both non-empty", label, i, v.ViewsFormatted, v.RPMFormatted)
					}
				}
				if sortBy == AnalyticsSortViews && dir == "desc" {
					if data.Videos[1].WorkflowID != "wf-a" || data.Videos[2].WorkflowID != "wf-b" {
						t.Errorf("%s: tie-break = %q,%q, want wf-a then wf-b", label, data.Videos[1].WorkflowID, data.Videos[2].WorkflowID)
					}
				}
			}
		}
		data := BuildAnalyticsPageData(snap, AnalyticsQuery{Range: "30d", Channel: "all", SortBy: AnalyticsSortViews, SortDir: "desc"}, testAnalyticsNow, time.UTC)
		if len(data.Rejections) != 2 {
			t.Fatalf("len(Rejections) = %d, want 2", len(data.Rejections))
		}
		if data.Rejections[0].ReasonCode != "hallucination" {
			t.Errorf("Rejections[0].ReasonCode = %q, want hallucination", data.Rejections[0].ReasonCode)
		}
		if got := data.Rejections[0].ShareFormatted; got != "75.0%" {
			t.Errorf("Rejections[0].ShareFormatted = %q, want 75.0%%", got)
		}
		if got := data.Rejections[1].ShareFormatted; got != "25.0%" {
			t.Errorf("Rejections[1].ShareFormatted = %q, want 25.0%%", got)
		}
	})

	t.Run("ConcurrencyAndCancel", func(t *testing.T) {
		t.Parallel()
		mux, _, _ := newAnalyticsFixture(t)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req := httptest.NewRequest(http.MethodGet, AnalyticsRoute+"?sort=estimated_rpm_micros&dir=desc", nil).WithContext(t.Context())
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("concurrent GET code = %d, want 200", rec.Code)
				}
			}()
		}
		wg.Wait()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequest(http.MethodGet, AnalyticsRoute, nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code == 0 {
			t.Errorf("canceled context: code = 0, want a served status")
		}
	})
}

// assertAnalyticsCSP checks the strict policy header on one recorded response.
// Pre-conditions: name labels the case and rec is a served response.
// Post-conditions: a missing or altered Content-Security-Policy fails the test.
func assertAnalyticsCSP(t *testing.T, name string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if got := rec.Header().Get("Content-Security-Policy"); got != StrictCSPHeader {
		t.Errorf("%s: Content-Security-Policy = %q, want StrictCSPHeader", name, got)
	}
}

// TestOpsHandlers renders the channels, health and analytics pages from one shared mux.
// Pre-conditions: the ops doubles script nominal store, schedule, verifier, signaler, health and
// urgent-render verdicts and the ops templates are parsed from TemplatesFS.
// Post-conditions: every ops route answers 200 under StrictCSPHeader with the shared shell chrome,
// its own aria-current nav entry and the tabular-number class present.
func TestOpsHandlers(t *testing.T) {
	t.Parallel()

	auth := &fakeAnalyticsAuth{ok: true}
	chH, err := NewChannelsHandler(ChannelsHandlerConfig{
		Store: &fakeChStore{}, Schedules: &fakeChSched{}, Verifier: &fakeChVerifier{},
		Signaler: &fakeChSignaler{}, Auth: auth, Clock: func() time.Time { return testAnalyticsNow },
	})
	if err != nil {
		t.Fatalf("NewChannelsHandler: %v", err)
	}
	healthH, err := NewGPUSSEHandler(GPUSSEHandlerConfig{
		Provider: &fakeHealthProvider{snap: nominalHealthSnap()}, UrgentStarter: &fakeUrgentStarter{batchID: "b1"},
		Auth: auth, Clock: func() time.Time { return testAnalyticsNow }, SSEInterval: time.Minute, MaxSSEEvents: 1,
	})
	if err != nil {
		t.Fatalf("NewGPUSSEHandler: %v", err)
	}
	anH, err := NewAnalyticsHandler(AnalyticsHandlerConfig{
		Provider: &fakeAnalyticsProvider{snap: nominalAnalyticsSnap()}, Auth: auth,
		Clock: func() time.Time { return testAnalyticsNow },
	})
	if err != nil {
		t.Fatalf("NewAnalyticsHandler: %v", err)
	}

	mux := http.NewServeMux()
	chH.RegisterRoutes(mux)
	healthH.RegisterRoutes(mux)
	anH.RegisterRoutes(mux)

	for _, tc := range []struct{ route, nav string }{
		{route: ChannelsRoute, nav: "channels"},
		{route: HealthRoute, nav: "health"},
		{route: AnalyticsRoute, nav: "analytics"},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.route, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("%s: GET code = %d, want 200", tc.route, rec.Code)
		}
		assertAnalyticsCSP(t, "GET "+tc.route, rec)
		body := rec.Body.String()
		for _, want := range []string{
			"<header", `<nav class="primary-nav" aria-label="Primary">`,
			`href="` + tc.route + `" aria-current="page"`, `<main id="main-content"`,
			`id="alert-region"`, `id="toast-region"`, `tnum"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("%s: body missing %q", tc.route, want)
			}
		}
	}
}
