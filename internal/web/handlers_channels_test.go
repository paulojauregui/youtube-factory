package web

// Channel ops workspace coverage (M27): dependency validation, route guards, the workspace render
// states plus the schedule, reauth, verify and concurrency contracts for /channels.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
)

// testChNow is the fixed clock shared by every channels fixture. Pre-conditions: no channel handler
// reads wall-clock time directly. Post-conditions: every expiry-boundary assertion is deterministic.
var testChNow = time.Date(2026, time.March, 14, 9, 30, 0, 0, time.UTC)

// fakeChAuth is a SessionAuthenticator double. Pre-conditions: ok is scripted before the mux serves.
// Post-conditions: IsAuthenticated reports ok and mutates nothing.
type fakeChAuth struct {
	mu sync.Mutex
	ok bool
}

// IsAuthenticated returns the scripted session verdict. Pre-conditions: r may be any request.
// Post-conditions: no state changes.
func (a *fakeChAuth) IsAuthenticated(_ *http.Request) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ok
}

// fakeChStore is a ChannelOpsStore double recording every call. Pre-conditions: records, bySlug,
// blocked and the error fields are scripted before the mux serves.
// Post-conditions: the *Calls slices replay the calls in arrival order.
type fakeChStore struct {
	mu                                               sync.Mutex
	records                                          []ChannelOpsRecord
	bySlug                                           map[string]db.Channel
	listErr, getErr, upsertErr, statusErr, recordErr error
	blocked                                          []string
	listCalls                                        int
	tokenCalls                                       [][]byte
	statusCalls                                      []db.OAuthStatus
	errCalls                                         []db.OAuthStatus
}

// ListChannelsWithOAuth returns the scripted records. Pre-conditions: ctx is unused.
// Post-conditions: listCalls increments once.
func (s *fakeChStore) ListChannelsWithOAuth(_ context.Context) ([]ChannelOpsRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	return s.records, s.listErr
}

// GetChannelBySlug resolves the scripted channel. Pre-conditions: ctx is unused.
// Post-conditions: getErr wins when set, else an unknown slug yields a wrapped db.ErrNotFound.
func (s *fakeChStore) GetChannelBySlug(_ context.Context, slug string) (db.Channel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.getErr != nil {
		return db.Channel{}, s.getErr
	}
	ch, ok := s.bySlug[slug]
	if !ok {
		return db.Channel{}, fmt.Errorf("get channel %s: %w", slug, db.ErrNotFound)
	}
	return ch, nil
}

// UpsertChannelOAuthToken records the encoded token. Pre-conditions: ctx is unused.
// Post-conditions: tokenJSON is appended and upsertErr is returned verbatim.
func (s *fakeChStore) UpsertChannelOAuthToken(_ context.Context, _ int64, tokenJSON []byte, _ *time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokenCalls = append(s.tokenCalls, tokenJSON)
	return s.upsertErr
}

// UpdateChannelOAuthStatus records the status write. Pre-conditions: ctx is unused.
// Post-conditions: status is appended and statusErr is returned verbatim.
func (s *fakeChStore) UpdateChannelOAuthStatus(_ context.Context, _ int64, status db.OAuthStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statusCalls = append(s.statusCalls, status)
	return s.statusErr
}

// RecordChannelOAuthError records the status of a failed OAuth attempt. Pre-conditions: ctx is
// unused. Post-conditions: status is appended and recordErr is returned verbatim.
func (s *fakeChStore) RecordChannelOAuthError(_ context.Context, _ int64, status db.OAuthStatus, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errCalls = append(s.errCalls, status)
	return s.recordErr
}

// ListOAuthBlockedWorkflows returns the scripted blocked workflow IDs. Pre-conditions: ctx is
// unused. Post-conditions: blocked is returned verbatim.
func (s *fakeChStore) ListOAuthBlockedWorkflows(_ context.Context, _ int64) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blocked, nil
}

// fakeChSched is a ChannelScheduleController double. Pre-conditions: err is scripted before the mux
// serves. Post-conditions: calls holds "pause:<slug>" and "resume:<slug>" in order.
type fakeChSched struct {
	mu    sync.Mutex
	calls []string
	err   error
}

// PauseChannelSchedule records the pause and replays err. Pre-conditions: ctx is unused.
// Post-conditions: one calls entry is appended.
func (c *fakeChSched) PauseChannelSchedule(_ context.Context, slug string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "pause:"+slug)
	return c.err
}

// ResumeChannelSchedule records the resume and replays err. Pre-conditions: ctx is unused.
// Post-conditions: one calls entry is appended.
func (c *fakeChSched) ResumeChannelSchedule(_ context.Context, slug string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "resume:"+slug)
	return c.err
}

// fakeChVerifier is a ChannelOAuthVerifier double. Pre-conditions: err is scripted before the mux
// serves. Post-conditions: calls counts the probes and a nil err yields a verification.
type fakeChVerifier struct {
	mu    sync.Mutex
	calls int
	err   error
}

// VerifyChannel reports one probe against the scripted verdict. Pre-conditions: ctx is unused.
// Post-conditions: calls increments once.
func (v *fakeChVerifier) VerifyChannel(_ context.Context, channelID int64) (*youtube.ChannelVerification, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls++
	if v.err != nil {
		return nil, v.err
	}
	return &youtube.ChannelVerification{ChannelID: channelID, YTChannelID: "UCprobe", Title: "Probe Channel", VerifiedAt: testChNow}, nil
}

// fakeChSignaler is a WorkflowSignaler double. Pre-conditions: err is scripted before the mux serves.
// Post-conditions: calls holds "workflowID:signalName" for each delivery.
type fakeChSignaler struct {
	mu    sync.Mutex
	calls []string
	err   error
}

// SignalWorkflow records the delivery and replays err. Pre-conditions: ctx is unused.
// Post-conditions: one calls entry is appended.
func (s *fakeChSignaler) SignalWorkflow(_ context.Context, workflowID, _ string, signalName string, _ any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, workflowID+":"+signalName)
	return s.err
}

// newChFixture wires a ChannelsHandler over the fake seams onto a fresh mux. Pre-conditions: t is a
// live testing.T and the ops templates are readable.
// Post-conditions: the handler runs on the fixed testChNow clock, auth starts authenticated and every
// channels route is registered on the returned mux.
func newChFixture(t *testing.T) (*http.ServeMux, *fakeChAuth, *fakeChStore, *fakeChSched, *fakeChVerifier, *fakeChSignaler) {
	t.Helper()
	auth := &fakeChAuth{ok: true}
	store := &fakeChStore{bySlug: map[string]db.Channel{"history": {ID: 7, Slug: "history", Niche: "history", YTChannelID: "UCprobe"}}}
	sched, verifier, signaler := &fakeChSched{}, &fakeChVerifier{}, &fakeChSignaler{}
	h, err := NewChannelsHandler(ChannelsHandlerConfig{Store: store, Schedules: sched, Verifier: verifier, Signaler: signaler, Auth: auth, Clock: func() time.Time { return testChNow }})
	if err != nil {
		t.Fatalf("NewChannelsHandler: %v", err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux, auth, store, sched, verifier, signaler
}

// doChReq issues one request through mux and returns the recorded response. Pre-conditions: target is
// an absolute path, hdrs may be nil and body is sent only when non-empty.
// Post-conditions: a non-empty body is tagged Content-Type: application/json and every header in hdrs
// is applied before the mux serves.
func doChReq(t *testing.T, mux *http.ServeMux, method, target, body string, hdrs map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

// makeChRec builds a ChannelOpsRecord for the workspace table cases. Pre-conditions: slug is non-empty
// and exp may be nil for "never recorded".
// Post-conditions: the record carries the shared gate policy, timeout action and brand tokens so row
// formatting assertions stay stable.
func makeChRec(slug string, status db.OAuthStatus, exp *time.Time, paused bool) ChannelOpsRecord {
	brand := config.BrandTokens{FontFamily: "Outfit", PrimaryColor: "#101820", LUTName: "history.cube"}
	ch := db.Channel{ID: 7, Slug: slug, Niche: "history", YTChannelID: "UCprobe", OAuthStatus: status, Enabled: true,
		GatePolicy: config.GatePolicyGateScript, TimeoutAction: config.TimeoutActionExpireAndArchive, BrandTokens: brand}
	return ChannelOpsRecord{Channel: ch, TokenExpiry: exp, SchedulePaused: paused}
}

// TestChannelHandlers exercises the channels ops config guards, workspace render states, action
// endpoints, secret hygiene and concurrent access.
// Pre-conditions: the fake seams script every dependency verdict and the ops templates are parsed from
// TemplatesFS.
// Post-conditions: dependency faults report ErrChannelInvalidConfig, route guards answer
// 401/405/400/404, each workspace state renders its contract markers under StrictCSPHeader, the action
// endpoints persist redacted outcomes and concurrent reads stay panic-free.
func TestChannelHandlers(t *testing.T) {
	t.Parallel()

	t.Run("ConfigAndGuards", func(t *testing.T) {
		t.Parallel()
		base := ChannelsHandlerConfig{
			Store: &fakeChStore{}, Schedules: &fakeChSched{}, Verifier: &fakeChVerifier{},
			Signaler: &fakeChSignaler{}, Auth: &fakeChAuth{ok: true},
		}
		for name, drop := range map[string]func(*ChannelsHandlerConfig){
			"store": func(c *ChannelsHandlerConfig) { c.Store = nil }, "schedules": func(c *ChannelsHandlerConfig) { c.Schedules = nil },
			"verifier": func(c *ChannelsHandlerConfig) { c.Verifier = nil }, "signaler": func(c *ChannelsHandlerConfig) { c.Signaler = nil },
			"auth": func(c *ChannelsHandlerConfig) { c.Auth = nil },
		} {
			cfg := base
			drop(&cfg)
			if _, err := NewChannelsHandler(cfg); !errors.Is(err, ErrChannelInvalidConfig) {
				t.Errorf("nil %s: NewChannelsHandler err = %v, want ErrChannelInvalidConfig", name, err)
			}
		}
		mux, auth, store, _, _, _ := newChFixture(t)
		auth.ok = false
		if rec := doChReq(t, mux, http.MethodGet, ChannelsRoute, "", nil); rec.Code != http.StatusUnauthorized {
			t.Errorf("unauth GET %s = %d, want 401", ChannelsRoute, rec.Code)
		}
		auth.ok = true
		rec := doChReq(t, mux, http.MethodPost, ChannelsRoute, "{}", nil)
		if rec.Code != http.StatusMethodNotAllowed || !strings.Contains(rec.Header().Get("Allow"), "GET") {
			t.Errorf("POST %s = %d Allow %q, want 405 allowing GET", ChannelsRoute, rec.Code, rec.Header().Get("Allow"))
		}
		rec = doChReq(t, mux, http.MethodGet, "/api/channels/history/oauth-verify", "", nil)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("GET oauth-verify = %d, want 405", rec.Code)
		}
		rec = doChReq(t, mux, http.MethodPost, "/api/channels/bad%20slug/oauth-verify", "{}", nil)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("invalid slug = %d, want 400", rec.Code)
		}
		store.getErr = db.ErrNotFound
		rec = doChReq(t, mux, http.MethodPost, "/api/channels/ghost/schedule-pause", "{}", nil)
		if rec.Code != http.StatusNotFound {
			t.Errorf("missing slug = %d, want 404", rec.Code)
		}
	})

	t.Run("WorkspaceStatesAndExpiryBoundary", func(t *testing.T) {
		t.Parallel()
		exp := testChNow.Add(72 * time.Hour)
		atThreshold := testChNow.Add(OAuthExpiringSoonThreshold)
		insideThreshold := testChNow.Add(23*time.Hour + 59*time.Minute)
		cases := []struct {
			name         string
			query        string
			recs         []ChannelOpsRecord
			listErr      error
			hdrs         map[string]string
			status       int
			cacheControl string
			noList       bool
			wants        []string
			absent       []string
		}{
			{name: "loading", query: "?loading=1", status: http.StatusOK, noList: true,
				wants: []string{`data-state="loading"`, `aria-busy="true"`}},
			{name: "empty", status: http.StatusOK,
				wants: []string{`data-state="empty"`, "config/channels.yaml", "cmd/schedule-sync"}},
			{name: "store-unavailable", listErr: errors.New("db down"), status: http.StatusServiceUnavailable,
				wants: []string{`data-state="error"`, "CHANNEL_STORE_UNAVAILABLE"}},
			{name: "nominal-at-threshold", recs: []ChannelOpsRecord{makeChRec("history", db.OAuthStatusActive, &atThreshold, false)},
				status: http.StatusOK, wants: []string{`data-state="nominal"`, "VALID"}},
			{name: "degrading-inside-threshold", recs: []ChannelOpsRecord{makeChRec("history", db.OAuthStatusActive, &insideThreshold, false)},
				status: http.StatusOK, wants: []string{`data-state="degraded"`, "EXPIRING_SOON"}},
			{name: "schedule-paused", recs: []ChannelOpsRecord{makeChRec("history", db.OAuthStatusActive, &exp, true)},
				status: http.StatusOK, wants: []string{`data-state="degraded"`, "PAUSED", "Resume Schedule"}},
			{name: "oauth-expired", recs: []ChannelOpsRecord{makeChRec("history", db.OAuthStatusExpired, nil, false)},
				status: http.StatusOK, wants: []string{`data-state="error"`, "YT_OAUTH_EXPIRED", `role="alert"`,
					"history", "Re-Authorize Brand Account", "Verify (1-unit Probe)"}},
			{name: "htmx-fragment", hdrs: map[string]string{"HX-Request": "true"}, status: http.StatusOK,
				cacheControl: "no-store", wants: []string{"ops-channels-workspace"}, absent: []string{"<!DOCTYPE html>"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mux, _, store, _, _, _ := newChFixture(t)
				store.records, store.listErr = tc.recs, tc.listErr
				rec := doChReq(t, mux, http.MethodGet, ChannelsRoute+tc.query, "", tc.hdrs)
				if rec.Code != tc.status {
					t.Fatalf("GET %s%s = %d, want %d", ChannelsRoute, tc.query, rec.Code, tc.status)
				}
				if got := rec.Header().Get("Content-Security-Policy"); got != StrictCSPHeader {
					t.Errorf("Content-Security-Policy = %q, want %q", got, StrictCSPHeader)
				}
				if tc.cacheControl != "" && rec.Header().Get("Cache-Control") != tc.cacheControl {
					t.Errorf("Cache-Control = %q, want %q", rec.Header().Get("Cache-Control"), tc.cacheControl)
				}
				if tc.noList && store.listCalls != 0 {
					t.Errorf("ListChannelsWithOAuth calls = %d, want 0", store.listCalls)
				}
				body := rec.Body.String()
				for _, want := range tc.wants {
					if !strings.Contains(body, want) {
						t.Errorf("body missing %q", want)
					}
				}
				for _, bad := range tc.absent {
					if strings.Contains(body, bad) {
						t.Errorf("body unexpectedly contains %q", bad)
					}
				}
			})
		}
	})

	t.Run("ScheduleAndReauthSecretHygiene", func(t *testing.T) {
		t.Parallel()
		mux, _, store, sched, _, _ := newChFixture(t)
		for _, action := range []string{"schedule-pause", "schedule-resume"} {
			target := "/api/channels/history/" + action
			rec := doChReq(t, mux, http.MethodPost, target, "{}", map[string]string{"HX-Request": "true"})
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ops-channel-feedback") {
				t.Errorf("hx POST %s = %d body %q, want 200 targeting ops-channel-feedback", action, rec.Code, rec.Body.String())
			}
			rec = doChReq(t, mux, http.MethodPost, target, "{}", nil)
			if rec.Code != http.StatusOK {
				t.Fatalf("POST %s = %d, want 200", action, rec.Code)
			}
			var res ChannelActionResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatalf("POST %s decode %q: %v", action, rec.Body.String(), err)
			}
			if !res.OK || res.Slug != "history" {
				t.Errorf("POST %s = %+v, want ok with slug history", action, res)
			}
		}
		if len(sched.calls) != 4 {
			t.Errorf("schedule calls = %v, want 4 entries", sched.calls)
		}
		for _, body := range []string{"", "{bad"} {
			if rec := doChReq(t, mux, http.MethodPost, "/api/channels/history/oauth-reauth", body, nil); rec.Code != http.StatusBadRequest {
				t.Errorf("reauth body %q = %d, want 400", body, rec.Code)
			}
		}
		rec := doChReq(t, mux, http.MethodPost, "/api/channels/history/oauth-reauth", `{"access_token":"tok-secret-abc","refresh_token":"ref-secret-xyz"}`, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("reauth = %d, want 200", rec.Code)
		}
		if body := rec.Body.String(); strings.Contains(body, "tok-secret-abc") || strings.Contains(body, "ref-secret-xyz") {
			t.Errorf("reauth response leaks token material: %s", body)
		}
		if len(store.tokenCalls) != 1 {
			t.Errorf("token upsert calls = %d, want 1", len(store.tokenCalls))
		}
		if got := fmt.Sprint(store.statusCalls); !strings.Contains(got, string(db.OAuthStatusActive)) {
			t.Errorf("status calls = %v, want %s recorded", store.statusCalls, db.OAuthStatusActive)
		}
	})

	t.Run("VerifyProbeAndSignalRecovery", func(t *testing.T) {
		t.Parallel()
		mux, _, store, _, verifier, signaler := newChFixture(t)
		verifier.err = youtube.ErrOAuthInvalidGrant
		rec := doChReq(t, mux, http.MethodPost, "/api/channels/history/oauth-verify", "{}", nil)
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "YT_OAUTH_EXPIRED") {
			t.Errorf("expired verify = %d body %q, want 422 carrying YT_OAUTH_EXPIRED", rec.Code, rec.Body.String())
		}
		if got := fmt.Sprint(store.errCalls); !strings.Contains(got, string(db.OAuthStatusExpired)) {
			t.Errorf("error calls = %v, want %s recorded", store.errCalls, db.OAuthStatusExpired)
		}
		verifier.err = youtube.ErrQuotaExceeded
		rec = doChReq(t, mux, http.MethodPost, "/api/channels/history/oauth-verify", "{}", nil)
		if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
			t.Errorf("quota verify = %d body %q, want 429 carrying QUOTA_EXCEEDED", rec.Code, rec.Body.String())
		}
		verifier.err, store.blocked = nil, []string{"wf-1", "wf-2"}
		rec = doChReq(t, mux, http.MethodPost, "/api/channels/history/oauth-verify", "{}", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("verify = %d, want 200", rec.Code)
		}
		var res ChannelActionResult
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatalf("verify decode %q: %v", rec.Body.String(), err)
		}
		if res.SignaledRuns != 2 {
			t.Errorf("signaled runs = %d, want 2", res.SignaledRuns)
		}
		if n := len(store.statusCalls); n == 0 || store.statusCalls[n-1] != db.OAuthStatusActive {
			t.Errorf("status calls = %v, want trailing %s", store.statusCalls, db.OAuthStatusActive)
		}
		want := []string{"wf-1:" + workflows.SignalOAuthRestored, "wf-2:" + workflows.SignalOAuthRestored}
		if fmt.Sprint(signaler.calls) != fmt.Sprint(want) {
			t.Errorf("signal calls = %v, want %v", signaler.calls, want)
		}
	})

	t.Run("ConcurrencyAndCancel", func(t *testing.T) {
		t.Parallel()
		mux, _, _, _, _, _ := newChFixture(t)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				doChReq(t, mux, http.MethodGet, ChannelsRoute, "", nil)
				doChReq(t, mux, http.MethodPost, "/api/channels/history/oauth-verify", "{}", nil)
			}()
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		canceled := httptest.NewRequest(http.MethodGet, ChannelsRoute, nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, canceled)
		wg.Wait()
		if rec.Code == 0 {
			t.Errorf("canceled GET %s recorded no status", ChannelsRoute)
		}
	})
}
