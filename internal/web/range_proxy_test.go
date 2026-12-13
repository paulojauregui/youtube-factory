package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// Shared fixtures for the media range proxy tests.
//
// Pre-conditions: none (compile-time literals).
// Post-conditions: mediaTestPayload is 26 bytes so slice expectations such as
// "bytes 2-5/26" stay readable; the route literals mirror the frozen
// MediaProxyRoutePattern and MediaTokenRoutePattern shapes.
const (
	mediaTestSecret   = "unit-test-secret-key"
	mediaTestWorkflow = "wf-1"
	mediaTestForeign  = "wf-2"
	mediaTestFile     = "final_v1.mp4"
	mediaTestPayload  = "abcdefghijklmnopqrstuvwxyz"
	mediaTestBase     = 1700000000
	mediaTestRoute    = "/api/runs/wf-1/media/final_v1.mp4"
	mediaTestKey      = "runs/wf-1/final_v1.mp4"
	mediaTestTokenURL = "/api/runs/wf-1/media-token"
)

// mediaClock is a mutex-guarded manual clock shared by signer and proxy.
//
// Pre-conditions: built by newMediaClock.
// Post-conditions: Now is safe for concurrent use; time advances only when a
// test calls Set, so token expiry is fully deterministic.
type mediaClock struct {
	mu  sync.Mutex
	now time.Time
}

func newMediaClock() *mediaClock {
	return &mediaClock{now: time.Unix(mediaTestBase, 0).UTC()}
}

// Now reports the current fake instant.
//
// Pre-conditions: none.
// Post-conditions: returns a UTC time and never blocks for long.
func (c *mediaClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Set moves the fake clock.
//
// Pre-conditions: v is a meaningful instant.
// Post-conditions: subsequent Now calls report v in UTC.
func (c *mediaClock) Set(v time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = v.UTC()
}

// staticAuth is a SessionAuthenticator with a fixed answer.
//
// Pre-conditions: none.
// Post-conditions: IsAuthenticated always returns the receiver value.
type staticAuth bool

// IsAuthenticated reports the fixed authorization decision.
func (a staticAuth) IsAuthenticated(*http.Request) bool { return bool(a) }

// fakeMediaStore is an in-memory MediaRangeStore over a fixed payload.
//
// Pre-conditions: payload is set at construction and never mutated; headErr
// and openErr are written only before the proxy starts serving.
// Post-conditions: both methods are safe for concurrent use, record the keys
// they served and mirror s3store semantics, returning the injected error or
// the s3store range error rather than panicking on hostile input.
type fakeMediaStore struct {
	mu       sync.Mutex
	payload  []byte
	headErr  error
	openErr  error
	headKeys []string
	openKeys []string
}

func newFakeMediaStore() *fakeMediaStore {
	return &fakeMediaStore{payload: []byte(mediaTestPayload)}
}

// HeadObject reports metadata for the payload.
//
// Pre-conditions: ctx may already be canceled; key is proxy-supplied.
// Post-conditions: returns the injected headErr when set, otherwise a size of
// len(payload) with AcceptRanges equal to s3store.AcceptRangesBytes.
func (f *fakeMediaStore) HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headKeys = append(f.headKeys, key)
	if f.headErr != nil {
		return s3store.ObjectMeta{}, f.headErr
	}
	if err := ctx.Err(); err != nil {
		return s3store.ObjectMeta{}, err
	}
	return s3store.ObjectMeta{Key: key, Size: int64(len(f.payload)), ContentType: "video/mp4",
		ETag: "etag-26", AcceptRanges: s3store.AcceptRangesBytes}, nil
}

// OpenRange streams the whole payload or the requested single byte range.
//
// Pre-conditions: rangeHeader is the raw client Range value, possibly empty.
// Post-conditions: returns the injected openErr or the s3store range error for
// unsatisfiable input; otherwise a RangeObject whose Body the caller must
// Close, with inclusive RangeStart/RangeEnd and an echoed ContentRange.
func (f *fakeMediaStore) OpenRange(ctx context.Context, key string, rangeHeader string) (*s3store.RangeObject, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.openKeys = append(f.openKeys, key)
	if f.openErr != nil {
		return nil, f.openErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size := int64(len(f.payload))
	obj := &s3store.RangeObject{TotalSize: size, ContentType: "video/mp4", ETag: "etag-26",
		AcceptRanges: s3store.AcceptRangesBytes}
	if strings.TrimSpace(rangeHeader) == "" {
		obj.Body = io.NopCloser(bytes.NewReader(f.payload))
		obj.ContentLength = size
		return obj, nil
	}
	parsed, err := s3store.ParseByteRange(rangeHeader)
	if err != nil {
		return nil, err
	}
	start, end, err := parsed.Resolve(size)
	if err != nil {
		return nil, err
	}
	obj.Body = io.NopCloser(bytes.NewReader(f.payload[start : end+1]))
	obj.ContentLength = end - start + 1
	obj.RangeStart, obj.RangeEnd = start, end
	obj.ContentRange = fmt.Sprintf("bytes %d-%d/%d", start, end, size)
	obj.Partial = true
	return obj, nil
}

// keysServed reports whether OpenRange was called with the given key.
//
// Pre-conditions: none.
// Post-conditions: safe for concurrent use.
func (f *fakeMediaStore) keysServed(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range f.openKeys {
		if k == key {
			return true
		}
	}
	return false
}

// mustMediaSigner builds a signer bound to the fake clock c.
// Pre-conditions: c is built by newMediaClock. Post-conditions: returns a
// usable signer, or fails the test.
func mustMediaSigner(t *testing.T, c *mediaClock) *MediaTokenSigner {
	t.Helper()
	s, err := NewMediaTokenSigner([]byte(mediaTestSecret), DefaultMediaTokenTTL, c.Now)
	if err != nil {
		t.Fatalf("NewMediaTokenSigner: %v", err)
	}
	return s
}

// mustMediaProxy builds a proxy over store guarded by auth (nil means no
// session authenticator) on the shared secret and clock.
// Pre-conditions: store and c are non-nil. Post-conditions: returns a proxy
// whose Signer is non-nil, or fails the test.
func mustMediaProxy(t *testing.T, c *mediaClock, store MediaRangeStore, auth SessionAuthenticator) *RangeProxy {
	t.Helper()
	p, err := NewRangeProxy(RangeProxyConfig{Store: store, Signer: mustMediaSigner(t, c), SessionAuth: auth, Clock: c.Now})
	if err != nil {
		t.Fatalf("NewRangeProxy: %v", err)
	}
	if p.Signer() == nil {
		t.Fatal("Signer() = nil, want the configured signer")
	}
	return p
}

// mustMediaMux mounts both media routes on a fresh ServeMux.
// Pre-conditions: p is built by mustMediaProxy. Post-conditions: the returned
// handler serves MediaProxyRoutePattern and MediaTokenRoutePattern.
func mustMediaMux(t *testing.T, p *RangeProxy) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return mux
}

// serve invokes h with method and target, setting Range only when non-empty.
// Pre-conditions: method is a valid verb and target a valid request URI.
// Post-conditions: returns the recorder with the body fully buffered.
func serve(h http.Handler, method, target, rangeHeader string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// expectResponse asserts the recorded status and exact header values.
// Pre-conditions: want maps header names to expected values; an empty value
// means the header must be absent. Post-conditions: failures are reported with
// t.Errorf and never abort the test.
func expectResponse(t *testing.T, rec *httptest.ResponseRecorder, status int, want map[string]string) {
	t.Helper()
	if rec.Code != status {
		t.Errorf("status = %d, want %d (body %q)", rec.Code, status, rec.Body.String())
	}
	for name, value := range want {
		if got := rec.Header().Get(name); got != value {
			t.Errorf("header %s = %q, want %q", name, got, value)
		}
	}
}

// TestRangeProxySignerAndURL covers signer construction, path validation,
// expiry boundaries and the same-origin MediaURL shape.
// Pre-conditions: mediaTestSecret is non-empty and newMediaClock fixes "now".
// Post-conditions: bad config reports ErrMediaInvalidConfig, invalid run ids
// report ErrMediaPathInvalid, Verify separates missing, expired and invalid
// tokens, and MediaURL stays relative.
func TestRangeProxySignerAndURL(t *testing.T) {
	for name, secret := range map[string][]byte{"nil secret": nil, "empty secret": {}} {
		if _, err := NewMediaTokenSigner(secret, DefaultMediaTokenTTL, nil); !errors.Is(err, ErrMediaInvalidConfig) {
			t.Errorf("NewMediaTokenSigner(%s) err = %v, want ErrMediaInvalidConfig", name, err)
		}
	}
	signer := mustMediaSigner(t, newMediaClock())
	for name, cfg := range map[string]RangeProxyConfig{"empty": {}, "nil store": {Signer: signer}, "nil signer": {Store: newFakeMediaStore()}} {
		if _, err := NewRangeProxy(cfg); !errors.Is(err, ErrMediaInvalidConfig) {
			t.Errorf("NewRangeProxy(%s) err = %v, want ErrMediaInvalidConfig", name, err)
		}
	}
	for _, bad := range []string{"", "../etc", "run.1", "a/b"} {
		if _, err := signer.Sign(bad); !errors.Is(err, ErrMediaPathInvalid) {
			t.Errorf("Sign(%q) err = %v, want ErrMediaPathInvalid", bad, err)
		}
	}
	clock := newMediaClock()
	bound := mustMediaSigner(t, clock)
	signed, err := bound.Sign(mediaTestWorkflow)
	if err != nil {
		t.Fatalf("Sign(%q): %v", mediaTestWorkflow, err)
	}
	clock.Set(signed.ExpiresAt.Add(-time.Second))
	if err := bound.Verify(mediaTestWorkflow, signed.Token); err != nil {
		t.Errorf("Verify before expiry = %v, want nil", err)
	}
	clock.Set(signed.ExpiresAt)
	if err := bound.Verify(mediaTestWorkflow, signed.Token); !errors.Is(err, ErrMediaTokenExpired) {
		t.Errorf("Verify at ExpiresAt err = %v, want ErrMediaTokenExpired", err)
	}
	if err := bound.Verify(mediaTestForeign, signed.Token); !errors.Is(err, ErrMediaTokenInvalid) {
		t.Errorf("Verify foreign run err = %v, want ErrMediaTokenInvalid", err)
	}
	if err := bound.Verify(mediaTestWorkflow, signed.Token+"x"); !errors.Is(err, ErrMediaTokenInvalid) {
		t.Errorf("Verify tampered err = %v, want ErrMediaTokenInvalid", err)
	}
	if err := bound.Verify(mediaTestWorkflow, ""); !errors.Is(err, ErrMediaTokenMissing) {
		t.Errorf("Verify empty err = %v, want ErrMediaTokenMissing", err)
	}
	u := MediaURL(mediaTestWorkflow, mediaTestFile, "tok", true)
	if !strings.HasPrefix(u, mediaTestRoute+"?") || !strings.Contains(u, "token=tok") || !strings.Contains(u, "download=1") {
		t.Errorf("MediaURL = %q, want %q?token=tok&download=1", u, mediaTestRoute)
	}
	if strings.Contains(u, "http://") || strings.Contains(u, "https://") {
		t.Errorf("MediaURL = %q, want no absolute URL scheme", u)
	}
}

// TestRangeProxyValidationAndAuth drives every rejection path of HandleMedia
// and HandleMediaToken through a single table.
// Pre-conditions: the clock is advanced past DefaultMediaTokenTTL after
// expiredTok was minted, so expiredTok is expired while foreignTok, signed
// afterwards, is valid only for mediaTestForeign.
// Post-conditions: wrong methods yield 405 with Allow, hostile paths 400,
// missing credentials 401, bad tokens 403 with X-Media-Error and no-store, and
// store failures map to 404, 502 or 504.
func TestRangeProxyValidationAndAuth(t *testing.T) {
	c := newMediaClock()
	signer := mustMediaSigner(t, c)
	expiredTok, err := signer.Sign(mediaTestWorkflow)
	if err != nil {
		t.Fatalf("Sign(%q): %v", mediaTestWorkflow, err)
	}
	c.Set(c.Now().Add(DefaultMediaTokenTTL))
	foreignTok, err := signer.Sign(mediaTestForeign)
	if err != nil {
		t.Fatalf("Sign(%q): %v", mediaTestForeign, err)
	}
	authed := mediaTestRoute + "?" + MediaTokenQueryParam + "="
	cases := []struct {
		name, route, method, allow, mediaErr string
		auth                                 SessionAuthenticator
		storeErr                             error
		status                               int
	}{
		{"media POST", mediaTestRoute, http.MethodPost, "GET, HEAD", "", staticAuth(true), nil, http.StatusMethodNotAllowed},
		{"token GET", mediaTestTokenURL, http.MethodGet, "POST", "", staticAuth(true), nil, http.StatusMethodNotAllowed},
		{"dotdot", "/api/runs/wf-1/media/../secret", http.MethodGet, "", "", staticAuth(true), nil, http.StatusBadRequest},
		{"dotted run", "/api/runs/wf.bad/media/a.mp4", http.MethodGet, "", "", staticAuth(true), nil, http.StatusBadRequest},
		{"encoded dotdot", "/api/runs/wf-1/media/%2e%2e/a.mp4", http.MethodGet, "", "", staticAuth(true), nil, http.StatusBadRequest},
		{"no token nil auth", mediaTestRoute, http.MethodGet, "", "", nil, nil, http.StatusUnauthorized},
		{"no token denied", mediaTestRoute, http.MethodGet, "", "", staticAuth(false), nil, http.StatusUnauthorized},
		{"token post nil auth", mediaTestTokenURL, http.MethodPost, "", "", nil, nil, http.StatusUnauthorized},
		{"token post denied", mediaTestTokenURL, http.MethodPost, "", "", staticAuth(false), nil, http.StatusUnauthorized},
		{"expired token", authed + expiredTok.Token, http.MethodGet, "", MediaErrorCodeExpired, nil, nil, http.StatusForbidden},
		{"tampered token", authed + foreignTok.Token + "x", http.MethodGet, "", MediaErrorCodeInvalid, nil, nil, http.StatusForbidden},
		{"foreign token", authed + foreignTok.Token, http.MethodGet, "", MediaErrorCodeInvalid, nil, nil, http.StatusForbidden},
		{"store not found", mediaTestRoute, http.MethodGet, "", "", staticAuth(true), s3store.ErrNotFound, http.StatusNotFound},
		{"store boom", mediaTestRoute, http.MethodGet, "", "", staticAuth(true), errors.New("boom"), http.StatusBadGateway},
		{"store canceled", mediaTestRoute, http.MethodGet, "", "", staticAuth(true), context.Canceled, http.StatusGatewayTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeMediaStore()
			store.headErr, store.openErr = tc.storeErr, tc.storeErr
			p := mustMediaProxy(t, c, store, tc.auth)
			h := http.HandlerFunc(p.HandleMedia)
			if tc.route == mediaTestTokenURL {
				h = http.HandlerFunc(p.HandleMediaToken)
			}
			want := map[string]string{}
			if tc.allow != "" {
				want["Allow"] = tc.allow
			}
			if tc.mediaErr != "" {
				want[MediaErrorHeader], want["Cache-Control"] = tc.mediaErr, "no-store"
			}
			expectResponse(t, serve(h, tc.method, tc.route, ""), tc.status, want)
		})
	}
}

// TestRangeProxyStreamingAnd416 exercises full reads, ranged reads, 416
// mapping, download disposition, token issuance and header scrubbing through
// the registered routes.
// Pre-conditions: the proxy is mounted on a ServeMux over newFakeMediaStore,
// which serves mediaTestPayload (26 bytes) as video/mp4.
// Post-conditions: GET and HEAD yield 200 or 206 with exact Content-Range,
// Content-Length and body; malformed or unsatisfiable ranges yield 416; the
// token endpoint returns JSON that authorizes a later read; CORS and upstream
// headers never leak.
func TestRangeProxyStreamingAnd416(t *testing.T) {
	store := newFakeMediaStore()
	p := mustMediaProxy(t, newMediaClock(), store, staticAuth(true))
	handler := mustMediaMux(t, p)
	tok, err := p.Signer().Sign(mediaTestWorkflow)
	if err != nil {
		t.Fatalf("Sign(%q): %v", mediaTestWorkflow, err)
	}
	full := mediaTestRoute + "?" + MediaTokenQueryParam + "=" + tok.Token
	size := strconv.Itoa(len(mediaTestPayload))

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		want := mediaTestPayload
		if method == http.MethodHead {
			want = ""
		}
		rec := serve(handler, method, full, "")
		expectResponse(t, rec, http.StatusOK, map[string]string{
			"Accept-Ranges": s3store.AcceptRangesBytes, "Content-Length": size, "Content-Type": "video/mp4",
		})
		if body := rec.Body.String(); body != want {
			t.Errorf("%s body = %q, want %q", method, body, want)
		}
	}
	for _, tc := range []struct{ header, body, contentRange string }{
		{"bytes=0-0", "a", "bytes 0-0/26"},
		{"bytes=2-5", "cdef", "bytes 2-5/26"},
		{"bytes=20-", "uvwxyz", "bytes 20-25/26"},
		{"bytes=-4", "wxyz", "bytes 22-25/26"},
	} {
		rec := serve(handler, http.MethodGet, full, tc.header)
		expectResponse(t, rec, http.StatusPartialContent, map[string]string{
			"Content-Range": tc.contentRange, "Content-Length": strconv.Itoa(len(tc.body)),
		})
		if body := rec.Body.String(); body != tc.body {
			t.Errorf("GET %s body = %q, want %q", tc.header, body, tc.body)
		}
	}
	rec := serve(handler, http.MethodHead, full, "bytes=0-9")
	expectResponse(t, rec, http.StatusPartialContent, map[string]string{"Content-Range": "bytes 0-9/26", "Content-Length": "10"})
	if rec.Body.Len() != 0 {
		t.Errorf("HEAD body = %q, want empty", rec.Body.String())
	}
	for _, tc := range []struct{ method, header, contentRange string }{
		{http.MethodGet, "items=0-5", "bytes */*"},
		{http.MethodGet, "bytes=100-200", "bytes */26"},
		{http.MethodHead, "bytes=100-200", "bytes */26"},
	} {
		expectResponse(t, serve(handler, tc.method, full, tc.header), http.StatusRequestedRangeNotSatisfiable,
			map[string]string{"Content-Range": tc.contentRange})
	}
	expectResponse(t, serve(handler, http.MethodGet, full+"&"+MediaDownloadQueryParam+"=1", ""), http.StatusOK,
		map[string]string{"Content-Disposition": `attachment; filename="final_v1.mp4"`})
	if !store.keysServed(mediaTestKey) {
		t.Errorf("OpenRange never served key %q", mediaTestKey)
	}
	tokRec := serve(handler, http.MethodPost, mediaTestTokenURL, "")
	expectResponse(t, tokRec, http.StatusOK, map[string]string{"Cache-Control": "no-store"})
	var issued MediaToken
	if err := json.Unmarshal(tokRec.Body.Bytes(), &issued); err != nil {
		t.Fatalf("decode MediaToken: %v (body %q)", err, tokRec.Body.String())
	}
	expectResponse(t, serve(handler, http.MethodGet, mediaTestRoute+"?"+MediaTokenQueryParam+"="+issued.Token, ""), http.StatusOK, nil)
	expectResponse(t, serve(handler, http.MethodGet, full, ""), http.StatusOK, map[string]string{
		"Content-Security-Policy": StrictCSPHeader, "Cross-Origin-Resource-Policy": "same-origin",
		"X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
		"Access-Control-Allow-Origin": "", "Access-Control-Allow-Credentials": "", "X-Amz-Request-Id": "", "Server": "",
	})
}

// TestRangeProxyConcurrency issues parallel ranged reads through the router.
// Pre-conditions: mediaTestPayload is at least 19 bytes so every window
// bytes=i-(i+3) is in bounds and fakeMediaStore is concurrency safe.
// Post-conditions: each worker receives 206 with its exact 4-byte slice; under
// -race the shared proxy and store report no data races.
func TestRangeProxyConcurrency(t *testing.T) {
	p := mustMediaProxy(t, newMediaClock(), newFakeMediaStore(), staticAuth(false))
	handler := mustMediaMux(t, p)
	tok, err := p.Signer().Sign(mediaTestWorkflow)
	if err != nil {
		t.Fatalf("Sign(%q): %v", mediaTestWorkflow, err)
	}
	target := mediaTestRoute + "?" + MediaTokenQueryParam + "=" + tok.Token
	const workers = 16
	failures := make([]string, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec := serve(handler, http.MethodGet, target, fmt.Sprintf("bytes=%d-%d", i, i+3))
			if want := mediaTestPayload[i : i+4]; rec.Code != http.StatusPartialContent || rec.Body.String() != want {
				failures[i] = fmt.Sprintf("worker %d: status %d body %q, want 206 %q", i, rec.Code, rec.Body.String(), want)
			}
		}(i)
	}
	wg.Wait()
	for _, failure := range failures {
		if failure != "" {
			t.Error(failure)
		}
	}
}
