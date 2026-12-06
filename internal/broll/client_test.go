package broll

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// Compile-time proof that the production store satisfies the client seam.
var _ ObjectStore = (*s3store.Client)(nil)

// storedFakeObj is one object retained by fakeObjectStore.
//
// Pre-conditions: populated only by PutObject.
// Post-conditions: data holds the exact bytes read from the request body and
// meta mirrors the values reported by PutObject.
type storedFakeObj struct {
	data []byte
	meta s3store.ObjectMeta
}

// fakeObjectStore is an in-memory ObjectStore used by tests.
//
// Pre-conditions: safe for concurrent use; headErr and putErr may be set
// before any call to force failures.
// Post-conditions: every stored key carries a locally computed sha256 digest
// and a metadata copy that never aliases the caller's map.
type fakeObjectStore struct {
	mu      sync.Mutex
	objects map[string]storedFakeObj
	headErr error
	putErr  error
}

// PutObject stores body under key and reports its measured digest.
//
// Pre-conditions: body must not be nil; key must be non-empty.
// Post-conditions: returns putErr unchanged when set, otherwise the object is
// readable by HeadObject and the result matches the stored metadata.
func (f *fakeObjectStore) PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*s3store.PutResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return nil, f.putErr
	}
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, body); err != nil {
		return nil, err
	}
	data := buf.Bytes()
	sum := sha256.Sum256(data)
	sumHex := hex.EncodeToString(sum[:])
	if f.objects == nil {
		f.objects = make(map[string]storedFakeObj)
	}
	f.objects[key] = storedFakeObj{
		data: data,
		meta: s3store.ObjectMeta{
			Key:         key,
			Size:        int64(len(data)),
			ContentType: contentType,
			SHA256:      sumHex,
			Metadata:    copyFakeMap(metadata),
		},
	}
	return &s3store.PutResult{Key: key, Size: int64(len(data)), SHA256: sumHex, ContentType: contentType}, nil
}

// HeadObject returns metadata previously recorded by PutObject.
//
// Pre-conditions: key identifies a stored object unless headErr is set.
// Post-conditions: returns headErr unchanged when set, otherwise
// s3store.ErrNotFound for unknown keys.
func (f *fakeObjectStore) HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.headErr != nil {
		return s3store.ObjectMeta{}, f.headErr
	}
	obj, ok := f.objects[key]
	if !ok {
		return s3store.ObjectMeta{}, s3store.ErrNotFound
	}
	return obj.meta, nil
}

// copyFakeMap clones user metadata.
//
// Pre-conditions: src may be nil.
// Post-conditions: the result never aliases src and uses lowercase keys.
func copyFakeMap(src map[string]string) map[string]string {
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[strings.ToLower(k)] = v
	}
	return out
}

func TestNewClientValidation(t *testing.T) {
	const (
		pexelsSecret  = "pexels-secret-value"
		pixabaySecret = "pixabay-secret-value"
	)

	if _, err := NewClient(config.BRollConfig{PexelsAPIKey: "   ", PixabayAPIKey: "\t"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("both keys blank: got %v, want ErrInvalidInput", err)
	}
	if _, err := NewClient(config.BRollConfig{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("no keys: got %v, want ErrInvalidInput", err)
	}

	for name, cfg := range map[string]config.BRollConfig{
		"pexels only":  {PexelsAPIKey: pexelsSecret},
		"pixabay only": {PixabayAPIKey: pixabaySecret},
	} {
		c, err := NewClient(cfg)
		if err != nil {
			t.Fatalf("%s: NewClient: %v", name, err)
		}
		if c == nil {
			t.Fatalf("%s: NewClient returned nil client", name)
		}
		if got := c.String(); strings.Contains(got, pexelsSecret) || strings.Contains(got, pixabaySecret) {
			t.Fatalf("%s: String leaks credentials: %s", name, got)
		}
	}

	for _, raw := range []string{"ftp://bad.test", "no-host"} {
		if _, err := NewClient(config.BRollConfig{PexelsAPIKey: pexelsSecret}, WithPexelsBaseURL(raw)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("pexels base %q: got %v, want ErrInvalidInput", raw, err)
		}
		if _, err := NewClient(config.BRollConfig{PixabayAPIKey: pixabaySecret}, WithPixabayBaseURL(raw)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("pixabay base %q: got %v, want ErrInvalidInput", raw, err)
		}
	}
}

func TestSearchCandidatesPexelsHappyPath(t *testing.T) {
	const body = `{"videos":[{"id":10,"url":"https://www.pexels.com/video/10/","width":1080,"height":1920,"duration":12,"video_files":[` +
		`{"id":1,"quality":"sd","file_type":"video/webm","width":720,"height":1280,"link":"https://cdn.test/720.webm"},` +
		`{"id":2,"quality":"hd","file_type":"video/mp4","width":720,"height":1280,"link":"https://cdn.test/720.mp4"},` +
		`{"id":3,"quality":"uhd","file_type":"video/mp4","width":2160,"height":3840,"link":"https://cdn.test/2160.mp4"},` +
		`{"id":4,"quality":"hd","file_type":"video/mp4","width":1920,"height":1080,"link":"https://cdn.test/1920x1080.mp4"},` +
		`{"id":5,"quality":"fhd","file_type":"video/mp4","width":1080,"height":1920,"link":"https://cdn.test/1080x1920.mp4"}]}]}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "pexels-secret" {
			t.Errorf("Authorization = %q, want pexels-secret", got)
		}
		if r.URL.Path != "/videos/search" {
			t.Errorf("path = %q, want /videos/search", r.URL.Path)
		}
		q := r.URL.Query()
		for key, want := range map[string]string{"orientation": "portrait", "size": "medium", "per_page": "4"} {
			if got := q.Get(key); got != want {
				t.Errorf("query %s = %q, want %q", key, got, want)
			}
		}
		w.Header().Set("X-Ratelimit-Limit", "200")
		w.Header().Set("X-Ratelimit-Remaining", "199")
		w.Header().Set("X-Ratelimit-Reset", "1700000000")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	c, err := NewClient(config.BRollConfig{PexelsAPIKey: "pexels-secret"}, WithPexelsBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	got, err := c.SearchCandidates(context.Background(), "  city nights  ", OrientationPortrait, 2)
	if err != nil {
		t.Fatalf("SearchCandidates: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("candidates = %d, want 1", len(got))
	}
	cand := got[0]
	if cand.Provider != ProviderPexels || cand.ExternalID != "10" {
		t.Fatalf("candidate = %+v, want pexels/10", cand)
	}
	if cand.DownloadURL != "https://cdn.test/1080x1920.mp4" || cand.Width != 1080 || cand.Height != 1920 {
		t.Fatalf("rendition = %+v, want 1080x1920 mp4", cand)
	}
	if !cand.Portrait {
		t.Fatalf("Portrait = false, want true")
	}

	state, ok := c.RateLimit(ProviderPexels)
	if !ok {
		t.Fatalf("RateLimit(pexels) state missing")
	}
	if state.Limit != 200 || state.Remaining != 199 {
		t.Fatalf("quota = %+v, want 200/199", state)
	}
	if want := time.Unix(1700000000, 0).UTC(); !state.ResetAt.Equal(want) {
		t.Fatalf("ResetAt = %s, want %s", state.ResetAt, want)
	}
}

func TestSearchCandidatesPixabayFallbackAndDedup(t *testing.T) {
	const pexelsBody = `{"videos":[` +
		`{"id":10,"url":"https://www.pexels.com/video/10/","width":1080,"height":1920,"duration":11,"video_files":[` +
		`{"id":1,"file_type":"video/mp4","width":1080,"height":1920,"link":"https://cdn.test/dup.mp4"}]},` +
		`{"id":10,"url":"https://www.pexels.com/video/10/","width":1080,"height":1920,"duration":11,"video_files":[` +
		`{"id":1,"file_type":"video/mp4","width":1080,"height":1920,"link":"https://cdn.test/dup.mp4"}]}]}`

	const pixabayBody = `{"hits":[` +
		`{"id":201,"pageURL":"https://pixabay.test/videos/201/","duration":9,"videos":{` +
		`"large":{"url":"https://cdn.test/201-large.mp4","width":1080,"height":1920,"size":5242880},` +
		`"medium":{"url":"https://cdn.test/201-medium.mp4","width":1280,"height":720,"size":2097152}}},` +
		`{"id":202,"pageURL":"https://pixabay.test/videos/202/","duration":7,"videos":{` +
		`"large":{"url":"https://cdn.test/202-large.mp4","width":1920,"height":1080,"size":7340032}}}]}`

	pexelsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/videos/search" {
			t.Errorf("pexels path = %q, want /videos/search", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, pexelsBody)
	}))
	defer pexelsSrv.Close()

	pixabaySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/videos/" {
			t.Errorf("pixabay path = %q, want /api/videos/", r.URL.Path)
		}
		if got := r.URL.Query().Get("min_height"); got != "1080" {
			t.Errorf("min_height = %q, want 1080", got)
		}
		if got := r.URL.Query().Get("key"); got != "pixabay-secret" {
			t.Errorf("key = %q, want pixabay-secret", got)
		}
		w.Header().Set("X-RateLimit-Limit", "100")
		w.Header().Set("X-RateLimit-Remaining", "98")
		w.Header().Set("X-RateLimit-Reset", "60")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, pixabayBody)
	}))
	defer pixabaySrv.Close()

	now := time.Date(2024, time.March, 1, 12, 0, 0, 0, time.UTC)
	c, err := NewClient(
		config.BRollConfig{PexelsAPIKey: "pexels-secret", PixabayAPIKey: "pixabay-secret"},
		WithPexelsBaseURL(pexelsSrv.URL),
		WithPixabayBaseURL(pixabaySrv.URL),
		WithNowFunc(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	got, err := c.SearchCandidates(context.Background(), "workspace", OrientationPortrait, 3)
	if err != nil {
		t.Fatalf("SearchCandidates: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("candidates = %d, want 3: %+v", len(got), got)
	}

	want := []struct {
		provider Provider
		id       string
		url      string
		portrait bool
	}{
		{ProviderPexels, "10", "https://cdn.test/dup.mp4", true},
		{ProviderPixabay, "201", "https://cdn.test/201-large.mp4", true},
		{ProviderPixabay, "202", "https://cdn.test/202-large.mp4", false},
	}
	for i, w := range want {
		if got[i].Provider != w.provider || got[i].ExternalID != w.id {
			t.Fatalf("candidate[%d] = %+v, want %s:%s", i, got[i], w.provider, w.id)
		}
		if got[i].DownloadURL != w.url || got[i].Portrait != w.portrait {
			t.Fatalf("candidate[%d] = %+v, want %s portrait=%t", i, got[i], w.url, w.portrait)
		}
	}

	state, ok := c.RateLimit(ProviderPixabay)
	if !ok {
		t.Fatalf("RateLimit(pixabay) state missing")
	}
	if wantReset := now.Add(60 * time.Second); !state.ResetAt.Equal(wantReset) {
		t.Fatalf("ResetAt = %s, want %s", state.ResetAt, wantReset)
	}
}

// TestSearchCandidatesRateLimitAndSecretRedaction exercises provider rate-limit
// handling (short retries, long Retry-After failover, total exhaustion) and
// verifies that provider credentials never leak into returned errors.
//
// Pre-conditions: t is a live *testing.T; every subtest owns and closes its own
// httptest.Server instances.
// Post-conditions: each subtest fails on any deviation from the documented
// retry, failover, exhaustion or redaction behaviour.
func TestSearchCandidatesRateLimitAndSecretRedaction(t *testing.T) {
	const (
		pexelsPayload  = `{"videos":[{"id":42,"url":"https://pexels.test/42","width":1080,"height":1920,"duration":12,"video_files":[{"id":1,"quality":"hd","file_type":"video/mp4","width":1080,"height":1920,"link":"https://cdn.test/42.mp4"}]}]}`
		pixabayPayload = `{"hits":[{"id":7,"pageURL":"https://pixabay.test/7","duration":9,"videos":{"large":{"url":"https://cdn.test/7.mp4","width":1080,"height":1920,"size":1000}}}]}`
	)

	jsonHandler := func(payload string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, payload)
		}
	}

	t.Run("retry_short_429", func(t *testing.T) {
		var attempts atomic.Int32
		var sleeps []time.Duration

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, pexelsPayload)
		}))
		defer srv.Close()

		c, err := NewClient(
			config.BRollConfig{PexelsAPIKey: "pexels-k"},
			WithPexelsBaseURL(srv.URL),
			WithMaxRetries(2),
			WithMaxRetryWait(2*time.Second),
			WithSleepFunc(func(_ context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		got, err := c.SearchCandidates(context.Background(), "city", OrientationPortrait, 1)
		if err != nil {
			t.Fatalf("SearchCandidates: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d candidates, want 1", len(got))
		}
		if len(sleeps) != 1 || sleeps[0] != time.Second {
			t.Fatalf("sleeps = %v, want [1s]", sleeps)
		}
	})

	t.Run("large_retry_after_failover", func(t *testing.T) {
		pexels := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer pexels.Close()

		pixabay := httptest.NewServer(jsonHandler(pixabayPayload))
		defer pixabay.Close()

		c, err := NewClient(
			config.BRollConfig{PexelsAPIKey: "pexels-k", PixabayAPIKey: "pixabay-k"},
			WithPexelsBaseURL(pexels.URL),
			WithPixabayBaseURL(pixabay.URL),
			WithMaxRetryWait(2*time.Second),
			WithSleepFunc(func(context.Context, time.Duration) error {
				t.Errorf("unexpected sleep")
				return nil
			}),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		got, err := c.SearchCandidates(context.Background(), "city", OrientationPortrait, 1)
		if err != nil {
			t.Fatalf("SearchCandidates: %v", err)
		}
		if len(got) != 1 {
			t.Fatalf("got %d candidates, want 1", len(got))
		}
		if got[0].Provider != ProviderPixabay {
			t.Fatalf("Provider = %q, want %q", got[0].Provider, ProviderPixabay)
		}
	})

	t.Run("all_rate_limited", func(t *testing.T) {
		rateLimited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer rateLimited.Close()

		c, err := NewClient(
			config.BRollConfig{PexelsAPIKey: "pexels-k", PixabayAPIKey: "pixabay-k"},
			WithPexelsBaseURL(rateLimited.URL),
			WithPixabayBaseURL(rateLimited.URL),
			WithMaxRetryWait(2*time.Second),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		if _, err := c.SearchCandidates(context.Background(), "city", OrientationPortrait, 1); !errors.Is(err, ErrRateLimited) {
			t.Fatalf("err = %v, want ErrRateLimited", err)
		}
	})

	t.Run("pixabay_secret_redaction", func(t *testing.T) {
		const pixabaySecret = "super-secret-pixabay-key-999"

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))

		c, err := NewClient(
			config.BRollConfig{PixabayAPIKey: pixabaySecret},
			WithPixabayBaseURL(srv.URL),
		)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		if _, err := c.SearchCandidates(context.Background(), "city", OrientationPortrait, 1); err == nil {
			t.Fatal("SearchCandidates: expected error while server is up")
		} else if strings.Contains(err.Error(), pixabaySecret) {
			t.Fatalf("error leaks pixabay key: %v", err)
		}

		srv.Close()

		if _, err := c.SearchCandidates(context.Background(), "city", OrientationPortrait, 1); err == nil {
			t.Fatal("SearchCandidates: expected error after server shutdown")
		} else if strings.Contains(err.Error(), pixabaySecret) {
			t.Fatalf("transport error leaks pixabay key: %v", err)
		}
	})
}

// TestDownloadClip covers the successful download path, blank content-type
// normalisation, the size ceiling, empty bodies, rate limiting and query
// credential redaction.
//
// Pre-conditions: t is a live *testing.T; each subtest owns and closes its own
// httptest.Server.
// Post-conditions: each subtest fails unless DownloadClip returns the exact
// documented bytes, content type or sentinel error.
func TestDownloadClip(t *testing.T) {
	newDownloadClient := func(t *testing.T, baseURL string, opts ...ClientOption) *Client {
		t.Helper()
		opts = append(opts, WithPexelsBaseURL(baseURL))
		c, err := NewClient(config.BRollConfig{PexelsAPIKey: "pexels-k"}, opts...)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		return c
	}

	t.Run("nominal_and_blank_content_type", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "video/mp4")
			_, _ = w.Write([]byte("payload-bytes"))
		}))
		defer srv.Close()

		c := newDownloadClient(t, srv.URL)
		body, ct, err := c.DownloadClip(context.Background(), srv.URL+"/clip.mp4")
		if err != nil {
			t.Fatalf("DownloadClip: %v", err)
		}
		if string(body) != "payload-bytes" {
			t.Fatalf("body = %q, want %q", string(body), "payload-bytes")
		}
		if ct != "video/mp4" {
			t.Fatalf("content type = %q, want %q", ct, "video/mp4")
		}

		blank := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header()["Content-Type"] = nil
			_, _ = w.Write([]byte("payload-bytes"))
		}))
		defer blank.Close()

		c2 := newDownloadClient(t, blank.URL)
		body2, ct2, err := c2.DownloadClip(context.Background(), blank.URL+"/clip.mp4")
		if err != nil {
			t.Fatalf("DownloadClip blank: %v", err)
		}
		if string(body2) != "payload-bytes" {
			t.Fatalf("body = %q, want %q", string(body2), "payload-bytes")
		}
		if ct2 != ContentTypeMP4 {
			t.Fatalf("content type = %q, want %q", ct2, ContentTypeMP4)
		}
	})

	t.Run("clip_too_large", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(bytes.Repeat([]byte("x"), 32))
		}))
		defer srv.Close()

		c := newDownloadClient(t, srv.URL, WithMaxClipBytes(16))
		if _, _, err := c.DownloadClip(context.Background(), srv.URL+"/clip.mp4"); !errors.Is(err, ErrClipTooLarge) {
			t.Fatalf("err = %v, want ErrClipTooLarge", err)
		}
	})

	t.Run("empty_body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		c := newDownloadClient(t, srv.URL)
		if _, _, err := c.DownloadClip(context.Background(), srv.URL+"/clip.mp4"); !errors.Is(err, ErrProviderUnavailable) {
			t.Fatalf("err = %v, want ErrProviderUnavailable", err)
		}
	})

	t.Run("http_429", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		c := newDownloadClient(t, srv.URL)
		if _, _, err := c.DownloadClip(context.Background(), srv.URL+"/clip.mp4"); !errors.Is(err, ErrRateLimited) {
			t.Fatalf("err = %v, want ErrRateLimited", err)
		}
	})

	t.Run("redacts_query_secret", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		c := newDownloadClient(t, srv.URL)
		if _, _, err := c.DownloadClip(context.Background(), srv.URL+"/clip.mp4?key=secret-dl-token"); err == nil {
			t.Fatal("DownloadClip: expected error")
		} else if strings.Contains(err.Error(), "secret-dl-token") {
			t.Fatalf("error leaks query secret: %v", err)
		}
	})
}

// fakeStockClip describes one Pexels clip served by the stock fixture server.
//
// Pre-conditions: path must start with "/" and be unique within a fixture.
// Post-conditions: GET path returns payload with Content-Type video/mp4.
type fakeStockClip struct {
	id       int
	duration int
	path     string
	payload  []byte
}

// newStockServer serves /videos/search with one portrait HD mp4 rendition per
// clip and streams each clip payload from its own path.
//
// Pre-conditions: t is a live *testing.T; clips is a deterministic order.
// Post-conditions: the returned server is closed via t.Cleanup and unknown
// paths answer 404 so stray downloads fail loudly.
func newStockServer(t *testing.T, clips ...fakeStockClip) *httptest.Server {
	t.Helper()

	byPath := make(map[string]fakeStockClip, len(clips))
	for _, cl := range clips {
		byPath[cl.path] = cl
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/videos/search" {
			items := make([]string, 0, len(clips))
			for _, cl := range clips {
				link := "http://" + r.Host + cl.path
				items = append(items, fmt.Sprintf(
					`{"id":%d,"url":"https://pexels.test/video/%d/","width":1080,"height":1920,"duration":%d,"video_files":[`+
						`{"id":%d,"quality":"hd","file_type":"video/mp4","width":1080,"height":1920,"link":%q}]}`,
					cl.id, cl.id, cl.duration, cl.id, link))
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"videos":[`+strings.Join(items, ",")+`]}`)
			return
		}
		cl, ok := byPath[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "video/mp4")
		_, _ = w.Write(cl.payload)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// newStockClient builds a Pexels-only client pointed at baseURL.
//
// Pre-conditions: t is a live *testing.T; baseURL is a valid http(s) origin.
// Post-conditions: returns a ready Client or fails the test.
func newStockClient(t *testing.T, baseURL string, opts ...ClientOption) *Client {
	t.Helper()
	opts = append(opts, WithPexelsBaseURL(baseURL))
	c, err := NewClient(config.BRollConfig{PexelsAPIKey: "pexels-k"}, opts...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

// stockKey renders the expected object key for a scene slot.
//
// Pre-conditions: scene and slot are positive.
// Post-conditions: returns runs/<workflow>/stock_candidates/scene_<scene>_<slot>.mp4.
func stockKey(t *testing.T, workflow string, scene, slot int) string {
	t.Helper()
	return fmt.Sprintf("runs/%s/stock_candidates/scene_%02d_%d.mp4", workflow, scene, slot)
}

// storedObject snapshots a fakeObjectStore entry under its mutex.
//
// Pre-conditions: f may be empty but must not be nil.
// Post-conditions: returns the recorded bytes and metadata for key.
func storedObject(t *testing.T, f *fakeObjectStore, key string) (storedFakeObj, bool) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.objects[key]
	return obj, ok
}

// TestFetchSceneCandidates covers the download-and-upload pipeline for stock
// candidates: slot keying, stored object metadata, SkipExisting reuse,
// MinDuration and clip-size skipping, and invalid input rejection.
//
// Pre-conditions: t is a live *testing.T; each subtest owns a fresh
// fakeObjectStore and its own httptest.Server via t.Cleanup.
// Post-conditions: each subtest fails unless FetchSceneCandidates returns the
// documented StoredCandidate values or ErrInvalidInput.
func TestFetchSceneCandidates(t *testing.T) {
	const (
		workflow = "wf-123"
		scene    = 1
	)

	t.Run("downloads_and_uploads_3_slots", func(t *testing.T) {
		srv := newStockServer(t,
			fakeStockClip{id: 1, duration: 10, path: "/clip1.mp4", payload: []byte("mp4-1")},
			fakeStockClip{id: 2, duration: 10, path: "/clip2.mp4", payload: []byte("mp4-2")},
			fakeStockClip{id: 3, duration: 10, path: "/clip3.mp4", payload: []byte("mp4-3")},
		)
		c := newStockClient(t, srv.URL)
		store := &fakeObjectStore{}

		got, err := c.FetchSceneCandidates(context.Background(), store, SceneFetchRequest{
			WorkflowID:  workflow,
			SceneNumber: scene,
			Query:       "city",
			Count:       3,
		})
		if err != nil {
			t.Fatalf("FetchSceneCandidates: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("candidates = %d, want 3: %+v", len(got), got)
		}

		for i, cand := range got {
			slot := i + 1
			wantKey := stockKey(t, workflow, scene, slot)
			payload := []byte(fmt.Sprintf("mp4-%d", slot))

			if cand.CandidateIndex != slot {
				t.Fatalf("candidate[%d].CandidateIndex = %d, want %d", i, cand.CandidateIndex, slot)
			}
			if cand.S3Key != wantKey {
				t.Fatalf("candidate[%d].S3Key = %q, want %q", i, cand.S3Key, wantKey)
			}
			if cand.ReusedExisting {
				t.Fatalf("candidate[%d].ReusedExisting = true, want false", i)
			}
			if cand.SizeBytes != int64(len(payload)) {
				t.Fatalf("candidate[%d].SizeBytes = %d, want %d", i, cand.SizeBytes, len(payload))
			}
			if cand.SizeBytes <= 0 {
				t.Fatalf("candidate[%d].SizeBytes = %d, want > 0", i, cand.SizeBytes)
			}
			sum := sha256.Sum256(payload)
			if cand.SHA256 == "" || cand.SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatalf("candidate[%d].SHA256 = %q, want %q", i, cand.SHA256, hex.EncodeToString(sum[:]))
			}
			if cand.Provider != ProviderPexels || cand.ExternalID != fmt.Sprint(slot) {
				t.Fatalf("candidate[%d] = %s:%s, want %s:%d", i, cand.Provider, cand.ExternalID, ProviderPexels, slot)
			}
			if !cand.Portrait || cand.Width != 1080 || cand.Height != 1920 || cand.DurationSec != 10 {
				t.Fatalf("candidate[%d] = %+v, want portrait 1080x1920 10s", i, cand)
			}

			obj, ok := storedObject(t, store, wantKey)
			if !ok {
				t.Fatalf("store missing key %q", wantKey)
			}
			if obj.meta.ContentType != ContentTypeMP4 {
				t.Fatalf("%s content type = %q, want %q", wantKey, obj.meta.ContentType, ContentTypeMP4)
			}
			if !bytes.Equal(obj.data, payload) {
				t.Fatalf("%s bytes = %q, want %q", wantKey, string(obj.data), string(payload))
			}
			for _, metaKey := range []string{"provider", "external_id", "width", "height", "duration_sec", "portrait"} {
				if _, present := obj.meta.Metadata[metaKey]; !present {
					t.Fatalf("%s metadata missing %q: %+v", wantKey, metaKey, obj.meta.Metadata)
				}
			}
		}
	})

	t.Run("skip_existing_reuses_slot1", func(t *testing.T) {
		srv := newStockServer(t,
			fakeStockClip{id: 11, duration: 10, path: "/clip11.mp4", payload: []byte("p-11")},
			fakeStockClip{id: 12, duration: 10, path: "/clip12.mp4", payload: []byte("p-12")},
			fakeStockClip{id: 13, duration: 11, path: "/clip13.mp4", payload: []byte("p-13")},
			fakeStockClip{id: 14, duration: 12, path: "/clip14.mp4", payload: []byte("p-14")},
		)
		c := newStockClient(t, srv.URL)
		store := &fakeObjectStore{}
		ctx := context.Background()

		seedKey := stockKey(t, workflow, scene, 1)
		if _, err := store.PutObject(ctx, seedKey, bytes.NewReader([]byte("cached")), ContentTypeMP4, map[string]string{
			"provider":     "pexels",
			"external_id":  "99",
			"width":        "1080",
			"height":       "1920",
			"duration_sec": "10",
			"portrait":     "true",
		}); err != nil {
			t.Fatalf("PutObject seed: %v", err)
		}

		got, err := c.FetchSceneCandidates(ctx, store, SceneFetchRequest{
			WorkflowID:   workflow,
			SceneNumber:  scene,
			Query:        "city",
			Count:        3,
			SkipExisting: true,
		})
		if err != nil {
			t.Fatalf("FetchSceneCandidates: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("candidates = %d, want 3: %+v", len(got), got)
		}

		bySlot := make(map[int]StoredCandidate, len(got))
		for _, cand := range got {
			bySlot[cand.CandidateIndex] = cand
		}

		first, ok := bySlot[1]
		if !ok {
			t.Fatalf("slot 1 missing: %+v", got)
		}
		if !first.ReusedExisting {
			t.Fatalf("slot 1 ReusedExisting = false, want true")
		}
		if first.S3Key != seedKey {
			t.Fatalf("slot 1 S3Key = %q, want %q", first.S3Key, seedKey)
		}
		if first.ExternalID != "99" {
			t.Fatalf("slot 1 ExternalID = %q, want 99", first.ExternalID)
		}
		if !first.Portrait {
			t.Fatalf("slot 1 Portrait = false, want true")
		}

		for _, slot := range []int{2, 3} {
			cand, ok := bySlot[slot]
			if !ok {
				t.Fatalf("slot %d missing: %+v", slot, got)
			}
			if cand.ReusedExisting {
				t.Fatalf("slot %d ReusedExisting = true, want false: %+v", slot, cand)
			}
			if cand.S3Key != stockKey(t, workflow, scene, slot) {
				t.Fatalf("slot %d S3Key = %q", slot, cand.S3Key)
			}
			if _, ok := storedObject(t, store, cand.S3Key); !ok {
				t.Fatalf("slot %d object %q not uploaded", slot, cand.S3Key)
			}
		}

		if obj, ok := storedObject(t, store, seedKey); !ok {
			t.Fatalf("seeded object %q vanished", seedKey)
		} else if string(obj.data) != "cached" {
			t.Fatalf("seeded object %q overwritten with %q", seedKey, string(obj.data))
		}
	})

	t.Run("min_duration_and_oversized_skip", func(t *testing.T) {
		srv := newStockServer(t,
			fakeStockClip{id: 1, duration: 3, path: "/short.mp4", payload: bytes.Repeat([]byte("a"), 8)},
			fakeStockClip{id: 2, duration: 10, path: "/oversized.mp4", payload: bytes.Repeat([]byte("b"), 32)},
			fakeStockClip{id: 3, duration: 10, path: "/ok1.mp4", payload: bytes.Repeat([]byte("c"), 8)},
			fakeStockClip{id: 4, duration: 12, path: "/ok2.mp4", payload: bytes.Repeat([]byte("d"), 8)},
		)
		c := newStockClient(t, srv.URL, WithMaxClipBytes(16))
		store := &fakeObjectStore{}

		got, err := c.FetchSceneCandidates(context.Background(), store, SceneFetchRequest{
			WorkflowID:  workflow,
			SceneNumber: scene,
			Query:       "sky",
			Count:       2,
			MinDuration: 6,
		})
		if err != nil {
			t.Fatalf("FetchSceneCandidates: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("candidates = %d, want 2: %+v", len(got), got)
		}

		wantIDs := []string{"3", "4"}
		for i, cand := range got {
			if cand.CandidateIndex != i+1 {
				t.Fatalf("candidate[%d].CandidateIndex = %d, want %d", i, cand.CandidateIndex, i+1)
			}
			if cand.ExternalID != wantIDs[i] {
				t.Fatalf("candidate[%d].ExternalID = %q, want %q", i, cand.ExternalID, wantIDs[i])
			}
			if cand.ReusedExisting {
				t.Fatalf("candidate[%d].ReusedExisting = true, want false", i)
			}
			if cand.S3Key != stockKey(t, workflow, scene, i+1) {
				t.Fatalf("candidate[%d].S3Key = %q", i, cand.S3Key)
			}
			if _, ok := storedObject(t, store, cand.S3Key); !ok {
				t.Fatalf("candidate[%d] object %q not uploaded", i, cand.S3Key)
			}
		}
	})

	t.Run("invalid_inputs", func(t *testing.T) {
		srv := newStockServer(t)
		c := newStockClient(t, srv.URL)

		var typedNil *fakeObjectStore
		valid := SceneFetchRequest{WorkflowID: workflow, SceneNumber: scene, Query: "city", Count: 3}

		cases := []struct {
			name   string
			store  ObjectStore
			mutate func(*SceneFetchRequest)
		}{
			{"count too large", &fakeObjectStore{}, func(r *SceneFetchRequest) { r.Count = 4 }},
			{"scene number zero", &fakeObjectStore{}, func(r *SceneFetchRequest) { r.SceneNumber = 0 }},
			{"nil store", nil, func(*SceneFetchRequest) {}},
			{"typed nil store", typedNil, func(*SceneFetchRequest) {}},
			{"blank query", &fakeObjectStore{}, func(r *SceneFetchRequest) { r.Query = "   " }},
		}

		for _, tc := range cases {
			req := valid
			tc.mutate(&req)
			if _, err := c.FetchSceneCandidates(context.Background(), tc.store, req); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("%s: err = %v, want ErrInvalidInput", tc.name, err)
			}
		}
	})
}

// TestMusicNicheMappingAndChannelsYAML pins every shipped channel to exactly
// one genre profile and checks the documented BPM/ducking tuning.
//
// Pre-conditions: ../../config/channels.yaml exists and declares 7 channels,
// each with a Niche and MusicGenre registered in the profile tables.
// Post-conditions: the test fails on any missing profile, mismatched
// niche/genre pairing, unsolvable channel selection, or drift in the exact
// BPM ranges and ffmpeg ducking filters.
func TestMusicNicheMappingAndChannelsYAML(t *testing.T) {
	channels, err := config.LoadChannels("../../config/channels.yaml", func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("LoadChannels: %v", err)
	}
	if len(channels) != 7 {
		t.Fatalf("channels = %d, want 7", len(channels))
	}

	tracks := make([]MusicTrack, 0, len(channels))
	for _, ch := range channels {
		tracks = append(tracks, MusicTrack{
			ID:            ch.Slug + "-1",
			Genre:         ch.MusicGenre,
			Niche:         ch.Niche,
			License:       LicenseYTALNoAttribution,
			Source:        "ytal",
			S3Key:         "music/" + ch.MusicGenre + ".mp3",
			ContentIDFree: true,
		})
	}

	sel, err := NewMusicSelector(tracks)
	if err != nil {
		t.Fatalf("NewMusicSelector: %v", err)
	}
	if sel == nil {
		t.Fatal("NewMusicSelector returned nil selector")
	}

	for _, ch := range channels {
		p, ok := ProfileForNiche(ch.Niche)
		if !ok {
			t.Fatalf("ProfileForNiche(%q) = ok false, want true", ch.Niche)
		}
		if p.Genre != ch.MusicGenre {
			t.Fatalf("niche %q genre = %q, want %q", ch.Niche, p.Genre, ch.MusicGenre)
		}

		g, ok := ProfileForGenre(ch.MusicGenre)
		if !ok {
			t.Fatalf("ProfileForGenre(%q) = ok false, want true", ch.MusicGenre)
		}
		if g.Niche != ch.Niche {
			t.Fatalf("genre %q niche = %q, want %q", ch.MusicGenre, g.Niche, ch.Niche)
		}

		got, err := sel.SelectForChannel(ch, "wf-seed")
		if err != nil {
			t.Fatalf("SelectForChannel(%q): %v", ch.Slug, err)
		}
		if got.Track.Genre != ch.MusicGenre {
			t.Fatalf("channel %q track genre = %q, want %q", ch.Slug, got.Track.Genre, ch.MusicGenre)
		}
	}

	if got := len(AllGenreProfiles()); got != 7 {
		t.Fatalf("AllGenreProfiles = %d, want 7", got)
	}

	cases := []struct {
		niche          string
		minBPM, maxBPM int
		preDuckDB      float64
		sidechain      string
		volume         string
	}{
		{"history", 70, 90, -18, "sidechaincompress=threshold=0.015:ratio=6:attack=15:release=400", "volume=-18dB"},
		{"tech-news", 105, 120, -18, "sidechaincompress=threshold=0.015:ratio=6:attack=10:release=300", "volume=-18dB"},
		{"stock-market", 95, 115, -19, "sidechaincompress=threshold=0.015:ratio=6:attack=12:release=320", "volume=-19dB"},
		{"celebrity", 110, 125, -18, "sidechaincompress=threshold=0.015:ratio=5:attack=10:release=250", "volume=-18dB"},
		{"politics-laws", 75, 90, -20, "sidechaincompress=threshold=0.012:ratio=7:attack=15:release=450", "volume=-20dB"},
		{"science", 85, 105, -18, "sidechaincompress=threshold=0.015:ratio=6:attack=15:release=350", "volume=-18dB"},
		{"true-crime", 65, 80, -19, "sidechaincompress=threshold=0.012:ratio=7:attack=15:release=500", "volume=-19dB"},
	}
	for _, tc := range cases {
		p, ok := ProfileForNiche(tc.niche)
		if !ok {
			t.Fatalf("ProfileForNiche(%q) = ok false, want true", tc.niche)
		}
		if p.MinBPM != tc.minBPM || p.MaxBPM != tc.maxBPM {
			t.Fatalf("%s bpm = %d..%d, want %d..%d", tc.niche, p.MinBPM, p.MaxBPM, tc.minBPM, tc.maxBPM)
		}
		if p.Ducking.PreDuckGainDB != tc.preDuckDB {
			t.Fatalf("%s pre-duck gain = %v, want %v", tc.niche, p.Ducking.PreDuckGainDB, tc.preDuckDB)
		}
		if got := p.Ducking.SidechainFilter(); got != tc.sidechain {
			t.Fatalf("%s sidechain = %q, want %q", tc.niche, got, tc.sidechain)
		}
		if got := p.Ducking.VolumeFilter(); got != tc.volume {
			t.Fatalf("%s volume = %q, want %q", tc.niche, got, tc.volume)
		}
	}

	for _, tc := range []struct{ raw, want string }{
		{"tech_news", "tech-news"},
		{"POLITICS_LAWS", "politics-laws"},
	} {
		p, ok := ProfileForNiche(tc.raw)
		if !ok {
			t.Fatalf("ProfileForNiche(%q) = ok false, want true", tc.raw)
		}
		if p.Niche != tc.want {
			t.Fatalf("ProfileForNiche(%q).Niche = %q, want %q", tc.raw, p.Niche, tc.want)
		}
	}
}

// TestMusicSelectorAndLoadMusicPoolFromDir covers license rejection and both
// music-pool loading modes (directory tree and catalog.json).
//
// Pre-conditions: t is a live *testing.T; each subtest owns its own t.TempDir.
// Post-conditions: unsafe pools fail with ErrUnsafeLicense, directory pools
// select deterministically and spread across seeds, unknown niches fail with
// ErrUnknownNiche, empty genres with ErrNoMusicTracks, and escaping catalog
// paths with ErrInvalidInput.
func TestMusicSelectorAndLoadMusicPoolFromDir(t *testing.T) {
	base := MusicTrack{
		ID:            "t1",
		Genre:         "orchestral_tension",
		Niche:         "history",
		License:       LicenseYTALNoAttribution,
		Source:        "ytal",
		S3Key:         "music/orchestral_tension.mp3",
		ContentIDFree: true,
	}

	t.Run("reject_unsafe_licenses", func(t *testing.T) {
		cases := []struct {
			name    string
			mutate  func(*MusicTrack)
			wantErr error
		}{
			{"cc-by", func(tr *MusicTrack) { tr.License = MusicLicense("cc-by"); tr.ContentIDFree = true }, ErrUnsafeLicense},
			{"cc-by-nc", func(tr *MusicTrack) { tr.License = MusicLicense("cc-by-nc"); tr.ContentIDFree = true }, ErrUnsafeLicense},
			{"cc0 without content-id free", func(tr *MusicTrack) { tr.License = LicenseCC0; tr.ContentIDFree = false }, ErrUnsafeLicense},
		}
		for _, tc := range cases {
			tr := base
			tc.mutate(&tr)
			if _, err := NewMusicSelector([]MusicTrack{tr}); !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
			}
		}
	})

	t.Run("directory_mode", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "history")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		want := map[string]struct{}{}
		for _, name := range []string{"track1.mp3", "track2.mp3"} {
			path := filepath.Join(dir, name)
			if err := os.WriteFile(path, []byte("mp3"), 0o644); err != nil {
				t.Fatalf("WriteFile %s: %v", path, err)
			}
			want[name] = struct{}{}
		}

		sel, err := LoadMusicPoolFromDir(root)
		if err != nil {
			t.Fatalf("LoadMusicPoolFromDir: %v", err)
		}
		if sel == nil {
			t.Fatal("LoadMusicPoolFromDir returned nil selector")
		}

		first, err := sel.SelectForNiche("history", "seed-a")
		if err != nil {
			t.Fatalf("SelectForNiche: %v", err)
		}
		for i := 0; i < 5; i++ {
			again, err := sel.SelectForNiche("history", "seed-a")
			if err != nil {
				t.Fatalf("SelectForNiche repeat %d: %v", i, err)
			}
			if again.Track.ID != first.Track.ID || again.Profile.Genre != first.Profile.Genre {
				t.Fatalf("repeat %d = %q, want %q", i, again.Track.ID, first.Track.ID)
			}
		}

		seen := make(map[string]struct{})
		for i := 0; i < 20; i++ {
			s, err := sel.SelectForNiche("history", fmt.Sprintf("seed-%d", i))
			if err != nil {
				t.Fatalf("SelectForNiche seed-%d: %v", i, err)
			}
			seen[s.Track.Title] = struct{}{}
		}
		if len(seen) != 2 {
			t.Fatalf("seen = %v, want both tracks", seen)
		}
		for name := range want {
			title := strings.TrimSuffix(name, filepath.Ext(name))
			if _, ok := seen[title]; !ok {
				t.Fatalf("track %q never selected: %v", title, seen)
			}
		}

		if _, err := sel.SelectForNiche("unknown-niche", "s"); !errors.Is(err, ErrUnknownNiche) {
			t.Fatalf("unknown niche err = %v, want ErrUnknownNiche", err)
		}
		if _, err := sel.SelectForNiche("science", "s"); !errors.Is(err, ErrNoMusicTracks) {
			t.Fatalf("empty genre err = %v, want ErrNoMusicTracks", err)
		}
	})

	writeCatalog := func(t *testing.T, root, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, "catalog.json"), []byte(body), 0o644); err != nil {
			t.Fatalf("WriteFile catalog.json: %v", err)
		}
	}

	t.Run("catalog_mode_valid", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "history")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "a.mp3"), []byte("mp3"), 0o644); err != nil {
			t.Fatalf("WriteFile a.mp3: %v", err)
		}
		writeCatalog(t, root, `[{"id":"a","title":"A","genre":"orchestral_tension","niche":"history",`+
			`"license":"ytal_no_attribution","source":"ytal","file_path":"history/a.mp3","content_id_free":true}]`)

		sel, err := LoadMusicPoolFromDir(root)
		if err != nil {
			t.Fatalf("LoadMusicPoolFromDir: %v", err)
		}
		got, err := sel.SelectForNiche("history", "seed")
		if err != nil {
			t.Fatalf("SelectForNiche: %v", err)
		}
		if got.Track.ID != "a" {
			t.Fatalf("track id = %q, want a", got.Track.ID)
		}
	})

	t.Run("catalog_mode_path_escape", func(t *testing.T) {
		root := t.TempDir()
		writeCatalog(t, root, `[{"id":"evil","title":"Evil","genre":"orchestral_tension","niche":"history",`+
			`"license":"ytal_no_attribution","source":"ytal","file_path":"../secret.mp3","content_id_free":true}]`)

		if _, err := LoadMusicPoolFromDir(root); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("escaping path err = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("catalog_mode_unsafe_license", func(t *testing.T) {
		root := t.TempDir()
		writeCatalog(t, root, `[{"id":"nc","title":"NC","genre":"orchestral_tension","niche":"history",`+
			`"license":"cc-by-nc","source":"ytal","s3_key":"k","content_id_free":true}]`)

		if _, err := LoadMusicPoolFromDir(root); !errors.Is(err, ErrUnsafeLicense) {
			t.Fatalf("cc-by-nc catalog err = %v, want ErrUnsafeLicense", err)
		}
	})
}

// TestDiscoverArchiveCC0 exercises the Internet Archive discovery path and its
// license allow-list.
//
// Pre-conditions: DiscoverArchiveCC0 must issue an advancedsearch.php JSON
// query and must reject non-CC0 licenses plus identifiers that could escape a
// download URL path.
// Post-conditions: only the two CC0/Public Domain Mark documents survive, each
// normalised with the archive:id shape, ambient_sci_synth genre and a
// deterministic download URL built from the sanitised identifier.
func TestDiscoverArchiveCC0(t *testing.T) {
	t.Parallel()

	const payload = `{"response":{"docs":[` +
		`{"identifier":"id-cc0","title":"CC0 Space","licenseurl":"https://creativecommons.org/publicdomain/zero/1.0/"},` +
		`{"identifier":"id-mark","title":"Public Mark","licenseurl":"http://creativecommons.org/publicdomain/mark/1.0/"},` +
		`{"identifier":"id-by-nc","title":"BY NC","licenseurl":"https://creativecommons.org/licenses/by-nc/4.0/"},` +
		`{"identifier":"id-by","title":"BY","licenseurl":"https://creativecommons.org/licenses/by/3.0/"},` +
		`{"identifier":"../escape","title":"Traversal","licenseurl":"https://creativecommons.org/publicdomain/zero/1.0/"}` +
		`]}}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/advancedsearch.php" {
			t.Errorf("path = %q, want /advancedsearch.php", r.URL.Path)
		}
		if got := r.URL.Query().Get("output"); got != "json" {
			t.Errorf("output = %q, want json", got)
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := io.WriteString(w, payload); err != nil {
			t.Errorf("write body: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	sel, err := NewMusicSelector(nil, WithArchiveBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewMusicSelector: %v", err)
	}

	tracks, err := sel.DiscoverArchiveCC0(context.Background(), "science", 5)
	if err != nil {
		t.Fatalf("DiscoverArchiveCC0: %v", err)
	}
	if len(tracks) != 2 {
		t.Fatalf("len(tracks) = %d, want 2: %+v", len(tracks), tracks)
	}

	wantIDs := []string{"archive:id-cc0", "archive:id-mark"}
	for i, track := range tracks {
		if track.ID != wantIDs[i] {
			t.Fatalf("tracks[%d].ID = %q, want %q", i, track.ID, wantIDs[i])
		}
		if track.License != LicenseCC0 {
			t.Errorf("tracks[%d].License = %q, want %q", i, track.License, LicenseCC0)
		}
		if track.Source != "internet_archive" {
			t.Errorf("tracks[%d].Source = %q, want internet_archive", i, track.Source)
		}
		if !track.ContentIDFree {
			t.Errorf("tracks[%d].ContentIDFree = false, want true", i)
		}
		if track.Genre != "ambient_sci_synth" {
			t.Errorf("tracks[%d].Genre = %q, want ambient_sci_synth", i, track.Genre)
		}
		if track.Niche != "science" {
			t.Errorf("tracks[%d].Niche = %q, want science", i, track.Niche)
		}
	}
	if want := srv.URL + "/download/id-cc0/id-cc0.mp3"; tracks[0].DownloadURL != want {
		t.Fatalf("tracks[0].DownloadURL = %q, want %q", tracks[0].DownloadURL, want)
	}
}

// TestConcurrentClientAndMusicSelector runs the video client and the music
// selector concurrently to surface data races under -race.
//
// Pre-conditions: the Pexels stub always returns one valid portrait HD clip
// and full rate-limit headers; the selector holds two science tracks.
// Post-conditions: every worker iteration succeeds and no shared state is
// mutated unsafely, so the race detector stays silent.
func TestConcurrentClientAndMusicSelector(t *testing.T) {
	t.Parallel()

	const body = `{"videos":[{"id":9001,"url":"https://www.pexels.com/video/9001/",` +
		`"width":1080,"height":1920,"duration":12,"video_files":[` +
		`{"id":1,"quality":"hd","file_type":"video/mp4","width":1080,"height":1920,` +
		`"link":"https://videos.pexels.com/video.mp4"}]}]}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Ratelimit-Limit", "200")
		w.Header().Set("X-Ratelimit-Remaining", "150")
		w.Header().Set("X-Ratelimit-Reset", "1700000000")
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("write body: %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	client, err := NewClient(config.BRollConfig{PexelsAPIKey: "pexels-k"}, WithPexelsBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	sel, err := NewMusicSelector([]MusicTrack{
		{ID: "sci-1", Title: "Nebula Drift", Genre: "ambient_sci_synth", Niche: "science",
			License: LicenseCC0, Source: "internet_archive", S3Key: "music/sci-1.mp3", ContentIDFree: true},
		{ID: "sci-2", Title: "Quasar Pulse", Genre: "ambient_sci_synth", Niche: "science",
			License: LicenseCC0, Source: "internet_archive", S3Key: "music/sci-2.mp3", ContentIDFree: true},
	})
	if err != nil {
		t.Fatalf("NewMusicSelector: %v", err)
	}

	const workers = 12
	const iterations = 5

	ctx := context.Background()
	errCh := make(chan error, workers*iterations)

	var wg sync.WaitGroup
	for workerID := 0; workerID < workers; workerID++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				candidates, err := client.SearchCandidates(ctx, "nebula", OrientationPortrait, 1)
				if err != nil {
					errCh <- fmt.Errorf("worker %d SearchCandidates: %w", workerID, err)
					continue
				}
				if len(candidates) != 1 {
					errCh <- fmt.Errorf("worker %d len(candidates) = %d, want 1", workerID, len(candidates))
				}
				if _, ok := client.RateLimit(ProviderPexels); !ok {
					errCh <- fmt.Errorf("worker %d RateLimit(ProviderPexels) missing", workerID)
				}
				if _, err := sel.SelectForNiche("science", fmt.Sprintf("seed-%d", workerID)); err != nil {
					errCh <- fmt.Errorf("worker %d SelectForNiche: %w", workerID, err)
				}
			}
		}(workerID)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}
}
