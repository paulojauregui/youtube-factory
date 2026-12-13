package youtube

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestUploadShort_503ProbeResumeAndThumbnailPartialFailure exercises the resumable
// upload protocol against a scripted httptest backend.
//
// Pre-conditions: the package test helpers (seedChannelToken, newFakeTokenStore,
// newFakeQuotaLedgerStore, newGuard, fixedClock) and the Uploader/UploadRequest API
// are available in package youtube.
// Post-conditions: each subtest asserts the uploader recovers from transient server
// behaviour (308 probe, 503 retry, 410 expiry) and reports partial failures without
// losing the already-created video.
func TestUploadShort_503ProbeResumeAndThumbnailPartialFailure(t *testing.T) {
	const videoLen = 600 * 1024

	// videoBytes builds deterministic payload data of the requested length.
	//
	// Pre-conditions: n >= 0.
	// Post-conditions: the returned slice has exactly n bytes and is reproducible.
	videoBytes := func(n int) []byte {
		out := make([]byte, n)
		for i := range out {
			out[i] = byte(i % 251)
		}
		return out
	}

	t.Run("503ProbeAndResume", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		payload := videoBytes(videoLen)
		received := make([]byte, videoLen)

		var (
			mu         sync.Mutex
			probeSeen  bool
			chunk2Hits int
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()

			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/videos":
				w.Header().Set("Location", "/upload/session/s503")
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPut && r.URL.Path == "/upload/session/s503":
				contentRange := r.Header.Get("Content-Range")
				switch contentRange {
				case "bytes */614400":
					probeSeen = true
					w.Header().Set("Range", "bytes=0-262143")
					w.WriteHeader(http.StatusPermanentRedirect)
				case "bytes 0-262143/614400":
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Errorf("read chunk 1: %v", err)
						return
					}
					copy(received[0:262144], payload[0:262144])
					w.Header().Set("Range", "bytes=0-262143")
					w.WriteHeader(http.StatusPermanentRedirect)
				case "bytes 262144-524287/614400":
					chunk2Hits++
					if chunk2Hits == 1 {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Errorf("read chunk 2: %v", err)
						return
					}
					copy(received[262144:524288], payload[262144:524288])
					w.Header().Set("Range", "bytes=0-524287")
					w.WriteHeader(http.StatusPermanentRedirect)
				case "bytes 524288-614399/614400":
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Errorf("read chunk 3: %v", err)
						return
					}
					copy(received[524288:614400], payload[524288:614400])
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"id":"vid_503_ok"}`))
				default:
					t.Errorf("unexpected Content-Range %q", contentRange)
					w.WriteHeader(http.StatusBadRequest)
				}
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		store := newFakeTokenStore()
		seedChannelToken(t, store, 1, OAuthToken{
			AccessToken:  testAccessToken,
			TokenType:    "Bearer",
			RefreshToken: testRefreshToken,
			Expiry:       now.Add(time.Hour),
			Scope:        strings.Join([]string{"https://www.googleapis.com/auth/youtube.upload"}, " "),
		})

		up, err := NewUploader(UploaderConfig{
			OAuthClient: OAuthClientConfig{
				ClientID:     testClientID,
				ClientSecret: testClientSecret,
				TokenURI:     testTokenURI,
			},
			TokenStore:     store,
			QuotaGuard:     newGuard(t, newFakeQuotaLedgerStore(fixedClock(now)), fixedClock(now)),
			UploadBaseURL:  srv.URL,
			APIBaseURL:     srv.URL,
			ChunkSize:      256 * 1024,
			MaxRetries:     3,
			RetryBaseDelay: time.Millisecond,
			Clock:          fixedClock(now),
			Sleep:          func(context.Context, time.Duration) error { return nil },
		})
		if err != nil {
			t.Fatalf("NewUploader: %v", err)
		}

		res, err := up.UploadShort(context.Background(), UploadRequest{
			ChannelID:            1,
			Title:                "503 probe resume",
			Description:          "resumable upload with a single 503 on chunk two",
			PrivacyStatus:        PrivacyPrivate,
			Video:                bytes.NewReader(payload),
			VideoSize:            int64(len(payload)),
			VideoContentType:     ContentTypeMP4,
			ThumbnailContentType: ContentTypePNG,
		})
		if err != nil {
			t.Fatalf("UploadShort: %v", err)
		}
		if !probeSeen {
			t.Fatal(`probe request with Content-Range "bytes */614400" never observed`)
		}
		if res == nil {
			t.Fatal("UploadShort returned nil result")
		}
		if res.VideoID != "vid_503_ok" {
			t.Fatalf("VideoID = %q, want %q", res.VideoID, "vid_503_ok")
		}
		if !bytes.Equal(received, payload) {
			t.Fatal("server received bytes do not match the uploaded payload")
		}
	})

	t.Run("ThumbnailFailureReturnsVideoID", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		payload := videoBytes(256 * 1024)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/videos":
				w.Header().Set("Location", "/upload/session/sthumb")
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPut && r.URL.Path == "/upload/session/sthumb":
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"vid_thumb_fail"}`))
			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/thumbnails/set":
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusInternalServerError)
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		store := newFakeTokenStore()
		seedChannelToken(t, store, 1, OAuthToken{
			AccessToken:  testAccessToken,
			TokenType:    "Bearer",
			RefreshToken: testRefreshToken,
			Expiry:       now.Add(time.Hour),
		})

		up, err := NewUploader(UploaderConfig{
			OAuthClient: OAuthClientConfig{
				ClientID:     testClientID,
				ClientSecret: testClientSecret,
				TokenURI:     testTokenURI,
			},
			TokenStore:     store,
			QuotaGuard:     newGuard(t, newFakeQuotaLedgerStore(fixedClock(now)), fixedClock(now)),
			UploadBaseURL:  srv.URL,
			APIBaseURL:     srv.URL,
			ChunkSize:      256 * 1024,
			MaxRetries:     1,
			RetryBaseDelay: time.Millisecond,
			Clock:          fixedClock(now),
			Sleep:          func(context.Context, time.Duration) error { return nil },
		})
		if err != nil {
			t.Fatalf("NewUploader: %v", err)
		}

		thumb := make([]byte, 64)
		for i := range thumb {
			thumb[i] = byte(i)
		}

		res, err := up.UploadShort(context.Background(), UploadRequest{
			ChannelID:            1,
			Title:                "thumbnail partial failure",
			PrivacyStatus:        PrivacyPrivate,
			Video:                bytes.NewReader(payload),
			VideoSize:            int64(len(payload)),
			VideoContentType:     ContentTypeMP4,
			Thumbnail:            bytes.NewReader(thumb),
			ThumbnailContentType: ContentTypePNG,
		})
		if err == nil {
			t.Fatal("UploadShort error = nil, want thumbnail failure")
		}
		if res == nil {
			t.Fatal("UploadShort returned nil result despite a created video")
		}
		if res.VideoID != "vid_thumb_fail" {
			t.Fatalf("VideoID = %q, want %q", res.VideoID, "vid_thumb_fail")
		}
		if res.ThumbnailApplied {
			t.Fatal("ThumbnailApplied = true, want false after thumbnail 500")
		}
	})

	t.Run("SessionExpired410", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		payload := videoBytes(256 * 1024)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/videos":
				w.Header().Set("Location", "/upload/session/s410")
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPut && r.URL.Path == "/upload/session/s410":
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusGone)
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		store := newFakeTokenStore()
		seedChannelToken(t, store, 1, OAuthToken{
			AccessToken:  testAccessToken,
			TokenType:    "Bearer",
			RefreshToken: testRefreshToken,
			Expiry:       now.Add(time.Hour),
		})

		up, err := NewUploader(UploaderConfig{
			OAuthClient: OAuthClientConfig{
				ClientID:     testClientID,
				ClientSecret: testClientSecret,
				TokenURI:     testTokenURI,
			},
			TokenStore:     store,
			QuotaGuard:     newGuard(t, newFakeQuotaLedgerStore(fixedClock(now)), fixedClock(now)),
			UploadBaseURL:  srv.URL,
			APIBaseURL:     srv.URL,
			ChunkSize:      256 * 1024,
			MaxRetries:     1,
			RetryBaseDelay: time.Millisecond,
			Clock:          fixedClock(now),
			Sleep:          func(context.Context, time.Duration) error { return nil },
		})
		if err != nil {
			t.Fatalf("NewUploader: %v", err)
		}

		_, err = up.UploadShort(context.Background(), UploadRequest{
			ChannelID:        1,
			Title:            "session expired",
			PrivacyStatus:    PrivacyPrivate,
			Video:            bytes.NewReader(payload),
			VideoSize:        int64(len(payload)),
			VideoContentType: ContentTypeMP4,
		})
		if !errors.Is(err, ErrUploadSessionExpired) {
			t.Fatalf("error = %v, want ErrUploadSessionExpired", err)
		}
	})
}
