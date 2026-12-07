package youtube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// ---------------------------------------------------------------------------
// Test doubles for the OAuth token endpoint and the YouTube API endpoints.
// ---------------------------------------------------------------------------

// tokenReply is a canned response for the mock OAuth token endpoint.
//
// Pre-conditions:
//   - body must be a valid JSON document; status defaults to 200 when zero.
//
// Post-conditions:
//   - the mock server emits body verbatim with Content-Type application/json.
type tokenReply struct {
	status int
	body   string
}

// okToken builds a successful token endpoint reply.
//
// Pre-conditions: accessToken must be non-empty; expiresIn is expressed in
// seconds.
//
// Post-conditions:
//   - the produced body carries access_token, token_type and expires_in only
//     (no refresh_token), mirroring Google's refresh responses.
func okToken(accessToken string, expiresIn int) tokenReply {
	body, err := json.Marshal(map[string]any{
		"access_token": accessToken,
		"token_type":   "Bearer",
		"expires_in":   expiresIn,
	})
	if err != nil {
		panic(fmt.Sprintf("marshal token reply: %v", err))
	}
	return tokenReply{status: http.StatusOK, body: string(body)}
}

// newTokenServer starts a mock OAuth token endpoint.
//
// Pre-conditions:
//   - replies must contain at least one entry; entries are consumed in call
//     order and the final entry is replayed once they are exhausted.
//   - check, when non-nil, runs against every received request so callers can
//     assert on grant_type / refresh_token values.
//
// Post-conditions:
//   - the returned server only answers POST /token; every other request is 404.
//   - the returned counter holds the number of token calls observed so far.
//   - the server is closed automatically when the test ends.
func newTokenServer(t *testing.T, check func(r *http.Request), replies ...tokenReply) (*httptest.Server, *int64) {
	t.Helper()
	if len(replies) == 0 {
		t.Fatalf("newTokenServer: at least one reply is required")
	}
	var calls int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/token" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		n := atomic.AddInt64(&calls, 1)
		_ = r.ParseForm()
		if check != nil {
			check(r)
		}
		idx := int(n) - 1
		if idx >= len(replies) {
			idx = len(replies) - 1
		}
		rep := replies[idx]
		status := rep.status
		if status == 0 {
			status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(rep.body))
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

// newAPIServer starts a mock YouTube API server with the supplied handler.
//
// Pre-conditions: handler must be non-nil.
//
// Post-conditions: the server is closed automatically when the test ends.
func newAPIServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	if handler == nil {
		t.Fatalf("newAPIServer: handler is required")
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// unusedAPIServer returns a server that fails the test if it is ever called.
//
// Pre-conditions: none.
//
// Post-conditions: any request reaching the server marks the test as failed.
func unusedAPIServer(t *testing.T) *httptest.Server {
	t.Helper()
	return newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected API request: %s %s", r.Method, r.URL.String())
		http.Error(w, "unexpected", http.StatusInternalServerError)
	})
}

// googleErrorBody renders a Google API style error document.
//
// Pre-conditions: reason and domain must be non-empty.
//
// Post-conditions: the bytes unmarshal into
// {"error":{"code":code,"message":message,
// "errors":[{"reason":reason,"domain":domain,"message":message}]}}.
func googleErrorBody(t *testing.T, code int, reason, message, domain string) []byte {
	t.Helper()
	doc := map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": message,
			"errors": []map[string]any{
				{"reason": reason, "domain": domain, "message": message},
			},
		},
	}
	buf, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal google error doc: %v", err)
	}
	return buf
}

// bearerToken returns the bearer token of an Authorization header.
//
// Pre-conditions: header must use the "Bearer <token>" shape.
//
// Post-conditions: returns the bare token, or the raw header when malformed.
func bearerToken(header string) string {
	const prefix = "Bearer "
	if strings.HasPrefix(header, prefix) {
		return strings.TrimPrefix(header, prefix)
	}
	return header
}

// uploadSessionHandler serves the resumable upload protocol: a POST creates a
// session and the following PUT commits the payload and mints a video id.
//
// Pre-conditions:
//   - prefix must be non-empty; counter is shared and monotonically increased.
//
// Post-conditions:
//   - every committed upload yields a globally unique video id of the form
//     "<prefix>_<n>".
//   - authorizations observed on POST calls are appended to authLog.
func uploadSessionHandler(prefix string, counter *int64, authLog *[]string, authMu *sync.Mutex) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			if r.URL.Path != "/upload/youtube/v3/videos" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if authLog != nil && authMu != nil {
				authMu.Lock()
				*authLog = append(*authLog, r.Header.Get("Authorization"))
				authMu.Unlock()
			}
			w.Header().Set("Location", "/upload/session/ok")
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			n := atomic.AddInt64(counter, 1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": fmt.Sprintf("%s_%d", prefix, n)})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}
}

// newTestUploader wires an Uploader against the supplied mock servers.
//
// Pre-conditions:
//   - store must be a seeded fake token store; tokenSrv and apiSrv must be
//     running mock servers.
//   - now is the single clock source shared by the uploader and quota guard.
//
// Post-conditions:
//   - the returned Uploader never sleeps and shares a QuotaGuard backed by a
//     fresh fake ledger store, so quota assertions are isolated per test.
func newTestUploader(t *testing.T, store *fakeTokenStore, tokenSrv, apiSrv *httptest.Server, now time.Time) (*Uploader, *QuotaGuard) {
	t.Helper()

	clock := fixedClock(now)
	guard := newGuard(t, newFakeQuotaLedgerStore(clock), clock)
	u, err := NewUploader(UploaderConfig{
		OAuthClient: OAuthClientConfig{
			ClientID:     testClientID,
			ClientSecret: testClientSecret,
			TokenURI:     tokenSrv.URL + "/token",
		},
		TokenStore:       store,
		QuotaGuard:       guard,
		UploadBaseURL:    apiSrv.URL,
		APIBaseURL:       apiSrv.URL,
		ChunkSize:        256 * 1024,
		TokenRefreshSkew: time.Minute,
		MaxRetries:       1,
		RetryBaseDelay:   time.Millisecond,
		Clock:            clock,
		Sleep:            func(context.Context, time.Duration) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewUploader: %v", err)
	}
	return u, guard
}

// seedValidToken stores a token that stays valid for another hour.
//
// Pre-conditions: channelID must be positive and refreshToken non-empty.
//
// Post-conditions: the channel can be used without triggering a refresh.
func seedValidToken(t *testing.T, store *fakeTokenStore, channelID int64, accessToken, refreshToken string, now time.Time) {
	t.Helper()
	seedChannelToken(t, store, channelID, OAuthToken{
		AccessToken:  accessToken,
		TokenType:    "Bearer",
		RefreshToken: refreshToken,
		Expiry:       now.Add(time.Hour),
		Scope:        "https://www.googleapis.com/auth/youtube.upload",
	})
}

// seedExpiredToken stores a token whose access token already expired.
//
// Pre-conditions: channelID must be positive and refreshToken non-empty.
//
// Post-conditions: any use of the channel forces a refresh round-trip.
func seedExpiredToken(t *testing.T, store *fakeTokenStore, channelID int64, accessToken, refreshToken string, now time.Time) {
	t.Helper()
	seedChannelToken(t, store, channelID, OAuthToken{
		AccessToken:  accessToken,
		TokenType:    "Bearer",
		RefreshToken: refreshToken,
		Expiry:       now.Add(-time.Minute),
		Scope:        "https://www.googleapis.com/auth/youtube.upload",
	})
}

// persistedToken decodes the token payload persisted for a channel.
//
// Pre-conditions: a token must previously have been stored for channelID.
//
// Post-conditions:
//   - fails the test when no payload is present or when it cannot be decoded.
func persistedToken(t *testing.T, store *fakeTokenStore, ctx context.Context, channelID int64) OAuthToken {
	t.Helper()
	row, err := store.GetChannelOAuthToken(ctx, channelID)
	if err != nil {
		t.Fatalf("read persisted token for channel %d: %v", channelID, err)
	}
	tok, err := DecodeOAuthToken(row.TokenJSON)
	if err != nil {
		t.Fatalf("DecodeOAuthToken: %v", err)
	}
	return tok
}

// storedOAuthError returns the OAuth error record persisted for a channel.
//
// Pre-conditions: none.
//
// Post-conditions: ok is false when the fake store holds no error record.
func storedOAuthError(t *testing.T, store *fakeTokenStore, channelID int64) (oauthErrRecord, bool) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	rec, ok := store.errors[channelID]
	return rec, ok
}

// assertOAuthExpired fails the test unless channelID was flagged as expired.
//
// Pre-conditions: none.
//
// Post-conditions: the stored record must carry db.OAuthStatusExpired.
func assertOAuthExpired(t *testing.T, store *fakeTokenStore, channelID int64) {
	t.Helper()
	rec, ok := storedOAuthError(t, store, channelID)
	if !ok {
		t.Fatalf("expected token store error record for channel %d", channelID)
	}
	if rec.Status != db.OAuthStatusExpired {
		t.Fatalf("token store status = %q, want %q", rec.Status, db.OAuthStatusExpired)
	}
}

// assertNoOAuthError fails the test if channelID carries any OAuth error.
//
// Pre-conditions: none.
//
// Post-conditions: the fake store must hold no error record for channelID.
func assertNoOAuthError(t *testing.T, store *fakeTokenStore, channelID int64) {
	t.Helper()
	if rec, ok := storedOAuthError(t, store, channelID); ok {
		t.Fatalf("unexpected token store error record for channel %d: %+v", channelID, rec)
	}
}

// assertQuotaUnits asserts the ledger totals reported by the quota guard.
//
// Pre-conditions: guard must be the guard wired into the tested Uploader.
//
// Post-conditions:
//   - the guard status must report exactly wantUnits consumed and wantUploads
//     uploads for the current day.
func assertQuotaUnits(t *testing.T, guard *QuotaGuard, ctx context.Context, wantUnits, wantUploads int) {
	t.Helper()
	st, err := guard.Status(ctx)
	if err != nil {
		t.Fatalf("guard.Status: %v", err)
	}
	if st.UnitsConsumed != wantUnits {
		t.Fatalf("UnitsConsumed = %d, want %d", st.UnitsConsumed, wantUnits)
	}
	if st.UploadsCount != wantUploads {
		t.Fatalf("UploadsCount = %d, want %d", st.UploadsCount, wantUploads)
	}
}

// shortRequest builds a minimal but valid UploadShort request.
//
// Pre-conditions: channelID must be positive and seeded in the token store.
//
// Post-conditions: the payload is small enough to fit in a single chunk.
func shortRequest(channelID int64, title, payload string) UploadRequest {
	return UploadRequest{
		ChannelID:        channelID,
		Title:            title,
		PrivacyStatus:    PrivacyPrivate,
		Video:            bytes.NewReader([]byte(payload)),
		VideoSize:        int64(len(payload)),
		VideoContentType: ContentTypeMP4,
	}
}

// ---------------------------------------------------------------------------
// 1. Refresh flows and error classification
// ---------------------------------------------------------------------------

func TestOAuthRefreshAndErrorClassification(t *testing.T) {
	t.Run("MultiChannelRefreshPersistsAndPreservesRefreshToken", func(t *testing.T) {
		now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
		ctx := context.Background()
		store := newFakeTokenStore()
		seedExpiredToken(t, store, 1, "at-ch1-expired", "rt-ch1", now)
		seedValidToken(t, store, 2, "at-ch2", "rt-ch2", now)

		var gotRefreshToken string
		tokenSrv, tokenCalls := newTokenServer(t, func(r *http.Request) {
			gotRefreshToken = r.FormValue("refresh_token")
		}, okToken("at-ch1-new", 3600))
		apiSrv := unusedAPIServer(t)

		u, _ := newTestUploader(t, store, tokenSrv, apiSrv, now)

		got, err := u.AccessToken(ctx, 1)
		if err != nil {
			t.Fatalf("AccessToken(1): %v", err)
		}
		if got != "at-ch1-new" {
			t.Fatalf("AccessToken(1) = %q, want %q", got, "at-ch1-new")
		}
		if n := atomic.LoadInt64(tokenCalls); n != 1 {
			t.Fatalf("token endpoint calls = %d, want 1", n)
		}
		if gotRefreshToken != "rt-ch1" {
			t.Fatalf("refresh_token = %q, want %q", gotRefreshToken, "rt-ch1")
		}

		persisted := persistedToken(t, store, ctx, 1)
		if persisted.AccessToken != "at-ch1-new" {
			t.Fatalf("persisted AccessToken = %q, want %q", persisted.AccessToken, "at-ch1-new")
		}
		if persisted.RefreshToken != "rt-ch1" {
			t.Fatalf("persisted RefreshToken = %q, want %q: refresh token must be preserved",
				persisted.RefreshToken, "rt-ch1")
		}

		store.mu.Lock()
		upserts := store.upsertCount[1]
		store.mu.Unlock()
		if upserts != 1 {
			t.Fatalf("upsertCount[1] = %d, want 1", upserts)
		}

		before := atomic.LoadInt64(tokenCalls)
		got2, err := u.AccessToken(ctx, 2)
		if err != nil {
			t.Fatalf("AccessToken(2): %v", err)
		}
		if got2 != "at-ch2" {
			t.Fatalf("AccessToken(2) = %q, want %q", got2, "at-ch2")
		}
		if after := atomic.LoadInt64(tokenCalls); after != before {
			t.Fatalf("token endpoint calls grew from %d to %d for an unexpired token", before, after)
		}
	})

	t.Run("401ForcedRefreshRetryAndDouble401Expiry", func(t *testing.T) {
		now := time.Date(2026, 2, 2, 8, 30, 0, 0, time.UTC)

		t.Run("Single401RefreshesThenRetries", func(t *testing.T) {
			ctx := context.Background()
			const channelID = int64(11)
			store := newFakeTokenStore()
			seedValidToken(t, store, channelID, "old-at", "rt-ch11", now)

			tokenSrv, tokenCalls := newTokenServer(t, nil, okToken("fresh-at", 3600))

			var postCalls, putCalls int64
			var authMu sync.Mutex
			var postAuth []string

			apiSrv := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodPost:
					if r.URL.Path != "/upload/youtube/v3/videos" {
						http.Error(w, "not found", http.StatusNotFound)
						return
					}
					n := atomic.AddInt64(&postCalls, 1)
					authMu.Lock()
					postAuth = append(postAuth, bearerToken(r.Header.Get("Authorization")))
					authMu.Unlock()
					if n == 1 {
						http.Error(w, `{"error":{"code":401,"message":"Invalid Credentials"}}`, http.StatusUnauthorized)
						return
					}
					w.Header().Set("Location", "/upload/session/ok")
					w.WriteHeader(http.StatusOK)
				case http.MethodPut:
					atomic.AddInt64(&putCalls, 1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_ = json.NewEncoder(w).Encode(map[string]any{"id": "vid_401_ok"})
				default:
					http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				}
			})

			u, _ := newTestUploader(t, store, tokenSrv, apiSrv, now)

			res, err := u.UploadShort(ctx, shortRequest(channelID, "401 retry", "payload-401"))
			if err != nil {
				t.Fatalf("UploadShort: %v", err)
			}
			if res == nil {
				t.Fatalf("UploadShort returned a nil result")
			}
			if res.VideoID != "vid_401_ok" {
				t.Fatalf("VideoID = %q, want %q", res.VideoID, "vid_401_ok")
			}
			if n := atomic.LoadInt64(&postCalls); n < 2 {
				t.Fatalf("videos.insert POST calls = %d, want at least 2", n)
			}
			if n := atomic.LoadInt64(tokenCalls); n != 1 {
				t.Fatalf("token endpoint calls = %d, want 1", n)
			}

			authMu.Lock()
			defer authMu.Unlock()
			if len(postAuth) < 2 {
				t.Fatalf("observed %d authorizations, want at least 2", len(postAuth))
			}
			if postAuth[0] != "old-at" {
				t.Fatalf("first POST authorization = %q, want %q", postAuth[0], "old-at")
			}
			if postAuth[1] != "fresh-at" {
				t.Fatalf("retry POST authorization = %q, want %q", postAuth[1], "fresh-at")
			}
		})

		t.Run("Double401ExpiresOAuth", func(t *testing.T) {
			ctx := context.Background()
			const channelID = int64(12)
			store := newFakeTokenStore()
			seedValidToken(t, store, channelID, "old-at", "rt-ch12", now)

			tokenSrv, _ := newTokenServer(t, nil, okToken("fresh-at", 3600))

			var postCalls int64
			apiSrv := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
					return
				}
				atomic.AddInt64(&postCalls, 1)
				http.Error(w, `{"error":{"code":401,"message":"Invalid Credentials"}}`, http.StatusUnauthorized)
			})

			u, _ := newTestUploader(t, store, tokenSrv, apiSrv, now)

			_, err := u.UploadShort(ctx, shortRequest(channelID, "double 401", "payload"))
			if !errors.Is(err, ErrOAuthInvalidGrant) {
				t.Fatalf("err = %v, want errors.Is(err, ErrOAuthInvalidGrant)", err)
			}
			assertOAuthExpired(t, store, channelID)
		})
	})

	t.Run("InvalidGrantVsQuotaExceededVsForbidden", func(t *testing.T) {
		now := time.Date(2026, 3, 3, 18, 45, 0, 0, time.UTC)

		t.Run("OAuthInvalidGrant", func(t *testing.T) {
			ctx := context.Background()
			const channelID = int64(21)
			store := newFakeTokenStore()
			seedExpiredToken(t, store, channelID, "at-stale", testRefreshToken, now)

			tokenSrv, _ := newTokenServer(t, nil, tokenReply{
				status: http.StatusBadRequest,
				body: fmt.Sprintf(`{"error":"invalid_grant","error_description":%q}`,
					"Token has been expired or revoked: client_secret="+testClientSecret),
			})
			apiSrv := unusedAPIServer(t)

			u, guard := newTestUploader(t, store, tokenSrv, apiSrv, now)

			_, err := u.UploadShort(ctx, shortRequest(channelID, "invalid grant", "bytes"))
			if !errors.Is(err, ErrOAuthInvalidGrant) {
				t.Fatalf("err = %v, want errors.Is(err, ErrOAuthInvalidGrant)", err)
			}
			if errors.Is(err, ErrQuotaExceeded) {
				t.Fatalf("err = %v must not classify as ErrQuotaExceeded", err)
			}
			assertOAuthExpired(t, store, channelID)

			rec, _ := storedOAuthError(t, store, channelID)
			for _, secret := range []string{testClientSecret, testRefreshToken} {
				if secret == "" {
					continue
				}
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error text leaks credential material")
				}
				if strings.Contains(rec.Msg, secret) {
					t.Fatalf("stored oauth message leaks credential material")
				}
			}
			assertQuotaUnits(t, guard, ctx, 0, 0)
		})

		t.Run("YouTubeQuotaExceeded", func(t *testing.T) {
			ctx := context.Background()
			const channelID = int64(22)
			store := newFakeTokenStore()
			seedValidToken(t, store, channelID, "at-ok", "rt-ch22", now)

			tokenSrv, tokenCalls := newTokenServer(t, nil, okToken("unused", 3600))
			apiSrv := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write(googleErrorBody(t, http.StatusForbidden, "quotaExceeded", "Quota exceeded.", "youtube.quota"))
			})

			u, guard := newTestUploader(t, store, tokenSrv, apiSrv, now)

			_, err := u.UploadShort(ctx, shortRequest(channelID, "quota", "payload"))
			if !errors.Is(err, ErrQuotaExceeded) {
				t.Fatalf("err = %v, want errors.Is(err, ErrQuotaExceeded)", err)
			}
			if errors.Is(err, ErrOAuthInvalidGrant) {
				t.Fatalf("err = %v must not classify as ErrOAuthInvalidGrant", err)
			}
			assertNoOAuthError(t, store, channelID)
			assertQuotaUnits(t, guard, ctx, 10000, 1)
			if n := atomic.LoadInt64(tokenCalls); n != 0 {
				t.Fatalf("token endpoint calls = %d, want 0", n)
			}
		})

		t.Run("YouTubeForbidden", func(t *testing.T) {
			ctx := context.Background()
			const channelID = int64(23)
			store := newFakeTokenStore()
			seedValidToken(t, store, channelID, "at-ok", "rt-ch23", now)

			tokenSrv, _ := newTokenServer(t, nil, okToken("unused", 3600))
			apiSrv := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write(googleErrorBody(t, http.StatusForbidden, "forbidden",
					"The caller does not have permission", "youtube.quota"))
			})

			u, _ := newTestUploader(t, store, tokenSrv, apiSrv, now)

			_, err := u.UploadShort(ctx, shortRequest(channelID, "forbidden", "payload"))
			if !errors.Is(err, ErrForbidden) {
				t.Fatalf("err = %v, want errors.Is(err, ErrForbidden)", err)
			}
			if errors.Is(err, ErrQuotaExceeded) {
				t.Fatalf("err = %v must not classify as ErrQuotaExceeded", err)
			}
			if errors.Is(err, ErrOAuthInvalidGrant) {
				t.Fatalf("err = %v must not classify as ErrOAuthInvalidGrant", err)
			}
		})
	})
}

// ---------------------------------------------------------------------------
// 2. VerifyChannel probing
// ---------------------------------------------------------------------------

func TestVerifyChannel_ProbeAndErrors(t *testing.T) {
	now := time.Date(2026, 4, 4, 9, 15, 0, 0, time.UTC)
	ctx := context.Background()

	t.Run("Success", func(t *testing.T) {
		const channelID = int64(31)
		store := newFakeTokenStore()
		seedValidToken(t, store, channelID, "at-ch31", "rt-ch31", now)

		tokenSrv, tokenCalls := newTokenServer(t, nil, okToken("unused", 3600))
		apiSrv := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/youtube/v3/channels" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			q := r.URL.Query()
			if got := q.Get("part"); got != "id,snippet" {
				t.Errorf("part = %q, want %q", got, "id,snippet")
			}
			if got := q.Get("mine"); got != "true" {
				t.Errorf("mine = %q, want %q", got, "true")
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[{"id":"UC_123","snippet":{"title":"Tech Shorts"}}]}`))
		})

		u, guard := newTestUploader(t, store, tokenSrv, apiSrv, now)

		ver, err := u.VerifyChannel(ctx, channelID)
		if err != nil {
			t.Fatalf("VerifyChannel: %v", err)
		}
		if ver == nil {
			t.Fatalf("VerifyChannel returned a nil verification")
		}
		if ver.YTChannelID != "UC_123" {
			t.Fatalf("YTChannelID = %q, want %q", ver.YTChannelID, "UC_123")
		}
		if ver.Title != "Tech Shorts" {
			t.Fatalf("Title = %q, want %q", ver.Title, "Tech Shorts")
		}
		assertQuotaUnits(t, guard, ctx, 1, 0)
		if n := atomic.LoadInt64(tokenCalls); n != 0 {
			t.Fatalf("token endpoint calls = %d, want 0", n)
		}
	})

	t.Run("OAuthInvalidGrant", func(t *testing.T) {
		const channelID = int64(32)
		store := newFakeTokenStore()
		seedExpiredToken(t, store, channelID, "at-stale", testRefreshToken, now)

		tokenSrv, _ := newTokenServer(t, nil, tokenReply{
			status: http.StatusBadRequest,
			body:   `{"error":"invalid_grant","error_description":"Bad Request"}`,
		})
		apiSrv := unusedAPIServer(t)

		u, guard := newTestUploader(t, store, tokenSrv, apiSrv, now)

		_, err := u.VerifyChannel(ctx, channelID)
		if !errors.Is(err, ErrOAuthInvalidGrant) {
			t.Fatalf("err = %v, want errors.Is(err, ErrOAuthInvalidGrant)", err)
		}
		assertOAuthExpired(t, store, channelID)
		assertQuotaUnits(t, guard, ctx, 0, 0)
	})

	t.Run("QuotaExceeded", func(t *testing.T) {
		const channelID = int64(33)
		store := newFakeTokenStore()
		seedValidToken(t, store, channelID, "at-ch33", "rt-ch33", now)

		tokenSrv, _ := newTokenServer(t, nil, okToken("unused", 3600))
		apiSrv := newAPIServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write(googleErrorBody(t, http.StatusForbidden, "quotaExceeded", "Quota exceeded.", "youtube.quota"))
		})

		u, guard := newTestUploader(t, store, tokenSrv, apiSrv, now)

		_, err := u.VerifyChannel(ctx, channelID)
		if !errors.Is(err, ErrQuotaExceeded) {
			t.Fatalf("err = %v, want errors.Is(err, ErrQuotaExceeded)", err)
		}
		assertQuotaUnits(t, guard, ctx, 10000, 0)
		assertNoOAuthError(t, store, channelID)
	})
}

// ---------------------------------------------------------------------------
// 3. Concurrency
// ---------------------------------------------------------------------------

func TestUploader_ConcurrentMultiChannelAndSameChannelRefresh(t *testing.T) {
	now := time.Date(2026, 5, 5, 21, 5, 0, 0, time.UTC)
	ctx := context.Background()

	store := newFakeTokenStore()
	uploadChannels := []int64{1, 2, 3}
	for _, ch := range uploadChannels {
		seedValidToken(t, store, ch, fmt.Sprintf("at-ch%d", ch), fmt.Sprintf("rt-ch%d", ch), now)
	}
	const refreshChannel = int64(4)
	seedExpiredToken(t, store, refreshChannel, "at-ch4-stale", "rt-ch4", now)

	tokenSrv, tokenCalls := newTokenServer(t, func(r *http.Request) {
		if rt := r.FormValue("refresh_token"); rt != "rt-ch4" {
			t.Errorf("unexpected refresh_token %q: only channel 4 should refresh", rt)
		}
	}, okToken("at-ch4-refreshed", 3600))

	var putCounter int64
	apiSrv := newAPIServer(t, uploadSessionHandler("vid", &putCounter, nil, nil))

	u, _ := newTestUploader(t, store, tokenSrv, apiSrv, now)

	const refreshGoroutines = 4
	var wg sync.WaitGroup

	uploadResults := make([]*UploadResult, len(uploadChannels))
	uploadErrs := make([]error, len(uploadChannels))
	for i, ch := range uploadChannels {
		wg.Add(1)
		go func(i int, ch int64) {
			defer wg.Done()
			res, err := u.UploadShort(ctx, shortRequest(ch, fmt.Sprintf("concurrent short %d", ch), "shared-payload"))
			uploadResults[i] = res
			uploadErrs[i] = err
		}(i, ch)
	}

	refreshTokens := make([]string, refreshGoroutines)
	refreshErrs := make([]error, refreshGoroutines)
	for i := 0; i < refreshGoroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tok, err := u.AccessToken(ctx, refreshChannel)
			refreshTokens[i] = tok
			refreshErrs[i] = err
		}(i)
	}

	wg.Wait()

	seen := make(map[string]int64, len(uploadChannels))
	for i, ch := range uploadChannels {
		if err := uploadErrs[i]; err != nil {
			t.Fatalf("UploadShort(channel %d): %v", ch, err)
		}
		res := uploadResults[i]
		if res == nil || res.VideoID == "" {
			t.Fatalf("UploadShort(channel %d) returned an empty result", ch)
		}
		if prev, dup := seen[res.VideoID]; dup {
			t.Fatalf("video id %q reused by channels %d and %d", res.VideoID, prev, ch)
		}
		seen[res.VideoID] = ch
	}
	if len(seen) != len(uploadChannels) {
		t.Fatalf("distinct video ids = %d, want %d", len(seen), len(uploadChannels))
	}

	for i := 0; i < refreshGoroutines; i++ {
		if err := refreshErrs[i]; err != nil {
			t.Fatalf("AccessToken(channel %d) goroutine %d: %v", refreshChannel, i, err)
		}
		if refreshTokens[i] != "at-ch4-refreshed" {
			t.Fatalf("AccessToken(channel %d) goroutine %d = %q, want %q",
				refreshChannel, i, refreshTokens[i], "at-ch4-refreshed")
		}
	}

	if n := atomic.LoadInt64(tokenCalls); n == 0 {
		t.Fatalf("channel %d never reached the token endpoint", refreshChannel)
	}

	persisted := persistedToken(t, store, ctx, refreshChannel)
	if persisted.AccessToken != "at-ch4-refreshed" {
		t.Fatalf("persisted AccessToken = %q, want %q", persisted.AccessToken, "at-ch4-refreshed")
	}
	if persisted.RefreshToken != "rt-ch4" {
		t.Fatalf("persisted RefreshToken = %q, want %q: refresh token must be preserved",
			persisted.RefreshToken, "rt-ch4")
	}
}
