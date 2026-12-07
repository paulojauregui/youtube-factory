package youtube

import (
	"bytes"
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
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

const (
	testClientID     = "client-id-value"
	testClientSecret = "client-secret-value"
	testAccessToken  = "access-token-value"
	testRefreshToken = "refresh-token-value"
	testScope        = "https://www.googleapis.com/auth/youtube.upload"
	testTokenURI     = "https://oauth2.example.test/token"
)

// seedChannelToken persists an encoded OAuth token for channelID and resets the
// per-channel upsert counter so later assertions start from a clean slate.
//
// Pre-conditions: t and store must be non-nil; tok must be encodable by
// EncodeOAuthToken.
// Post-conditions: store.tokens holds the encoded payload for channelID and
// store.upsertCount[channelID] == 0.
func seedChannelToken(t *testing.T, store *fakeTokenStore, channelID int64, tok OAuthToken) {
	t.Helper()

	raw, err := EncodeOAuthToken(tok)
	if err != nil {
		t.Fatalf("EncodeOAuthToken: %v", err)
	}

	var expPtr *time.Time
	if !tok.Expiry.IsZero() {
		exp := tok.Expiry
		expPtr = &exp
	}

	if err := store.UpsertChannelOAuthToken(context.Background(), channelID, raw, expPtr); err != nil {
		t.Fatalf("UpsertChannelOAuthToken: %v", err)
	}

	store.mu.Lock()
	store.upsertCount[channelID] = 0
	var seeded db.ChannelOAuthToken
	ok := false
	if row, found := store.tokens[channelID]; found {
		seeded, ok = row, true
	}
	store.mu.Unlock()

	if !ok {
		t.Fatalf("channel %d was not seeded", channelID)
	}
	if len(bytes.TrimSpace(seeded.TokenJSON)) == 0 {
		t.Fatalf("channel %d seeded with empty token payload", channelID)
	}
}

// assertRenderedWithout fails when rendered leaks the value of secretValue.
//
// Pre-conditions: label describes the rendered artefact under test.
// Post-conditions: the test is failed if rendered contains secretValue.
func assertRenderedWithout(t *testing.T, label, rendered, secretName, secretValue string) {
	t.Helper()
	if secretValue == "" {
		return
	}
	if strings.Contains(rendered, secretValue) {
		t.Errorf("%s must not expose %s", label, secretName)
	}
}

// assertTokenFields checks a decoded token against the canonical fixtures.
//
// Pre-conditions: label names the decoded variant under test.
// Post-conditions: the test is failed on any field mismatch, and expiry must
// normalise to wantExpiry in UTC.
func assertTokenFields(t *testing.T, label string, got OAuthToken, wantExpiry time.Time) {
	t.Helper()
	if got.AccessToken != testAccessToken {
		t.Errorf("%s: access token = %q, want %q", label, got.AccessToken, testAccessToken)
	}
	if got.RefreshToken != testRefreshToken {
		t.Errorf("%s: refresh token = %q, want %q", label, got.RefreshToken, testRefreshToken)
	}
	if got.Scope != testScope {
		t.Errorf("%s: scope = %q, want %q", label, got.Scope, testScope)
	}
	if !got.Expiry.UTC().Equal(wantExpiry) {
		t.Errorf("%s: expiry = %v, want %v (UTC)", label, got.Expiry, wantExpiry)
	}
}

// TestMetadataAndOAuthCodecs exercises the Shorts metadata normalisers, the
// OAuth client-config parser, the OAuth token codec and secret hygiene.
//
// Pre-conditions: the helpers under test are pure and side-effect free.
// Post-conditions: every documented normalisation, parsing and redaction
// contract holds.
func TestMetadataAndOAuthCodecs(t *testing.T) {
	t.Run("NormalizeShortsTitle", func(t *testing.T) {
		if _, err := NormalizeShortsTitle("   "); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("blank title: err = %v, want ErrInvalidInput", err)
		}

		got, err := NormalizeShortsTitle("Quick Tip")
		if err != nil {
			t.Fatalf("NormalizeShortsTitle: %v", err)
		}
		if got != "Quick Tip #Shorts" {
			t.Errorf("NormalizeShortsTitle(\"Quick Tip\") = %q, want %q", got, "Quick Tip #Shorts")
		}

		got, err = NormalizeShortsTitle("Already #shorts title")
		if err != nil {
			t.Fatalf("NormalizeShortsTitle: %v", err)
		}
		if got != "Already #shorts title" {
			t.Errorf("NormalizeShortsTitle(\"Already #shorts title\") = %q, want unchanged", got)
		}

		got, err = NormalizeShortsTitle(strings.Repeat("\u00e9", 105))
		if err != nil {
			t.Fatalf("NormalizeShortsTitle: %v", err)
		}
		if n := utf8.RuneCountInString(got); n > 100 {
			t.Errorf("rune count = %d, want <= 100", n)
		}
		if !strings.Contains(strings.ToLower(got), "#shorts") {
			t.Errorf("title %q must keep the shorts hashtag", got)
		}
		if !utf8.ValidString(got) {
			t.Errorf("title %q is not valid UTF-8", got)
		}
	})

	t.Run("NormalizeShortsDescription", func(t *testing.T) {
		cases := []struct {
			name string
			in   string
			want string
		}{
			{"empty", "", "#Shorts"},
			{"append", "Body", "Body\n\n#Shorts"},
			{"already tagged", "Body #shorts", "Body #shorts"},
		}
		for _, tc := range cases {
			if got := NormalizeShortsDescription(tc.in); got != tc.want {
				t.Errorf("%s: NormalizeShortsDescription(%q) = %q, want %q", tc.name, tc.in, got, tc.want)
			}
		}
	})

	t.Run("NormalizeShortsTags", func(t *testing.T) {
		got := NormalizeShortsTags([]string{"#go", " Go ", "", "tech"})
		want := []string{"go", "tech", "Shorts", "YouTubeShorts"}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("NormalizeShortsTags = %q, want %q", got, want)
		}
	})

	t.Run("ParseOAuthClientConfig", func(t *testing.T) {
		for _, wrapper := range []string{"installed", "web"} {
			raw := []byte(`{"` + wrapper + `":{"client_id":"` + testClientID +
				`","client_secret":"` + testClientSecret + `","token_uri":"` + testTokenURI + `"}}`)
			cfg, err := ParseOAuthClientConfig(raw)
			if err != nil {
				t.Fatalf("%s: ParseOAuthClientConfig: %v", wrapper, err)
			}
			if cfg.ClientID != testClientID || cfg.ClientSecret != testClientSecret || cfg.TokenURI != testTokenURI {
				t.Errorf("%s: config = %+v", wrapper, cfg)
			}
		}

		flat, err := ParseOAuthClientConfig([]byte(`{"client_id":"` + testClientID +
			`","client_secret":"` + testClientSecret + `"}`))
		if err != nil {
			t.Fatalf("flat: ParseOAuthClientConfig: %v", err)
		}
		if flat.TokenURI != DefaultOAuthTokenURI {
			t.Errorf("flat TokenURI = %q, want %q", flat.TokenURI, DefaultOAuthTokenURI)
		}

		missingSecret := []byte(`{"installed":{"client_id":"` + testClientID + `"}}`)
		_, err = ParseOAuthClientConfig(missingSecret)
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("missing client_secret: err = %v, want ErrInvalidInput", err)
		}
		assertRenderedWithout(t, "parse error", err.Error(), "client_secret", testClientSecret)
	})

	t.Run("DecodeOAuthToken", func(t *testing.T) {
		canonical := []byte(`{"access_token":"` + testAccessToken + `","token_type":"Bearer",` +
			`"refresh_token":"` + testRefreshToken + `","expiry":"2026-12-07T01:02:03.000004Z",` +
			`"scope":"` + testScope + `"}`)
		got, err := DecodeOAuthToken(canonical)
		if err != nil {
			t.Fatalf("DecodeOAuthToken canonical: %v", err)
		}
		canonicalExpiry := time.Date(2026, 12, 7, 1, 2, 3, 4000, time.UTC)
		assertTokenFields(t, "canonical", got, canonicalExpiry)

		python := []byte(`{"token":"` + testAccessToken + `","refresh_token":"` + testRefreshToken +
			`","expiry":"2026-12-07T01:02:03","scope":"` + testScope + `"}`)
		got, err = DecodeOAuthToken(python)
		if err != nil {
			t.Fatalf("DecodeOAuthToken google-auth: %v", err)
		}
		naiveExpiry := time.Date(2026, 12, 7, 1, 2, 3, 0, time.UTC)
		assertTokenFields(t, "google-auth token alias", got, naiveExpiry)

		original := OAuthToken{
			AccessToken:  testAccessToken,
			TokenType:    "Bearer",
			RefreshToken: testRefreshToken,
			Expiry:       canonicalExpiry,
			Scope:        testScope,
		}
		raw, err := EncodeOAuthToken(original)
		if err != nil {
			t.Fatalf("EncodeOAuthToken: %v", err)
		}
		roundTrip, err := DecodeOAuthToken(raw)
		if err != nil {
			t.Fatalf("DecodeOAuthToken round-trip: %v", err)
		}
		assertTokenFields(t, "round-trip", roundTrip, canonicalExpiry)
		if roundTrip.TokenType != original.TokenType {
			t.Errorf("round-trip token type = %q, want %q", roundTrip.TokenType, original.TokenType)
		}
	})

	t.Run("SecretHygiene", func(t *testing.T) {
		cfg := OAuthClientConfig{
			ClientID:     testClientID,
			ClientSecret: testClientSecret,
			TokenURI:     DefaultOAuthTokenURI,
		}
		tok := OAuthToken{
			AccessToken:  testAccessToken,
			TokenType:    "Bearer",
			RefreshToken: testRefreshToken,
			Expiry:       time.Date(2026, 12, 7, 1, 2, 3, 0, time.UTC),
			Scope:        testScope,
		}

		for _, item := range []struct {
			name string
			val  fmt.Stringer
		}{
			{"OAuthClientConfig", cfg},
			{"OAuthToken", tok},
		} {
			label := item.name
			encoded, err := json.Marshal(item.val)
			if err != nil {
				t.Fatalf("json.Marshal(%s): %v", label, err)
			}
			assertRenderedWithout(t, "json.Marshal("+label+")", string(encoded), "ClientSecret", testClientSecret)
			assertRenderedWithout(t, "json.Marshal("+label+")", string(encoded), "AccessToken", testAccessToken)
			assertRenderedWithout(t, "json.Marshal("+label+")", string(encoded), "RefreshToken", testRefreshToken)
			assertRenderedWithout(t, label+".String()", item.val.String(), "ClientSecret", testClientSecret)
			assertRenderedWithout(t, label+".String()", item.val.String(), "AccessToken", testAccessToken)
			assertRenderedWithout(t, label+".String()", item.val.String(), "RefreshToken", testRefreshToken)
		}
	})
}

// TestUploadShort_ResumableChunksThumbnailAndMetadata exercises UploadShort end to end
// against a local httptest server that emulates the YouTube resumable upload protocol.
//
// It covers three behaviours:
//   - the multi-chunk resumable upload (init, chunked PUTs with Content-Range/Range
//     handoff, final 200 with the video id), the default synthetic-media metadata, the
//     Shorts title/tag enrichment, the thumbnail attach call and the quota accounting;
//   - an explicitly declared non-synthetic upload, which must serialize
//     status.containsSyntheticMedia=false and reserve upload quota only;
//   - input validation guards that must fail before any quota reservation or HTTP call.
//
// Pre-conditions: the package test helpers seedChannelToken, newFakeTokenStore,
// newFakeQuotaLedgerStore, fixedClock and newGuard are available; the process may bind
// a loopback listener via httptest; no external network access is used.
//
// Post-conditions: every subtest asserts its own invariants, the fake servers observe
// exactly the expected request sequence, the quota ledger reflects only the units
// reserved by successful uploads, and no request is issued after the call under test
// returns.
func TestUploadShort_ResumableChunksThumbnailAndMetadata(t *testing.T) {
	const (
		videoSize     = 600 * 1024 // 614400
		chunkSize     = 256 * 1024 // 262144
		thumbnailSize = 128
	)

	ctx := context.Background()

	jsonSection := func(body map[string]any, section string) (map[string]any, bool) {
		outer, ok := body[section].(map[string]any)
		if !ok {
			return nil, false
		}
		return outer, true
	}

	jsonString := func(body map[string]any, section, key string) (string, bool) {
		outer, ok := jsonSection(body, section)
		if !ok {
			return "", false
		}
		v, ok := outer[key].(string)
		return v, ok
	}

	// jsonBool reports the boolean value and whether the key was present and boolean.
	jsonBool := func(body map[string]any, section, key string) (bool, bool) {
		outer, ok := jsonSection(body, section)
		if !ok {
			return false, false
		}
		raw, present := outer[key]
		if !present {
			return false, false
		}
		v, ok := raw.(bool)
		return v, ok
	}

	jsonStrings := func(body map[string]any, section, key string) []string {
		outer, ok := jsonSection(body, section)
		if !ok {
			return nil
		}
		raw, ok := outer[key].([]any)
		if !ok {
			return nil
		}
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}

	containsString := func(haystack []string, needle string) bool {
		for _, item := range haystack {
			if item == needle {
				return true
			}
		}
		return false
	}

	equalInt64s := func(got, want []int64) bool {
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}

	deterministicVideo := func(size int) []byte {
		payload := make([]byte, size)
		for i := range payload {
			payload[i] = byte(i % 251)
		}
		return payload
	}

	// pngPayload returns size bytes prefixed with the PNG magic signature.
	pngPayload := func(size int) []byte {
		magic := []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a}
		payload := make([]byte, size)
		copy(payload, magic)
		for i := len(magic); i < size; i++ {
			payload[i] = byte('a' + i%26)
		}
		return payload
	}

	newTestUploader := func(t *testing.T, srvURL string, tokenStore *fakeTokenStore, guard *QuotaGuard) *Uploader {
		t.Helper()
		uploader, err := NewUploader(UploaderConfig{
			OAuthClient: OAuthClientConfig{
				ClientID:     "test-client-id",
				ClientSecret: "test-client-secret",
				TokenURI:     srvURL + "/oauth2/token",
			},
			TokenStore:    tokenStore,
			QuotaGuard:    guard,
			UploadBaseURL: srvURL,
			APIBaseURL:    srvURL,
			ChunkSize:     chunkSize,
			Clock:         fixedClock(time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)),
			Sleep:         func(context.Context, time.Duration) error { return nil },
		})
		if err != nil {
			t.Fatalf("NewUploader: %v", err)
		}
		return uploader
	}

	seedToken := func(t *testing.T, store *fakeTokenStore, now time.Time) {
		t.Helper()
		seedChannelToken(t, store, 1, OAuthToken{
			AccessToken:  testAccessToken,
			TokenType:    "Bearer",
			RefreshToken: "test-refresh-token",
			Expiry:       now.Add(time.Hour),
			Scope:        "https://www.googleapis.com/auth/youtube.upload",
		})
	}

	t.Run("MultiChunkSyntheticDefaultAndThumbnail", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		publishAt := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
		clock := fixedClock(now)

		if ResumableChunkGranularity != chunkSize {
			t.Fatalf("ResumableChunkGranularity = %d, want %d", ResumableChunkGranularity, chunkSize)
		}

		tokenStore := newFakeTokenStore()
		seedToken(t, tokenStore, now)

		videoBytes := deterministicVideo(videoSize)
		thumbnailBytes := pngPayload(thumbnailSize)

		var (
			mu               sync.Mutex
			requests         []string
			contentRanges    []string
			reassembled      []byte
			progress         []int64
			thumbnailBody    []byte
			thumbnailCalls   int
			createCalls      int
			initQuery        map[string]string
			initHeader       http.Header
			initBody         map[string]any
			thumbnailQueries map[string]string
			thumbnailHeader  http.Header
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			requests = append(requests, r.Method+" "+r.URL.Path)

			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/videos":
				createCalls++
				initQuery = map[string]string{}
				for key, values := range r.URL.Query() {
					if len(values) > 0 {
						initQuery[key] = values[0]
					}
				}
				initHeader = r.Header.Clone()
				var payload map[string]any
				if err := json.Unmarshal(body, &payload); err != nil {
					t.Errorf("unmarshal init body: %v", err)
				}
				initBody = payload
				w.Header().Set("Location", "/upload/session/s1")
				w.WriteHeader(http.StatusOK)

			case r.Method == http.MethodPut && r.URL.Path == "/upload/session/s1":
				rangeHeader := r.Header.Get("Content-Range")
				contentRanges = append(contentRanges, rangeHeader)
				reassembled = append(reassembled, body...)
				switch rangeHeader {
				case "bytes 0-262143/614400":
					w.Header().Set("Range", "bytes=0-262143")
					w.WriteHeader(http.StatusPermanentRedirect)
				case "bytes 262144-524287/614400":
					w.Header().Set("Range", "bytes=0-524287")
					w.WriteHeader(http.StatusPermanentRedirect)
				case "bytes 524288-614399/614400":
					w.WriteHeader(http.StatusOK)
					if _, err := w.Write([]byte(`{"id":"vid_abc"}`)); err != nil {
						t.Errorf("write final chunk response: %v", err)
					}
				default:
					t.Errorf("unexpected Content-Range %q", rangeHeader)
					w.WriteHeader(http.StatusBadRequest)
				}

			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/thumbnails/set":
				thumbnailCalls++
				thumbnailBody = append([]byte(nil), body...)
				thumbnailQueries = map[string]string{}
				for key, values := range r.URL.Query() {
					if len(values) > 0 {
						thumbnailQueries[key] = values[0]
					}
				}
				thumbnailHeader = r.Header.Clone()
				w.WriteHeader(http.StatusOK)

			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ledger := newFakeQuotaLedgerStore(clock)
		guard := newGuard(t, ledger, clock)
		uploader := newTestUploader(t, srv.URL, tokenStore, guard)

		res, err := uploader.UploadShort(ctx, UploadRequest{
			ChannelID:            1,
			Title:                "Evening Loop",
			Description:          "A short generated clip.",
			Tags:                 []string{"clip"},
			PrivacyStatus:        PrivacyPrivate,
			PublishAt:            &publishAt,
			Video:                bytes.NewReader(videoBytes),
			VideoSize:            int64(len(videoBytes)),
			VideoContentType:     ContentTypeMP4,
			Thumbnail:            bytes.NewReader(thumbnailBytes),
			ThumbnailContentType: ContentTypePNG,
			OnProgress: func(uploadedBytes int64, totalBytes int64) {
				mu.Lock()
				progress = append(progress, uploadedBytes)
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("UploadShort: %v", err)
		}

		if res.VideoID != "vid_abc" {
			t.Fatalf("res.VideoID = %q, want %q", res.VideoID, "vid_abc")
		}
		if !res.ThumbnailApplied {
			t.Fatalf("res.ThumbnailApplied = false, want true")
		}
		if !res.ContainsSyntheticMedia {
			t.Fatalf("res.ContainsSyntheticMedia = false, want true")
		}
		if res.SelfDeclaredMadeForKids {
			t.Fatalf("res.SelfDeclaredMadeForKids = true, want false")
		}
		if res.BytesUploaded != int64(videoSize) {
			t.Fatalf("res.BytesUploaded = %d, want %d", res.BytesUploaded, videoSize)
		}
		if res.QuotaUnitsReserved != 1650 {
			t.Fatalf("res.QuotaUnitsReserved = %d, want 1650", res.QuotaUnitsReserved)
		}

		if !bytes.Equal(reassembled, videoBytes) {
			t.Fatalf("reassembled payload differs from source video (%d vs %d bytes)", len(reassembled), len(videoBytes))
		}
		if want := []string{
			"bytes 0-262143/614400",
			"bytes 262144-524287/614400",
			"bytes 524288-614399/614400",
		}; len(contentRanges) != len(want) {
			t.Fatalf("contentRanges = %v, want %v", contentRanges, want)
		} else {
			for i := range want {
				if contentRanges[i] != want[i] {
					t.Fatalf("contentRanges[%d] = %q, want %q", i, contentRanges[i], want[i])
				}
			}
		}
		if want := []int64{262144, 524288, 614400}; !equalInt64s(progress, want) {
			t.Fatalf("progress = %v, want %v", progress, want)
		}

		mu.Lock()
		defer mu.Unlock()

		if createCalls != 1 {
			t.Fatalf("init requests = %d, want 1", createCalls)
		}
		if thumbnailCalls != 1 {
			t.Fatalf("thumbnail requests = %d, want 1", thumbnailCalls)
		}
		if got := initQuery["uploadType"]; got != "resumable" {
			t.Fatalf("init uploadType = %q, want %q", got, "resumable")
		}
		if got := initQuery["part"]; got != "snippet,status" {
			t.Fatalf("init part = %q, want %q", got, "snippet,status")
		}
		if got := initHeader.Get("Authorization"); got != "Bearer "+testAccessToken {
			t.Fatalf("init Authorization = %q, want %q", got, "Bearer "+testAccessToken)
		}
		if got := initHeader.Get("X-Upload-Content-Length"); got != "614400" {
			t.Fatalf("init X-Upload-Content-Length = %q, want %q", got, "614400")
		}
		if initBody == nil {
			t.Fatalf("init body was not captured")
		}
		if got, ok := jsonBool(initBody, "status", "containsSyntheticMedia"); !ok || !got {
			t.Fatalf("status.containsSyntheticMedia = %v (present=%v), want true", got, ok)
		}
		if got, ok := jsonBool(initBody, "status", "selfDeclaredMadeForKids"); !ok || got {
			t.Fatalf("status.selfDeclaredMadeForKids = %v (present=%v), want false", got, ok)
		}
		if got, ok := jsonString(initBody, "status", "privacyStatus"); !ok || got != "private" {
			t.Fatalf("status.privacyStatus = %q (present=%v), want %q", got, ok, "private")
		}
		if got, ok := jsonString(initBody, "status", "publishAt"); !ok || got != "2026-12-07T15:00:00Z" {
			t.Fatalf("status.publishAt = %q (present=%v), want %q", got, ok, "2026-12-07T15:00:00Z")
		}
		if got, ok := jsonString(initBody, "snippet", "title"); !ok || !strings.HasSuffix(got, "#Shorts") {
			t.Fatalf("snippet.title = %q (present=%v), want suffix %q", got, ok, "#Shorts")
		}
		tags := jsonStrings(initBody, "snippet", "tags")
		if !containsString(tags, "Shorts") {
			t.Fatalf("snippet.tags = %v, want it to include %q", tags, "Shorts")
		}
		if !containsString(tags, "YouTubeShorts") {
			t.Fatalf("snippet.tags = %v, want it to include %q", tags, "YouTubeShorts")
		}

		if got := thumbnailQueries["videoId"]; got != "vid_abc" {
			t.Fatalf("thumbnail videoId = %q, want %q", got, "vid_abc")
		}
		if got := thumbnailQueries["uploadType"]; got != "media" {
			t.Fatalf("thumbnail uploadType = %q, want %q", got, "media")
		}
		if got := thumbnailHeader.Get("Content-Type"); got != "image/png" {
			t.Fatalf("thumbnail Content-Type = %q, want %q", got, "image/png")
		}
		if !bytes.Equal(thumbnailBody, thumbnailBytes) {
			t.Fatalf("thumbnail body differs from source thumbnail (%d vs %d bytes)", len(thumbnailBody), len(thumbnailBytes))
		}

		status, statusErr := guard.Status(ctx)
		if statusErr != nil {
			t.Fatalf("guard.Status: %v", statusErr)
		}
		if status.UnitsConsumed != 1650 {
			t.Fatalf("guard status UnitsConsumed = %d, want 1650", status.UnitsConsumed)
		}
		if status.UploadsCount != 1 {
			t.Fatalf("guard status UploadsCount = %d, want 1", status.UploadsCount)
		}
	})

	t.Run("ExplicitNonSyntheticFalse", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		clock := fixedClock(now)

		tokenStore := newFakeTokenStore()
		seedToken(t, tokenStore, now)

		videoBytes := deterministicVideo(4096)

		var (
			mu          sync.Mutex
			requests    []string
			initBody    map[string]any
			initCalls   int
			singleChunk []byte
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			requests = append(requests, r.Method+" "+r.URL.Path)

			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/upload/youtube/v3/videos":
				initCalls++
				var payload map[string]any
				if err := json.Unmarshal(body, &payload); err != nil {
					t.Errorf("unmarshal init body: %v", err)
				}
				initBody = payload
				w.Header().Set("Location", "/upload/session/s1")
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodPut && r.URL.Path == "/upload/session/s1":
				singleChunk = append([]byte(nil), body...)
				w.WriteHeader(http.StatusOK)
				if _, err := w.Write([]byte(`{"id":"vid_single"}`)); err != nil {
					t.Errorf("write final chunk response: %v", err)
				}
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ledger := newFakeQuotaLedgerStore(clock)
		guard := newGuard(t, ledger, clock)
		uploader := newTestUploader(t, srv.URL, tokenStore, guard)

		res, err := uploader.UploadShort(ctx, UploadRequest{
			ChannelID:              1,
			Title:                  "Plain Clip",
			Description:            "No synthetic media declaration.",
			Tags:                   []string{"clip"},
			PrivacyStatus:          PrivacyPrivate,
			ContainsSyntheticMedia: BoolPtr(false),
			Video:                  bytes.NewReader(videoBytes),
			VideoSize:              int64(len(videoBytes)),
			VideoContentType:       ContentTypeMP4,
		})
		if err != nil {
			t.Fatalf("UploadShort: %v", err)
		}

		if res.VideoID != "vid_single" {
			t.Fatalf("res.VideoID = %q, want %q", res.VideoID, "vid_single")
		}
		if res.ContainsSyntheticMedia {
			t.Fatalf("res.ContainsSyntheticMedia = true, want false")
		}
		if res.ThumbnailApplied {
			t.Fatalf("res.ThumbnailApplied = true, want false")
		}
		if res.QuotaUnitsReserved != 1600 {
			t.Fatalf("res.QuotaUnitsReserved = %d, want 1600", res.QuotaUnitsReserved)
		}
		if !bytes.Equal(singleChunk, videoBytes) {
			t.Fatalf("uploaded chunk differs from source video (%d vs %d bytes)", len(singleChunk), len(videoBytes))
		}

		mu.Lock()
		defer mu.Unlock()

		if initCalls != 1 {
			t.Fatalf("init requests = %d, want 1", initCalls)
		}
		for _, request := range requests {
			if strings.Contains(request, "thumbnails/set") {
				t.Fatalf("unexpected thumbnail request for upload without thumbnail: %s", request)
			}
		}
		if initBody == nil {
			t.Fatalf("init body was not captured")
		}
		if _, present := initBody["status"]; !present {
			t.Fatalf("init body missing status section: %v", initBody)
		}
		if status, _ := jsonSection(initBody, "status"); status != nil {
			if _, present := status["containsSyntheticMedia"]; !present {
				t.Fatalf("status.containsSyntheticMedia missing, want explicit false")
			}
		}
		if got, ok := jsonBool(initBody, "status", "containsSyntheticMedia"); !ok || got {
			t.Fatalf("status.containsSyntheticMedia = %v (present=%v), want false", got, ok)
		}

		status, statusErr := guard.Status(ctx)
		if statusErr != nil {
			t.Fatalf("guard.Status: %v", statusErr)
		}
		if status.UnitsConsumed != 1600 {
			t.Fatalf("guard status UnitsConsumed = %d, want 1600", status.UnitsConsumed)
		}
		if status.UploadsCount != 1 {
			t.Fatalf("guard status UploadsCount = %d, want 1", status.UploadsCount)
		}
	})

	t.Run("ValidationGuardsBeforeQuotaOrHTTP", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
		clock := fixedClock(now)

		tokenStore := newFakeTokenStore()
		seedToken(t, tokenStore, now)

		var (
			mu          sync.Mutex
			requestSeen int
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			requestSeen++
			mu.Unlock()
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		ledger := newFakeQuotaLedgerStore(clock)
		guard := newGuard(t, ledger, clock)
		uploader := newTestUploader(t, srv.URL, tokenStore, guard)

		videoBytes := deterministicVideo(2048)
		publishAt := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)

		if _, err := uploader.UploadShort(ctx, UploadRequest{
			ChannelID:        1,
			Title:            "Public Scheduled",
			PrivacyStatus:    PrivacyPublic,
			PublishAt:        &publishAt,
			Video:            bytes.NewReader(videoBytes),
			VideoSize:        int64(len(videoBytes)),
			VideoContentType: ContentTypeMP4,
		}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("publishAt with public privacy error = %v, want %v", err, ErrInvalidInput)
		}

		mu.Lock()
		if requestSeen != 0 {
			mu.Unlock()
			t.Fatalf("HTTP requests after invalid publishAt = %d, want 0", requestSeen)
		}
		mu.Unlock()

		status, statusErr := guard.Status(ctx)
		if statusErr != nil {
			t.Fatalf("guard.Status: %v", statusErr)
		}
		if status.UnitsConsumed != 0 || status.UploadsCount != 0 {
			t.Fatalf("guard status after invalid publishAt = units %d uploads %d, want 0 and 0", status.UnitsConsumed, status.UploadsCount)
		}

		oversized := bytes.Repeat([]byte("a"), int(MaxThumbnailBytes)+1)
		if _, err := uploader.UploadShort(ctx, UploadRequest{
			ChannelID:            1,
			Title:                "Oversized Thumbnail",
			PrivacyStatus:        PrivacyPrivate,
			Video:                bytes.NewReader(videoBytes),
			VideoSize:            int64(len(videoBytes)),
			VideoContentType:     ContentTypeMP4,
			Thumbnail:            bytes.NewReader(oversized),
			ThumbnailContentType: ContentTypePNG,
		}); !errors.Is(err, ErrThumbnailTooLarge) {
			t.Fatalf("oversized thumbnail error = %v, want %v", err, ErrThumbnailTooLarge)
		}

		mu.Lock()
		if requestSeen != 0 {
			mu.Unlock()
			t.Fatalf("HTTP requests after oversized thumbnail = %d, want 0", requestSeen)
		}
		mu.Unlock()

		status, statusErr = guard.Status(ctx)
		if statusErr != nil {
			t.Fatalf("guard.Status: %v", statusErr)
		}
		if status.UnitsConsumed != 0 || status.UploadsCount != 0 {
			t.Fatalf("guard status after oversized thumbnail = units %d uploads %d, want 0 and 0", status.UnitsConsumed, status.UploadsCount)
		}
	})
}
