# Milestone M21 Specification: YouTube Data API v3 Uploader, Multi-Channel OAuth & PT Quota Guard

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M21`
**Branch:** `agy-wt/M21`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/youtube/quota.go`
- `internal/youtube/uploader.go`
- `internal/youtube/uploader_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/youtube && go vet ./internal/youtube/... && go test -v -race ./internal/youtube/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package youtube` under `internal/youtube/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`. Use Go standard library packages (`bytes`, `context`, `encoding/json`, `errors`, `fmt`, `io`, `net`, `net/http`, `net/url`, `strconv`, `strings`, `sync`, `time`, `unicode/utf8`, `_ "time/tzdata"`) plus `github.com/paulojauregui/youtube-factory/internal/config` and `github.com/paulojauregui/youtube-factory/internal/db`.
3. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and in-package fakes.
4. **Design by Contract (DbC):** Every exported type, constant block, sentinel error var block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
5. **Zero Emojis:** Prohibited in all source code, comments, error messages, tests, and specifications.
6. **Secret Hygiene:**
   - `OAuthClientConfig.ClientSecret`, `OAuthToken.AccessToken`, and `OAuthToken.RefreshToken` MUST carry `json:"-"` tags and `String()` methods that redact secret values.
   - Tokens, client secrets, and raw OAuth HTTP bodies containing tokens MUST NEVER appear in any returned error message, `String()` output, or `last_error` string passed to `TokenStore.RecordChannelOAuthError`.
7. **Concurrency Safety:** Both `*QuotaGuard` and `*Uploader` MUST be safe for concurrent use across goroutines (verified under `go test -race`).
8. **Embedded Timezone Data:** `internal/youtube/quota.go` MUST import `_ "time/tzdata"` so `America/Los_Angeles` resolves deterministically in minimal or distroless container images.

---

## 2. `internal/youtube/quota.go` Specification

### 2.1 Constants

```go
const (
	DefaultQuotaTimezone   = db.PacificTimezone       // "America/Los_Angeles"
	DefaultDailyQuotaLimit = db.DefaultDailyQuotaLimit // 10000
	VideoInsertQuotaCost   = 1600
	ThumbnailSetQuotaCost  = 50
	DefaultUploadQuotaCost = db.DefaultUploadQuotaCost // 1650 (videos.insert + thumbnails.set)
	ChannelProbeQuotaCost  = 1
	DispatcherWindowOffset = 5 * time.Minute // 00:05 America/Los_Angeles
)
```

### 2.2 Sentinel Errors

Defined in `quota.go` so Pass 1 compiles standalone:

```go
var (
	ErrInvalidInput  = errors.New("youtube: invalid input")
	ErrQuotaExceeded = errors.New("youtube: daily youtube api quota exceeded")
)
```

### 2.3 Consumer Interface

Natively satisfied by `*db.Store` (include compile-time assertion `var _ QuotaLedgerStore = (*db.Store)(nil)` in `quota.go`):

```go
type QuotaLedgerStore interface {
	GetQuotaLedger(ctx context.Context, now time.Time) (db.QuotaLedger, error)
	CanConsumeQuota(ctx context.Context, now time.Time, cost int, dailyLimit int) (bool, db.QuotaLedger, error)
	ReserveQuotaUnits(ctx context.Context, now time.Time, units int, uploadsDelta int, dailyLimit int) (db.QuotaLedger, error)
}
```

### 2.4 Configuration & Status Types

```go
type QuotaGuardConfig struct {
	DailyLimit int
	UploadCost int
	Timezone   string
	Clock      func() time.Time
}

type QuotaStatus struct {
	UsageDatePT            time.Time     `json:"usage_date_pt"`
	UsageDateString        string        `json:"usage_date_string"`
	DailyLimit             int           `json:"daily_limit"`
	UploadCost             int           `json:"upload_cost"`
	UnitsConsumed          int           `json:"units_consumed"`
	UnitsRemaining         int           `json:"units_remaining"`
	UploadsCount           int           `json:"uploads_count"`
	RemainingUploadSlots   int           `json:"remaining_upload_slots"`
	NextResetPT            time.Time     `json:"next_reset_pt"`
	NextDispatcherWindowPT time.Time     `json:"next_dispatcher_window_pt"`
	TimeUntilReset         time.Duration `json:"time_until_reset"`
}

type QuotaGuard struct {
	store      QuotaLedgerStore
	dailyLimit int
	uploadCost int
	loc        *time.Location
	clock      func() time.Time
}
```

### 2.5 Constructors, Pure Helpers & Methods

1. `QuotaGuardConfigFromConfig(cfg config.YouTubeConfig) QuotaGuardConfig`:
   - Maps `cfg.DailyQuotaLimit`, `cfg.UploadQuotaCost`, and `cfg.QuotaTimezone` into `QuotaGuardConfig`.
2. `UploadCost(withThumbnail bool) int`:
   - Returns `DefaultUploadQuotaCost` (`1650`) when `withThumbnail` is true; otherwise `VideoInsertQuotaCost` (`1600`).
3. `UsageDateInLocation(t time.Time, loc *time.Location) time.Time`:
   - If `loc == nil`, loads `DefaultQuotaTimezone` (falling back to `time.UTC` on unexpected failure).
   - Converts `t.In(loc)` and returns `time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)` matching `db.PTUsageDate` semantics.
4. `NextMidnightInLocation(t time.Time, loc *time.Location) time.Time`:
   - If `loc == nil`, loads `DefaultQuotaTimezone` (falling back to `time.UTC` on unexpected failure).
   - Converts `local := t.In(loc)` and returns `time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, loc)`.
   - DST-safe across spring-forward (23h day) and fall-back (25h day).
5. `NextMidnightPT(t time.Time) time.Time`:
   - Uses `America/Los_Angeles` location via `NextMidnightInLocation(t, loc)`.
6. `NextDispatcherWindowPT(t time.Time) time.Time`:
   - Returns `NextMidnightPT(t).Add(DispatcherWindowOffset)` (`00:05` Pacific time).
7. `TimeUntilResetPT(t time.Time) time.Duration`:
   - Returns `NextMidnightPT(t).Sub(t)`.
8. `NewQuotaGuard(store QuotaLedgerStore, cfg QuotaGuardConfig) (*QuotaGuard, error)`:
   - Rejects `store == nil` with `ErrInvalidInput`.
   - `DailyLimit`: if `0` defaults to `DefaultDailyQuotaLimit`; if `< 0` returns `ErrInvalidInput`.
   - `UploadCost`: if `0` defaults to `DefaultUploadQuotaCost`; if `< 0` or `> DailyLimit` returns `ErrInvalidInput`.
   - `Timezone`: if blank defaults to `DefaultQuotaTimezone`; loads via `time.LoadLocation` (invalid zone returns wrapped `ErrInvalidInput`).
   - `Clock`: if `nil` defaults to `time.Now`.
9. `(*QuotaGuard).DailyLimit() int` and `(*QuotaGuard).ConfiguredUploadCost() int`.
10. `(*QuotaGuard).CostForUpload(withThumbnail bool) int`:
    - When `withThumbnail` is true, returns `g.uploadCost`.
    - When `withThumbnail` is false, returns `VideoInsertQuotaCost` unless `g.uploadCost < VideoInsertQuotaCost`, in which case it returns `g.uploadCost`.
11. `(*QuotaGuard).Status(ctx context.Context) (QuotaStatus, error)`:
    - Rejects `g == nil` with `ErrInvalidInput`.
    - Reads `now := g.clock()`, calls `g.store.GetQuotaLedger(ctx, now)`, and builds `QuotaStatus`:
      - `UsageDatePT`: `UsageDateInLocation(now, g.loc)` (or `ledger.UsageDatePT` if non-zero normalized).
      - `UsageDateString`: `usageDate.Format("2006-01-02")`.
      - `UnitsRemaining`: `max(0, g.dailyLimit - ledger.UnitsConsumed)`.
      - `RemainingUploadSlots`: `UnitsRemaining / g.uploadCost`.
      - `NextResetPT`: `NextMidnightInLocation(now, g.loc)`.
      - `NextDispatcherWindowPT`: `NextResetPT.Add(DispatcherWindowOffset)`.
      - `TimeUntilReset`: `NextResetPT.Sub(now)`.
12. `(*QuotaGuard).CanConsume(ctx context.Context, units int) (bool, QuotaStatus, error)`:
    - Rejects `g == nil` or `units <= 0` with `ErrInvalidInput`.
    - Calls `g.store.CanConsumeQuota(ctx, now, units, g.dailyLimit)` and formats `QuotaStatus` from the returned ledger.
13. `(*QuotaGuard).CanUpload(ctx context.Context, withThumbnail bool) (bool, QuotaStatus, error)`:
    - Delegates to `g.CanConsume(ctx, g.CostForUpload(withThumbnail))`.
14. `(*QuotaGuard).Reserve(ctx context.Context, units int, uploadsDelta int) (QuotaStatus, error)`:
    - Rejects `g == nil`, `units <= 0`, or `uploadsDelta < 0` with `ErrInvalidInput`.
    - Calls `g.store.ReserveQuotaUnits(ctx, now, units, uploadsDelta, g.dailyLimit)`.
    - If `errors.Is(err, db.ErrQuotaExceeded)`, returns `fmt.Errorf("%w: %w", ErrQuotaExceeded, err)` so callers matching either `youtube.ErrQuotaExceeded` or `db.ErrQuotaExceeded` succeed.
15. `(*QuotaGuard).ReserveUpload(ctx context.Context, withThumbnail bool) (QuotaStatus, error)`:
    - Delegates to `g.Reserve(ctx, g.CostForUpload(withThumbnail), 1)`.
16. `(*QuotaGuard).RecordExternalQuotaExhaustion(ctx context.Context) (QuotaStatus, error)`:
    - Called when YouTube returns HTTP `403 quotaExceeded` before the local ledger reaches `dailyLimit`.
    - Reads current ledger via `g.store.GetQuotaLedger(ctx, now)`.
    - If `remaining := g.dailyLimit - ledger.UnitsConsumed; remaining > 0`, calls `g.store.ReserveQuotaUnits(ctx, now, remaining, 0, g.dailyLimit)`. If `errors.Is(err, db.ErrQuotaExceeded)` due to a concurrent reservation race, re-reads `g.Status(ctx)` and returns it without error; other store errors are returned.

---

## 3. `internal/youtube/uploader.go` Specification

### 3.1 Constants

```go
const (
	DefaultUploadBaseURL    = "https://www.googleapis.com"
	DefaultAPIBaseURL       = "https://www.googleapis.com"
	DefaultOAuthTokenURI    = "https://oauth2.googleapis.com/token"
	ResumableChunkGranularity = 256 * 1024
	DefaultChunkSize        = 4 * 1024 * 1024
	DefaultTokenRefreshSkew = 5 * time.Minute
	DefaultMaxRetries       = 3
	DefaultRetryBaseDelay   = 250 * time.Millisecond
	DefaultMaxRetryDelay    = 5 * time.Second
	MaxTitleRunes           = 100
	MaxThumbnailBytes int64 = 2 << 20
	DefaultCategoryID       = "27"
	DefaultLanguage         = "en"

	PrivacyPrivate  = "private"
	PrivacyUnlisted = "unlisted"
	PrivacyPublic   = "public"

	ContentTypeMP4  = "video/mp4"
	ContentTypePNG  = "image/png"
	ContentTypeJPEG = "image/jpeg"

	ShortsHashtag = "#Shorts"
)
```

### 3.2 Sentinel Errors & Structured `APIError`

```go
var (
	ErrOAuthInvalidGrant    = errors.New("youtube: oauth refresh token expired or revoked (invalid_grant)")
	ErrOAuthNotConfigured   = errors.New("youtube: channel oauth token not configured")
	ErrForbidden            = errors.New("youtube: api request forbidden")
	ErrUploadSessionExpired = errors.New("youtube: resumable upload session expired")
	ErrThumbnailTooLarge    = errors.New("youtube: thumbnail exceeds 2 MiB limit")
	ErrAPIRequest           = errors.New("youtube: api request failed")
)

type APIError struct {
	StatusCode int
	Reason     string
	Domain     string
	OAuthError string
	Message    string
	Sentinel   error
}
```
- `(e *APIError) Error() string`: returns concise ASCII diagnostic string containing status code, reason/oauth error, and sanitized message (never tokens or secrets).
- `(e *APIError) Unwrap() error`: returns `e.Sentinel`.

### 3.3 Consumer Interface `TokenStore`

Natively satisfied by `*db.Store` (include compile-time assertion `var _ TokenStore = (*db.Store)(nil)` in `uploader.go`):

```go
type TokenStore interface {
	GetChannelOAuthToken(ctx context.Context, channelID int64) (db.ChannelOAuthToken, error)
	UpsertChannelOAuthToken(ctx context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error
	RecordChannelOAuthError(ctx context.Context, channelID int64, status db.OAuthStatus, errMsg string) error
}
```

### 3.4 OAuth Types & Secret-Safe Codecs

```go
type OAuthClientConfig struct {
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"-"`
	TokenURI     string `json:"token_uri"`
}

type OAuthToken struct {
	AccessToken  string    `json:"-"`
	TokenType    string    `json:"token_type,omitempty"`
	RefreshToken string    `json:"-"`
	Expiry       time.Time `json:"expiry,omitempty"`
	Scope        string    `json:"scope,omitempty"`
}
```
- `(c OAuthClientConfig) String() string`: redacts `ClientSecret` (e.g., `OAuthClientConfig{ClientID:..., TokenURI:..., ClientSecret:[REDACTED]}`).
- `(t OAuthToken) String() string`: redacts `AccessToken` and `RefreshToken`.
- `ParseOAuthClientConfig(raw []byte) (OAuthClientConfig, error)`:
  - Accepts Google `"installed": {...}`, `"web": {...}`, or flat `{client_id, client_secret, token_uri}` JSON.
  - Defaults empty `TokenURI` to `DefaultOAuthTokenURI`.
  - Validates non-empty `ClientID` and `ClientSecret`; errors NEVER echo `ClientSecret`.
- `EncodeOAuthToken(tok OAuthToken) ([]byte, error)`:
  - Serializes via an unexported wire struct (`access_token`, `token_type`, `refresh_token`, `expiry`, `scope`).
  - Defaults empty `TokenType` to `"Bearer"`.
  - Requires at least one of `AccessToken` or `RefreshToken` non-empty (else `ErrInvalidInput`).
- `DecodeOAuthToken(raw []byte) (OAuthToken, error)`:
  - Accepts canonical `access_token` AND Python `google-auth` `token` alias (used when `access_token` is empty).
  - Parses `expiry` supporting RFC3339Nano, RFC3339, `"2006-01-02T15:04:05.999999"`, and `"2006-01-02T15:04:05"` (naive timestamps interpreted as UTC).
  - Requires at least one of `AccessToken` or `RefreshToken` non-empty (else `ErrInvalidInput`).

### 3.5 Metadata Normalization Helpers

1. `BoolPtr(v bool) *bool`: returns pointer to `v`.
2. `NormalizeShortsTitle(title string) (string, error)`:
   - Trims whitespace; blank -> `ErrInvalidInput`.
   - If case-insensitively contains `"#shorts"`:
     - If rune length `<= MaxTitleRunes` (100), return trimmed title as-is.
     - If rune length `> 100`, truncate cleanly on rune boundaries to `<= 100` runes while ensuring `"#Shorts"` remains present in the result.
   - Otherwise:
     - Truncate base to at most `MaxTitleRunes - len(" #Shorts")` (`92`) runes on rune boundary, trim trailing whitespace, append `" #Shorts"`.
   - Guarantees `utf8.RuneCountInString(out) <= 100` and case-insensitive presence of `"#shorts"`.
3. `NormalizeShortsDescription(description string) string`:
   - Trims whitespace; if empty returns `"#Shorts"`; if case-insensitively contains `"#shorts"` returns trimmed; otherwise returns `trimmed + "\n\n#Shorts"`.
4. `NormalizeShortsTags(tags []string) []string`:
   - Strips leading `#`, trims whitespace, skips empty strings, deduplicates case-insensitively preserving order, and ensures `"Shorts"` and `"YouTubeShorts"` are included.

### 3.6 Upload & Verification Data Types

```go
type UploadRequest struct {
	ChannelID               int64
	Title                   string
	Description             string
	Tags                    []string
	CategoryID              string
	DefaultLanguage         string
	DefaultAudioLanguage    string
	PrivacyStatus           string
	PublishAt               *time.Time
	SelfDeclaredMadeForKids bool
	ContainsSyntheticMedia  *bool
	Video                   io.ReadSeeker
	VideoSize               int64
	VideoContentType        string
	Thumbnail               io.Reader
	ThumbnailContentType    string
	OnProgress              func(uploadedBytes, totalBytes int64)
}

type UploadResult struct {
	VideoID                 string     `json:"video_id"`
	ChannelID               int64      `json:"channel_id"`
	Title                   string     `json:"title"`
	Description             string     `json:"description"`
	Tags                    []string   `json:"tags"`
	PrivacyStatus           string     `json:"privacy_status"`
	PublishAt               *time.Time `json:"publish_at,omitempty"`
	ContainsSyntheticMedia  bool       `json:"contains_synthetic_media"`
	SelfDeclaredMadeForKids bool       `json:"self_declared_made_for_kids"`
	ThumbnailApplied        bool       `json:"thumbnail_applied"`
	BytesUploaded           int64      `json:"bytes_uploaded"`
	QuotaUnitsReserved      int        `json:"quota_units_reserved"`
}

type ChannelVerification struct {
	ChannelID   int64     `json:"channel_id"`
	YTChannelID string    `json:"yt_channel_id"`
	Title       string    `json:"title"`
	VerifiedAt  time.Time `json:"verified_at"`
}

type UploaderConfig struct {
	OAuthClient      OAuthClientConfig
	TokenStore       TokenStore
	QuotaGuard       *QuotaGuard
	HTTPClient       *http.Client
	UploadBaseURL    string
	APIBaseURL       string
	ChunkSize        int
	TokenRefreshSkew time.Duration
	MaxRetries       int
	RetryBaseDelay   time.Duration
	Clock            func() time.Time
	Sleep            func(ctx context.Context, d time.Duration) error
}
```

### 3.7 `Uploader` Lifecycle, OAuth Refresh, Resumable Upload & Error Classification

1. `NewUploader(cfg UploaderConfig) (*Uploader, error)`:
   - Validates `cfg.TokenStore != nil`, non-empty `OAuthClient.ClientID` and `OAuthClient.ClientSecret`.
   - Defaults `OAuthClient.TokenURI` to `DefaultOAuthTokenURI` (validates http/https URL).
   - Defaults `UploadBaseURL` (`DefaultUploadBaseURL`) and `APIBaseURL` (`DefaultAPIBaseURL`), stripping trailing `/`.
   - Defaults `ChunkSize` to `DefaultChunkSize` (4 MiB); rejects `<= 0` or non-multiple of `ResumableChunkGranularity` (256 KiB) with `ErrInvalidInput`.
   - Defaults `TokenRefreshSkew` (`5m`), `MaxRetries` (`3`), `RetryBaseDelay` (`250ms`), `Clock` (`time.Now`), `Sleep` (context-aware timer); rejects negative durations/retries.
   - Default `HTTPClient` uses an `http.Transport` with dial/TLS/response-header/idle timeouts and NO total `Client.Timeout` so large multi-chunk uploads are bounded by `ctx`.
   - Maintains per-channel mutex map (`sync.Mutex` protecting map lookup of `*sync.Mutex`) so concurrent operations on different channels do not block each other while token refreshes for the same channel are serialized.

2. **Per-Channel OAuth2 Refresh Persistence (`AccessToken` / `ensureAccessToken`):**
   - Loads ciphertext-decrypted token via `TokenStore.GetChannelOAuthToken(ctx, channelID)`.
     - If `errors.Is(err, db.ErrNotFound)`, returns `ErrOAuthNotConfigured` (wrapped).
   - Decodes JSON via `DecodeOAuthToken`.
   - Checks if refresh is needed: `force || tok.AccessToken == "" || (!tok.Expiry.IsZero() && !now.Add(u.tokenRefreshSkew).Before(tok.Expiry))`.
   - When refresh is needed:
     - Requires non-empty `tok.RefreshToken` (otherwise records `db.OAuthStatusExpired` via `RecordChannelOAuthError` with sanitized error message and returns `ErrOAuthInvalidGrant`).
     - Sends `POST <TokenURI>` form-urlencoded (`grant_type=refresh_token`, `client_id`, `client_secret`, `refresh_token`).
     - Parses JSON response (`access_token`, `token_type`, `expires_in`, `refresh_token`, `scope`, `error`, `error_description`).
     - If HTTP error or `error == "invalid_grant"` (or HTTP 400/401 with `invalid_grant` / `unauthorized_client`):
       - Calls `RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, sanitizedMsg)` (never embedding secrets).
       - Returns `*APIError{StatusCode: ..., OAuthError: ..., Message: ..., Sentinel: ErrOAuthInvalidGrant}`.
     - On success:
       - Updates `AccessToken`, `TokenType` (default `"Bearer"`), `Expiry` (`now.Add(time.Duration(expiresIn) * time.Second)` if `expiresIn > 0`), `Scope` (if non-empty), and preserves existing `RefreshToken` if Google omitted a rotated `refresh_token`.
       - Encodes via `EncodeOAuthToken` and persists via `TokenStore.UpsertChannelOAuthToken(ctx, channelID, encoded, expiryPtr)`.

3. **Error Classification (`classifyGoogleAPIError`):**
   - Parses YouTube Data API v3 JSON error body:
     ```json
     {"error":{"code":403,"message":"...","errors":[{"domain":"...","reason":"...","message":"..."}]}}
     ```
     and also checks OAuth-style `{"error":"invalid_grant","error_description":"..."}`.
   - Classification rules:
     - HTTP `403` with reason in `{"quotaExceeded", "dailyLimitExceeded", "dailyLimitExceededUnreg", "userRateLimitExceeded", "rateLimitExceeded"}` (or message containing `"quotaExceeded"`): returns `*APIError` with `Sentinel: ErrQuotaExceeded`.
     - HTTP `403` with any other reason: returns `*APIError` with `Sentinel: ErrForbidden`.
     - HTTP `400` or `401` with OAuth `invalid_grant`: returns `*APIError` with `Sentinel: ErrOAuthInvalidGrant`.
     - HTTP `404` or `410`: returns `*APIError` with `Sentinel: ErrUploadSessionExpired` (inside resumable session PUTs) or `ErrAPIRequest`.
     - Other non-2xx: returns `*APIError` with `Sentinel: ErrAPIRequest`.

4. **`UploadShort(ctx context.Context, req UploadRequest) (*UploadResult, error)`:**
   - Validates inputs:
     - `req.ChannelID > 0`, `req.Video != nil`, `req.VideoSize > 0`.
     - Normalizes `Title` via `NormalizeShortsTitle`, `Description` via `NormalizeShortsDescription`, `Tags` via `NormalizeShortsTags`.
     - Defaults `CategoryID` (`"27"`), `DefaultLanguage` (`"en"`), `DefaultAudioLanguage` (`"en"`), `PrivacyStatus` (`"private"`), `VideoContentType` (`"video/mp4"`).
     - Validates `PrivacyStatus` in `{"private", "unlisted", "public"}`; if `req.PublishAt != nil`, `PrivacyStatus` MUST be `"private"` (else `ErrInvalidInput`).
     - `ContainsSyntheticMedia`: if `req.ContainsSyntheticMedia != nil` uses `*req.ContainsSyntheticMedia`; else defaults to `true`.
     - If `req.Thumbnail != nil`: defaults `ThumbnailContentType` to `"image/png"`, validates `image/png` or `image/jpeg`, reads up to `MaxThumbnailBytes + 1` bytes and returns `ErrThumbnailTooLarge` if exceeded (before touching quota or HTTP).
   - Quota pre-check (if `u.quota != nil`):
     - `cost := u.quota.CostForUpload(len(thumbBytes) > 0)` (otherwise `UploadCost(len(thumbBytes) > 0)`).
     - Calls `u.quota.CanConsume(ctx, cost)`; if `!ok`, returns `nil, ErrQuotaExceeded`.
   - Obtains valid access token via `u.ensureAccessToken(ctx, req.ChannelID, false)` (failures like `ErrOAuthInvalidGrant` return before reserving quota).
   - Reserves quota atomically (if `u.quota != nil`): `u.quota.Reserve(ctx, cost, 1)`.
   - Marshals `videos.insert` JSON body with explicit boolean fields (NO `omitempty` on `selfDeclaredMadeForKids` or `containsSyntheticMedia`):
     ```json
     {
       "snippet": {
         "title": "...",
         "description": "...",
         "tags": ["..."],
         "categoryId": "27",
         "defaultLanguage": "en",
         "defaultAudioLanguage": "en"
       },
       "status": {
         "privacyStatus": "private",
         "publishAt": "2026-12-07T15:00:00Z",
         "selfDeclaredMadeForKids": false,
         "containsSyntheticMedia": true
       }
     }
     ```
     (`publishAt` omitted only when `req.PublishAt == nil`; formatted in UTC `"2006-01-02T15:04:05Z"`).
   - Initiates resumable upload: `POST <UploadBaseURL>/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status` with `Authorization: Bearer <token>`, `Content-Type: application/json; charset=UTF-8`, `X-Upload-Content-Type`, `X-Upload-Content-Length`.
     - On `401`: executes ONE forced refresh (`ensureAccessToken(ctx, req.ChannelID, true)`) and retries initiation once; if still `401`, calls `RecordChannelOAuthError(ctx, req.ChannelID, db.OAuthStatusExpired, ...)` and returns `ErrOAuthInvalidGrant`.
     - On `403 quotaExceeded`: calls `u.quota.RecordExternalQuotaExhaustion(ctx)` (if non-nil) and returns `*APIError` wrapping `ErrQuotaExceeded` (NEVER marks `YT_OAUTH_EXPIRED`).
     - Resolves `Location` header (supporting relative or absolute URLs); missing `Location` returns `ErrAPIRequest`.
   - Uploads video chunks (`PUT <sessionURI>`):
     - Seeks `req.Video` to `0` (`io.SeekStart`).
     - Loops `offset < req.VideoSize`, reading `chunkLen := min(int64(u.chunkSize), req.VideoSize - offset)` into buffer, sending `PUT <sessionURI>` with `Authorization: Bearer <token>`, `Content-Type`, and `Content-Range: bytes <offset>-<offset+chunkLen-1>/<VideoSize>`.
     - `308 Resume Incomplete`: inspects `Range` header (`bytes=0-<lastByte>`); if present sets `nextOffset = lastByte + 1` (validated in `(offset, VideoSize]`), else `nextOffset = offset + chunkLen`; invokes `req.OnProgress(nextOffset, req.VideoSize)` if non-nil.
     - `200` / `201`: parses `{"id": "..."}`, verifies non-empty `id`, invokes `req.OnProgress(req.VideoSize, req.VideoSize)`, finishes video upload.
     - `5xx` or transient transport error: retries up to `u.maxRetries` with exponential backoff via `u.sleep`, probing the resumable session first via `PUT <sessionURI>` with `Content-Range: bytes */<VideoSize>` and empty body to determine committed byte offset (`308` -> seek to `lastByte + 1`, or `0` if no `Range` header; `200`/`201` -> parse `videoID` and finish).
     - `403 quotaExceeded`: calls `u.quota.RecordExternalQuotaExhaustion(ctx)` and returns `ErrQuotaExceeded`.
     - `404` / `410`: returns `ErrUploadSessionExpired`.
   - Applies optional thumbnail (if `len(thumbBytes) > 0`):
     - Calls `u.setThumbnailBytes(ctx, req.ChannelID, videoID, thumbBytes, thumbContentType, token)` (retried once on `401` with forced refresh, plus transient `5xx`).
     - If thumbnail fails, returns `&result` (with `VideoID` populated and `ThumbnailApplied: false`) alongside the error so callers keep the uploaded `VideoID`.
   - Returns `&result, nil`.

5. **`SetThumbnail(ctx context.Context, channelID int64, videoID string, thumbnail io.Reader, contentType string) error`:**
   - Validates `channelID > 0`, non-empty `videoID`, `thumbnail != nil`, `contentType` (`image/png` or `image/jpeg`, defaulting blank to `image/png`), and size `<= MaxThumbnailBytes` (`ErrThumbnailTooLarge`).
   - Obtains token, sends `POST <UploadBaseURL>/upload/youtube/v3/thumbnails/set?uploadType=media&videoId=<videoID>`, handles `401` forced refresh retry, `403 quotaExceeded` ledger saturation, and `5xx` retry.

6. **`VerifyChannel(ctx context.Context, channelID int64) (*ChannelVerification, error)`:**
   - Validates `channelID > 0`.
   - If `u.quota != nil`, checks `CanConsume(ctx, ChannelProbeQuotaCost)` and reserves `Reserve(ctx, ChannelProbeQuotaCost, 0)` after obtaining token.
   - Executes `GET <APIBaseURL>/youtube/v3/channels?part=id,snippet&mine=true` with `Authorization: Bearer <token>`.
   - Handles `401` single forced-refresh retry (marking `db.OAuthStatusExpired` if retry still fails `401`), `403 quotaExceeded`, and parses `items[0].id` + `items[0].snippet.title`.

---

## 4. `internal/youtube/uploader_test.go` Specification

Comprehensive deterministic test suite covering:
1. Compile-time assertions (`*db.Store` satisfies `QuotaLedgerStore` and `TokenStore`).
2. `QuotaGuard` & PT midnight / DST helpers:
   - UTC to `America/Los_Angeles` calendar rollover (`2026-12-07T02:00:00Z` -> `2026-12-06`).
   - DST spring-forward (`2026-03-08`, 23h) and fall-back (`2026-11-01`, 25h) `NextMidnightPT`, `NextDispatcherWindowPT` (`00:05 PT`), `TimeUntilResetPT`.
   - 10,000-unit ledger guard: 6 * 1,650 = 9,900 allowed, 7th rejected with both `errors.Is(err, ErrQuotaExceeded)` and `errors.Is(err, db.ErrQuotaExceeded)`, boundary equality (`8350 + 1650 == 10000`), and `RecordExternalQuotaExhaustion`.
3. Metadata normalization & AI disclosure JSON contract (`#Shorts` title/description/tags, rune truncation, `containsSyntheticMedia: true` default and `false` override, `selfDeclaredMadeForKids: false`, `publishAt` UTC ISO-8601 + private enforcement).
4. Multi-chunk resumable upload (`308` progression, `Content-Range` verification, byte reassembly, `OnProgress` heartbeat, `503` recovery via `Content-Range: bytes */<size>` probe + `Seek`, `404`/`410` `ErrUploadSessionExpired`, `thumbnails.set`, partial success returning `VideoID` on thumbnail failure, `> 2 MiB` `ErrThumbnailTooLarge`).
5. Multi-channel OAuth2 token refresh & error classification:
   - Independent Channel A vs Channel B tokens; Channel A refresh preserves rotated or existing `refresh_token` and persists ciphertext payload via `UpsertChannelOAuthToken`.
   - `401` triggers one forced refresh + retry and succeeds; double `401` marks `db.OAuthStatusExpired` and returns `ErrOAuthInvalidGrant`.
   - `400 {"error":"invalid_grant"}` classifies as `ErrOAuthInvalidGrant` (NOT `ErrQuotaExceeded`), marks `db.OAuthStatusExpired`, consumes 0 quota units.
   - `403 {"error":{"errors":[{"reason":"quotaExceeded"}]}}` classifies as `ErrQuotaExceeded` (NOT `ErrOAuthInvalidGrant`), saturates local quota ledger, leaves channel OAuth status untouched.
   - `403` non-quota classifies as `ErrForbidden`.
   - `VerifyChannel` 1-unit probe (`channels.list?mine=true`) success and failure modes.
   - `ParseOAuthClientConfig` (`installed`, `web`, flat) and `DecodeOAuthToken` (`access_token`, Python `token`, naive/RFC3339 expiry).
6. Secret hygiene (`AccessToken`, `RefreshToken`, `ClientSecret` absent from `json.Marshal`, `String()`, errors, and `RecordChannelOAuthError`) and race safety (`go test -race` across concurrent multi-channel uploads and concurrent same-channel refreshes).
