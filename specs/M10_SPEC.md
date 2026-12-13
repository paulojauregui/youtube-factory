# Milestone M10 Specification: Pexels/Pixabay B-Roll & Curated Music Pool

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M10`
**Branch:** `agy-wt/M10`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/broll/client.go`
- `internal/broll/music.go`
- `internal/broll/client_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/broll && go vet ./internal/broll/... && go test -v -race ./internal/broll/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package broll` under `internal/broll/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`. Use Go standard library packages (`bytes`, `context`, `crypto/sha256`, `encoding/binary`, `encoding/json`, `errors`, `fmt`, `io`, `net`, `net/http`, `net/url`, `os`, `path/filepath`, `reflect`, `sort`, `strconv`, `strings`, `sync`, `time`) plus `github.com/paulojauregui/youtube-factory/internal/config` and `github.com/paulojauregui/youtube-factory/internal/s3store`.
3. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and in-package fakes.
4. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
5. **Zero Emojis:** Prohibited in all source code, comments, error messages, tests, and specifications.
6. **Secret Hygiene:**
   - `PexelsAPIKey` and `PixabayAPIKey` are stored only in unexported fields on `Client` and MUST NEVER appear in error messages, `String()` output, or S3 object metadata.
   - Because Pixabay sends its API key via query string (`?key=<PIXABAY_API_KEY>`), ALL HTTP transport errors, URL parse errors, and status errors involving Pixabay or download URLs MUST strip query strings and userinfo using a `redactURL` helper so the API key can NEVER leak even via `*url.Error`.
7. **Concurrency Safety:** Both `*Client` and `*MusicSelector` must be safe for concurrent use across goroutines (verified under `go test -race`).

---

## 2. `internal/broll/client.go` Specification

### 2.1 Constants & Provider Type
```go
const (
	DefaultPexelsBaseURL          = "https://api.pexels.com"
	DefaultPixabayBaseURL         = "https://pixabay.com"
	DefaultMaxCandidatesPerScene  = 3
	DefaultMaxClipBytes     int64 = 100 << 20 // 100 MiB safety cap per clip
	DefaultMaxRetries             = 2
	DefaultMaxRetryWait           = 5 * time.Second

	OrientationPortrait  = "portrait"
	OrientationLandscape = "landscape"
	OrientationSquare    = "square"

	ContentTypeMP4 = "video/mp4"
)

type Provider string

const (
	ProviderPexels  Provider = "pexels"
	ProviderPixabay Provider = "pixabay"
)
```

### 2.2 Sentinel Errors
Callers MUST classify failures using `errors.Is`:
```go
var (
	ErrInvalidInput        = errors.New("broll: invalid input")
	ErrRateLimited         = errors.New("broll: provider rate limit exceeded")
	ErrNoCandidates        = errors.New("broll: no stock video candidates found")
	ErrClipTooLarge        = errors.New("broll: stock clip exceeds maximum byte limit")
	ErrProviderUnavailable = errors.New("broll: stock provider request failed")
)
```

### 2.3 Consumer-Defined S3 Interface
Natively satisfied by `*s3store.Client` (include compile-time check `var _ ObjectStore = (*s3store.Client)(nil)` in tests):
```go
type ObjectStore interface {
	PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*s3store.PutResult, error)
	HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error)
}
```

### 2.4 Core Data Types
```go
type VideoCandidate struct {
	Provider    Provider `json:"provider"`
	ExternalID  string   `json:"external_id"`
	DownloadURL string   `json:"download_url"`
	PageURL     string   `json:"page_url"`
	Width       int      `json:"width"`
	Height      int      `json:"height"`
	DurationSec int      `json:"duration_sec"`
	FileType    string   `json:"file_type"`
	Portrait    bool     `json:"portrait"`
}

type StoredCandidate struct {
	SceneNumber    int      `json:"scene_number"`
	CandidateIndex int      `json:"candidate_index"`
	S3Key          string   `json:"s3_key"`
	SHA256         string   `json:"sha256"`
	SizeBytes      int64    `json:"size_bytes"`
	Provider       Provider `json:"provider"`
	ExternalID     string   `json:"external_id"`
	Width          int      `json:"width"`
	Height         int      `json:"height"`
	DurationSec    int      `json:"duration_sec"`
	Portrait       bool     `json:"portrait"`
	ReusedExisting bool     `json:"reused_existing"`
}

type SceneFetchRequest struct {
	WorkflowID   string
	SceneNumber  int
	Query        string
	Count        int
	Orientation  string
	MinDuration  int
	SkipExisting bool
}

type RateLimitState struct {
	Limit     int
	Remaining int
	ResetAt   time.Time
}
```
- `SceneFetchRequest.Count`: `0` defaults to `DefaultMaxCandidatesPerScene` (`3`); `< 0` or `> DefaultMaxCandidatesPerScene` is rejected with `ErrInvalidInput`.
- `SceneFetchRequest.Orientation`: `""` defaults to `OrientationPortrait`.

### 2.5 Functional Options (`ClientOption`)
```go
type ClientOption func(*clientOptions)
```
- `WithHTTPClient(hc *http.Client) ClientOption`: overrides the default `*http.Client` when `hc != nil`.
- `WithPexelsBaseURL(rawURL string) ClientOption`: sets the Pexels base URL (validated in `NewClient`).
- `WithPixabayBaseURL(rawURL string) ClientOption`: sets the Pixabay base URL (validated in `NewClient`).
- `WithMaxClipBytes(n int64) ClientOption`: overrides `DefaultMaxClipBytes` when `n > 0`.
- `WithMaxRetries(n int) ClientOption`: overrides `DefaultMaxRetries` when `n >= 0`.
- `WithMaxRetryWait(d time.Duration) ClientOption`: overrides `DefaultMaxRetryWait` when `d > 0`.
- `WithSleepFunc(fn func(ctx context.Context, d time.Duration) error) ClientOption`: overrides the retry sleep function when `fn != nil` (default uses a context-aware `time.NewTimer`).
- `WithNowFunc(fn func() time.Time) ClientOption`: overrides the clock function when `fn != nil` (default `time.Now`).

### 2.6 Constructor & Methods on `*Client`

#### `NewClient(cfg config.BRollConfig, opts ...ClientOption) (*Client, error)`
- Trims `cfg.PexelsAPIKey` and `cfg.PixabayAPIKey`; requires at least one to be non-empty (returns error wrapping `ErrInvalidInput` if both are blank; never echoes keys).
- Validates both Pexels and Pixabay base URLs (`http` or `https` scheme with non-empty host; trims trailing `/`; returns `ErrInvalidInput` on malformed URL).
- Default `*http.Client`: uses a `*http.Transport` with `DialContext` timeout `10s`, `TLSHandshakeTimeout: 10s`, `ResponseHeaderTimeout: 20s`, `IdleConnTimeout: 60s`, and `Timeout: 60 * time.Second`.
- Initializes `sync.RWMutex`-protected `rateLimits map[Provider]RateLimitState`.

#### `(c *Client) RateLimit(provider Provider) (RateLimitState, bool)`
- Thread-safe read returning the last observed `RateLimitState` for `provider` (`false` if none recorded yet).

#### `(c *Client) SearchCandidates(ctx context.Context, query, orientation string, count int) ([]VideoCandidate, error)`
- Validates `ctx != nil`, `strings.TrimSpace(query) != ""`, `count >= 1`, and `orientation` in `{"", "portrait", "landscape", "square"}` (blank defaults to `OrientationPortrait`); returns `ErrInvalidInput` on violation.
- **Tier 1 (Pexels):** If `pexelsKey != ""`:
  - `GET <pexelsBaseURL>/videos/search?query=<q>&orientation=<orientation>&size=medium&per_page=<clamp(count*2, 1, 80)>`
  - Sets header `Authorization: <pexelsKey>`.
  - Parses `X-Ratelimit-Limit`, `X-Ratelimit-Remaining`, `X-Ratelimit-Reset` (Unix epoch seconds -> `time.Unix(sec, 0).UTC()`) and stores under `c.rateLimits[ProviderPexels]`.
  - Handles HTTP `429` and transient `502`/`503`/`504`:
    - Parses `Retry-After` (delta seconds or RFC1123/HTTP-date relative to `c.nowFn()`).
    - If HTTP `429` and `Retry-After > c.maxRetryWait`, do NOT sleep or retry; immediately record rate-limit failure (`ErrRateLimited`) and fall over to Pixabay.
    - Otherwise retry up to `c.maxRetries` times with wait `min(max(retryAfter, baseBackoff), c.maxRetryWait)` where `baseBackoff = 100ms * 2^attempt` via `c.sleepFn(ctx, wait)`. Respect `ctx` cancellation immediately.
  - Selects the best `video/mp4` entry from `video_files` for each video:
    - Filter `strings.EqualFold(f.FileType, "video/mp4")` and non-empty `f.Link`.
    - Deterministic preference order:
      1. Matches requested orientation (`height > width` for portrait, `width > height` for landscape, `width == height` for square).
      2. Full HD preference (`height >= 1920` for portrait, `width >= 1920` for landscape, `width >= 1080` for square).
      3. Closest Manhattan distance to target dimensions (`1080x1920` for portrait, `1920x1080` for landscape, `1080x1080` for square): `abs(w-targetW) + abs(h-targetH)`.
      4. Tie-breaker: larger `height`, then lower `id`.
- **Tier 2 (Pixabay Fallback):** If `len(collected) < count && pixabayKey != ""`:
  - `GET <pixabayBaseURL>/api/videos/?key=<pixabayKey>&q=<q>&per_page=<clamp(needed*2, 3, 200)>&min_height=1080`
  - Parses `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` (seconds remaining -> `c.nowFn().Add(time.Duration(sec)*time.Second)`) and stores under `c.rateLimits[ProviderPixabay]`.
  - Same HTTP `429` / `502`/`503`/`504` retry and `Retry-After` cap handling.
  - Sanitizes ALL errors to strip query parameters and userinfo (`?key=...` MUST NEVER leak).
  - Selects best non-empty URL variant from `hit.Videos` (`large`, `medium`, `small`, `tiny`): prefers portrait (`height > width`) when `orientation == OrientationPortrait`, then Full HD (`height >= 1080`), then `large` -> `medium` -> `small` -> `tiny`.
- Deduplicates candidates by `(Provider, ExternalID)` preserving order.
- Fallback error semantics:
  - If `len(collected) > 0`: return `collected[:min(len(collected), count)], nil` (fallback succeeded even if one provider hit 429 or 5xx).
  - If `len(collected) == 0`: if all attempted providers hit rate limits return error wrapping `ErrRateLimited`; if a provider failed return error wrapping `ErrProviderUnavailable` (or `ErrRateLimited` if rate-limited); if providers succeeded with 0 results return `ErrNoCandidates`.

#### `(c *Client) DownloadClip(ctx context.Context, downloadURL string) ([]byte, string, error)`
- Validates `ctx != nil` and `downloadURL` (`http` or `https` with non-empty host), returning `ErrInvalidInput` otherwise.
- Performs HTTP `GET` with `ctx` (redacting query string and userinfo in any returned error).
- Maps HTTP `429` -> `ErrRateLimited`, other non-2xx status -> `ErrProviderUnavailable`.
- Reads at most `c.maxClipBytes + 1` bytes via `io.LimitReader`; if `int64(len(data)) > c.maxClipBytes` returns `ErrClipTooLarge`; if `len(data) == 0` returns `ErrProviderUnavailable`.
- Defaults blank `Content-Type` header to `ContentTypeMP4`.

#### `(c *Client) FetchSceneCandidates(ctx context.Context, store ObjectStore, req SceneFetchRequest) ([]StoredCandidate, error)`
- Validates `ctx != nil`, non-nil `store` (including typed-nil interface check via `reflect`), valid `req.WorkflowID`, `req.SceneNumber >= 1`, trimmed `req.Query != ""`, `req.Count` in `[0, DefaultMaxCandidatesPerScene]` (`0` defaults to `DefaultMaxCandidatesPerScene`), `req.MinDuration >= 0`, and valid `req.Orientation` (`""` defaults to `OrientationPortrait`).
- Pre-builds and validates S3 keys for slots `1..count` via `s3store.StockCandidateKey(req.WorkflowID, req.SceneNumber, slot)` (`runs/<workflow_id>/stock_candidates/scene_<02d>_<slot>.mp4`).
- If `req.SkipExisting`: calls `store.HeadObject(ctx, key)` per slot; when `err == nil && meta.Size > 0`, records slot as `StoredCandidate{SceneNumber: req.SceneNumber, CandidateIndex: slot, S3Key: key, SHA256: meta.SHA256, SizeBytes: meta.Size, Provider: Provider(meta.Metadata["provider"]), ExternalID: meta.Metadata["external_id"], ReusedExisting: true}`. Treats `errors.Is(err, s3store.ErrNotFound)` as missing; propagates any other `HeadObject` error.
- If any slots remain unfilled, calls `c.SearchCandidates(ctx, req.Query, orientation, len(missingSlots)+2)` (oversampling by 2 so a failed download or short clip under `MinDuration` still fills all slots).
- Filters out candidates where `req.MinDuration > 0 && cand.DurationSec > 0 && cand.DurationSec < req.MinDuration`.
- For each remaining slot, downloads clip bytes via `c.DownloadClip` and uploads via `store.PutObject(ctx, key, bytes.NewReader(data), ContentTypeMP4, metadata)` where `metadata` contains lowercase keys `"provider"`, `"external_id"`, `"width"`, `"height"`, `"duration_sec"`, `"portrait"`.
- If a clip download fails (`ErrClipTooLarge` or HTTP/transport error), records the error and continues to the next candidate; if `store.PutObject` fails, returns that error immediately.
- Returns stored candidates sorted by `CandidateIndex` ascending. If 0 candidates were stored/reused, returns the underlying error (or `ErrNoCandidates`).

---

## 3. `internal/broll/music.go` Specification

### 3.1 Constants, Licenses & Sentinel Errors
```go
const (
	DefaultArchiveBaseURL = "https://archive.org"
)

type MusicLicense string

const (
	LicenseYTALNoAttribution  MusicLicense = "ytal_no_attribution"
	LicenseCC0                MusicLicense = "cc0_1_0"
	LicensePixabayNoContentID MusicLicense = "pixabay_no_content_id"
)

var (
	ErrUnknownNiche  = errors.New("broll: unknown niche or music genre")
	ErrUnsafeLicense = errors.New("broll: music track license is not commercial-safe CC0/YTAL")
	ErrNoMusicTracks = errors.New("broll: no commercial-safe music tracks available for genre")
)
```
- `IsCommercialSafeLicense(license MusicLicense) bool`: returns `true` ONLY for `LicenseYTALNoAttribution`, `LicenseCC0`, and `LicensePixabayNoContentID`.

### 3.2 Genre & Ducking Profiles
```go
type DuckingProfile struct {
	PreDuckGainDB float64 `json:"pre_duck_gain_db"`
	Threshold     float64 `json:"threshold"`
	Ratio         float64 `json:"ratio"`
	AttackMS      int     `json:"attack_ms"`
	ReleaseMS     int     `json:"release_ms"`
}

type GenreProfile struct {
	Genre           string         `json:"genre"`
	Niche           string         `json:"niche"`
	DisplayName     string         `json:"display_name"`
	MinBPM          int            `json:"min_bpm"`
	MaxBPM          int            `json:"max_bpm"`
	Ducking         DuckingProfile `json:"ducking"`
	ArchiveKeywords []string       `json:"archive_keywords"`
}
```
- `(d DuckingProfile) SidechainFilter() string`: returns canonical FFmpeg `sidechaincompress=threshold=<g>:ratio=<g>:attack=<d>:release=<d>` (e.g., `sidechaincompress=threshold=0.015:ratio=6:attack=15:release=400`).
- `(d DuckingProfile) VolumeFilter() string`: returns canonical FFmpeg `volume=<g>dB` (e.g., `volume=-18dB`).

Canonical 7-channel mapping (1:1 with `config/channels.yaml` and `RESEARCH_REPORT.md` Task 12.2):

| Niche (`channels.yaml`) | Genre (`channels.yaml`) | BPM Range | PreDuckGainDB | Sidechain (`threshold / ratio / attack / release`) |
| :--- | :--- | :--- | :--- | :--- |
| `history` | `orchestral_tension` | `70..90` | `-18` | `0.015 / 6 / 15 / 400` |
| `tech-news` | `synth_minimal` | `105..120` | `-18` | `0.015 / 6 / 10 / 300` |
| `stock-market` | `corporate_pulse` | `95..115` | `-19` | `0.015 / 6 / 12 / 320` |
| `celebrity` | `upbeat_pop_beat` | `110..125` | `-18` | `0.015 / 5 / 10 / 250` |
| `politics-laws` | `newsroom_underscore` | `75..90` | `-20` | `0.012 / 7 / 15 / 450` |
| `science` | `ambient_sci_synth` | `85..105` | `-18` | `0.015 / 6 / 15 / 350` |
| `true-crime` | `dark_drone_suspense` | `65..80` | `-19` | `0.012 / 7 / 15 / 500` |

Exported profile lookup functions (all returning defensive copies of `ArchiveKeywords`):
- `ProfileForNiche(niche string) (GenreProfile, bool)`: case-insensitive, trims spaces, normalizes `_` to `-` so both `tech_news` and `tech-news` resolve.
- `ProfileForGenre(genre string) (GenreProfile, bool)`: case-insensitive, trims spaces, normalizes `-` to `_`.
- `AllGenreProfiles() []GenreProfile`: returns a fresh defensive copy sorted by `Niche`.

### 3.3 Curated Pool & Selector
```go
type MusicTrack struct {
	ID            string       `json:"id"`
	Title         string       `json:"title"`
	Genre         string       `json:"genre"`
	Niche         string       `json:"niche"`
	License       MusicLicense `json:"license"`
	Source        string       `json:"source"`
	FilePath      string       `json:"file_path,omitempty"`
	S3Key         string       `json:"s3_key,omitempty"`
	DownloadURL   string       `json:"download_url,omitempty"`
	BPM           int          `json:"bpm,omitempty"`
	DurationSec   int          `json:"duration_sec,omitempty"`
	ContentIDFree bool         `json:"content_id_free"`
}

type MusicSelection struct {
	Track   MusicTrack   `json:"track"`
	Profile GenreProfile `json:"profile"`
}
```
Options (`MusicOption`):
- `WithMusicHTTPClient(hc *http.Client) MusicOption` (ignores nil)
- `WithArchiveBaseURL(rawURL string) MusicOption` (stored and validated in `NewMusicSelector` / `LoadMusicPoolFromDir`)

Constructors and methods:
- `NewMusicSelector(tracks []MusicTrack, opts ...MusicOption) (*MusicSelector, error)`:
  - Validates `archiveBaseURL` (`http`/`https` with non-empty host).
  - Validates every track:
    - Non-empty trimmed `ID`.
    - `Genre` or `Niche` resolves via `ProfileForGenre` / `ProfileForNiche` (canonicalized to `profile.Genre` and `profile.Niche`); returns `ErrUnknownNiche` otherwise.
    - At least one non-empty locator (`FilePath`, `S3Key`, or `DownloadURL`); returns `ErrInvalidInput` otherwise.
    - `track.ContentIDFree == true` AND `IsCommercialSafeLicense(track.License)`; returns `ErrUnsafeLicense` otherwise.
    - Rejects duplicate `ID` within the same genre (`ErrInvalidInput`).
  - Sorts tracks per genre by `ID` ascending for deterministic selection.
- `LoadMusicPoolFromDir(rootDir string, opts ...MusicOption) (*MusicSelector, error)`:
  - Validates `rootDir` exists and is a directory (`ErrInvalidInput` otherwise).
  - If `<rootDir>/catalog.json` exists: strictly decodes `[]MusicTrack` with `json.NewDecoder` + `DisallowUnknownFields()`, resolves relative `FilePath` against `rootDir` while rejecting any path traversal escaping `rootDir` (`ErrInvalidInput`), verifies `FilePath` exists as a regular file when non-empty, and delegates to `NewMusicSelector` (which enforces `ErrUnsafeLicense` on unsafe tracks).
  - Otherwise scans immediate subdirectories of `rootDir`: any directory whose name resolves via `ProfileForNiche` or `ProfileForGenre` has its audio files (`.mp3`, `.wav`, `.flac`, `.ogg`, `.m4a`, case-insensitive) loaded as curated `LicenseYTALNoAttribution` (`Source: "ytal"`, `ContentIDFree: true`) tracks with deterministic ID `<genre>/<filename>`.
- `(s *MusicSelector) SelectForNiche(niche, seed string) (MusicSelection, error)`:
  - Resolves profile via `ProfileForNiche(niche)` then fallback `ProfileForGenre(niche)`; returns `ErrUnknownNiche` if unknown.
  - Looks up genre bucket; returns `ErrNoMusicTracks` if empty.
  - Computes `sum := sha256.Sum256([]byte(profile.Genre + ":" + seed))` and selects `idx := binary.BigEndian.Uint64(sum[:8]) % uint64(len(tracks))`.
  - Returns `MusicSelection{Track: chosen, Profile: profile}`.
- `(s *MusicSelector) SelectForChannel(ch config.ChannelConfig, seed string) (MusicSelection, error)`:
  - Prefers `ch.MusicGenre` if non-empty after trim, else `ch.Niche`; delegates to `SelectForNiche`.
- `(s *MusicSelector) TracksForGenre(genre string) []MusicTrack`:
  - Returns a fresh defensive copy of tracks for the normalized genre (nil/empty slice if none).
- `(s *MusicSelector) DiscoverArchiveCC0(ctx context.Context, niche string, limit int) ([]MusicTrack, error)`:
  - Validates `ctx != nil`, `profile` via `ProfileForNiche`/`ProfileForGenre` (`ErrUnknownNiche`), and `limit >= 1` (`ErrInvalidInput`).
  - Calls `GET <archiveBaseURL>/advancedsearch.php` with `q=collection:freemusicarchive AND licenseurl:*publicdomain* AND (<keywords>)`, `fl[]=identifier`, `fl[]=title`, `fl[]=licenseurl`, `rows=<limit*2>`, `output=json`.
  - Strictly filters returned docs: accepts ONLY docs where `licenseurl` (case-insensitive) contains `creativecommons.org/publicdomain/zero/1.0` or `creativecommons.org/publicdomain/mark/1.0` AND `identifier` is non-empty with no `/`, `\`, or `..`. Rejects `cc-by`, `cc-by-nc`, or missing `licenseurl`.
  - Emits up to `limit` `MusicTrack` items with `License: LicenseCC0`, `Source: "internet_archive"`, `ContentIDFree: true`, `DownloadURL: <archiveBaseURL>/download/<identifier>/<identifier>.mp3`, `Genre: profile.Genre`, `Niche: profile.Niche`.

---

## 4. Unit & Integration Tests (`internal/broll/client_test.go`)

Must cover all of the following using pure Go `testing`, `net/http/httptest`, and in-package fakes:
1. Compile-time interface check: `var _ ObjectStore = (*s3store.Client)(nil)`.
2. `NewClient` validation: both keys missing -> `ErrInvalidInput`; Pexels-only or Pixabay-only accepted; invalid base URL rejected; secret non-leakage check across all errors.
3. Pexels happy path (`httptest.Server`): verifies `Authorization` header, `orientation=portrait`, `size=medium`, `per_page`, parses `X-Ratelimit-*` into `RateLimit(ProviderPexels)`, prefers `1080x1920` portrait MP4 over `720x1280`, `2160x3840`, landscape `1920x1080`, and non-MP4 entries.
4. Pexels -> Pixabay fallback when Pexels returns `< count` clips (e.g., 1 Pexels + 2 Pixabay = 3 candidates), verifying deduplication and Pixabay `min_height=1080` + `large`/`medium` variant selection.
5. Rate-limit handling:
   - Pexels HTTP `429` with short `Retry-After: 1` retries via injected `WithSleepFunc` and succeeds on retry.
   - Pexels HTTP `429` with large `Retry-After: 3600` (> `maxRetryWait`) does NOT sleep and immediately fails over to Pixabay.
   - Both Pexels and Pixabay returning HTTP `429` yields `errors.Is(err, ErrRateLimited)`.
   - Pixabay transport/HTTP error redacts `?key=<secret>` from error text (`!strings.Contains(err.Error(), testPixabayKey)`).
6. `DownloadClip`: nominal MP4 download, `ErrClipTooLarge` when payload exceeds `WithMaxClipBytes`, empty body -> `ErrProviderUnavailable`, HTTP `429` -> `ErrRateLimited`.
7. `FetchSceneCandidates` with in-package `fakeObjectStore`:
   - Downloads 3 clips and uploads to `runs/<wf>/stock_candidates/scene_01_{1,2,3}.mp4` via `s3store.StockCandidateKey` with `video/mp4` content-type and provider metadata.
   - `SkipExisting: true` reuses existing S3 slot via `HeadObject` and fetches only missing slots.
   - `MinDuration` skips clips shorter than threshold and picks longer candidates.
   - Oversized/failing clip download gracefully skips to next candidate and still fills all 3 slots.
   - Invalid inputs (`Count > 3`, `SceneNumber <= 0`, nil store, typed-nil store, empty query) return `ErrInvalidInput`.
8. Music niche-to-genre mapping:
   - Loads real `../../config/channels.yaml` via `config.LoadChannels` and asserts EVERY channel's `Niche` and `MusicGenre` resolves via `ProfileForNiche`, `ProfileForGenre`, and `SelectForChannel`.
   - Verifies exact BPM, `PreDuckGainDB`, `SidechainFilter()`, and `VolumeFilter()` for all 7 niches.
   - Verifies alias normalization (`tech_news` -> `tech-news`, `POLITICS_LAWS` -> `politics-laws`).
9. Curated music pool & license safety:
   - `NewMusicSelector` rejects `cc-by`, `cc-by-nc`, unknown license, and `ContentIDFree: false` with `ErrUnsafeLicense`.
   - `LoadMusicPoolFromDir` works with both directory-based (`t.TempDir()/history/track1.mp3`) and `catalog.json` manifests, and rejects `catalog.json` path traversal (`../secret.mp3`) and unsafe licenses.
   - `SelectForNiche` is deterministic for the same seed (`workflowID`), distributes across multiple tracks for different seeds, and returns `ErrUnknownNiche` / `ErrNoMusicTracks` appropriately.
10. `DiscoverArchiveCC0` with `httptest.Server`: accepts `creativecommons.org/publicdomain/zero/1.0/` and `publicdomain/mark/1.0/`, strictly filters out `by-nc/4.0/` and `by/3.0/` and traversal identifiers.
11. Concurrency `-race` test: concurrent `SearchCandidates`, `RateLimit`, and `SelectForNiche` calls across goroutines.
