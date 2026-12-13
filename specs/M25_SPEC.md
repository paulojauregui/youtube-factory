# Milestone M25 Specification: Short Inspector, HTTP 206 S3 Range Proxy & Safe-Zone SVG Mask

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M25`
**Branch:** `agy-wt/M25`
**Primary Owner:** `@spark-coder` + `@ux-architect`
**Target Files:**
- Slice 1: `internal/web/range_proxy.go`, `internal/web/range_proxy_test.go`
- Slice 2: `internal/web/detail_viewmodel.go`, `internal/web/detail_viewmodel_test.go`
- Slice 3: `internal/web/templates/detail.html`, `internal/web/handlers_detail.go`, `internal/web/handlers_detail_test.go`

**Exit-Criteria Verification Command:**
```bash
test -z "$(gofmt -l internal/web)" && go test -v -race -run "TestRangeProxy|TestDetailViewModel|TestDetailHandler" ./internal/web/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package web` under `internal/web/`.
2. **Module & Dependencies:** `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`.
3. **Strictly Untouched Files:** Do NOT modify `go.mod`, `go.sum`, `internal/web/assets.go`, `internal/web/assets_test.go`, `internal/web/templates/base.html`, `internal/web/templates_base_test.go`, `internal/web/static/css/tokens.css`, `internal/web/static/css/components.css`, `internal/web/handlers_queue.go`, `internal/web/queue_clock.go`, `internal/web/queue_filters.go`, `internal/web/templates/queue.html`, or `internal/web/handlers_queue_test.go`.
4. **Responsibility-Based Modularity (LOC Budgets):**
   - Source Go files (`range_proxy.go`, `detail_viewmodel.go`, `handlers_detail.go`): `150-350` LOC target, `450` LOC hard ceiling.
   - Test Go files (`range_proxy_test.go`, `detail_viewmodel_test.go`, `handlers_detail_test.go`): `<= 400` LOC target.
5. **Reused Package Primitives:**
   - `internal/web/assets.go`: `TemplatesFS()`, `StrictCSPHeader`, `SecurityHeadersMiddleware`.
   - `internal/web/queue_clock.go` / `handlers_queue.go` / `queue_filters.go`: `DailyUploadSlotLimit`, `GPUWindowTelemetry`, `formatGPUWindowLabel`, `formatExpiringBadge`, `formatTimeoutActionHint`, `formatNextEligiblePT`, `formatByteSize`, `loadPacificLocation`, `isDegradedProvenance`, `normalizeProvenance`.
   - `internal/s3store/client.go`: `AcceptRangesBytes`, `ErrNotFound`, `ErrInvalidRange`, `ErrInvalidKey`, `ErrInvalidInput`, `ObjectMeta`, `ByteRange`, `ParseByteRange`, `RangeObject`, `RunKey`, `InferContentType`.
   - `internal/composite/safezone.go`: `FrameWidth`, `FrameHeight`, `TopDeadZoneMaxY`, `BottomDeadZoneMinY`, `RightDeadZoneMinX`, `RightRailMinY`, `RightRailMaxY`, `LeftOverscanMaxX`, `MinASSMarginL`, `MinASSMarginR`, `MinASSMarginV`.
   - `internal/composite/envelope.go`: `AudioEnvelope`.
   - `internal/db/store.go`: `Run`, `RunState`, `Channel`, `QuotaLedger`, `ReasonCode` constants, `ErrNotFound`.
   - `internal/script/schema.go`: `ShortScript`, `Scene`.
6. **Design by Contract (DbC):** Every exported and unexported type, const/var block, function, and method in all Go files MUST include structured Go doc comments containing `Pre-conditions:` and `Post-conditions:`. `internal/web/templates/detail.html` MUST carry a `{{/* ... */}}` header comment documenting `Pre-conditions:` and `Post-conditions:`.
7. **Zero Emojis:** Prohibited everywhere in specs, HTML, Go comments, error messages, and tests.
8. **Strict CSP & Token Enforcement (`TestTokenEnforcement`):**
   - Zero raw hex color literals matching `#[0-9a-fA-F]{3,8}\b` in `detail.html` (avoid `#001`, `#123`, `#abc` in visible text; write `Scene 1`, `Slot 1`).
   - Zero functional colors (`rgb(`, `rgba(`, `hsl(`, `hsla(`, `oklch(`, `oklab(`, `lab(`, `lch(`, `color(`).
   - Zero inline `style="..."` attributes, zero inline `<script>` tags, zero `http://` or `https://` URLs, and zero `xmlns="http://www.w3.org/2000/svg"` attributes.

---

## 2. Slice 1: HTTP 206 S3 Range Proxy (`internal/web/range_proxy.go` + `range_proxy_test.go`)

### 2.1 Constants & Sentinel Errors

```go
const (
	MediaProxyRoutePattern  = "/api/runs/{wf_id}/media/{path...}"
	MediaTokenRoutePattern  = "/api/runs/{wf_id}/media-token"
	DefaultMediaTokenTTL    = 15 * time.Minute
	MediaTokenQueryParam    = "token"
	MediaDownloadQueryParam = "download"
	MediaErrorHeader        = "X-Media-Error"
	MediaErrorCodeExpired   = "MEDIA_403_EXPIRED"
	MediaErrorCodeInvalid   = "MEDIA_403_INVALID"
)

var (
	ErrMediaTokenMissing  = errors.New("web: media token missing")
	ErrMediaTokenInvalid  = errors.New("web: media token invalid")
	ErrMediaTokenExpired  = errors.New("web: media token expired")
	ErrMediaPathInvalid   = errors.New("web: media path invalid")
	ErrMediaInvalidConfig = errors.New("web: invalid range proxy config")
)
```

### 2.2 Interfaces & Token Signer

- `MediaRangeStore`:
  - `OpenRange(ctx context.Context, key string, rangeHeader string) (*s3store.RangeObject, error)`
  - `HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error)`
- `SessionAuthenticator`:
  - `IsAuthenticated(r *http.Request) bool`
- `MediaToken`: `{ Token string `json:"token"`, ExpiresAt time.Time `json:"expires_at"` }`
- `MediaTokenSigner`:
  - `NewMediaTokenSigner(secret []byte, ttl time.Duration, clock func() time.Time) (*MediaTokenSigner, error)`:
    - Rejects empty `secret` with `ErrMediaInvalidConfig`; defensively copies `secret`.
    - Defaults `ttl <= 0` to `DefaultMediaTokenTTL` and `clock == nil` to `time.Now`.
  - `Sign(wfID string) (MediaToken, error)`:
    - Validates `wfID` via `s3store.RunKey(wfID, "probe")`; wraps failure as `ErrMediaPathInvalid`.
    - `exp := now.Add(ttl).UTC().Truncate(time.Second)`.
    - Token wire format: `strconv.FormatInt(exp.Unix(), 16) + "." + base64.RawURLEncoding.EncodeToString(HMAC-SHA256(secret, wfID + "\x00" + strconv.FormatInt(exp.Unix(), 10)))`.
  - `Verify(wfID, token string) error`:
    - Empty token -> `ErrMediaTokenMissing`.
    - Malformed, wrong `wfID`, or HMAC mismatch (`hmac.Equal`) -> `ErrMediaTokenInvalid`.
    - `!now.Before(exp)` -> `ErrMediaTokenExpired`.
- `MediaURL(wfID, relPath, token string, download bool) string`:
  - Builds same-origin relative path `/api/runs/<wfID>/media/<relPath>` with query `?token=<escaped>` (if `token != ""`) and `download=1` (if `download`). Never includes `http://` or `https://`.

### 2.3 `RangeProxy` Behavior

- `RangeProxyConfig`: `{ Store MediaRangeStore; Signer *MediaTokenSigner; SessionAuth SessionAuthenticator; Clock func() time.Time }`
- `NewRangeProxy(cfg RangeProxyConfig) (*RangeProxy, error)`: requires non-nil `Store` and `Signer` (else `ErrMediaInvalidConfig`).
- `Signer() *MediaTokenSigner`: returns configured signer.
- `RegisterRoutes(mux *http.ServeMux)`: binds `MediaProxyRoutePattern` (`HandleMedia`) and `MediaTokenRoutePattern` (`HandleMediaToken`).
- `HandleMedia(w http.ResponseWriter, r *http.Request)`:
  1. Sets hardened response headers (`Content-Security-Policy: StrictCSPHeader`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, `Cross-Origin-Resource-Policy: same-origin`) and deletes upstream/CORS leak headers (`Access-Control-Allow-Origin`, `Access-Control-Allow-Credentials`, `Access-Control-Expose-Headers`, `Server`, `X-Amz-Request-Id`, `X-Amz-Id-2`).
  2. Allows only `GET` and `HEAD`; otherwise `405` with `Allow: GET, HEAD`.
  3. Extracts `wf_id` and `path` (via `r.PathValue` with fallback parsing `/api/runs/<wf_id>/media/<path>` for direct handler invocations). Rejects raw-path `%2e`, `%2f`, `%5c`, `%00`, empty, or invalid paths via `s3store.RunKey(wfID, relPath)` with `400 Bad Request`.
  4. Authentication:
     - If `?token=` is present: verifies via `Signer.Verify(wfID, token)`. `ErrMediaTokenExpired` -> `X-Media-Error: MEDIA_403_EXPIRED`, `Cache-Control: no-store`, `403 Forbidden`. `ErrMediaTokenInvalid` -> `X-Media-Error: MEDIA_403_INVALID`, `Cache-Control: no-store`, `403 Forbidden`.
     - If `?token=` is absent: requires `SessionAuth != nil && SessionAuth.IsAuthenticated(r)`, else `401 Unauthorized`.
  5. Range & Streaming:
     - Sets `Accept-Ranges: bytes`, `Cache-Control: private, no-store`.
     - When `Range` header is present:
       - Parses via `s3store.ParseByteRange`. On error, emits `Content-Range: bytes */*` and returns `416 Range Not Satisfiable`.
       - For `HEAD`: calls `HeadObject`, resolves `br.Resolve(meta.Size)`. On `ErrInvalidRange`, emits `Content-Range: bytes */<meta.Size>` and returns `416`. Otherwise returns `206 Partial Content` with `Content-Type`, `Content-Range`, `Content-Length` (`end-start+1`), `ETag`, `Last-Modified`, optional `Content-Disposition`, and empty body.
       - For `GET`: calls `OpenRange(r.Context(), key, br.Header())`. Maps `ErrNotFound` -> `404`, `ErrInvalidRange` -> best-effort `HeadObject` for total size + `Content-Range: bytes */<total>` (or `bytes */*`) + `416`, `context.Canceled`/`DeadlineExceeded` -> `504`, other -> `502`. Validates bounds (`RangeStart < 0 || RangeEnd < RangeStart || (TotalSize > 0 && RangeEnd >= TotalSize)` -> `416`), writes `206 Partial Content` with `Content-Range`, `Content-Length`, `Content-Type`, and copies body via `io.Copy`.
     - When `Range` header is absent:
       - `HEAD` calls `HeadObject`, writes `200 OK` with `Content-Type`, `Content-Length`, empty body.
       - `GET` calls `OpenRange(r.Context(), key, "")`, writes `200 OK`, streams body.
     - `?download=1` adds sanitized `Content-Disposition: attachment; filename="<base>"` (stripping quotes, semicolons, and path separators).
- `HandleMediaToken(w http.ResponseWriter, r *http.Request)`:
  - Security headers + `Cache-Control: no-store`.
  - Only `POST`; else `405` with `Allow: POST`.
  - If `SessionAuth != nil && !SessionAuth.IsAuthenticated(r)` -> `401 Unauthorized`.
  - Validates `wf_id` (`400` if invalid), signs `MediaToken`, returns `200 OK` JSON `{"token":"...","expires_at":"..."}`.

---

## 3. Slice 2: Pure 9:16 Detail View-Model & Safe-Zone SVG Mask (`internal/web/detail_viewmodel.go` + `detail_viewmodel_test.go`)

### 3.1 Safe-Zone Geometry & Mode Cycling

- Coordinates in canonical `1080x1920` raster space (`composite.FrameWidth` x `composite.FrameHeight`):
  - **Dead Zones (4 `sz-dead` rects):**
    1. Top Chrome: `x=0, y=0, width=1080, height=220` (`y < 220`)
    2. Bottom Chrome: `x=0, y=1500, width=1080, height=420` (`y >= 1500`)
    3. Right Engagement Rail: `x=900, y=860, width=180, height=640` (`x >= 900` and `y` in `[860, 1500)`)
    4. Left Overscan Margin: `x=0, y=220, width=72, height=1280` (`x < 72`)
  - **Safe Reference Guides (2 rects):**
    1. Pillow Thumbnail Headline Safe Box (`sz-thumb`, `stroke-dasharray="10 8"`): `x=96, y=1060, width=888, height=320`
    2. Kinetic ASS Subtitle Safe Box (`sz-ass`): `x=180, y=1220, width=720, height=220`
- `SafeZoneMode`: `"off"` -> `"dead_zones"` -> `"word_sync"` -> `"off"`.
- `AudioMode`: `"final_mix"` -> `"solo_narration"` -> `"muted"` -> `"final_mix"`.
- `IsPointInDeadZone(x, y int) (bool, string)` checks bounds (`out_of_bounds`), `y < 220` (`top_dead_zone`), `y >= 1500` (`bottom_dead_zone`), `x >= 900 && y >= 860 && y < 1500` (`right_engagement_rail`), and `x < 72` (`left_overscan`).
- `BuildAudioEnvelopeSVG(env *composite.AudioEnvelope) AudioEnvelopeView`: builds pure SVG bar rectangles (`viewBox="0 0 360 48"`) and ducking polyline points without inline CSS.

### 3.2 `DetailPageData` & `BuildDetailPageData`

- `DetailBadge`: `{ State string; Key string; Label string }` — matches `base.html`'s `status_badge` template (`State`, `Key`, `Label` all present).
- `DetailPageData` supplies base shell fields (`ActiveNav: "review"`, `QuotaUsed`, `QuotaLimit`, `GPUWindowLabel`), 5-state discriminator (`State`), gate resolution (`"script"`, `"final"`, `"archive"`), `IsTelegramHandoff` (`src == "tg"`), `StatusBadge`, `ProvenanceBadge`, `ExpiryFrozen` (`QUOTA_DEFERRED` clears expiry timer and emits `QUOTA DEFERRED`), `ExpiringBadge` (`<= 4h`), `TimeoutActionHint`, `.tnum` preformatted sizes/durations/WER, same-origin `MediaURL` links (`FinalVideoURL`, `DownloadVideoURL`, `NarrationAudioURL`, `ThumbnailURL`, `DownloadThumbnailURL`, `ContactSheetURL`), `SafeZoneOverlay`, `AudioMode`, `AudioEnvelopeView`, `Scenes` (parsed from `ShortScript` + `Run.ActiveSceneVersions` JSONB), `ReasonCodes` (all 7 `db.ReasonCode` options), and action endpoints.

---

## 4. Slice 3: Detail Template & HTTP Handler (`detail.html`, `handlers_detail.go`, `handlers_detail_test.go`)

### 4.1 `internal/web/templates/detail.html`

- Overrides `"title"`, `"alerts"`, `"content"` from `base.html`, and defines `"detail_workspace"`, `"detail_loading"`, `"detail_empty"`, `"detail_error"`, `"detail_stage"`, `"detail_safezone_svg"`, `"detail_inspector_pane"`, `"detail_mobile_thumbbar"`, `"detail_manual_export_dialog"`.
- Zero raw hex/functional colors, zero `style=`, zero `<script>`, zero `http://`/`https://`, zero `xmlns=`, zero emojis.
- Uses existing `components.css` classes (`.workspace-grid`, `.workspace-grid--two-pane`, `.workspace-grid--three-pane`, `.pane-scroll`, `.pane-rail`, `.pane-inspector`, `.video-stage`, `.video-stage__media`, `.safezone-overlay`, `.sz-dead`, `.sz-thumb`, `.sz-ass`, `.mobile-thumbbar`, `.btn--approve`, `.btn--danger`, `.btn--touch`, `.skeleton-stage`, `.state-empty`, `.state-banner--degraded`, `.state-banner--error`, `.modal-dialog`, `.tnum`, `.mono-tnum`, `.hidden`).
- Renders the `viewBox="0 0 1080 1920"` Safe-Zone `<svg>` directly atop `.video-stage__media`, the sticky `.mobile-thumbbar` (`Approve` / `Reject` `.btn--touch` controls), and `<dialog id="manual-export-dialog">` with `<form method="dialog">`.

### 4.2 `internal/web/handlers_detail.go`

- `const DetailRoutePattern = "/review/{wf_id}"`
- Sentinel errors: `ErrDetailRunNotFound`, `ErrDetailDBUnavailable`, `ErrDetailInvalidInput`.
- `DetailDataProvider`: `LoadDetailSnapshot(ctx context.Context, wfID string) (DetailSnapshot, error)`.
- `DetailHandlerConfig`: `{ Provider DetailDataProvider; RangeProxy *RangeProxy; Clock func() time.Time }`.
- `NewDetailHandler(cfg DetailHandlerConfig) (*DetailHandler, error)`: validates non-nil `Provider`, parses `base.html` and `detail.html` from `TemplatesFS()`.
- `RegisterRoutes(mux *http.ServeMux)`: binds `DetailRoutePattern` and delegates to `h.rangeProxy.RegisterRoutes(mux)` if non-nil.
- `HandleDetail(w http.ResponseWriter, r *http.Request)`:
  - Enforces security headers + `GET`/`HEAD` (`405` otherwise).
  - Validates `wf_id` (`400` on empty/traversal/dot/backslash/encoded escapes/control chars).
  - Supports `?state=loading` without provider call (`200`), `HX-Request: true` fragment (`detail_workspace` with `Cache-Control: no-store`), `ErrDetailRunNotFound`/`db.ErrNotFound` -> `404` structured empty state, other provider error -> `503` error state, and mints `MediaToken` via `RangeProxy.Signer()` when available.
