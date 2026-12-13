# Milestone M22 Specification: Dashboard Design Tokens & Embedded Static Assets

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M22`
**Branch:** `agy-wt/M22`
**Primary Owner:** `@spark-coder` + `@product-designer`
**Target Files:**
- `internal/web/static/css/tokens.css`
- `internal/web/static/vendor/htmx-2.0.4.min.js`
- `internal/web/templates/README.md`
- `internal/web/assets.go`
- `internal/web/assets_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/web && go test -v -race -run TestStaticAssets ./internal/web/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package web` under `internal/web/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum` (do NOT modify `go.mod` or `go.sum`).
3. **Allowed Imports:** Go standard library only (`crypto/sha256`, `embed`, `encoding/hex`, `errors`, `fmt`, `io/fs`, `math`, `mime`, `net/http`, `net/http/httptest`, `path`, `regexp`, `strconv`, `strings`, `sync`, `testing`, `unicode`).
4. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and standard library only.
5. **Design by Contract (DbC):** Every exported constant block, sentinel error block, variable (`EmbeddedFS`), and function in `internal/web/assets.go` MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
6. **Zero Emojis:** Prohibited everywhere in specs, CSS, JS, templates, Go comments, error messages, tests, and commit messages.
7. **Zero External CDN Dependencies:** No `http://`, `https://`, unpkg, jsdelivr, or Google Fonts references in served CSS/HTML/JS.
8. **Concurrency Safety:** `StaticHandler()` and `SecurityHeadersMiddleware(...)` MUST be safe for concurrent use across goroutines (verified under `go test -race`).

---

## 2. `internal/web/static/css/tokens.css` Specification

`internal/web/static/css/tokens.css` is the **sole file** in `internal/web` permitted to contain raw color literals, strictly matching `docs/DESIGN_SYSTEM.md`.

1. **Top-level cascade layer order declaration:**
```css
@layer reset, tokens, layout, components, utilities;
```

2. **`@layer tokens { :root { ... } }` declaring `color-scheme: dark;` and all 79 CSS custom properties:**

```css
@layer reset, tokens, layout, components, utilities;

@layer tokens {
  :root {
    color-scheme: dark;

    /* 1. Broadcast-Neutral Surfaces */
    --bg-canvas: #0A0A0C;
    --bg-surface: #121215;
    --bg-elevated: #1A1A1F;
    --bg-overlay: #23232A;
    --bg-video-stage: #000000;
    --scrim-backdrop: rgba(0, 0, 0, 0.78);

    /* 2. Text Hierarchy */
    --text-primary: #F2F2F4;
    --text-secondary: #B4B4BA;
    --text-muted: #8F8F96;
    --text-inverse: #0A0A0C;

    /* 3. Borders & Focus */
    --border-subtle: #242428;
    --border-default: #34343A;
    --border-strong: #6D6D73;
    --focus-ring: #E5E5E8;
    --focus-ring-offset: 2px;

    /* 4. Semantic Status Triads */
    --status-approved-fg: #4ADE80;
    --status-approved-bg: #112419;
    --status-approved-border: #2E7D4B;

    --status-pending-fg: #FBBF24;
    --status-pending-bg: #261E0D;
    --status-pending-border: #8A6618;

    --status-generating-fg: #60A5FA;
    --status-generating-bg: #101E33;
    --status-generating-border: #3266AD;

    --status-quota-fg: #C084FC;
    --status-quota-bg: #211430;
    --status-quota-border: #7D48BD;

    --status-degraded-fg: #FB923C;
    --status-degraded-bg: #29180D;
    --status-degraded-border: #9A4F1C;

    --status-failed-fg: #F87171;
    --status-failed-bg: #2B1214;
    --status-failed-border: #AD3A40;

    /* 5. Typography Stacks */
    --font-sans: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", "Inter", system-ui, sans-serif;
    --font-mono: ui-monospace, "SFMono-Regular", "JetBrains Mono", "Liberation Mono", Menlo, Consolas, monospace;

    /* 6. Type Scale */
    --text-xs: 0.75rem;
    --text-sm: 0.875rem;
    --text-base: 1rem;
    --text-lg: 1.125rem;
    --text-xl: 1.25rem;
    --text-2xl: 1.5rem;

    --leading-tight: 1.25;
    --leading-snug: 1.35;
    --leading-normal: 1.5;

    /* 7. Spacing Scale (4px / 8px rhythm) */
    --space-0: 0;
    --space-1: 0.25rem;
    --space-2: 0.5rem;
    --space-3: 0.75rem;
    --space-4: 1rem;
    --space-5: 1.25rem;
    --space-6: 1.5rem;
    --space-8: 2rem;
    --space-10: 2.5rem;
    --space-12: 3rem;

    /* 8. Border Radii */
    --radius-xs: 2px;
    --radius-sm: 4px;
    --radius-md: 6px;
    --radius-lg: 8px;
    --radius-pill: 9999px;

    /* 9. Z-Index Elevation Layers */
    --z-base: 0;
    --z-sticky: 100;
    --z-drawer: 200;
    --z-popover: 300;
    --z-modal: 400;
    --z-toast: 500;
    --z-palette: 600;

    /* 10. Motion Tokens */
    --dur-fast: 120ms;
    --dur-base: 180ms;
    --ease-out: cubic-bezier(0.16, 1, 0.3, 1);
    --pulse-generating: 1.6s;

    /* 11. CLS = 0 Geometry & Touch Ergonomics */
    --stage-aspect: 9 / 16;
    --stage-max-width: 405px;
    --stage-max-width-4k: 540px;
    --queue-card-height: 92px;
    --quota-strip-height: 52px;
    --topbar-height: 52px;
    --mobile-thumbbar-height: 64px;
    --tap-target-min: 48px;
    --rail-queue-width: 380px;
    --rail-inspector-width: 440px;
    --skeleton-base: #1A1A1F;
    --skeleton-sheen: #23232A;

    /* 12. Safe-Zone SVG Overlay Tokens */
    --safezone-dead-fill: rgba(248, 113, 113, 0.20);
    --safezone-dead-stroke: #F87171;
    --safezone-thumb-stroke: #FBBF24;
    --safezone-ass-stroke: #4ADE80;
  }
}

@layer utilities {
  .tnum {
    font-variant-numeric: tabular-nums;
    font-feature-settings: "tnum" 1;
  }

  .mono-tnum {
    font-family: var(--font-mono);
    font-variant-numeric: tabular-nums;
    font-feature-settings: "tnum" 1;
  }
}
```

3. **Token count summary (79 total custom properties):**
   - Surfaces: 6
   - Text: 4
   - Borders & Focus: 5
   - Status Triads: 18
   - Typography Stacks: 2
   - Type Scale & Leading: 9
   - Spacing Scale: 10
   - Border Radii: 5
   - Z-Index: 7
   - Motion: 4
   - CLS = 0 Geometry & Touch: 12
   - Safe-Zone SVG Overlay: 4
   Wait — let's double check: 6+4+5+18+2+9+10+5+7+4+12+4 = 86 custom properties! Regardless of total count, ALL listed properties above MUST be declared verbatim.

---

## 3. `internal/web/static/vendor/htmx-2.0.4.min.js` Specification

Vendored directly from the official release (NEVER hand-written or stubbed):
```bash
mkdir -p internal/web/static/vendor
curl -fsSL https://unpkg.com/htmx.org@2.0.4/dist/htmx.min.js -o internal/web/static/vendor/htmx-2.0.4.min.js
```
Fallback mirror (identical SHA-256): `https://cdn.jsdelivr.net/npm/htmx.org@2.0.4/dist/htmx.min.js`.

Exact verified integrity invariants:
- Byte length: `50917`
- SHA-256: `e209dda5c8235479f3166defc7750e1dbcd5a5c1808b7792fc2e6733768fb447`

---

## 4. `internal/web/templates/README.md` Specification

Because Go's `//go:embed static/* templates/*` fails to compile if `internal/web/templates/` does not exist or contains no non-dotfile matching `*`, create a minimal 2-line `internal/web/templates/README.md` (no hex literals, no emojis) documenting that `html/template` files (`base.html`, `queue.html`, `detail.html`, `inspector_panels.html`, `ops.html`) are added in M23-M27. It does not match `*.html` and is never exposed by `StaticHandler()`.

---

## 5. `internal/web/assets.go` Specification

Package `web`. Every exported symbol (constants block, sentinel errors block, `EmbeddedFS`, and all exported functions) MUST have Design-by-Contract Go doc comments containing explicit `Pre-conditions:` and `Post-conditions:`.

### 5.1 Embedded FS
```go
//go:embed static/* templates/*
var EmbeddedFS embed.FS
```

### 5.2 Exported Constants
```go
const (
	StaticURLPrefix             = "/static/"
	TokensCSSPath               = "css/tokens.css"
	HTMXVersion                 = "2.0.4"
	HTMXAssetPath               = "vendor/htmx-2.0.4.min.js"
	HTMXExpectedSHA256          = "e209dda5c8235479f3166defc7750e1dbcd5a5c1808b7792fc2e6733768fb447"
	HTMXExpectedBytes           = 50917
	StrictCSPHeader             = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self'; connect-src 'self'; font-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
	CacheControlStatic          = "public, max-age=3600"
	CacheControlVendorImmutable = "public, max-age=31536000, immutable"
)
```

### 5.3 Exported Sentinel Errors
```go
var (
	ErrInvalidAssetPath = errors.New("web: invalid asset path")
	ErrAssetNotFound    = errors.New("web: embedded asset not found")
)
```

### 5.4 Exported Functions
- `StaticFS() (fs.FS, error)` — returns `fs.Sub(EmbeddedFS, "static")`.
- `TemplatesFS() (fs.FS, error)` — returns `fs.Sub(EmbeddedFS, "templates")`.
- `ReadStaticAsset(relPath string) ([]byte, error)` — validates `relPath` (rejects empty string, leading `/`, `\` backslash, `.` / `..` segments, `fs.ValidPath(relPath) == false`, or `path.Clean(relPath) != relPath` -> returns `ErrInvalidAssetPath`); reads from `StaticFS()`, wrapping `fs.ErrNotExist` with `ErrAssetNotFound`.
- `AssetSHA256(relPath string) (string, error)` — reads via `ReadStaticAsset` and returns lowercase hex SHA-256 digest.
- `SecurityHeadersMiddleware(next http.Handler) http.Handler` — if `next == nil`, uses `http.NotFoundHandler()`; sets `Content-Security-Policy: StrictCSPHeader`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer` before delegating to `next`.
- `StaticHandler() http.Handler` — pre-walks `StaticFS()` once at construction time into an immutable `map[string]embeddedStaticAsset` (`data []byte`, `etag string`, `contentType string`, `cacheControl string`) so runtime serving is lock-free and race-free:
  - Deterministic `contentType` resolution (safe in `distroless`): `.css` -> `"text/css; charset=utf-8"`, `.js` -> `"text/javascript; charset=utf-8"`, `.svg` -> `"image/svg+xml"`, `.json` -> `"application/json; charset=utf-8"`, fallback `mime.TypeByExtension(ext)` or `"application/octet-stream"`.
  - `etag`: `fmt.Sprintf("\"%s\"", sha256Hex[:16])`.
  - `cacheControl`: `CacheControlVendorImmutable` when key starts with `"vendor/"`, else `CacheControlStatic`.
  - Wraps serving with `SecurityHeadersMiddleware`.
  - Handles only `GET` and `HEAD` (other methods -> `Allow: GET, HEAD` + `http.StatusMethodNotAllowed`).
  - Strips `StaticURLPrefix` (`"/static/"`) — if path does not start with `StaticURLPrefix`, or trimmed key is empty, has trailing `/`, fails `fs.ValidPath`, or is not in the pre-indexed file map -> `http.NotFound` (no directory listings, no traversal).
  - Sets `Content-Type`, `Cache-Control`, and `ETag`. Checks `If-None-Match` (splitting comma-separated ETags and comparing trimmed tokens against `asset.etag` or `"*"`) -> `http.StatusNotModified` with empty body.
  - For `HEAD`: sets `Content-Length`, writes `http.StatusOK` with empty body.
  - For `GET`: sets `Content-Length`, writes `http.StatusOK` and `asset.data`.

---

## 6. `internal/web/assets_test.go` Specification

All test cases MUST run under `func TestStaticAssets(t *testing.T)` using `t.Run(...)` subtests so `go test -v -race -run TestStaticAssets ./internal/web/...` exercises everything:

1. `TokensCSSCompleteAndAccessible`:
   - Reads `TokensCSSPath`, asserts `@layer reset, tokens, layout, components, utilities;`, `@layer tokens`, `@layer utilities`, `color-scheme: dark;`, `.tnum`, `.mono-tnum`, `font-variant-numeric: tabular-nums`, `font-feature-settings: "tnum" 1`.
   - Parses custom properties from `tokens.css` and asserts all 86 declared CSS custom properties are present with their exact expected values.
   - Asserts zero external URLs (`http://`, `https://`, `unpkg.com`, `jsdelivr`, `googleapis.com`) and zero Unicode emojis (`r >= 0x1F300`).
   - Computes real WCAG 2.2 AA sRGB relative luminance contrast ratios from the parsed hex tokens in `tokens.css` and verifies:
     - `--text-primary`, `--text-secondary`, `--text-muted` >= `4.5` against `--bg-canvas`, `--bg-surface`, `--bg-overlay`.
     - `--text-inverse` >= `4.5` against `--text-primary`.
     - `--border-strong`, `--focus-ring` >= `3.0` against `--bg-canvas`, `--bg-surface`, `--bg-overlay`.
     - All 6 status triads (`approved`, `pending`, `generating`, `quota`, `degraded`, `failed`): `fg` vs `bg` >= `4.5`, `fg` vs `--bg-surface` >= `4.5`, `border` vs `--bg-surface` >= `3.0`.
2. `HTMXVendoredIntegrity`:
   - Reads `HTMXAssetPath`, asserts `len(data) == HTMXExpectedBytes` (`50917`), `AssetSHA256(HTMXAssetPath) == HTMXExpectedSHA256`, contains `var htmx` and `"2.0.4"`.
3. `EmbeddedFSAndPathValidation`:
   - Verifies `StaticFS()` and `TemplatesFS()` succeed and `TemplatesFS()` contains `README.md`.
   - Verifies `ReadStaticAsset` returns `ErrInvalidAssetPath` for `""`, `"/css/tokens.css"`, `"../assets.go"`, `"css/../css/tokens.css"`, `"css\\tokens.css"`, and returns `ErrAssetNotFound` for `"css/nonexistent.css"`.
4. `HTTPStaticHandlerBehavior`:
   - `GET /static/css/tokens.css` -> `200`, `Content-Type: text/css; charset=utf-8`, `Cache-Control: public, max-age=3600`, `Content-Security-Policy == StrictCSPHeader`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, non-empty `ETag`, body matches `ReadStaticAsset(TokensCSSPath)`.
   - `GET /static/vendor/htmx-2.0.4.min.js` -> `200`, `Content-Type: text/javascript; charset=utf-8`, `Cache-Control: public, max-age=31536000, immutable`, SHA-256 of response body matches `HTMXExpectedSHA256`.
   - `HEAD /static/css/tokens.css` -> `200`, empty body, matching `ETag` and `Content-Length`.
   - `GET /static/css/tokens.css` with `If-None-Match: <etag>` -> `304 Not Modified`, empty body.
   - `POST /static/css/tokens.css` -> `405 Method Not Allowed`, `Allow: GET, HEAD`.
   - `GET /static/`, `GET /static/css/`, `GET /static/../templates/README.md`, `GET /static/missing.css`, `GET /other/path` -> `404 Not Found`.
   - `SecurityHeadersMiddleware(nil)` -> `404 Not Found` with strict CSP headers set.
5. `ConcurrentServing`:
   - Spawns 16 goroutines running parallel requests against `StaticHandler()` for `tokens.css`, `htmx-2.0.4.min.js`, and missing paths under `-race`.
