# Milestone M28 Specification: Keyboard Triage JS, Command Palette & Dashboard Entrypoint

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M28`
**Branch:** `agy-wt/M28`
**Primary Owner:** `@spark-coder`
**Target Files:**
- Unit 0 (Static JS): `internal/web/static/js/triage-keys.js`
- Slice 1 (Kubernetes Probes): `internal/web/handlers_health.go`, `internal/web/handlers_health_test.go`
- Slice 2 (Dashboard Entrypoint): `cmd/dashboard/main.go`, `cmd/dashboard/main_test.go`

**Exit-Criteria Verification Command:**
```bash
test -z "$(gofmt -l internal/web cmd/dashboard)" && go vet ./internal/web/... ./cmd/dashboard/... && go test -v -race -cover ./internal/web/... ./cmd/dashboard/...
```

---

## 1. Module & General Engineering Invariants

1. **Module & Dependencies:** `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`.
2. **Strictly Untouched Files:** Do NOT modify `go.mod`, `go.sum`, `internal/web/assets.go`, `internal/web/assets_test.go`, `internal/web/templates/base.html`, `internal/web/templates_base_test.go`, `internal/web/templates/queue.html`, `internal/web/templates/detail.html`, `internal/web/templates/inspector_panels.html`, `internal/web/templates/ops.html`, `internal/web/static/css/tokens.css`, `internal/web/static/css/components.css`, `internal/web/static/vendor/htmx-2.0.4.min.js`, or any other existing Go file in `internal/web/`.
3. **Responsibility-Based Modularity (LOC Budgets):**
   - Source files (`internal/web/static/js/triage-keys.js`, `internal/web/handlers_health.go`, `cmd/dashboard/main.go`): `150-350` LOC target, `450` LOC hard ceiling each.
   - Test files (`internal/web/handlers_health_test.go`, `cmd/dashboard/main_test.go`): `<= 400` LOC each.
4. **Design by Contract (DbC):**
   - Every exported and unexported Go type, const/var block, function, and method MUST carry a structured Go doc comment defining `Pre-conditions:` and `Post-conditions:`.
   - `internal/web/static/js/triage-keys.js` MUST carry a top-level `/* ... */` header comment documenting `Pre-conditions:` and `Post-conditions:`.
5. **Zero Emojis:** Prohibited everywhere in specs, JS, Go source, comments, and tests.
6. **Strict CSP & Token Enforcement (`TestTokenEnforcement`):**
   - `internal/web/templates_base_test.go` scans all `.js` files under `internal/web/static/` (excluding `static/vendor/`).
   - `reHexColor` matches `#[0-9a-fA-F]{3,8}\b` (note `-` is a word boundary, so `#add-btn` or `#feed-item` triggers a false hex color violation). Therefore `triage-keys.js` MUST NOT contain any `#` character anywhere in code -- use `document.getElementById("...")` exclusively for ID lookups, CSS classes (`.hidden`, `.is-focused`, `.is-active`) for styling, and never invoke `rgb(`, `rgba(`, `hsl(`, `hsla(`, `oklch(`, `oklab(`, `lab(`, `lch(`, or `color(`.
   - Zero external URLs (`http://`, `https://`), zero `eval`/`new Function`, zero inline style mutations for colors.

---

## 2. Unit 0: Keyboard Triage & Command Palette (`internal/web/static/js/triage-keys.js`)

Zero-dependency strict IIFE (`"use strict";`) Progressive Enhancement controller embedded via `//go:embed static/*` in `internal/web/assets.go` and served at `/static/js/triage-keys.js`. Target `180-320` LOC.

### 2.1 DOM Hooks Consumed (From `base.html`, `queue.html`, `detail.html`, `inspector_panels.html`)
- Dialogs & triggers:
  - Triggers carry `data-dialog-target="<dialog-id>"` (`command-palette`, `shortcut-dialog`, `action-modal`, `manual-export-dialog`, `urgent-render-dialog`).
  - `command-palette` contains `#palette-search` (`document.getElementById("palette-search")`) and `<nav><ul><li><a href="...">`.
- Queue workspace (`/review`):
  - `.queue-card[data-wf-id]` (focusable rows; Tier 2B deferred rows also carry `data-deferred="true"`).
  - Deferred rows contain Move Up form (`input[name="delta"][value="-10"]`) and Move Down form (`input[name="delta"][value="10"]`).
  - Active ring class: `.is-focused`.
- Detail inspector (`/review/{wf_id}`):
  - `#detail-workspace` (`data-wf-id`, `data-gate-stage`, `data-media-token-endpoint`).
  - `.video-stage` containing `video.video-stage__media`, `svg.safezone-overlay` (`data-safezone-mode`), and `audio` (`narration_v1.wav`).
  - `#scene-regen-drawer` (`aria-expanded`), `#ass-word-tape`, `.word-token[data-start]`, `#toast-region`.
  - `[data-signal="approve_script"]`, `[data-signal="approve_publish"]`, `[data-signal="reject"]`, `input[name="reason_code"]`.

### 2.2 Input-Focus Suppression & Modifier Guards
- `isEditableTarget(el)`: returns `true` whenever `event.target` or `document.activeElement` matches `input`, `textarea`, `select`, or `[contenteditable="true"]` / `el.isContentEditable`.
- Single-key and Shift-letter shortcuts MUST return immediately when `isEditableTarget` is `true`.
- Unmodified single-key shortcuts (`j`, `k`, `Space`, `,`, `.`, `[`, `]`, `1`-`9`, `<`, `>`, `a`, `x`, `r`, `s`, `m`, `/`, `?`) MUST return immediately if `event.ctrlKey || event.metaKey || event.altKey` is `true` so native browser chords (`Cmd+R`, `Ctrl+A`, `Cmd+C`) are never hijacked.

### 2.3 Dialog & Focus Restoration Contract
- Before calling `dialog.showModal()` (via `[data-dialog-target]` click, `Cmd+K`/`Ctrl+K`/`/`, or `?`), record `lastTriggerEl = document.activeElement`.
- When closing via `Escape` or `close` event, restore `lastTriggerEl.focus()` if `lastTriggerEl` is still `isConnected` in the DOM.

### 2.4 Conflict-Free Keybindings Contract
1. **Global (All Views):**
   - `Cmd+K` / `Ctrl+K` / `/`: prevent default, open `command-palette` (`showModal()`), focus `palette-search`, select text. Typing in `palette-search` filters links inside `command-palette` using `.hidden` class; pressing `Enter` navigates to first visible link or `/review?q=<encoded>`.
   - `?` (`Shift+/`): prevent default, open `shortcut-dialog`.
   - `Escape`: close topmost open `dialog[open]` (or collapse `scene-regen-drawer` `aria-expanded="false"`, or cancel active 5s undo toast), and restore focus to `lastTriggerEl`.
2. **Queue Workspace (`/review`):**
   - `j` / `k`: move `.is-focused` ring to next/previous `.queue-card[data-wf-id]`, call `.focus({preventScroll: true})` and `.scrollIntoView` (`behavior: "auto"` when `prefers-reduced-motion: reduce`, else `"smooth"`, `block: "nearest"`).
   - `Enter`: if a `.queue-card.is-focused` (or active card) has an inspect link `a[href*="/review/"]` or `data-wf-id`, navigate to it.
   - `Shift+J` / `Shift+K`: when focused `.queue-card` has `data-deferred="true"`, submit its Move Down (`delta=10`) or Move Up (`delta=-10`) form (via `requestSubmit()` or `.submit()`).
3. **Short Inspector (`/review/{wf_id}`):**
   - `Space`: play/pause `video.video-stage__media` (or narration `audio` in Script Gate), updating button `aria-pressed`.
   - `,` / `.`: pause video and step `-1/30` or `+1/30` seconds, clamped to `[0, duration]`.
   - `<` (`Shift+,`) / `>` (`Shift+.`): cycle `playbackRate` across `[0.5, 1.0, 1.5, 2.0]`.
   - `[` / `]` and `1`-`9`: jump to previous/next/numbered scene boundary (via `[data-scene-number]` / `[data-start-sec]` or `.word-token[data-start]`), seek video/audio, update `aria-current`.
   - `a`: buffer approve action (`approve_script` or `approve_publish`) behind a 5-second (`5000` ms) undoable toast inside `toast-region` with focusable `[Undo]` button; flush via `fetch(..., {method: "POST", keepalive: true})` on timeout or `beforeunload` if still pending; clicking `[Undo]` or pressing `Escape` cancels the timer and announces `Action canceled`.
   - `x`: focus first `input[name="reason_code"]` inside reject form (and scroll into view).
   - `r`: set `aria-expanded="true"` on `scene-regen-drawer` and focus first enabled `input[name="scope"]` or `select[name="scene_number"]`.
   - `s`: cycle `svg.safezone-overlay` through `off` -> `dead_zones` -> `word_sync` -> `off` (toggling `.hidden`, `data-safezone-mode`, `aria-pressed`, and scrolling `ass-word-tape` when `word_sync`).
   - `m`: cycle audio mode (`final_mix` -> `solo_narration` -> `muted` -> `final_mix`), syncing `<video>` and narration `<audio>` mute/play state and `aria-pressed`.
   - Clicking `.word-token[data-start]`: seeks media `currentTime` to `parseFloat(el.dataset.start)`.
   - Silent `MEDIA_403_EXPIRED` recovery on `<video>`/`<audio>` `error` event using `data-media-token-endpoint` (`POST` with `credentials: "same-origin"`), preserving `currentTime`, `playbackRate`, and playing state, announcing `Media session refreshed` in `toast-region`.

---

## 3. Slice 1: Kubernetes Probes (`internal/web/handlers_health.go` + `handlers_health_test.go`)

### 3.1 Constants, Sentinel Errors & Types (`package web`)
Note: `handlers_gpu_sse.go` already declares `HealthRoute` and `ErrHealth*`; `handlers_health.go` MUST NOT collide with those names.
```go
const (
	LivenessRoute       = "/healthz"
	ReadinessRoute      = "/ready"
	DefaultProbeTimeout = 3 * time.Second
	ProbeStatusOK       = "ok"
	ProbeStatusReady    = "ready"
	ProbeStatusNotReady = "not_ready"
)

var ErrProbeInvalidConfig = errors.New("web: invalid probe handler config")

type ProbeFunc func(ctx context.Context) error

type ProbeHandlerConfig struct {
	CheckDB       ProbeFunc
	CheckTemporal ProbeFunc
	CheckS3       ProbeFunc
	Timeout       time.Duration
	Clock         func() time.Time
}

type DependencyProbeResult struct {
	Name      string `json:"name"`
	Healthy   bool   `json:"healthy"`
	LatencyMS int64  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

type ProbeResponse struct {
	Status    string                  `json:"status"`
	CheckedAt time.Time               `json:"checked_at"`
	Checks    []DependencyProbeResult `json:"checks,omitempty"`
}

type ProbeHandler struct { ... }

func NewProbeHandler(cfg ProbeHandlerConfig) (*ProbeHandler, error)
func (h *ProbeHandler) RegisterRoutes(mux *http.ServeMux)
func (h *ProbeHandler) HandleHealthz(w http.ResponseWriter, r *http.Request)
func (h *ProbeHandler) HandleReady(w http.ResponseWriter, r *http.Request)
```

### 3.2 Behavioral Invariants
1. `NewProbeHandler(cfg)` rejects nil `CheckDB`, `CheckTemporal`, or `CheckS3` with `ErrProbeInvalidConfig`; defaults `Timeout <= 0` to `DefaultProbeTimeout` and nil `Clock` to `time.Now`.
2. Both `HandleHealthz` and `HandleReady` set `writeQueueSecurityHeaders(w)`, `Content-Type: application/json; charset=utf-8`, and `Cache-Control: no-store`.
3. Only `GET` and `HEAD` are permitted; any other method responds `405 Method Not Allowed` with `Allow: GET, HEAD`. For `HEAD`, write headers and status code with an empty body.
4. `HandleHealthz` returns `200 OK` with `{"status":"ok","checked_at":...}` without calling any dependency probe.
5. `HandleReady` runs `cnpg`, `temporal`, and `s3` probes concurrently under a bounded `context.WithTimeout(r.Context(), h.timeout)` (recovering any panic in a probe as an unhealthy check error). `Checks` are returned in deterministic fixed order: `["cnpg", "temporal", "s3"]`. Returns `200 OK` (`ProbeStatusReady`) iff all 3 succeed; otherwise `503 Service Unavailable` (`ProbeStatusNotReady`).

### 3.3 Test Coverage (`internal/web/handlers_health_test.go`, `<= 400` LOC)
1. `TestProbeHandler`:
   - Invalid config rejection (`CheckDB == nil`, `CheckTemporal == nil`, `CheckS3 == nil` -> `ErrProbeInvalidConfig`).
   - `/healthz`: `GET` 200 JSON, `HEAD` 200 empty body, `POST` 405 + `Allow: GET, HEAD`, security headers (`StrictCSPHeader`, `nosniff`, `DENY`, `no-referrer`), zero dependency probe calls.
   - `/ready`: all healthy (`200`), each single dependency failing (`503` + deterministic check order), slow dependency exceeding `Timeout` (`503`), canceled request context (`503`), panic in probe (`503` without crashing), `HEAD` empty body, `POST` 405, concurrent `-race` execution proving probes execute concurrently rather than sequentially.
2. `TestTriageKeysAsset`:
   - `StaticHandler()` serves `GET /static/js/triage-keys.js` (`200`, `text/javascript; charset=utf-8`, `Cache-Control`, `ETag`, `StrictCSPHeader`), `If-None-Match` (`304`), `HEAD` (empty body).
   - Content assertions: zero raw hex/functional colors, zero `#`, zero external URLs, zero emojis, presence of all required bindings (`command-palette`, `shortcut-dialog`, `palette-search`, `safezone-overlay`, `toast-region`, `isEditableTarget` / editable element guard, `Shift`, `Escape`).

---

## 4. Slice 2: Dashboard Entrypoint (`cmd/dashboard/main.go` + `cmd/dashboard/main_test.go`)

### 4.1 Constants, Errors & Exported Functions (`package main`)
```go
const (
	TelegramWebhookRoute  = "/webhooks/telegram"
	defaultReadHeaderTime = 10 * time.Second
	defaultReadTime       = 30 * time.Second
	defaultIdleTime       = 120 * time.Second
	defaultShutdownGrace  = 15 * time.Second
)

var ErrDashboardInvalidConfig = errors.New("dashboard: invalid config")

type DashboardDeps struct {
	Probe     *web.ProbeHandler
	Queue     *web.QueueHandler
	Detail    *web.DetailHandler
	Signals   *web.SignalHandler
	Channels  *web.ChannelsHandler
	HealthSSE *web.GPUSSEHandler
	Analytics *web.AnalyticsHandler
	Webhook   http.Handler
}

func NewRouter(deps DashboardDeps) (http.Handler, error)
func NewHTTPServer(addr string, handler http.Handler) (*http.Server, error)
func ServeUntilCancel(ctx context.Context, srv *http.Server, ln net.Listener, logger *slog.Logger) error
```

### 4.2 Behavioral Invariants
1. `NewRouter(deps)` validates every field in `DashboardDeps` is non-nil (returning `ErrDashboardInvalidConfig` otherwise), mounts:
   - `web.StaticURLPrefix` (`"/static/"`) -> `web.StaticHandler()`
   - `deps.Probe.RegisterRoutes(mux)` (`/healthz`, `/ready`)
   - `deps.Queue.RegisterRoutes(mux)` (`/{$}`, `/review`, `/review/fragment`, `/api/runs/{wf_id}/priority`)
   - `deps.Detail.RegisterRoutes(mux)` (`/review/{wf_id}`, `/review/`, plus RangeProxy `/api/runs/{wf_id}/media/{path...}` and `/api/runs/{wf_id}/media-token`)
   - `deps.Signals.RegisterRoutes(mux)` (`/api/runs/{wf_id}/approve-script`, `approve-publish`, `reject`, `regen-scene`, `regenerate`, `reburn-subtitles`, `mark-manual-upload`, `manual-upload`)
   - `deps.Channels.RegisterRoutes(mux)` (`/channels`, `/api/channels/{slug}/schedule-pause`, `schedule-resume`, `oauth-reauth`, `oauth-verify`)
   - `deps.HealthSSE.RegisterRoutes(mux)` (`/health`, `/api/health/stream`, `/api/health/urgent-render`, `/api/health/reprobe`, `/api/health/retry-restore`)
   - `deps.Analytics.RegisterRoutes(mux)` (`/analytics`)
   - `TelegramWebhookRoute` (`"/webhooks/telegram"`) -> `deps.Webhook`
   - Wraps the `mux` with `web.SecurityHeadersMiddleware(mux)` so even 404/fallback responses carry hardened CSP/security headers.
2. `NewHTTPServer(addr, handler)` validates `strings.TrimSpace(addr) != ""` and `handler != nil`, sets `ReadHeaderTimeout: 10s`, `ReadTimeout: 30s`, `WriteTimeout: 0` (mandatory so SSE `/api/health/stream` and HTTP `206` video streaming never time out mid-stream), `IdleTimeout: 120s`, `MaxHeaderBytes: 1 << 20`.
3. `ServeUntilCancel(ctx, srv, ln, logger)` validates non-nil `ctx`, `srv`, `ln` (`ErrDashboardInvalidConfig`), starts `srv.Serve(ln)` in a goroutine, awaits `ctx.Done()` or immediate serve error, and on cancellation calls `srv.Shutdown(shutdownCtx)` with `defaultShutdownGrace`.
4. `run(ctx, logger)` loads `config.Load()`, connects `*db.Store` (`db.New`), `*s3store.Client` (`s3store.New`), Temporal `client.Client` (`client.Dial`), `*notify.Client` (`notify.NewClientFromConfig`), `*notify.WebhookHandler` (`notify.NewWebhookHandler`), `MediaTokenSigner` (`web.NewMediaTokenSigner`), `RangeProxy` (`web.NewRangeProxy`), builds `dashboardBackend` adapter, constructs all 7 `web` handlers, wires `NewRouter`, binds `fmt.Sprintf(":%d", cfg.Dashboard.Port)`, and runs `ServeUntilCancel`.
5. `main()` listens for `SIGINT`/`SIGTERM`, constructs structured JSON `slog.Logger` to `os.Stdout`, and runs `run(ctx, logger)` (logging sanitized error without secrets on failure and exiting `1`).

### 4.3 Test Coverage (`cmd/dashboard/main_test.go`, `<= 400` LOC)
1. Invalid config tests (`NewRouter` nil fields, `NewHTTPServer` blank addr/nil handler, `ServeUntilCancel` nil inputs).
2. Full route integration matrix via `httptest.NewServer` + `NewRouter` wired with real `web.New*` and `notify.NewWebhookHandler` instances: `GET /` (302 `/review`), `GET /static/js/triage-keys.js` (200 JS + CSP), `GET /healthz` (200), `GET /ready` (200 & 503), `GET /review` (200), `GET /channels` (200), `GET /health` (200), `GET /analytics` (200), `POST /webhooks/telegram` (mounted & rejects invalid secret), `GET /unknown` (404 + `StrictCSPHeader`).
3. `NewHTTPServer` timeout assertions (`WriteTimeout == 0`, `ReadHeaderTimeout > 0`, `ReadTimeout > 0`, `IdleTimeout > 0`).
4. Graceful shutdown & concurrency under `-race`: real `net.Listen("tcp", "127.0.0.1:0")` + `ServeUntilCancel` draining an in-flight request cleanly on `ctx` cancellation.
