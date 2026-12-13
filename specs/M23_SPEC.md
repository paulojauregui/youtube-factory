# Milestone M23 Specification: Dashboard CSS `@layer` Components & Base Semantic HTML Shell

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M23`
**Branch:** `agy-wt/M23`
**Primary Owner:** `@spark-coder` + `@product-designer`
**Target Files:**
- `internal/web/static/css/components.css`
- `internal/web/templates/base.html`
- `internal/web/templates_base_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/web && go test -v -race -run 'TestBaseTemplate|TestTokenEnforcement' ./internal/web/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package web` under `internal/web/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum` (do NOT modify `go.mod`, `go.sum`, `internal/web/assets.go`, `internal/web/assets_test.go`, or `internal/web/static/css/tokens.css`).
3. **Allowed Imports:** Go standard library only (`bytes`, `encoding/xml`, `fmt`, `html/template`, `io`, `io/fs`, `net/http`, `net/http/httptest`, `path`, `regexp`, `strings`, `sync`, `testing`, `unicode`).
4. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and standard library only.
5. **Design by Contract (DbC):** Every file header comment, type, and test/helper function in `internal/web/templates_base_test.go` MUST include structured Go doc comments containing explicit `Pre-conditions:` and `Post-conditions:` sections. `components.css` and `base.html` MUST also carry concise header comments documenting `Pre-conditions:` and `Post-conditions:`.
6. **Zero Emojis:** Prohibited everywhere in specs, CSS, HTML, Go comments, error messages, tests, and commit messages.
7. **Strict CSP & Zero External URLs:**
   - Zero `http://`, `https://`, unpkg, jsdelivr, or Google Fonts references in served CSS or HTML.
   - Inline HTML5 `<svg>` elements MUST OMIT `xmlns="http://www.w3.org/2000/svg"` (HTML5 parses `<svg>` natively without an XML namespace URL, preventing external-URL scan violations).
   - Zero inline `<script>` blocks and zero inline `style="..."` attributes in HTML templates.
8. **Strict Token Discipline:** `internal/web/static/css/tokens.css` is the sole file in `internal/web` permitted to contain raw color literals. `components.css` and `base.html` MUST reference `var(--*)` tokens (plus `transparent`, `currentColor`, `none`, `inherit`) exclusively.

---

## 2. `internal/web/static/css/components.css` Specification

### 2.1 Authorized Token Inventory (Exact Names Declared in `tokens.css`)

`components.css` MUST ONLY reference `var(--<name>)` custom properties from this exact list of 86 tokens declared in `internal/web/static/css/tokens.css`:

- **Surfaces:** `--bg-canvas`, `--bg-surface`, `--bg-elevated`, `--bg-overlay`, `--bg-video-stage`, `--scrim-backdrop`
- **Text:** `--text-primary`, `--text-secondary`, `--text-muted`, `--text-inverse`
- **Borders & Focus:** `--border-subtle`, `--border-default`, `--border-strong`, `--focus-ring`, `--focus-ring-offset`
- **Status Triads:**
  - `--status-approved-fg`, `--status-approved-bg`, `--status-approved-border`
  - `--status-pending-fg`, `--status-pending-bg`, `--status-pending-border`
  - `--status-generating-fg`, `--status-generating-bg`, `--status-generating-border`
  - `--status-quota-fg`, `--status-quota-bg`, `--status-quota-border`
  - `--status-degraded-fg`, `--status-degraded-bg`, `--status-degraded-border`
  - `--status-failed-fg`, `--status-failed-bg`, `--status-failed-border`
- **Typography:** `--font-sans`, `--font-mono`, `--text-xs`, `--text-sm`, `--text-base`, `--text-lg`, `--text-xl`, `--text-2xl`, `--leading-tight`, `--leading-snug`, `--leading-normal`
- **Spacing:** `--space-0`, `--space-1`, `--space-2`, `--space-3`, `--space-4`, `--space-5`, `--space-6`, `--space-8`, `--space-10`, `--space-12`
- **Radii:** `--radius-xs`, `--radius-sm`, `--radius-md`, `--radius-lg`, `--radius-pill`
- **Z-Index:** `--z-base`, `--z-sticky`, `--z-drawer`, `--z-popover`, `--z-modal`, `--z-toast`, `--z-palette`
- **Motion:** `--dur-fast`, `--dur-base`, `--ease-out`, `--pulse-generating`
- **CLS = 0 Geometry & Touch Ergonomics:** `--stage-aspect`, `--stage-max-width`, `--stage-max-width-4k`, `--queue-card-height`, `--quota-strip-height`, `--topbar-height`, `--mobile-thumbbar-height`, `--tap-target-min`, `--rail-queue-width`, `--rail-inspector-width`, `--skeleton-base`, `--skeleton-sheen`
- **Safe-Zone SVG Overlay:** `--safezone-dead-fill`, `--safezone-dead-stroke`, `--safezone-thumb-stroke`, `--safezone-ass-stroke`

**CRITICAL CSS HYGIENE:**
- Avoid CSS `#id` selectors in `components.css` (so no `#...` sequence can ever resemble a hex color literal). Use class selectors (`.main-workspace`, `.toast-region`, `.alert-region`, `.modal-dialog`, `.palette-dialog`) everywhere.
- Never write any raw hex (`#...`), `rgb(...)`, `rgba(...)`, `hsl(...)`, `hsla(...)`, `oklch(...)`, `oklab(...)`, `lab(...)`, `lch(...)`, or `color(...)` anywhere in `components.css` (not even in comments).

### 2.2 Cascade Layer Declaration & `@layer reset`

Top-level cascade order at top of `components.css`:
```css
@layer reset, tokens, layout, components, utilities;
```

`@layer reset`:
- `*, *::before, *::after { box-sizing: border-box; }`
- `html, body`: `margin: 0; padding: 0; background-color: var(--bg-canvas); color: var(--text-primary); font-family: var(--font-sans); font-size: var(--text-base); line-height: var(--leading-normal); overflow-x: clip; -webkit-font-smoothing: antialiased;`
- `h1, h2, h3, h4, p, ul, ol, dl, dd { margin: 0; }`
- `ul, ol { padding: 0; list-style: none; }`
- `a { color: inherit; text-decoration: none; }`
- `button, input, select, textarea { font: inherit; color: inherit; }`
- `img, svg, video { display: block; max-width: 100%; }`
- Global focus indicator (never `outline: none`):
  ```css
  :focus-visible {
    outline: 2px solid var(--focus-ring);
    outline-offset: var(--focus-ring-offset);
  }
  ```
- Mandatory reduced-motion contract:
  ```css
  @media (prefers-reduced-motion: reduce) {
    *, *::before, *::after {
      animation-duration: 0.01ms !important;
      animation-iteration-count: 1 !important;
      transition-duration: 0.01ms !important;
      scroll-behavior: auto !important;
    }
  }
  ```

### 2.3 `@layer layout` (Responsive Grid `375px` to `2560px`, Zero Horizontal Overflow)

- `.app-shell`: `min-height: 100dvh; display: flex; flex-direction: column; background-color: var(--bg-canvas); color: var(--text-primary);`
- `.topbar`: `position: sticky; top: 0; z-index: var(--z-sticky); min-height: var(--topbar-height); display: flex; align-items: center; justify-content: space-between; gap: var(--space-3); padding: var(--space-2) var(--space-4); background-color: var(--bg-surface); border-bottom: 1px solid var(--border-default);`
- `.topbar__brand`: `display: inline-flex; align-items: center; gap: var(--space-2); font-size: var(--text-sm); font-weight: 600; color: var(--text-primary); white-space: nowrap;`
- `.topbar__meta`: `display: flex; align-items: center; gap: var(--space-2); flex-wrap: wrap;`
- `.primary-nav`: `display: flex; align-items: center; gap: var(--space-1); flex-wrap: wrap;`
- `.quota-strip`: `min-height: var(--quota-strip-height); display: flex; align-items: center; justify-content: space-between; gap: var(--space-4); padding: var(--space-2) var(--space-4); background-color: var(--bg-surface); border-bottom: 1px solid var(--border-subtle);`
- `.main-workspace`: `flex: 1 1 auto; min-width: 0; width: 100%;`
- `.workspace-grid`:
  - Base (`375px` mobile / `< 768px`): `display: grid; grid-template-columns: minmax(0, 1fr); gap: var(--space-4); padding: var(--space-4); min-width: 0;`
  - `.workspace-grid > * { min-width: 0; }`
  - `.mobile-thumbbar`: `position: sticky; bottom: 0; z-index: var(--z-sticky); display: flex; align-items: center; gap: var(--space-2); padding: var(--space-2) var(--space-4); min-height: calc(var(--mobile-thumbbar-height) + env(safe-area-inset-bottom, 0px)); padding-bottom: calc(var(--space-2) + env(safe-area-inset-bottom, 0px)); background-color: var(--bg-surface); border-top: 1px solid var(--border-default);`
  - `.mobile-thumbbar .btn`: `flex: 1 1 0; min-height: var(--tap-target-min); min-width: var(--tap-target-min);`
- Breakpoint `@media (min-width: 768px)` (Tablet):
  - `.mobile-thumbbar { display: none; }`
  - `.queue-drawer`: `position: fixed; top: var(--topbar-height); bottom: 0; left: 0; width: 340px; max-width: 100%; z-index: var(--z-drawer); background-color: var(--bg-surface); border-right: 1px solid var(--border-default); overflow-y: auto;`
- Breakpoint `@media (min-width: 1200px)` (`1440px` Desktop Primary):
  - `.workspace-grid--two-pane`: `grid-template-columns: var(--rail-queue-width) minmax(0, 1fr); gap: 0; padding: 0;`
  - `.pane-scroll`: `height: calc(100dvh - var(--topbar-height) - var(--quota-strip-height)); overflow-y: auto; padding: var(--space-4);`
  - `.pane-rail`: `border-right: 1px solid var(--border-default); background-color: var(--bg-surface);`
  - `.queue-drawer`: `position: static; width: auto; border-right: 1px solid var(--border-default); z-index: var(--z-base);`
- Breakpoint `@media (min-width: 2048px)` (`2560px` Ultrawide / 4K):
  - `.workspace-grid--three-pane`: `grid-template-columns: var(--rail-queue-width) minmax(0, 1fr) var(--rail-inspector-width);`
  - `.pane-inspector`: `border-left: 1px solid var(--border-default); background-color: var(--bg-surface);`
  - `.video-stage`: `max-width: var(--stage-max-width-4k);`
- `.grid-slots`: `display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: var(--space-3);`
- `.kpi-grid`: `display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: var(--space-3);`

### 2.4 `@layer components`

- **Skip Link:**
  - `.skip-link`: visually positioned off-screen (`position: fixed; top: calc(-1 * var(--space-12)); left: var(--space-4); z-index: var(--z-palette); padding: var(--space-2) var(--space-4); background-color: var(--text-primary); color: var(--text-inverse); font-size: var(--text-sm); font-weight: 600; border-radius: var(--radius-sm);`)
  - `.skip-link:focus-visible`: `top: var(--space-2);`
- **Navigation & Pills:**
  - `.nav-link`: `display: inline-flex; align-items: center; min-height: 36px; padding: var(--space-1) var(--space-3); border-radius: var(--radius-sm); font-size: var(--text-sm); font-weight: 500; color: var(--text-secondary); border: 1px solid transparent; transition: background-color var(--dur-fast) var(--ease-out), color var(--dur-fast) var(--ease-out);`
  - `.nav-link:hover`: `color: var(--text-primary); background-color: var(--bg-elevated);`
  - `.nav-link[aria-current="page"]`: `color: var(--text-primary); background-color: var(--bg-elevated); border-color: var(--border-strong); font-weight: 600;`
  - `.telemetry-pill`: `display: inline-flex; align-items: center; gap: var(--space-2); padding: var(--space-1) var(--space-3); border-radius: var(--radius-pill); background-color: var(--bg-elevated); border: 1px solid var(--border-default); font-size: var(--text-xs); color: var(--text-secondary); white-space: nowrap;`
- **Buttons & Keycaps:**
  - `.btn`: `display: inline-flex; align-items: center; justify-content: center; gap: var(--space-2); min-height: 36px; padding: var(--space-2) var(--space-3); border-radius: var(--radius-md); border: 1px solid var(--border-strong); background-color: var(--bg-elevated); color: var(--text-primary); font-size: var(--text-sm); font-weight: 500; cursor: pointer; transition: background-color var(--dur-fast) var(--ease-out), border-color var(--dur-fast) var(--ease-out);`
  - `.btn:hover`: `background-color: var(--bg-overlay);`
  - `.btn--primary`: `background-color: var(--text-primary); color: var(--text-inverse); border-color: var(--text-primary); font-weight: 600;`
  - `.btn--secondary`: `background-color: var(--bg-elevated); color: var(--text-secondary); border-color: var(--border-strong);`
  - `.btn--approve`: `background-color: var(--status-approved-bg); color: var(--status-approved-fg); border-color: var(--status-approved-border); font-weight: 600;`
  - `.btn--danger`: `background-color: var(--status-failed-bg); color: var(--status-failed-fg); border-color: var(--status-failed-border); font-weight: 600;`
  - `.btn--ghost`: `background-color: transparent; color: var(--text-secondary); border-color: transparent;`
  - `.btn--touch`: `min-height: var(--tap-target-min); min-width: var(--tap-target-min);`
  - `.kbd`: `display: inline-flex; align-items: center; justify-content: center; min-width: 22px; padding: 0 var(--space-1); border-radius: var(--radius-xs); border: 1px solid var(--border-strong); background-color: var(--bg-canvas); color: var(--text-muted); font-family: var(--font-mono); font-size: var(--text-xs); line-height: var(--leading-snug);`
- **Six Semantic Status Badges & Spinner:**
  - `.status-badge`: `display: inline-flex; align-items: center; gap: var(--space-1); padding: var(--space-1) var(--space-2); border-radius: var(--radius-sm); border: 1px solid var(--border-default); font-size: var(--text-xs); font-weight: 600; letter-spacing: 0.05em; text-transform: uppercase; line-height: var(--leading-tight); white-space: nowrap;`
  - `.status-badge--approved`: `color: var(--status-approved-fg); background-color: var(--status-approved-bg); border-color: var(--status-approved-border);`
  - `.status-badge--pending`: `color: var(--status-pending-fg); background-color: var(--status-pending-bg); border-color: var(--status-pending-border);`
  - `.status-badge--generating`: `color: var(--status-generating-fg); background-color: var(--status-generating-bg); border-color: var(--status-generating-border);`
  - `.status-badge--quota`: `color: var(--status-quota-fg); background-color: var(--status-quota-bg); border-color: var(--status-quota-border);`
  - `.status-badge--degraded`: `color: var(--status-degraded-fg); background-color: var(--status-degraded-bg); border-color: var(--status-degraded-border);`
  - `.status-badge--failed`: `color: var(--status-failed-fg); background-color: var(--status-failed-bg); border-color: var(--status-failed-border);`
  - `.glyph-spin`: `animation: glyph-spin var(--pulse-generating) linear infinite;` with `@keyframes glyph-spin { to { transform: rotate(360deg); } }`
- **Panels, Cards, Queue Rows, Tables, Form Controls, Word Tape:**
  - `.panel`, `.card`, `.slot-card`: `background-color: var(--bg-surface); border: 1px solid var(--border-default); border-radius: var(--radius-md); padding: var(--space-4);`
  - `.queue-card`: `min-height: var(--queue-card-height); display: grid; grid-template-columns: 52px minmax(0, 1fr); gap: var(--space-3); padding: var(--space-2) var(--space-3); background-color: var(--bg-elevated); border: 1px solid var(--border-subtle); border-radius: var(--radius-md);`
  - `.queue-card.is-focused`: `border-color: var(--border-strong); background-color: var(--bg-overlay);`
  - `.data-table`: `width: 100%; border-collapse: collapse; font-size: var(--text-sm);` with `th` (`color: var(--text-muted); font-size: var(--text-xs); text-transform: uppercase; letter-spacing: 0.04em; border-bottom: 1px solid var(--border-default);`) and `td` (`border-bottom: 1px solid var(--border-subtle);`).
  - `.input`, `.select`, `.textarea`: `width: 100%; background-color: var(--bg-elevated); color: var(--text-primary); border: 1px solid var(--border-strong); border-radius: var(--radius-sm); padding: var(--space-2) var(--space-3); font-size: var(--text-sm);`
  - `.word-token`: `display: inline-flex; padding: var(--space-1) var(--space-2); border-radius: var(--radius-sm); border: 1px solid var(--border-subtle); background-color: var(--bg-elevated); color: var(--text-primary);`
  - `.word-token.is-active`: `border-color: var(--status-pending-border); background-color: var(--status-pending-bg); color: var(--status-pending-fg);`
- **9:16 Video Stage & Safe-Zone SVG Overlay:**
  - `.video-stage`: `position: relative; width: 100%; max-width: var(--stage-max-width); aspect-ratio: var(--stage-aspect); margin: 0 auto; background-color: var(--bg-video-stage); border: 1px solid var(--border-default); border-radius: var(--radius-lg); overflow: hidden;`
  - `.video-stage__media`: `width: 100%; height: 100%; object-fit: contain; background-color: var(--bg-video-stage);`
  - `.safezone-overlay`: `position: absolute; inset: 0; width: 100%; height: 100%; pointer-events: none; z-index: var(--z-sticky);`
  - `.sz-dead`: `fill: var(--safezone-dead-fill); stroke: var(--safezone-dead-stroke); stroke-width: 3;`
  - `.sz-thumb`: `fill: none; stroke: var(--safezone-thumb-stroke); stroke-width: 3;`
  - `.sz-ass`: `fill: none; stroke: var(--safezone-ass-stroke); stroke-width: 3;`
- **5-State Containers & `CLS = 0` Skeletons:**
  - `.state-empty`: `padding: var(--space-8) var(--space-4); text-align: center; background-color: var(--bg-surface); border: 1px solid var(--border-default); border-radius: var(--radius-md); color: var(--text-secondary);`
  - `.state-banner`: `display: flex; align-items: center; justify-content: space-between; gap: var(--space-3); padding: var(--space-3) var(--space-4); border-radius: var(--radius-md); border: 1px solid var(--border-default); background-color: var(--bg-surface); font-size: var(--text-sm);`
  - `.state-banner--degraded`: `background-color: var(--status-degraded-bg); border-color: var(--status-degraded-border); color: var(--status-degraded-fg);`
  - `.state-banner--error`: `background-color: var(--status-failed-bg); border-color: var(--status-failed-border); color: var(--status-failed-fg);`
  - `.skeleton`: `background: linear-gradient(90deg, var(--skeleton-base) 25%, var(--skeleton-sheen) 50%, var(--skeleton-base) 75%); background-size: 200% 100%; border-radius: var(--radius-sm); animation: skeleton-shimmer var(--pulse-generating) var(--ease-out) infinite;` with `@keyframes skeleton-shimmer { 0% { background-position: 200% 0; } 100% { background-position: -200% 0; } }`
  - `.skeleton-quota-strip`: `min-height: var(--quota-strip-height); width: 100%;`
  - `.skeleton-queue-card`: `height: var(--queue-card-height); display: grid; grid-template-columns: 52px minmax(0, 1fr); gap: var(--space-3); padding: var(--space-2) var(--space-3); border: 1px solid var(--border-subtle); border-radius: var(--radius-md); background-color: var(--bg-surface);`
  - `.skeleton-queue-thumb`: `width: 52px; aspect-ratio: var(--stage-aspect);`
  - `.skeleton-line`: `width: 100%; border-radius: var(--radius-xs);`
  - `.skeleton-line--title`: `height: 14px;`
  - `.skeleton-line--meta`: `height: 12px; width: 65%;`
  - `.skeleton-stage`: `width: 100%; max-width: var(--stage-max-width); aspect-ratio: var(--stage-aspect); margin: 0 auto; background-color: var(--bg-video-stage); border: 1px solid var(--border-default); border-radius: var(--radius-lg);`
  - `.skeleton-slot-card`: `min-height: 88px; border-radius: var(--radius-md);`
  - `.skeleton-kpi-card`: `min-height: 96px; border-radius: var(--radius-md);`
  - `.skeleton-table-row`: `height: 76px; border-radius: var(--radius-sm);`
  - `.htmx-indicator`: `opacity: 0; transition: opacity var(--dur-fast) var(--ease-out);`
  - `.htmx-request .htmx-indicator, .htmx-request.htmx-indicator`: `opacity: 1;`
  - `.htmx-swapping`: `opacity: 0.7; transition: opacity var(--dur-fast) var(--ease-out);`
- **Native `<dialog>` Modals & Live Regions:**
  - `.modal-dialog`: `margin: auto; width: min(560px, calc(100vw - var(--space-8))); max-height: calc(100dvh - var(--space-8)); padding: 0; background-color: var(--bg-overlay); color: var(--text-primary); border: 1px solid var(--border-strong); border-radius: var(--radius-lg); z-index: var(--z-modal);`
  - `.modal-dialog::backdrop`: `background-color: var(--scrim-backdrop);`
  - `.palette-dialog`: `z-index: var(--z-palette);`
  - `.modal-dialog__header`: `display: flex; align-items: center; justify-content: space-between; gap: var(--space-3); padding: var(--space-3) var(--space-4); border-bottom: 1px solid var(--border-default);`
  - `.modal-dialog__body`: `padding: var(--space-4); overflow-y: auto;`
  - `.modal-dialog__footer`: `display: flex; align-items: center; justify-content: flex-end; gap: var(--space-2); padding: var(--space-3) var(--space-4); border-top: 1px solid var(--border-subtle);`
  - `.alert-region`: `padding: 0 var(--space-4);`
  - `.toast-region`: `position: fixed; right: var(--space-4); bottom: var(--space-4); z-index: var(--z-toast); display: flex; flex-direction: column; gap: var(--space-2); max-width: min(420px, calc(100vw - var(--space-8)));`
  - `.toast`: `display: flex; align-items: center; justify-content: space-between; gap: var(--space-3); padding: var(--space-3) var(--space-4); background-color: var(--bg-overlay); color: var(--text-primary); border: 1px solid var(--border-strong); border-radius: var(--radius-md); font-size: var(--text-sm);`

### 2.5 `@layer utilities`

- `.sr-only`: standard visually-hidden clip pattern (`position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0, 0, 0, 0); white-space: nowrap; border: 0;`)
- `.tnum`: `font-variant-numeric: tabular-nums; font-feature-settings: "tnum" 1;`
- `.mono-tnum`: `font-family: var(--font-mono); font-variant-numeric: tabular-nums; font-feature-settings: "tnum" 1;`
- `.min-w-0`: `min-width: 0;`
- `.truncate-2`: `display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden;`
- `.hidden`: `display: none;`

---

## 3. `internal/web/templates/base.html` Specification

`internal/web/templates/base.html` defines two templates:
1. `{{define "base"}}...{{end}}` — the canonical semantic HTML5 document shell.
2. `{{define "status_badge"}}...{{end}}` — the reusable WCAG 2.2 AA status triad (`color` + `16x16` SVG glyph + uppercase label).

### 3.1 Nil-Safe Template Data Contract

Executing `"base"` MUST succeed without runtime errors when passed `nil`, an empty `map[string]any{}`, or a struct containing any subset of fields:
- `.ActiveNav` (`"review"`, `"channels"`, `"health"`, `"analytics"`) — guard every comparison as `{{if and . .ActiveNav (eq .ActiveNav "review")}}` (or `{{if .}}` around field accesses so Go `html/template` never fails on `nil` interface values or missing keys when using `index`/field checks). Note: in Go `html/template`, `{{if .ActiveNav}}` on a `nil` data value evaluates cleanly to false, and `{{if and .ActiveNav (eq .ActiveNav "review")}}` evaluates cleanly for both `nil`, `map[string]any{}`, and structs! Verify all field accesses use safe `{{if .Field}}` guards.
- Optional topbar summary fields (with clean defaults when unset):
  - `.QuotaUsed` / `.QuotaLimit` (e.g. default `-- / 6 slots`)
  - `.GPUWindowLabel` (e.g. default `GPU WINDOW: IDLE (NEXT 00:30 PT)`)

### 3.2 `base` Document Landmarks & Element Order

1. `<!DOCTYPE html>` and `<html lang="en">`
2. `<head>`:
   - `<meta charset="utf-8">`
   - `<meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">`
   - `<title>{{block "title" .}}Shorts Factory Console{{end}}</title>`
   - `<link rel="stylesheet" href="/static/css/tokens.css">`
   - `<link rel="stylesheet" href="/static/css/components.css">`
   - `<script src="/static/vendor/htmx-2.0.4.min.js" defer></script>`
   - `{{block "head" .}}{{end}}`
3. `<body class="app-shell">`:
   - **First focusable child:** `<a class="skip-link" href="#main-content">Skip to main content</a>`
   - **`<header class="topbar">`** containing:
     - Brand link `<a class="topbar__brand" href="/review">Shorts Factory</a>`
     - `<nav class="primary-nav" aria-label="Primary">` with links:
       - `<a class="nav-link" href="/review"{{if and .ActiveNav (eq .ActiveNav "review")}} aria-current="page"{{end}}>Review</a>`
       - `<a class="nav-link" href="/channels"{{if and .ActiveNav (eq .ActiveNav "channels")}} aria-current="page"{{end}}>Channels</a>`
       - `<a class="nav-link" href="/health"{{if and .ActiveNav (eq .ActiveNav "health")}} aria-current="page"{{end}}>Health</a>`
       - `<a class="nav-link" href="/analytics"{{if and .ActiveNav (eq .ActiveNav "analytics")}} aria-current="page"{{end}}>Analytics</a>`
     - Telemetry strip (`div.topbar__meta`):
       - Quota pill (`.telemetry-pill.tnum`)
       - GPU window pill (`.telemetry-pill.tnum`)
       - Command Palette trigger button: `<button type="button" class="btn btn--secondary" data-dialog-target="command-palette" aria-haspopup="dialog" aria-controls="command-palette">Search <kbd class="kbd">/</kbd></button>`
       - Shortcut Cheat Sheet trigger button: `<button type="button" class="btn btn--ghost" data-dialog-target="shortcut-dialog" aria-haspopup="dialog" aria-controls="shortcut-dialog" aria-label="Keyboard shortcuts"><kbd class="kbd">?</kbd></button>`
   - `{{block "quota_strip" .}}{{end}}`
   - **Assertive Alert Region:** `<div id="alert-region" class="alert-region" role="alert" aria-live="assertive" aria-atomic="true">{{block "alerts" .}}{{end}}</div>`
   - **Main Landmark:** `<main id="main-content" class="main-workspace" tabindex="-1">{{block "content" .}}{{end}}</main>`
   - **Polite Toast Region:** `<div id="toast-region" class="toast-region" role="status" aria-live="polite" aria-atomic="true"></div>`
   - **Three Native `<dialog>` Modals (Zero inline `<script>`, zero `style=`, `<form method="dialog">` close):**
     1. `<dialog id="command-palette" class="modal-dialog palette-dialog" aria-labelledby="command-palette-title">` with `<h2 id="command-palette-title">Command Palette</h2>`, `<form method="dialog"><button type="submit" class="btn btn--ghost" aria-label="Close command palette">Esc</button></form>`, `<label class="sr-only" for="palette-search">Jump to route or run</label><input id="palette-search" class="input" type="search" placeholder="Jump to route, channel, or workflow ID...">`, and quick navigation links (`/review`, `/channels`, `/health`, `/analytics`).
     2. `<dialog id="shortcut-dialog" class="modal-dialog" aria-labelledby="shortcut-dialog-title">` with `<h2 id="shortcut-dialog-title">Keyboard Shortcuts</h2>`, `<form method="dialog"><button type="submit" class="btn btn--ghost" aria-label="Close keyboard shortcuts">Esc</button></form>`, and a semantic `<table class="data-table">` listing the conflict-free bindings (`j`/`k`, `Enter`, `Space`, `,`/`.`, `[`/`]`, `1`-`9`, `<`/`>`, `a`, `x`, `r`, `s`, `m`, `Shift+J`/`Shift+K`, `Cmd+K` / `/`, `?`, `Escape`).
     3. `<dialog id="action-modal" class="modal-dialog" aria-labelledby="action-modal-title">` with `<h2 id="action-modal-title">{{block "modal_title" .}}Confirm Action{{end}}</h2>`, `<form method="dialog"><button type="submit" class="btn btn--ghost" aria-label="Close dialog">Esc</button></form>`, and `<div id="action-modal-body" class="modal-dialog__body">{{block "modal_body" .}}{{end}}</div>`.
   - `{{block "scripts" .}}{{end}}`

### 3.3 `status_badge` Template Contract

Accepts a data value with `.State` (or `.Key`) and optional `.Label`. Supports all 6 semantic states (`approved`, `pending`, `generating`, `quota`, `degraded`, `failed`).
Each renders `<span class="status-badge status-badge--<key>">` containing the exact `16x16` SVG glyph from `docs/DESIGN_SYSTEM.md` Section 3.3 (WITHOUT `xmlns` attribute) and the uppercase text label:
- `approved`: `<circle cx="8" cy="8" r="6"/><path d="M5.5 8.2L7.2 9.9L10.8 6.3"/>` -> default label `APPROVED`
- `pending`: `<circle cx="8" cy="8" r="6"/><path d="M8 4.8V8L10.2 9.4"/>` -> default label `PENDING`
- `generating`: `<svg class="glyph-spin" width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" aria-hidden="true"><circle cx="8" cy="8" r="6" opacity="0.25"/><path d="M8 2A6 6 0 0 1 14 8"/></svg>` -> default label `GENERATING`
- `quota`: `<rect x="2.25" y="2.25" width="11.5" height="11.5" rx="2.5"/><path d="M6.25 5.5V10.5M9.75 5.5V10.5"/>` -> default label `QUOTA DEFERRED`
- `degraded`: `<path d="M8 2.2L14.2 13.2H1.8L8 2.2Z"/><path d="M8 6.4V9.5"/><circle cx="8" cy="11.4" r="0.6" fill="currentColor" stroke="none"/>` -> default label `DEGRADED`
- `failed`: `<circle cx="8" cy="8" r="6"/><path d="M5.7 5.7L10.3 10.3M10.3 5.7L5.7 10.3"/>` -> default label `FAILED`

---

## 4. `internal/web/templates_base_test.go` Specification

All functions and types MUST include Design-by-Contract doc comments (`Pre-conditions:` / `Post-conditions:`).

### 4.1 `func TestBaseTemplate(t *testing.T)` (with `t.Parallel()`)

Subtests via `t.Run(...)`:
1. **`ComponentsCSSServedViaStaticHandler`**:
   - Reads `"css/components.css"` via `ReadStaticAsset`.
   - Requests `GET /static/css/components.css` on `StaticHandler()`: asserts HTTP `200`, `Content-Type: text/css; charset=utf-8`, `Cache-Control: CacheControlStatic`, `Content-Security-Policy: StrictCSPHeader`, non-empty `ETag`, and response body matching `ReadStaticAsset`.
2. **`ComponentsCSSLayerResponsiveAndCLSContracts`**:
   - Verifies `@layer reset, tokens, layout, components, utilities;`, `@layer reset`, `@layer layout`, `@layer components`, `@layer utilities`.
   - Verifies `@media (prefers-reduced-motion: reduce)`, breakpoints `768px`, `1200px`, `2048px`, `:focus-visible`, `.skip-link`, `.safezone-overlay`, `.sz-dead`, `.sz-thumb`, `.sz-ass`, `.skeleton-quota-strip`, `.skeleton-queue-card`, `.skeleton-stage`, `.tnum`, `.mono-tnum`.
   - Extracts all custom properties declared in `tokens.css` (`--name:`) and asserts every `var(--name)` referenced in `components.css` exists in `tokens.css`.
3. **`BaseHTMLWCAGLandmarksAndAssets`**:
   - Parses `base.html` from `TemplatesFS()` with `html/template`.
   - Renders with `nil`, `map[string]any{}`, each active route (`review`, `channels`, `health`, `analytics`), and an extended child template overriding `title` and `content`.
   - Parses rendered HTML using `encoding/xml` configured for HTML5 (`dec.Strict = false`, `dec.AutoClose = xml.HTMLAutoClose`, `dec.Entity = xml.HTMLEntity`) or structured DOM token walk to verify:
     - Starts with `<!DOCTYPE html>` and `<html lang="en">`.
     - First focusable link in `<body>` is `<a class="skip-link" href="#main-content">` appearing before `<header>` and `<main>`.
     - `<header>` contains `<nav aria-label="Primary">` with links `/review`, `/channels`, `/health`, `/analytics`, and exactly one `aria-current="page"` matching `.ActiveNav`.
     - `<main id="main-content" tabindex="-1">` wraps the `content` block.
     - `#alert-region` has `role="alert"` and `aria-live="assertive"`.
     - `#toast-region` has `role="status"` and `aria-live="polite"`.
     - All 3 native `<dialog>` elements (`command-palette`, `shortcut-dialog`, `action-modal`) exist, each has `aria-labelledby` whose target `id` exists in the document, and each contains `<form method="dialog">`.
     - `<link rel="stylesheet" href="/static/css/tokens.css">` precedes `<link rel="stylesheet" href="/static/css/components.css">`.
     - `<script src="/static/vendor/htmx-2.0.4.min.js" defer></script>` is present with empty script body; zero other `<script>` tags with inline code.
     - Zero `http://` or `https://` strings and zero Unicode emojis (`r >= 0x1F300`).
4. **`StatusBadgeTriads`**:
   - Renders `status_badge` for all 6 states (`approved`, `pending`, `generating`, `quota`, `degraded`, `failed`) plus a custom `.Label` override (`SCRIPT GATE` for `pending`).
   - Asserts `status-badge--<key>`, inline `<svg` (`width="16"`, `height="16"`, `viewBox="0 0 16 16"`, `aria-hidden="true"`), `class="glyph-spin"` on `generating`, and expected uppercase label text.
5. **`ConcurrentRendering`**:
   - Spawns 16 goroutines rendering `"base"` concurrently under `-race` and asserts identical valid output with zero errors.

### 4.2 `func TestTokenEnforcement(t *testing.T)` (with `t.Parallel()`)

Subtests via `t.Run(...)`:
1. **`EmbeddedWebTreeZeroRawColorLiterals`**:
   - Walks `EmbeddedFS` across every `.css`, `.html`, and `.js` file, skipping `static/vendor/` and `static/css/tokens.css`.
   - Asserts that `static/css/components.css` and `templates/base.html` are among the scanned files.
   - Implements a line-preserving scanner helper `scanTokenViolations(relPath string, src string) []tokenViolation`:
     - Strips `/* ... */` comments (for `.css`/`.js`), `<!-- ... -->` and `{{/* ... */}}` comments (for `.html`), and `// ...` line comments (for `.js`), replacing stripped characters with spaces (preserving `\n` so line numbers remain exact).
     - Masks fragment-only `href="#..."` / `href='#...'` and `<use href="#...">` attributes before hex scanning.
     - Rejects any match for:
       1. Hex color literal: `#[0-9a-fA-F]{3,8}\b`
       2. Functional color literal: `(?i)\b(rgb|rgba|hsl|hsla|oklch|oklab|lab|lch|color)\s*\(`
       3. Inline HTML style attribute (when `strings.HasSuffix(relPath, ".html")`): `(?i)\bstyle\s*=`
     - Reports exact `file:line: violation` on failure.
   - Also verifies every `var(--<name>)` reference across scanned `.css` files is declared in `static/css/tokens.css`.
2. **`EnforcementScannerRejectsSyntheticViolations`**:
   - Table-driven unit test calling `scanTokenViolations` on synthetic inputs:
     - Must catch: `#fff`, `#0A0A0C`, `#0a0a0cff`, `rgb(10, 10, 12)`, `rgba(0, 0, 0, 0.5)`, `hsl(0, 0%, 50%)`, `hsla(0, 0%, 50%, 0.5)`, `oklch(0.5 0.01 180)`, `color(display-p3 1 0 0)`, `<div style="color: red">` (verifying exact 1-based line numbers).
     - Must allow: `var(--bg-canvas)`, `href="#main-content"`, `href="#abc"`, `transparent`, `currentColor`, and color literals inside `/* ... */` or `<!-- ... -->` comments.
