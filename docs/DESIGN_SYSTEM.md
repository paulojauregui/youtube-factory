# Headless YouTube Shorts Factory: Design System & 1080x1920 Visual Specification

**Status:** Gate 1 Normative Contract (`M01`)  
**Owner:** Staff Product & Visual Systems Designer (`@product-designer`)  
**Target Surfaces:** Operator Triage Console (`https://shorts.paulojauregui.com`) and 7-Channel `1080x1920` Shorts Rendering Pipeline (`config/channels.yaml`, `ml/aligner`, `ml/image`, `internal/composite`)  
**Downstream Consumers:** `M02` (`channels.yaml`), `M11` (`internal/composite`), `M14`–`M17` (`ml/{tts,aligner,image,video}`), `M22`–`M28` (`internal/web`, `cmd/dashboard`), and `M30` (`docs/GATE3_AUDIT.md`)

---

## 1. Design Philosophy & Zero-Node CSS `@layer` Architecture

### 1.1 Broadcast-Neutral Dark-Room Grading Surface

Reviewing 7 visually distinct YouTube Shorts channels side-by-side (`history`, `tech-news`, `stock-market`, `celebrity`, `politics-laws`, `science`, `true-crime`) requires an operator console engineered like a broadcast color-grading suite rather than a tinted SaaS dashboard. Simultaneous contrast and chromatic adaptation cause saturated slate-blue or warm-gray UI chrome to distort human perception of skin tones, LUT white balance, and subtitle contrast inside the `9:16` frame.

1. **Achromatic Surround Discipline:** Every background surface token (`--bg-canvas` through `--bg-overlay`) operates within `<= 4%` perceptual chroma (`OKLCH C <= 0.012`) against pure `#000000` (`--bg-video-stage`) directly behind the `<video>` viewport.
2. **Color Reserved Strictly for Meaning:** UI chrome never uses decorative gradients, ambient glow blobs, or brand-tinted backgrounds. Chromatic hue appears in exactly two controlled domains:
   * **Operator Console:** The 6 WCAG 2.2 AA semantic status triads (`APPROVED`, `PENDING`, `GENERATING`, `QUOTA DEFERRED`, `DEGRADED`, `FAILED`) and explicit safe-zone overlay masks (`s`).
   * **Rendered Media:** The `1080x1920` video stage, keyframe cards, and per-channel `.cube` LUT + ASS active-word colors.
3. **Zero-Jitter Telemetry:** Every numeric indicator affecting triage velocity or YouTube quota safety enforces `font-variant-numeric: tabular-nums` via `.tnum`.

### 1.2 Zero-Node Delivery Stack & CSP Contract

The operator console executes inside a single Go binary (`cmd/dashboard`, `CGO_ENABLED=0`, `distroless/static:nonroot`) with **zero Node.js build pipeline**, **zero npm dependencies**, and **zero external CDN requests**:

* **Server Rendering:** Go `html/template` compiled from `internal/web/templates/*.html` via `//go:embed`.
* **Hypermedia Interactivity:** Locally vendored `internal/web/static/vendor/htmx-2.0.4.min.js` + zero-dependency `internal/web/static/js/triage-keys.js` (`< 80 LoC`) embedded via `//go:embed` (`internal/web/assets.go`).
* **Native CSS Cascade Layers:** Strict 5-layer cascade declared at the top of `internal/web/static/css/components.css`:
  ```css
  @layer reset, tokens, layout, components, utilities;
  ```
  * `internal/web/static/css/tokens.css` defines all `:root` CSS custom properties inside `@layer tokens { ... }`. It is the **sole file** in `internal/web` permitted to contain raw color literals.
  * `internal/web/static/css/components.css` defines `@layer reset`, `@layer layout`, `@layer components`, and `@layer utilities`, consuming exclusively `var(--*)` tokens (plus `transparent`, `currentColor`, `none`, and `inherit`).
* **Strict Content Security Policy (HTTP Header on Every Response):**
  ```http
  Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self'; connect-src 'self'; font-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'
  ```
  No inline `<script>`, no inline `style="..."` attributes with color literals, and no external Google Fonts / unpkg / jsdelivr links.

### 1.3 Automated CI Token Enforcement Rule (`TestTokenEnforcement`)

`M23` (`internal/web/templates_base_test.go`) MUST implement `TestTokenEnforcement(t *testing.T)` against the embedded/source web tree (`internal/web/static/css/components.css`, `internal/web/templates/*.html`, `internal/web/static/js/*.js`, excluding `internal/web/static/vendor/` and `internal/web/static/css/tokens.css`):

* **Forbidden Patterns (after stripping `/* ... */` CSS/JS comments and HTML `<!-- ... -->` comments):**
  1. Hex color literals: `#[0-9a-fA-F]{3,8}\b` (except URL fragment `#id` references inside `href="#..."` or SVG `<use href="#...">`).
  2. Functional color literals: `\b(rgb|rgba|hsl|hsla|oklch|oklab|lab|lch|color)\s*\(`.
  3. Inline style attributes in HTML templates: `\bstyle\s*=`.
* **Failure Mode:** Any match fails `go test -v -race ./internal/web/...` with exact file path, line number, and offending token so un-tokenized colors never reach `main`.

---

## 2. Achromatic Dark Surface Tokens & Text / Border / Focus Hierarchy

### 2.1 Surface Elevation Hierarchy (`internal/web/static/css/tokens.css`)

Depth is communicated through 4 controlled luminance steps plus a pure black media stage (`#000000`), paired with `1px` structural hairlines rather than diffuse shadows.

| Token | Value | Role | Perceptual Neutrality |
| :--- | :--- | :--- | :--- |
| `--bg-canvas` | `#0A0A0C` | Primary viewport canvas, workspace gutter | Near-black neutral (`L* ~ 2.7`, `OKLCH C = 0.004`) |
| `--bg-surface` | `#121215` | Queue rail, inspector panels, data tables, quota strip | Step +1 (`L* ~ 5.8`, `OKLCH C = 0.005`) |
| `--bg-elevated` | `#1A1A1F` | Cards, active queue item, hovered row, form inputs | Step +2 (`L* ~ 9.6`, `OKLCH C = 0.008`) |
| `--bg-overlay` | `#23232A` | Native `<dialog>` modals, command palette, popovers, toasts | Step +3 (`L* ~ 14.0`, `OKLCH C = 0.011`) |
| `--bg-video-stage` | `#000000` | `9:16` `<video>` player & thumbnail letterbox backdrop | Pure black (`L* = 0.0`, `C = 0.000`) |

### 2.2 Text, Border & Focus Tokens (WCAG 2.2 AA Verified)

All contrast ratios below are mathematically computed against sRGB relative luminance (`>= 4.5:1` for normal text, `>= 3.0:1` for interactive UI borders and focus indicators).

| Token | Value | Verified Contrast Ratios | Usage Contract |
| :--- | :--- | :--- | :--- |
| `--text-primary` | `#F2F2F4` | `17.69:1` on canvas, `16.72:1` on surface, `13.96:1` on overlay | Headings, Short titles, active telemetry values, primary CTAs |
| `--text-secondary` | `#B4B4BA` | `9.59:1` on canvas, `9.06:1` on surface, `7.57:1` on overlay | Metadata labels, scene prose, secondary buttons, timestamps |
| `--text-muted` | `#8F8F96` | `6.16:1` on canvas, `5.82:1` on surface, `4.86:1` on overlay | Table column headers, keycap hints, inactive tab labels |
| `--text-inverse` | `#0A0A0C` | `17.69:1` on `--text-primary` (`#F2F2F4`) | High-contrast text inside inverted neutral primary action chips |
| `--border-subtle` | `#242428` | Structural divider (`1px`) | Internal card separators, table row rules |
| `--border-default` | `#34343A` | Panel framing (`1px`) | Rail edges, non-interactive containers, badge default hairlines |
| `--border-strong` | `#6D6D73` | `3.85:1` on canvas, `3.64:1` on surface, `3.04:1` on overlay | Interactive input borders, secondary button borders, active card border |
| `--focus-ring` | `#E5E5E8` | `15.73:1` on canvas, `14.87:1` on surface, `12.42:1` on overlay | `2px solid var(--focus-ring)` on `:focus-visible` |
| `--focus-ring-offset` | `2px` | N/A | `outline-offset: var(--focus-ring-offset)` across all focusable elements |
| `--scrim-backdrop` | `rgba(0, 0, 0, 0.78)` | N/A | `::backdrop` behind `<dialog>` reject/regen/palette modals |

### 2.3 Canonical `:root` Surface & Hierarchy Block (`tokens.css`)

```css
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
  }
}
```

---

## 3. Six Semantic Status Triads (Color + SVG Glyph + Uppercase Label)

No status indicator may ever rely on color alone (WCAG 2.2 Success Criterion 1.4.1). Every status badge renders an atomic **triad**:
1. **Color tokens:** `--status-<state>-fg`, `--status-<state>-bg`, `--status-<state>-border`.
2. **Inline `16x16` SVG glyph:** `width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"`.
3. **Uppercase label:** `font-size: var(--text-xs)`, `font-weight: 600`, `letter-spacing: 0.05em`, `text-transform: uppercase`.

### 3.1 Status Triad Token & Contrast Table

| Triad | Mapped Backend / Workflow States | `--status-*-fg` | `--status-*-bg` | `--status-*-border` | Contrast (`fg / bg` | `fg / surface` | `border / surface`) | Uppercase Label |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Approved** | `APPROVED`, `PUBLISHED`, `PUBLISHED_MANUAL`, `HEALTHY`, `OAUTH_VALID` | `#4ADE80` | `#112419` | `#2E7D4B` | `9.34:1` \| `10.73:1` \| `3.70:1` | `APPROVED` |
| **2. Pending** | `AWAITING_SCRIPT_GATE`, `AWAITING_FINAL_REVIEW`, `PENDING` | `#FBBF24` | `#261E0D` | `#8A6618` | `9.87:1` \| `11.20:1` \| `3.56:1` | `PENDING` |
| **3. Generating** | `DISCOVERING`, `SCRIPTING`, `PREPROD`, `READY_FOR_VIDEO_WINDOW`, `RENDERING`, `COMPOSITING` | `#60A5FA` | `#101E33` | `#3266AD` | `6.58:1` \| `7.35:1` \| `3.24:1` | `GENERATING` |
| **4. Quota Deferred** | `QUOTA_DEFERRED` | `#C084FC` | `#211430` | `#7D48BD` | `6.58:1` \| `7.08:1` \| `3.15:1` | `QUOTA DEFERRED` |
| **5. Degraded** | `DEGRADED`, `STOCK_FALLBACK`, `TIER_DOWNGRADE`, `BACKLOG_HIGH` | `#FB923C` | `#29180D` | `#9A4F1C` | `7.54:1` \| `8.26:1` \| `3.12:1` | `DEGRADED` |
| **6. Failed** | `FAILED`, `REJECTED`, `EXPIRED_UNREVIEWED`, `YT_OAUTH_EXPIRED`, `UNCONFIGURED` | `#F87171` | `#2B1214` | `#AD3A40` | `6.33:1` \| `6.76:1` \| `3.08:1` | `FAILED` |

### 3.2 CSS Custom Properties (`tokens.css`)

```css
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
```

### 3.3 Exact `16x16` SVG Glyph Geometry Contract

Templates MUST use the exact `viewBox="0 0 16 16"` paths below inside `<span class="status-badge status-badge--<key>">` so each state remains distinct even under monochrome/color-blind simulation:

1. **`APPROVED` (Check inside circle):**
   ```xml
   <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
     <circle cx="8" cy="8" r="6"/>
     <path d="M5.5 8.2L7.2 9.9L10.8 6.3"/>
   </svg>
   ```
2. **`PENDING` (Clock / await gate):**
   ```xml
   <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
     <circle cx="8" cy="8" r="6"/>
     <path d="M8 4.8V8L10.2 9.4"/>
   </svg>
   ```
3. **`GENERATING` (Open arc spinner; rotates only when `prefers-reduced-motion: no-preference`):**
   ```xml
   <svg class="glyph-spin" width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" aria-hidden="true">
     <circle cx="8" cy="8" r="6" opacity="0.25"/>
     <path d="M8 2A6 6 0 0 1 14 8"/>
   </svg>
   ```
4. **`QUOTA DEFERRED` (Vertical pause bars inside rounded frame):**
   ```xml
   <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" aria-hidden="true">
     <rect x="2.25" y="2.25" width="11.5" height="11.5" rx="2.5"/>
     <path d="M6.25 5.5V10.5M9.75 5.5V10.5"/>
   </svg>
   ```
5. **`DEGRADED` (Warning triangle with vertical exclamation):**
   ```xml
   <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
     <path d="M8 2.2L14.2 13.2H1.8L8 2.2Z"/>
     <path d="M8 6.4V9.5"/>
     <circle cx="8" cy="11.4" r="0.6" fill="currentColor" stroke="none"/>
   </svg>
   ```
6. **`FAILED` (Diagonal cross inside octagon/circle):**
   ```xml
   <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" aria-hidden="true">
     <circle cx="8" cy="8" r="6"/>
     <path d="M5.7 5.7L10.3 10.3M10.3 5.7L5.7 10.3"/>
   </svg>
   ```

---

## 4. Typography Scale & Universal `.tnum` Telemetry Rule

### 4.1 Zero-CDN Font Stacks

Dashboard CSS uses native OS and locally available grotesque/monospace stacks (`font-src 'self'`), guaranteeing `0ms` external font fetch latency and zero FOUT/CLS:

```css
    /* 5. Typography Stacks */
    --font-sans: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", "Inter", system-ui, sans-serif;
    --font-mono: ui-monospace, "SFMono-Regular", "JetBrains Mono", "Liberation Mono", Menlo, Consolas, monospace;
```

*(Note: The 7 bundled OFL fonts in `assets/fonts/` are strictly for video subtitle/thumbnail rendering inside `ml/aligner`, `ml/image`, and `internal/composite`—they are never loaded into the operator browser DOM.)*

### 4.2 Type Scale Tokens

| Token | Size (`rem` / `px`) | Line Height | Weight | Tracking | Primary Use |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `--text-xs` | `0.75rem` (`12px`) | `1.33` (`16px`) | `600` (badges) / `400` (hints) | `+0.04em` (caps) | Status badges, keycap hints, queue metadata, table headers |
| `--text-sm` | `0.875rem` (`14px`) | `1.43` (`20px`) | `400` / `500` | `0` | Queue titles, form labels, script scenes, table cells |
| `--text-base` | `1rem` (`16px`) | `1.50` (`24px`) | `400` / `500` | `0` | Body prose, error explanations, dialog descriptions |
| `--text-lg` | `1.125rem` (`18px`) | `1.33` (`24px`) | `600` | `-0.01em` | Section headers, inspector Short title, panel headings |
| `--text-xl` | `1.25rem` (`20px`) | `1.30` (`26px`) | `600` | `-0.015em` | Page titles (`/review`, `/channels`, `/health`, `/analytics`) |
| `--text-2xl` | `1.5rem` (`24px`) | `1.25` (`30px`) | `700` | `-0.02em` | Hero KPI numbers (Daily Quota `N / 6`, GB10 UMA, RPM) |

```css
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
```

### 4.3 Universal `.tnum` Telemetry Rule

Every numerical telemetry cell, timer, or financial figure MUST apply `.tnum` (and `--font-mono` for hashes, workflow IDs, timestamps, timecodes, and byte/bitrate readouts):

```css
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

**Mandatory `.tnum` Coverage List (Enforced in Gate 3 Audit):**
1. PT Quota strip (`04 / 06 slots`, `6,600 / 10,000 units`, `Resets in 03:42:18 PT`).
2. Queue TTL countdowns (`Expires in 18h 22m`) and batch window countdown (`Next GPU window 00:30 PT`).
3. Scene durations (`4.82s`), total Short duration (`42.10s`), and video scrubber timecodes (`00:14.12 / 00:42.10`).
4. File sizes (`28.4 MB`), video bitrates (`6,420 kbps`), contact sheet sizes (`312 KB`), and render durations (`38m 14s`).
5. GPU telemetry (`94.2 / 128.0 GiB UMA`, `54.8 GiB peak`, `30s` heartbeat age).
6. Analytics columns (`Views`, `Engaged Views`, `AVD (s)`, `AVP (%)`, `VVSA (%)`, `Estimated RPM ($)`).

---

## 5. Spacing Rhythm (`4px`/`8px`), Radii, Z-Index, Motion & `CLS = 0` Skeleton Tokens

### 5.1 Spatial Scale, Radii & Z-Index Stack (`tokens.css`)

```css
    /* 7. Spacing Scale (4px / 8px rhythm) */
    --space-0: 0;
    --space-1: 0.25rem;   /* 4px */
    --space-2: 0.5rem;    /* 8px */
    --space-3: 0.75rem;   /* 12px */
    --space-4: 1rem;      /* 16px */
    --space-5: 1.25rem;   /* 20px */
    --space-6: 1.5rem;    /* 24px */
    --space-8: 2rem;      /* 32px */
    --space-10: 2.5rem;   /* 40px */
    --space-12: 3rem;     /* 48px */

    /* 8. Border Radii */
    --radius-xs: 2px;     /* Keycaps, scrubber ticks */
    --radius-sm: 4px;     /* Badges, inputs, small buttons */
    --radius-md: 6px;     /* Cards, buttons, panels */
    --radius-lg: 8px;     /* Video stage frame, dialogs */
    --radius-pill: 9999px;/* Channel tags, slot pills */

    /* 9. Z-Index Elevation Layers */
    --z-base: 0;
    --z-sticky: 100;      /* Sticky top nav & 375px bottom thumb-bar */
    --z-drawer: 200;      /* 768px collapsible queue drawer */
    --z-popover: 300;     /* Reject reason / regen popovers */
    --z-modal: 400;       /* Native <dialog> modals & shortcut cheat sheet */
    --z-toast: 500;       /* 5s undoable approval/rejection toast */
    --z-palette: 600;     /* Cmd+K / "/" command palette */
```

### 5.2 Motion Tokens & Reduced-Motion Contract

```css
    /* 10. Motion Tokens */
    --dur-fast: 120ms;
    --dur-base: 180ms;
    --ease-out: cubic-bezier(0.16, 1, 0.3, 1);
    --pulse-generating: 1.6s;
```

Mandatory rule in `components.css`:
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
HTMX swaps (`hx-swap="outerHTML"` / `innerHTML`) MUST NOT trigger scale/bounce keyframes; only opacity fades (`<= 120ms`) or zero-animation direct DOM swaps are permitted.

### 5.3 `CLS = 0` Geometry & Skeleton Tokens

To guarantee Cumulative Layout Shift `CLS = 0` during HTMX partial swaps, SSE telemetry updates, and initial media metadata load, every async container reserves exact physical dimensions before data arrives:

```css
    /* 11. CLS = 0 Geometry & Touch Ergonomics */
    --stage-aspect: 9 / 16;
    --stage-max-width: 405px;      /* 405x720 logical stage @ 1440px */
    --stage-max-width-4k: 540px;   /* 540x960 logical stage @ 2560px */
    --queue-card-height: 92px;
    --quota-strip-height: 52px;
    --topbar-height: 52px;
    --mobile-thumbbar-height: 64px;
    --tap-target-min: 48px;
    --rail-queue-width: 380px;     /* Within 360px-400px desktop contract */
    --rail-inspector-width: 440px; /* Pinned 3rd pane at >= 2160px / 2560px */
    --skeleton-base: #1A1A1F;
    --skeleton-sheen: #23232A;
```

**Skeleton Geometry Contract:**
* **Queue Card Skeleton:** Exact `height: var(--queue-card-height)` (`92px`), `border: 1px solid var(--border-subtle)`, internal `52x92px` (`aspect-ratio: 9 / 16`) thumbnail placeholder + 2 fixed-height text bars (`14px` and `12px`).
* **Media Stage Skeleton:** Exact `aspect-ratio: var(--stage-aspect)` (`9 / 16`), `width: 100%`, `max-width: var(--stage-max-width)`, `background: var(--bg-video-stage)` so `<video>` metadata load never shifts the scrub bar or scene strip below it.
* **Quota Strip Skeleton:** Fixed `min-height: var(--quota-strip-height)` (`52px`) across all states (`Empty`, `Loading`, `Nominal`, `Degraded`, `Error`).

---

## 6. Responsive Grid System (`375px`–`2560px`)

All layouts use CSS Grid and Flexbox with `min-width: 0` on grid children to guarantee **zero horizontal overflow** (`scrollWidth <= innerWidth`) across every viewport from `375px` to `2560px`.

| Breakpoint | Media Query / Target | Structural Grid Topology | Navigation & Action Bar Contract |
| :--- | :--- | :--- | :--- |
| **`375px` (Mobile / Telegram Handoff)** | Default (`< 768px`) | Single-column flow (`grid-template-columns: minmax(0, 1fr)`). Stage (`9:16` scaled to fit above fold) -> Scene strip -> Script/Audio tabs. | Sticky bottom thumb-zone action bar: `position: sticky; bottom: 0; height: calc(var(--mobile-thumbbar-height) + env(safe-area-inset-bottom)); z-index: var(--z-sticky)`. Primary `Approve` and `Reject` buttons enforce `min-height: var(--tap-target-min)` (`48px`) and `min-width: 48px`. |
| **`768px` (Tablet)** | `@media (min-width: 768px)` | Full-height inspector (`minmax(0, 1fr)`) with toggleable queue drawer (`width: 340px`, `z-index: var(--z-drawer)`). | Header button toggles queue drawer (`aria-expanded`, `Escape` closes and restores focus); desktop-style inline toolbar replaces sticky bottom thumb-bar. |
| **`1440px` (Desktop Primary)** | `@media (min-width: 1200px)` | 2-pane workspace: `grid-template-columns: var(--rail-queue-width) minmax(0, 1fr)` (`380px` queue rail + fluid inspector/media stage). | Independent vertical scroll (`height: calc(100dvh - var(--topbar-height) - var(--quota-strip-height)); overflow-y: auto`) on queue rail and inspector pane; `9:16` stage centered alongside compact metadata/gate actions. |
| **`2560px` (Ultrawide / 4K)** | `@media (min-width: 2048px)` | 3-pane workspace: `grid-template-columns: var(--rail-queue-width) minmax(0, 1fr) var(--rail-inspector-width)` (`380px` queue + centered `540px` `9:16` stage + `440px` pinned inspector rail). | Script segments, interactive ASS word-sync tape, and surgical `RegenerateScene` / `ReburnSubtitles` controls remain permanently pinned in Pane 3 without tab switching. |

---

## 7. YouTube Shorts `1080x1920` Safe-Zone Visual System

All coordinates below operate in the canonical `1080x1920` (`9:16`) raster pixel coordinate space (`origin (0,0)` at top-left, `+x` right, `+y` down).

```text
(0,0)                                                             (1080,0)
  +-------------------------------------------------------------------+
  |  TOP DEAD ZONE (YouTube Header / Search / Back): y in [0, 220]    |
  +--+-------------------------------------------------------------+--+ (1080,220)
  |L |  Optional Series Badge: (96, 260)                           |  |
  |E |                                                             |  |
  |F |                                                             |  |
  |T |                   CORE FOCAL SUBJECT AREA                   |  |
  |  |               (FLUX.2 Keyframes / Wan2.2 I2V)               |  |
  |O |                                                             |  |
  |V |                                                             +--+ (900,860)
  |E |                                                             |R |
  |R |  +-------------------------------------------------------+  |I |
  |S |  | Pillow Thumbnail Title Safe Box                       |  |G |  Right Engagement Rail
  |C |  | x: [96, 984], y: [1060, 1380] (<= 3 lines, 96->68px)  |  |H |  (Like/Dislike/Comment/
  |A |  +-------------------------------------------------------+  |T |   Share/Remix)
  |N |     +-------------------------------------------------+     |  |  x: [900, 1080]
  |  |     | ASS Kinetic Subtitles (Alignment=2, MarginV=480)|     |R |  y: [860, 1500]
  |[0,72]  | x: [180, 900], y: [1220, 1440] (<= 2 lines)     |     |A |
  |  |     +-------------------------------------------------+     |I |
  +--+-------------------------------------------------------------+--+ (1080,1500)
  |  BOTTOM DEAD ZONE (Channel Handle, Caption, Audio Marquee):       |
  |  y in [1500, 1920]                                                |
  +-------------------------------------------------------------------+ (1080,1920)
```

### 7.1 Dead Zones (Zero Text, Logos, or Focal Subjects Permitted)

| Region | Pixel Bounds (`1080x1920`) | YouTube Shorts Mobile UI Element | Enforcement Rule |
| :--- | :--- | :--- | :--- |
| **Top Chrome** | `x: [0, 1080]`, `y: [0, 220]` | Back chevron, Search, Camera, Subscriptions bar | Zero subtitles, zero thumbnail headlines, zero series badges. |
| **Bottom Chrome** | `x: [0, 1080]`, `y: [1500, 1920]` | `@channel`, Subscribe button, 2-line video title, audio track marquee, scrubber | Zero subtitles, zero thumbnail headlines. Scrim terminates at `y = 1560`. |
| **Right Engagement Rail** | `x: [900, 1080]`, `y: [860, 1500]` | Like, Dislike, Comment, Share, Remix, Sound cover | ASS `MarginR=180` (`x <= 900`) protects against all 5 buttons; Pillow thumbnail title avoids bottom-right overlap (`y <= 1380`) and keeps right margin clear. |
| **Left Overscan** | `x: [0, 72]`, `y: [0, 1920]` | Curved OLED bezel / aspect-crop safety margin | Zero text inside `x < 72`; Pillow uses `x >= 96`, ASS uses `x >= 180`. |

### 7.2 Kinetic ASS Subtitles (`ml/aligner` -> `subtitles_v1.ass`)

`ml/aligner` (`M15`) MUST emit `[Script Info]` and `[V4+ Styles]` headers matching these exact numeric constants:

```ini
[Script Info]
ScriptType: v4.00+
PlayResX: 1080
PlayResY: 1920
WrapStyle: 2
ScaledBorderAndShadow: yes

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,<font_family>,64,<primary_ass_bgr>,<active_ass_bgr>,&H0008080A,&H99000000,-1,0,0,0,100,100,0,0,1,4,2,2,180,180,480,1
```

* **Geometry Proof:** `Alignment=2` (bottom-center) with `MarginL=180`, `MarginR=180`, `MarginV=480` constrains text horizontally to `x: [180, 900]` (720px span, `900 <= 900` right dead-zone boundary) and anchors the bottom baseline at `y = 1920 - 480 = 1440px` (`60px` clearance above `y = 1500`).
* **Line & Phrase Chunking Contract:**
  * Maximum `2` lines per dialogue event (`\N` explicit break).
  * Maximum `16` characters per line (preventing wrapping above `y = 1220`).
  * Maximum `4` words per phrase chunk, synchronized via `wav2vec2` CTC word boundaries (`+/- 10-15 ms`).
* **ASS Color Encoding Rule:** ASS uses `&HAABBGGRR` (Alpha, Blue, Green, Red — reversed from RGB). Every `ml/aligner` run MUST convert hex `#RRGGBB` from `brand_tokens` via `f"&H00{B}{G}{R}"` and highlight the currently spoken word inline using `{\c&H00<BGR>&}<word>{\c&H00<PrimaryBGR>&}`.

### 7.3 Pillow Thumbnailer (`ml/image` -> `thumbnail_v1.png`)

`ml/image` (`M16`) composites the channel-styled headline over the winning `1080x1920` FLUX.2 keyframe using deterministic Pillow geometry:

1. **Mandatory Dark Gradient Scrim:**
   * Linear RGBA overlay across full width `x: [0, 1080]`, starting at `y = 860` (`alpha = 0.0`, RGB `(10, 10, 12)`) and ramping monotonically to `y = 1560` (`alpha = 0.86`, i.e., `219/255`), continuing at `alpha = 0.86` through `y = 1920`.
   * Guarantees `>= 4.90:1` WCAG contrast even on bright white/cyan source keyframes across all 7 channels.
2. **Headline Bounding Box & Greedy Auto-Wrap:**
   * Bounding box: `x: [96, 984]` (`width = 888px`), `y: [1060, 1380]` (`height = 320px`).
   * Dynamic font-size search starting at `96px` descending in `4px` steps down to `68px`: select the largest font size where greedy word-wrapping of the channel hook produces `<= 3` lines AND total rendered block height (including `line_spacing = 12px` and `stroke_width = 4px`) fits within `320px` height (`y <= 1380`).
   * Render stroke (`fill=(8, 8, 10)`, `stroke_width=4`) beneath `brand_tokens.primary_color` text; optionally tint emphasis tokens with `brand_tokens.active_word_color`.
3. **Optional Series Badge:**
   * If a series label is present, render pill badge anchored at top-left `(96, 260)` (`40px` below `y = 220` top dead zone, `24px` right of `x = 72` left overscan), max height `56px`, fill `rgba(10, 10, 12, 0.78)`, `1px` border in `brand_tokens.active_word_color`.

### 7.4 Dashboard Inspector Safe-Zone SVG Overlay (`viewBox="0 0 1080 1920"`)

In `M25` (`internal/web/templates/detail.html`), pressing `s` (or clicking the `Safe Zones` toggle) mounts an inline non-interactive `<svg class="safezone-overlay" viewBox="0 0 1080 1920" aria-hidden="true">` directly atop the `<video>` element (`pointer-events: none`):

```xml
<svg class="safezone-overlay" viewBox="0 0 1080 1920" preserveAspectRatio="xMidYMid meet" aria-hidden="true">
  <!-- Dead Zones (Do Not Place Text or Focal Subjects) -->
  <rect class="sz-dead" x="0" y="0" width="1080" height="220"/>
  <rect class="sz-dead" x="0" y="1500" width="1080" height="420"/>
  <rect class="sz-dead" x="900" y="860" width="180" height="640"/>
  <rect class="sz-dead" x="0" y="220" width="72" height="1280"/>

  <!-- Pillow Thumbnail Headline Safe Box -->
  <rect class="sz-thumb" x="96" y="1060" width="888" height="320" stroke-dasharray="10 8"/>

  <!-- Kinetic ASS Subtitle Safe Box (Alignment=2, MarginL=180, MarginR=180, MarginV=480) -->
  <rect class="sz-ass" x="180" y="1220" width="720" height="220"/>
</svg>
```

Corresponding tokenized styling in `tokens.css` & `components.css` (zero raw literals in `components.css`):
```css
/* In tokens.css */
--safezone-dead-fill: rgba(248, 113, 113, 0.20);
--safezone-dead-stroke: #F87171;
--safezone-thumb-stroke: #FBBF24;
--safezone-ass-stroke: #4ADE80;
```

### 7.5 Color & Audio Cohesion & Contact Sheet (`internal/composite`, `M11`)

`internal/composite` eliminates visual jarring between `Wan2.2-A14B` AI scenes and Pexels/Pixabay fallback clips while normalizing playback loudness across all 7 channels:

1. **Unified Video Filterchain (`1080x1920@30fps`):**
   * Scale and center-crop every scene clip to `1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,setsar=1,fps=30,format=yuv420p` prior to concatenation (`concat` demuxer or filter).
   * Apply per-channel 3D `.cube` LUT across the **entire concatenated video stream** BEFORE `ass=subtitles_v1.ass`:
     `lut3d=file=/app/assets/luts/<brand_tokens.lut_name>:interp=tetrahedral,ass=<subtitles_path>`
   * Encode with `libx264 -crf 20 -preset slow -profile:v high -level 4.2 -pix_fmt yuv420p -movflags +faststart`.
2. **Audio Ducking & EBU R128 Loudness Normalization:**
   * Mix narration (`narration_v1.wav`, `24 kHz` mono) and background music (`bgm`, stereo) via `sidechaincompress=threshold=0.03:ratio=6:attack=40:release=350`, followed by `loudnorm=I=-14:TP=-1.5:LRA=11` (`aac -b:a 192k -ar 48000`).
3. **Automated Safe-Zone Pixel-Bounds QA (`internal/composite/safezone.go`):**
   * Parses generated `subtitles_v1.ass` prior to FFmpeg execution and fails fast if `PlayResX != 1080`, `PlayResY != 1920`, `Alignment != 2`, `MarginL < 180`, `MarginR < 180`, or `MarginV < 480`, or if any dialogue line exceeds `2` lines / `18` rendered characters (`16` soft target, `18` hard reject).
4. **`2x4` Contact Sheet PNG (`contact_sheet_v1.png`, `< 400 KB`):**
   * Generates a `4 columns x 2 rows` (`2x4` aspect-labeled storyboard) or `2 columns x 4 rows` (`2x4`) grid of up to 8 scenes. To guarantee `< 400 KB` file size as a lossless/quantized PNG for Telegram `sendPhoto`:
     * Tile size: `270x480` (`1/4` native `1080x1920`, preserving `9:16` exactly) in a `4x2` grid (`1080x960` total) or `2x4` grid (`540x1920` total; canonical `2x4` layout = `2` rows x `4` cols at `270x480` -> `1080x960`), with `8px` `#0A0A0C` gutters and `S01`–`S08` corner labels.
     * Quantize/compress PNG (`pngquant` / Go palette or FFmpeg `-pred mixed` / quantized 256-color palette) and assert `len(pngBytes) < 409600` (`400 KB`); if > 400 KB, downscale tile width to `216x384` (`864x768`) before upload.

---

## 8. 7-Channel Brand Token Differentiation Matrix (`config/channels.yaml`)

Each of the 7 channels declared in `config/channels.yaml` (`M02`) and persisted in PostgreSQL `channels.brand_tokens JSONB` (`M06`) carries a distinct typography, color, LUT, motion, and audio signature to eliminate cross-channel visual homogeneity.

### 8.1 Complete 7-Channel Visual & Audio Matrix

| Channel Slug | Bundled OFL `font_family` | `primary_color` (ASS BGR) | `active_word_color` (ASS BGR) | Contrast vs Scrim (`#141414`) | `lut_name` (`assets/luts/`) | `flux_style_anchor` (`ml/image`) | `wan_motion_profile` (`ml/video`) | `voice_preset` (`ml/tts`) & `music_genre` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `history` | `Cinzel` (`Cinzel-Bold.ttf`) | `#F5E6C8` (`&H00C8E6F5`) | `#D4AF37` (`&H0037AFD4`) | `14.94:1` / `8.76:1` | `archival_amber_film.cube` | `"35mm archival celluloid film grain, chiaroscuro candlelight, museum oil painting realism, warm sepia shadows"` | `"slow majestic dolly-in, subtle atmospheric dust drift, 24fps filmic inertia"` | `orpheus:leo` (Kokoro fallback: `0.65*am_adam+0.35*bm_george`) \| `orchestral_tension` |
| `tech-news` | `Space Grotesk` (`SpaceGrotesk-Bold.ttf`) | `#F4F4F6` (`&H00F6F4F4`) | `#38BDF8` (`&H00F8BD38`) | `16.77:1` / `8.60:1` | `silicon_cool_clean.cube` | `"clean studio product macro photography, anodized aluminum and glass reflections, crisp cyan rim lighting"` | `"precision linear slider pan, crisp focus rack, zero handheld shake"` | `orpheus:tara` (Kokoro fallback: `af_bella`) \| `synth_minimal` |
| `stock-market` | `IBM Plex Sans` (`IBMPlexSans-Bold.ttf`) | `#F4F4F6` (`&H00F6F4F4`) | `#4ADE80` (`&H0080DE4A`) | `16.77:1` / `10.57:1` | `wsj_neutral_slate.cube` | `"editorial financial photography, trading floor glass architecture, high-contrast neutral daylight, sharp depth of field"` | `"steady architectural push-in, calm authoritative pacing"` | `orpheus:dan` (Kokoro fallback: `am_michael`) \| `corporate_pulse` |
| `celebrity` | `Outfit` (`Outfit-ExtraBold.ttf`) | `#FFF7ED` (`&H00EDF7FF`) | `#FB7185` (`&H008571FB`) | `17.35:1` / `6.84:1` | `paparazzi_flash_pop.cube` | `"high-contrast editorial flash photography, red carpet bokeh spotlights, glossy magazine aesthetic"` | `"dynamic quick whip-pan, energetic handheld micro-motion"` | `orpheus:jess` (Kokoro fallback: `af_nicole`) \| `upbeat_pop_beat` |
| `politics-laws` | `Libre Baskerville` (`LibreBaskerville-Bold.ttf`) | `#F8FAFC` (`&H00FCFAF8`) | `#FBBF24` (`&H0024BFFB`) | `17.61:1` / `11.04:1` | `broadcast_civics_matte.cube` | `"photojournalistic documentary lens, neoclassical marble courthouse lighting, muted desaturated contrast"` | `"measured tripod pan, restrained documentary zoom"` | `orpheus:zac` (Kokoro fallback: `bm_lewis`) \| `newsroom_underscore` |
| `science` | `Plus Jakarta Sans` (`PlusJakartaSans-ExtraBold.ttf`) | `#F0FDFA` (`&H00FAFDF0`) | `#2DD4BF` (`&H00BFD42D`) | `17.66:1` / `9.90:1` | `cosmos_deep_teal.cube` | `"JWST deep-space astrophotography and electron microscope macro realism, bioluminescent cyan accents, obsidian blacks"` | `"continuous orbital float, weightless micro-parallax drift"` | `orpheus:mia` (Kokoro fallback: `bf_emma`) \| `ambient_sci_synth` |
| `true-crime` | `Oswald` (`Oswald-Bold.ttf`) | `#F4F4F5` (`&H00F5F4F4`) | `#EF4444` (`&H004444EF`) | `16.76:1` / `4.90:1` | `noir_bleach_bypass.cube` | `"16mm crime documentary bleach-bypass, harsh sodium-vapor streetlight shadows, rain-slicked asphalt"` | `"slow creeping lateral track, subtle forensic zoom-in"` | `orpheus:leah` (Kokoro fallback: `bf_isabella`) \| `dark_drone_suspense` |

### 8.2 Normative `brand_tokens` Schema for `config/channels.yaml` (`M02`)

Every entry under `channels:` in `config/channels.yaml` MUST include the following `brand_tokens` block (validated strictly by `internal/config` in `M05` and passed verbatim inside `StageSpec` JSON to `ml/image`, `ml/video`, `ml/aligner`, and `internal/composite`):

```yaml
channels:
  - slug: history
    niche: history
    yt_channel_id: "${YT_CHANNEL_ID_HISTORY}"
    voice_preset: "orpheus:leo"
    music_genre: "orchestral_tension"
    gate_policy: "gate_script_and_final"
    script_gate_timeout_hours: 24
    final_gate_timeout_hours: 168
    timeout_action: "expire_and_archive"
    reserved_daily_slots: 1
    priority_weight: 8
    publish_cadence_hours: 6
    max_daily_uploads: 2
    enabled: true
    brand_tokens:
      font_family: "Cinzel"
      font_file: "Cinzel-Bold.ttf"
      primary_color: "#F5E6C8"
      active_word_color: "#D4AF37"
      lut_name: "archival_amber_film.cube"
      flux_style_anchor: "35mm archival celluloid film grain, chiaroscuro candlelight, museum oil painting realism, warm sepia shadows"
      wan_motion_profile: "slow majestic dolly-in, subtle atmospheric dust drift, 24fps filmic inertia"
      series_badge_label: "ARCHIVES"
```

---

## 9. Atomic UI Milestone Blueprint (`M22`–`M28`) & Gate 3 Dual Audit Checklist

### 9.1 Frontend Implementation Milestones (`1–2 Impl + 1 Test` Budget)

| Milestone | Scope & Deliverables | Target Files | Exact Design System Contracts Consumed |
| :--- | :--- | :--- | :--- |
| **`M22`** | Design tokens CSS + embedded static asset server (`htmx-2.0.4.min.js`) | `internal/web/static/css/tokens.css`, `internal/web/assets.go`, `internal/web/assets_test.go` | Section 2 (`:root` surfaces, text, borders, focus), Section 3 (6 status triads), Section 4 (font stacks, type scale), Section 5 (spacing, radii, z-index, motion, `CLS = 0` skeleton tokens), Section 7.4 (safe-zone SVG fill/stroke tokens). |
| **`M23`** | Native CSS `@layer` components + semantic HTML5 base shell + CI token enforcement | `internal/web/static/css/components.css`, `internal/web/templates/base.html`, `internal/web/templates_base_test.go` | Section 1.2–1.3 (`@layer reset, tokens, layout, components, utilities;`, `TestTokenEnforcement`, strict CSP), Section 3.3 (`16x16` SVG glyphs), Section 4.3 (`.tnum` / `.mono-tnum`), Section 5.2 (`prefers-reduced-motion`), Section 6 (`375px`–`2560px` responsive shell). |
| **`M24`** | Review queue rail, PT quota strip, Deficit Round-Robin indicator & 5-state partials | `internal/web/templates/queue.html`, `internal/web/handlers_queue.go`, `internal/web/handlers_queue_test.go` | Section 3 (all 6 status badges including `QUOTA DEFERRED`), Section 4.3 (`.tnum` slot/unit/reset counters), Section 5.3 (`92px` fixed-height queue card & `52px` quota strip skeletons), `Needs Triage` / `Today's 6 Slots` / `Quota-Deferred Backlog` filter tabs. |
| **`M25`** | Short detail inspector, HTTP `206 Partial Content` S3 media proxy & toggleable safe-zone mask | `internal/web/templates/detail.html`, `internal/web/handlers_detail.go`, `internal/web/handlers_detail_test.go` | Section 6 (`375px` sticky `64px` bottom `Approve`/`Reject` bar with `48px` tap targets; `1440px` 2-pane; `2560px` 3-pane), Section 7.4 (exact `viewBox="0 0 1080 1920"` SVG overlay toggled via `s`). |
| **`M26`** | Pre-video `ApproveScriptSignal` gate, surgical `RegenerateSceneSignal` drawer & ASS word-sync tape | `internal/web/templates/inspector_panels.html`, `internal/web/handlers_signals.go`, `internal/web/handlers_signals_test.go` | Section 4.3 (`.mono-tnum` scene timecodes), Section 5.1 (`--z-modal` `<dialog>` + `--z-toast` 5s undoable toast), Section 7.2 (highlight active ASS word & `ReburnSubtitlesSignal` edit panel). |
| **`M27`** | Multi-channel OAuth manager (`/channels`), GB10 GPU Health SSE (`/health`) & `/analytics` | `internal/web/templates/ops.html`, `internal/web/handlers_ops.go`, `internal/web/handlers_ops_test.go` | Section 3 (`DEGRADED` / `FAILED` recovery CTAs for `YT_OAUTH_EXPIRED`), Section 4.3 (`.tnum` UMA/views/AVD/VVSA/RPM columns), Section 8 (display channel `brand_tokens` swatch + font/LUT badge). |
| **`M28`** | Keyboard triage JS, `Cmd+K` command palette, `cmd/dashboard` entrypoint & `/healthz`/`/ready` probes | `internal/web/static/js/triage-keys.js`, `cmd/dashboard/main.go`, `internal/web/handlers_health_test.go` | Section 1.2 (`< 80 LoC` zero-dependency JS, CSP-compliant), Section 1.3 (`TestTokenEnforcement` clean), Section 5.1 (`--z-palette` modal). |

### 9.2 8-Point Gate 3 Dual Audit Checklist (`M30`: `@ux-architect` + `@product-designer`)

Before opening the final PR in `paulojauregui/youtube-factory`, `docs/GATE3_AUDIT.md` MUST verify and record PASS evidence for all 8 checks:

1. **Zero Raw Color Literals (`TestTokenEnforcement`):** `go test -v -race -run TestTokenEnforcement ./internal/web/...` passes with zero raw hex (`#...`), `rgb()`, `rgba()`, `hsl()`, `hsla()`, or inline `style=` attributes outside `tokens.css`.
2. **Achromatic Surround & Contrast Verification:** All text/surfaces match `tokens.css` (`--bg-canvas: #0A0A0C` through `--bg-video-stage: #000000`) and satisfy WCAG 2.2 AA (`>= 4.5:1` text, `>= 3.0:1` UI borders and `:focus-visible` rings).
3. **Semantic Status Triad Completeness:** All 6 status badges (`APPROVED`, `PENDING`, `GENERATING`, `QUOTA DEFERRED`, `DEGRADED`, `FAILED`) render color + `16x16` inline SVG glyph + uppercase text label.
4. **Universal `.tnum` Telemetry Audit:** All PT quota slots, countdown timers, scene durations, file sizes, bitrates, GB10 UMA counters, and analytics metrics (`views`, `AVD`, `VVSA`, `RPM`) carry `.tnum` or `.mono-tnum`.
5. **5-State Component Determinism:** All 5 routes (`/review`, `/review/{wf_id}`, `/channels`, `/health`, `/analytics`) handle `Empty`, `Loading` (`CLS = 0` geometry-matched skeletons), `Nominal`, `Degraded/Offline`, and `Error` (recoverable CTAs) without layout shift or unstyled crash pages.
6. **Responsive Zero-Overflow Sweep:** Verified at `375px` (sticky `64px` bottom thumb bar, `>= 48px` tap targets), `768px` (collapsible drawer), `1440px` (2-pane `380px` rail + fluid stage), and `2560px` (3-pane pinned inspector) with zero horizontal scrollbars.
7. **WCAG 2.2 AA Keyboard, Focus & Reduced-Motion Verification:** Semantic `<header>`, `<nav>`, `<main>`, `<aside>` landmarks, `aria-live` polite/assertive regions, native `<dialog>` focus-trap & `Escape` restoration, conflict-free keybindings (`j`/`k`/`Space`/`,`/`.`/`[`/`]`/`a`/`x`/`r`/`s`/`m`/`Shift+J`/`Shift+K`/`Cmd+K`/`?`), and `prefers-reduced-motion: reduce` support.
8. **1080x1920 Safe-Zone & 7-Channel Differentiation Verification:** Automated unit tests confirm `ml/aligner` emits `PlayResX: 1080`, `PlayResY: 1920`, `Alignment=2`, `MarginL=180`, `MarginR=180`, `MarginV=480`; `ml/image` applies `y: 860->1560` dark gradient scrim + `<= 3`-line wrap inside `x:[96,984], y:[1060,1380]`; `internal/composite` applies per-channel `.cube` LUT + `loudnorm=I=-14:TP=-1.5:LRA=11` + `< 400 KB` `2x4` contact sheet; and all 7 channels have distinct `brand_tokens`.
