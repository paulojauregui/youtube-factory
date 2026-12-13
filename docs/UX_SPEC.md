# UX Specification: YouTube Shorts Factory Review & Operations Dashboard

**Document Status:** Gate 1 Specification (Authoritative Contract for `M22`-`M28`, `M30`)  
**Owner:** Principal UI/UX & Interaction Architect (`@ux-architect`)  
**Service URL:** `https://shorts.paulojauregui.com`  
**Frontend Stack:** Go `html/template` + vendored `htmx-2.0.4.min.js` (`//go:embed`) + native CSS `@layer` (`tokens.css`, `components.css`) + zero-dependency `triage-keys.js`  
**Companion Specs:** `docs/DESIGN_SYSTEM.md`, [IMPLEMENTATION_PLAN_V2.md](file:///home/tron/projects/headless-youtube-factory/IMPLEMENTATION_PLAN_V2.md)

---

## 1. Operator Personas & Operational Contexts

The system serves a single high-throughput solo operator (`@HowDiggy`) managing 7 autonomous niche YouTube Shorts channels producing 14-21 candidate Shorts per day against a strict YouTube Data API cap of 6 uploads/day and an overnight-only DGX Spark (`happy`) GPU rendering window (`00:30-05:45 America/Los_Angeles`).

| Context | Viewport & Input | Primary Environment | Core Jobs-to-be-Done (JTBD) | Latency & Ergonomic Targets |
| :--- | :--- | :--- | :--- | :--- |
| **1A. Desktop Rapid Triage** | `1440px` (2-pane) / `2560px` (3-pane), keyboard + mouse | Dark-room workstation | Screen Stage 4A `AWAITING_SCRIPT_GATE` keyframes before spending 35-48m of `Wan2.2` GPU; scrub `AWAITING_FINAL_REVIEW` 1080x1920 videos frame-by-frame; execute surgical `RegenerateSceneSignal` (`swap_stock` / `clip_only`) or lexical `ReburnSubtitlesSignal`; curate `Today's 6 Slots` and `QUOTA_DEFERRED` priority ranks. | `< 15s` script gate decision; `< 45s` final video inspection; 100% keyboard-operable (`j`/`k`/`Space`/`a`/`x`/`r`/`s`/`m`) with 5s undo protection. |
| **1B. Mobile Telegram Handoff** | `375px` single-column, one-handed touch | Mobile browser launched from Telegram alert (`?gate=<stage>&src=tg`) | Inspect `< 400 KB` `2x4` contact-sheet or stream 206-proxied preview over HTTPS; perform high-confidence `Approve` or `Reject` (with structured `reason_code`) from thumb zone without horizontal scroll. | `>= 48px` tap targets; sticky `64px` bottom action bar (`env(safe-area-inset-bottom)`); zero mixed-content/CORS media failures. |
| **1C. Overnight Batch & Incident Ops** | `1440px` / `768px` | Operational console (`/channels`, `/health`, `/analytics`) | Monitor `00:30-05:45 PT` `GPUWindowBatchWorkflow` progress via SSE; detect `vllm-qwen38` pause/restore faults (`VLLM_RESTORE_FAILED`); recover per-channel `YT_OAUTH_EXPIRED` Brand Account tokens; trigger gated `TriggerUrgentRender` overrides; audit Engaged Views, AVD, VVSA, and Estimated RPM across 7 niches. | Real-time `< 2s` SSE state reflection; explicit confirmation `<dialog>` before interrupting daytime `happy:8000`; 1-click OAuth verification probe. |

---

## 2. Information Architecture & 5 Views

### 2.1 Navigation Topology

A single-level persistent top `<header>` bar provides direct access to the 4 top-level operational sections, global PT quota status, overnight GPU window badge, and command palette trigger (`Cmd+K` / `/`). Deep-linked inspections open `/review/{wf_id}` while preserving the queue context.

```text
shorts.paulojauregui.com
├── /                      -> HTTP 302 redirect to /review
├── /review                -> View 1: Queue & Dispatch Workspace (Tier 1 + Tier 2)
├── /review/{wf_id}        -> View 2: Short Inspector (AWAITING_SCRIPT_GATE, AWAITING_FINAL_REVIEW, Read-Only Archive)
├── /channels              -> View 3: 7-Channel & OAuth2 Brand Account Manager
├── /health                -> View 4: Overnight GPU Window (00:30-05:45 PT), vLLM & Worker Health SSE
└── /analytics             -> View 5: YouTube Engaged Views, AVD, VVSA & Estimated RPM
```

### 2.2 View & Supporting Endpoint Contract (For `M24`-`M28`)

| Route / Endpoint | Method | Template / Handler | Purpose & HTMX / Media Behavior |
| :--- | :--- | :--- | :--- |
| `/review` | `GET` | `queue.html` / `handlers_queue.go` | Renders Two-Tier Triage & Dispatch Workspace; supports `?channel=`, `?gate=`, `?provenance=`, `?q=` query params. Returns partial fragment when `HX-Request: true`. |
| `/review/fragment` | `GET` | `queue.html` (`#queue-workspace`) | Periodic HTMX partial refresh (`every 15s` when visible) updating counts, PT countdown, and backpressure banner without resetting focus. |
| `/review/{wf_id}` | `GET` | `detail.html` + `inspector_panels.html` / `handlers_detail.go` | Short Inspector supporting `?gate=script\|final&src=tg\|web`. Adapts panels dynamically to workflow state. |
| `/api/runs/{wf_id}/media/{path...}` | `GET` | `handlers_detail.go` | Authenticated HTTP `206 Partial Content` S3 Range proxy (`Accept-Ranges: bytes`, `Content-Range`). Validates short-lived HMAC query token or authenticated session. |
| `/api/runs/{wf_id}/media-token` | `POST` | `handlers_detail.go` | Issues refreshed short-lived media signature JSON (`{token, expires_at}`) for silent `MEDIA_403_EXPIRED` recovery preserving `video.currentTime`. |
| `/api/runs/{wf_id}/approve-script` | `POST` | `handlers_signals.go` | Dispatches Temporal `ApproveScriptSignal`; transitions `AWAITING_SCRIPT_GATE` -> `READY_FOR_VIDEO_WINDOW`. |
| `/api/runs/{wf_id}/approve-publish` | `POST` | `handlers_signals.go` | Dispatches Temporal `ApprovePublishSignal`; stops expiry timer and dispatches or transitions to `QUOTA_DEFERRED`. |
| `/api/runs/{wf_id}/reject` | `POST` | `handlers_signals.go` | Validates `reason_code` enum + `notes`; records `review_decisions`; dispatches `RejectShortSignal`. |
| `/api/runs/{wf_id}/regen-scene` | `POST` | `handlers_signals.go` | Validates `scene` (1-based) and `scope` (`swap_stock`, `keyframe_only`, `clip_only`, `keyframe_and_clip`) + optional `stock_candidate_index`; dispatches `RegenerateSceneSignal`. |
| `/api/runs/{wf_id}/rollback-scene` | `POST` | `handlers_signals.go` | Restores prior scene artifact (`v1`/`v2`) in `active_scene_versions` JSONB and triggers CPU-only FFmpeg re-composite. |
| `/api/runs/{wf_id}/reburn-subtitles` | `POST` | `handlers_signals.go` | Accepts edited `word_timings` JSON payload; dispatches CPU-only `ReburnSubtitlesSignal` (4.4s FFmpeg re-composite, zero GPU lock). |
| `/api/runs/{wf_id}/mark-manual-upload` | `POST` | `handlers_signals.go` | Parses 11-char YouTube `videoID` (or URL); dispatches `MarkManuallyUploadedSignal(videoID)` -> `PUBLISHED_MANUAL`. |
| `/api/runs/{wf_id}/priority` | `POST` | `handlers_queue.go` | Adjusts `runs.priority_rank` (`delta: -10 \| +10` or explicit rank) for `QUOTA_DEFERRED` ordering. |
| `/channels` | `GET` | `ops.html` / `handlers_ops.go` | 7-Channel & OAuth2 Brand Account configuration, fairness weights, `gate_policy`, and token health. |
| `/api/channels/{slug}/schedule-pause` | `POST` | `handlers_ops.go` | Pauses Temporal discovery/generation Schedule for channel `slug` (used by backpressure banner & `/channels`). |
| `/api/channels/{slug}/schedule-resume` | `POST` | `handlers_ops.go` | Resumes Temporal discovery/generation Schedule for channel `slug`. |
| `/api/channels/{slug}/oauth-reauth` | `POST` | `handlers_ops.go` | Initiates per-channel Google OAuth2 authorization code / token update flow stored encrypted in `channel_oauth_tokens`. |
| `/api/channels/{slug}/oauth-verify` | `POST` | `handlers_ops.go` | Executes 1-unit YouTube Data API probe (`channels.list?mine=true`), clears `YT_OAUTH_EXPIRED`, and signals waiting runs via `OAuthRestoredSignal`. |
| `/health` | `GET` | `ops.html` / `handlers_ops.go` | Overnight GPU window (`00:30-05:45 PT`), `vllm-qwen38` status, worker queues, and active `StageSpec` telemetry. |
| `/api/health/stream` | `GET` | `handlers_ops.go` | Server-Sent Events (`text/event-stream`) emitting `health_snapshot` and `stage_progress` events (`<= 15s` cadence). |
| `/api/health/urgent-render` | `POST` | `handlers_ops.go` | Triggers out-of-window `TriggerUrgentRender` override after explicit `<dialog>` confirmation. |
| `/analytics` | `GET` | `ops.html` / `handlers_ops.go` | Per-channel and per-video YouTube metrics (`views`, `engaged_views`, `avg_view_duration_sec`, `vvsa_pct`, `estimated_rpm_micros`) + rejection taxonomy rollup. |
| `/webhooks/telegram` | `POST` | `notify/webhook.go` | Receives Telegram inline callbacks; verifies HMAC-SHA256 `(workflow_id, gate_version)` and reconciles stale clicks in place. |
| `/healthz`, `/ready` | `GET` | `handlers_health.go` | Kubernetes liveness (`200 OK`) and readiness (`CNPG` + `Temporal` + `S3` reachability check). |

---

## 3. Two-Tier Triage & Dispatch Workspace (`/review`)

`/review` prevents operator overload across 7 channels (14-21 Shorts/day) by separating human quality gates (Tier 1) from YouTube quota allocation and deferred upload dispatch (Tier 2).

### 3.1 Top Operational Telemetry Strip & Backpressure Banner

1. **PT Quota & Window Strip (Always Visible on `/review`):**
   - **Daily Uploads Used:** `<uploads_count> / 6` (`.tnum`), visually segmented as 6 discrete slot blocks.
   - **API Units Consumed:** `<units_consumed> / 10,000` units (`1,650` units per upload; `.tnum`).
   - **PT Reset Countdown:** Live countdown anchored strictly to `America/Los_Angeles` midnight PT (`quota_ledger.usage_date_pt`), labeled `Resets in HH:MM:SS (00:00 PT)` (`.tnum`), with `UploadDispatcherWorkflow` scheduled at `00:05 America/Los_Angeles`.
   - **Overnight GPU Window Pill:** Displays `GPU WINDOW: IDLE (NEXT 00:30 PT)` or `GPU WINDOW: ACTIVE (vLLM PAUSED)`.
2. **Generation Backpressure Banner (Conditional Trigger: `total_queued > 18`):**
   - **Trigger Condition:** Total active backlog (`AWAITING_SCRIPT_GATE + READY_FOR_VIDEO_WINDOW + AWAITING_FINAL_REVIEW + QUOTA_DEFERRED`) exceeds `18` Shorts (`3x` the `6/day` daily YouTube upload cap).
   - **Visual Encoding:** Amber `DEGRADED`/`PENDING` status triad (`alert-triangle` SVG glyph + `BACKPRESSURE WARNING` label + count `NN queued > 18 cap`), rendered inside an `aria-live="polite"` banner above Tier 1.
   - **Inline Controls:** Per-channel quick action chips listing each active channel's backlog share and a one-click `Pause Schedule` / `Resume Schedule` HTMX toggle (`POST /api/channels/{slug}/schedule-pause`) so the operator can throttle topic discovery without leaving `/review`.

### 3.2 Tier 1: `Needs Triage`

Contains runs currently awaiting human decision: `AWAITING_SCRIPT_GATE` and `AWAITING_FINAL_REVIEW`.

* **Filter Bar:**
  * `Channel`: `All (7)` or individual channel slug.
  * `Gate Stage`: `All Gates` | `Script & Keyframe Gate (AWAITING_SCRIPT_GATE)` | `Final Video Gate (AWAITING_FINAL_REVIEW)`.
  * `Render Provenance`: `All` | `pending` | `wan22_a14b` | `wan22_ti2v_5b` | `stock_fallback` | `mixed_degraded`.
  * `Search / Jump`: Triggered via `/` or `Cmd+K`.
* **Ordering:** Sorted ascending by `expires_at` (most urgent T-4h deadlines first), then `priority_rank` ascending, then `started_at` ascending.
* **List Row Anatomy (`role="option"` or focusable list row `data-wf-id`):**
  * Channel badge (channel short slug + distinct OFL font preview tag)
  * Topic title (truncated cleanly at 2 lines max)
  * Gate Stage status triad (`PENDING` for `AWAITING_SCRIPT_GATE` / `AWAITING_FINAL_REVIEW` with distinct text label: `SCRIPT GATE` vs `FINAL GATE`)
  * `render_provenance` pill (`DEGRADED` triad when `wan22_ti2v_5b`, `stock_fallback`, or `mixed_degraded`, exposing `degraded_reason` tooltip/title)
  * Expiry countdown (`.tnum`, switches to `T-HH:MM EXPIRING` warning badge when `<= 4h` remaining)
  * Quick Inspect action (`Enter` or click opens `/review/{wf_id}`)

### 3.3 Tier 2: `Today's 6 Slots` & `QUOTA_DEFERRED` Backlog

Split into two coordinated sub-sections below or beside Tier 1 (side-by-side column on `2560px`, stacked collapsible section on `1440px`/`768px`/`375px`):

#### A. `Today's 6 Slots` (Quota Dispatch Track)
* **Slot Grid (`Slot 1` through `Slot 6`):**
  * Each slot displays: Slot index (`1..6`, `.tnum`), Quota Cost (`1,650 u`), Assigned Run (channel + title + status `PUBLISHED` / `UPLOADING` / `SCHEDULED` / `OPEN`), Scheduled Dispatch Time in `America/Los_Angeles` PT respecting channel `publish_cadence_hours` spacing (e.g., minimum `6h` between uploads on the same channel), and Deficit Round-Robin (DRR) fairness summary (`reserved_daily_slots`, `priority_weight`, `max_daily_uploads`).
  * Displays remaining daily capacity: e.g. `4 / 6 slots used (6,600 / 10,000 units) -- 2 slots open`.

#### B. `QUOTA_DEFERRED` Backlog
* **Timer Freeze Invariant (Mandatory UI & Workflow Contract):**
  * When an approved run cannot upload immediately because `uploads_count >= 6`, `units_consumed + 1650 > 10000`, or the channel's `max_daily_uploads` / `publish_cadence_hours` slot is full, `ProduceShortWorkflow` transitions to `QUOTA_DEFERRED`.
  * Entering `QUOTA_DEFERRED` **explicitly stops and clears the approval expiry timer** (`expires_at` frozen/cleared in CNPG; Temporal approval selector exited). Sunk overnight GPU renders (`35-48m` of `Wan2.2`) NEVER expire while waiting for PT midnight quota reset.
  * UI renders `EXPIRY FROZEN` badge (`QUOTA DEFERRED` status triad) instead of an expiry countdown, paired with `Next eligible: 00:05 PT` (or `quota_deferred_until` PT timestamp).
* **Priority Reordering (`priority_rank`):**
  * Focused `QUOTA_DEFERRED` rows support `Shift+K` (move up / higher priority, decreases `priority_rank`) and `Shift+J` (move down / lower priority, increases `priority_rank`), plus explicit `Move Up` / `Move Down` icon+label buttons for mouse and screen-reader users.
  * Visual indicator shows projected `Tomorrow Slot #1..#6` badge computed from DRR fairness + `priority_rank`.
* **Manual Studio Export Escape Hatch (`PUBLISHED_MANUAL`):**
  * Available on every `QUOTA_DEFERRED` (and `AWAITING_FINAL_REVIEW`) item via a `Manual Studio Export` button that opens a native `<dialog>`:
    1. **Download Final MP4:** Direct authenticated link `/api/runs/{wf_id}/media/final_vN.mp4?download=1` (`final_size_bytes` shown in `.tnum`).
    2. **Copy-Ready YouTube Metadata:** Read-only copy fields with single-click `Copy` buttons (feedback via `aria-live="polite"`) for: Title (`<= 100` chars), Description + `#Shorts` tags, and Download Thumbnail (`thumbnail_v1.png`).
    3. **Confirm Manual Upload:** Form accepting YouTube Video ID (11-char ID or full `https://youtube.com/shorts/<id>` / `https://youtu.be/<id>` URL parsed server-side) + `Mark Manually Uploaded` submit button -> invokes `MarkManuallyUploadedSignal(videoID)` -> transitions run to `PUBLISHED_MANUAL` and removes it from `QUOTA_DEFERRED` without consuming YouTube Data API upload quota.

---

## 4. Pre-Video Script & Keyframe Gate (`AWAITING_SCRIPT_GATE`)

The Pre-Video Gate prevents committing `35-48m` of exclusive overnight `Wan2.2-A14B` Stage 4B GPU rendering to flawed scripts or off-brand visuals by surfacing Stage 4A artifacts (`~70s` total cost) early.

### 4.1 Per-Channel `gate_policy` & Timeout Behavior

| `gate_policy` | Stage 4A -> Stage 4B Transition | Stage 4B -> Upload Transition | Operator Experience |
| :--- | :--- | :--- | :--- |
| `auto_render` | Automatic (no pause) | Automatic (no pause) | Run appears in `/review` only if `QUOTA_DEFERRED` or failed. |
| `gate_script` | Pauses in `AWAITING_SCRIPT_GATE` | Automatic after composite | Operator vets script + narration + `FLUX.2` keyframes once; overnight render auto-publishes. |
| `gate_script_and_final` | Pauses in `AWAITING_SCRIPT_GATE` | Pauses in `AWAITING_FINAL_REVIEW` | Two-stage human verification (script/keyframes pre-GPU, final 1080x1920 composite post-GPU). |

* **Timeout & T-4h Warning Badge:**
  * Default TTL: `script_gate_timeout_hours` (`24h` default) for `AWAITING_SCRIPT_GATE`; `final_gate_timeout_hours` (`168h` / 7 days default) for `AWAITING_FINAL_REVIEW`.
  * When `expires_at - now <= 4h`, UI renders an amber/red `T-HH:MM` badge alongside the channel's configured `timeout_action`:
    * `expire_and_archive`: explicitly states `Auto-expires to EXPIRED_UNREVIEWED at <PT time>`.
    * `auto_advance`: explicitly states `Auto-advances to READY_FOR_VIDEO_WINDOW at <PT time>`.

### 4.2 Inspector Layout in `AWAITING_SCRIPT_GATE`

* **Stage Area (Left/Center):**
  * **Audio Player:** Streams `narration_v1.wav` via `/api/runs/{wf_id}/media/narration_v1.wav` (`206 Partial Content`) with play/pause (`Space`) and `audio_envelope.json` waveform strip.
  * **Keyframe Grid & Carousel:** Displays all generated `1080x1920` `FLUX.2 [klein] 4B` keyframes (`keyframes/scene_01_vN.png ...`) plus `thumbnail_v1.png` (showing Pillow dark gradient scrim + wrapped headline inside `x:[96,984], y:[1060,1380]`). Selecting scene `1`-`9` (or `[` / `]`) focuses that scene's keyframe and highlights its script beat.
  * **Safe-Zone Mask (`s`):** Toggleable over both keyframes and `thumbnail_v1.png` to verify headline scrim and focal subject placement outside YouTube HUD dead zones.
* **Inspector Pane (Right):**
  * **Script & Narration Beats:** Scene-by-scene hook, narration text, visual prompt, and `wer_report.json` alignment QA badge (`WER %` in `.tnum`).
  * **Action Controls:**
    * `Approve Script for Overnight GPU` (`a`, 5s undo toast) -> dispatches `ApproveScriptSignal`.
    * `Regen Keyframe` (`r` on selected scene) -> opens Scene Regen Drawer locked to `scope="keyframe_only"` (since Stage 4B video clips do not exist yet).
    * `Reject Script` (`x`, 5s undo toast) -> requires `reason_code` -> dispatches `RejectShortSignal` (`0m` Wan2.2 GPU wasted).

---

## 5. Short Inspector, Surgical Scene Regen & Zero-GPU Subtitle Reburn (`/review/{wf_id}`)

### 5.1 Responsive Multi-Pane Topology

| Breakpoint | Layout Structure | Key Ergonomic Rules |
| :--- | :--- | :--- |
| **`2560px` (3-Pane)** | `320px` Queue Rail (left) + `minmax(480px, 1fr)` 9:16 Video Stage & Timeline (center) + `480px` Inspector Tabs (right) | Zero horizontal scroll; simultaneous queue scanning, video scrubbing, and word-sync tape editing. |
| **`1440px` (2-Pane)** | `minmax(420px, 1fr)` 9:16 Video Stage + Compact Prev/Next Queue Switcher (left) + `460px` Inspector Tabs (right) | Maximizes 9:16 preview height without shrinking text columns below `420px`. |
| **`768px` (Tablet)** | Stacked 9:16 Stage (max-height `62vh`, `aspect-ratio: 9 / 16` centered) above full-width Inspector Tabs | Preserves touch scrub bar and accessible tab controls. |
| **`375px` (Mobile Telegram Handoff)** | Single-column 9:16 Stage (`aspect-ratio: 9 / 16`) + summary metadata + tabbed panels + **Sticky `64px` Bottom Thumb-Zone Bar** | Bottom bar fixed with `height: calc(64px + env(safe-area-inset-bottom))`, containing full-height `>= 48px` `Reject` and `Approve` primary touch targets, plus `More` drawer trigger. |

### 5.2 Authenticated HTTP `206 Partial Content` S3 Media Proxy & `MEDIA_403_EXPIRED` Recovery

* All media URLs are same-origin HTTPS paths under `/api/runs/{wf_id}/media/{path}` (e.g., `/api/runs/{wf_id}/media/final_v1.mp4?token=...`), eliminating `http://192.168.13.162:8333` mixed-content blocks and CORS errors.
* Server honors HTTP `Range: bytes=start-end` requests returning `206 Partial Content`, `Accept-Ranges: bytes`, `Content-Range`, and `Content-Type` (`video/mp4`, `audio/wav`, `image/png`, `application/json`).
* **Silent `MEDIA_403_EXPIRED` Recovery Contract:**
  * If a `<video>` or `<audio>` element encounters an HTTP `403` error (e.g., signed media token expired while the tab sat idle overnight), `triage-keys.js` / media controller:
    1. Captures `savedTime = media.currentTime`, `wasPlaying = !media.paused`, and `playbackRate = media.playbackRate`.
    2. Requests `POST /api/runs/{wf_id}/media-token` (`credentials: 'same-origin'`).
    3. Replaces the `?token=` query parameter on `<video>` / `<audio>` sources, awaits `loadedmetadata`, restores `media.currentTime = savedTime` and `media.playbackRate`, and resumes playback if `wasPlaying`.
    4. Announces `Media session refreshed` quietly via `aria-live="polite"`; only surfaces an Error banner if `/media-token` itself fails (`401`/`500`).

### 5.3 Surgical Scene Regeneration Drawer (`r`) & Versioned A/B Rollback

Pressing `r` (or clicking `Regenerate Scene` on any scene `1`..`N`) opens the Scene Regen Drawer pre-targeted to the active scene (`scene_XX`):

| `scope` Value | Compute & Latency | Execution Path | Available States |
| :--- | :--- | :--- | :--- |
| `swap_stock` | `~5s` CPU (`mainframe`) | Displays pre-fetched Pexels/Pixabay candidates (`stock_candidates/scene_XX_{1,2,3}.mp4`) as inline playable thumbnail cards; operator picks candidate `1`, `2`, or `3`; swaps clip in `active_scene_versions` and re-runs `CompositeVideoActivity` (4.4s FFmpeg + LUT + `-14 LUFS`). Zero GPU usage. | `AWAITING_FINAL_REVIEW` |
| `keyframe_only` | `~15-25s` GPU (`FLUX.2 [klein] 4B`) | Regenerates `keyframes/scene_XX_vN+1.png` with optional prompt edit. | `AWAITING_SCRIPT_GATE`, `AWAITING_FINAL_REVIEW` |
| `clip_only` | `~5m` overnight GPU (`Wan2.2`) | Queues single-scene I2V (`clips/scene_XX_vN+1.mp4`) using existing keyframe into `GPUWindowBatchWorkflow` (or urgent override). Already-completed scenes remain cached on S3 and are skipped. | `AWAITING_FINAL_REVIEW` |
| `keyframe_and_clip` | `~5.5m` overnight GPU (`FLUX.2` + `Wan2.2`) | Regenerates keyframe `vN+1` then renders clip `vN+1` for that scene only, then re-composites. | `AWAITING_FINAL_REVIEW` |

* **Versioned A/B Rollback (`v1` / `v2`):**
  * Each scene card displays its version pills (`v1`, `v2`, `stock_2`) derived from `runs.active_scene_versions` JSONB.
  * Clicking a prior version chip (e.g., `v1`) previews that clip/keyframe immediately in the stage and exposes `Activate v1` (`POST /api/runs/{wf_id}/rollback-scene`), which updates `active_scene_versions` and runs the 4.4s CPU FFmpeg composite without re-invoking GPU models.

### 5.4 Word-Sync ASS Tape & Zero-GPU Subtitle Reburn (`ReburnSubtitlesSignal`)

* **Synchronized Word Tape:**
  * Loaded from `word_timings.json` (produced by 2-Pass `WhisperX` / `faster-whisper` + `wav2vec2` forced alignment).
  * Renders each word as an interactive token button with `data-start` and `data-end` timestamps (`.tnum` cue markers per sentence).
  * During playback (`timeupdate`), the active word receives `.is-active` highlighting and scrolls smoothly into view (disabled under `prefers-reduced-motion: reduce`). Clicking any word seeks `video.currentTime` to `data-start`.
* **Inline Lexical Edit & Zero-GPU Reburn:**
  * Toggling `Edit Subtitles` switches word tokens into editable spans/inputs (suppressing global keyboard shortcuts while focused).
  * Saving edits dispatches `POST /api/runs/{wf_id}/reburn-subtitles` -> `ReburnSubtitlesSignal`, which updates `word_timings.json`, regenerates `subtitles_vN.ass` (`PlayResX: 1080`, `PlayResY: 1920`, `Alignment=2`, `MarginL=180`, `MarginR=180`, `MarginV=480`), and runs CPU-only `CompositeVideoActivity` (`~4.4s`, zero `happy` GPU lock), updating the Inspector to `final_vN+1.mp4`.

### 5.5 Toggleable Safe-Zone SVG Mask (`s`) & Audio Solo/Mute (`m`)

* **Safe-Zone SVG Overlay (`s`):**
  * Overlaid via `<svg viewBox="0 0 1080 1920" preserveAspectRatio="xMidYMid meet" aria-hidden="true">` positioned identically over the `9:16` video/keyframe stage (`pointer-events: none`).
  * Pressing `s` cycles deterministically through 3 modes (displayed in a status pill on the transport bar):
    1. `Safe-Zone: Off` (clean 9:16 media)
    2. `Safe-Zone: HUD Dead Zones` (renders translucent danger overlays for YouTube Shorts UI chrome + dashed safe-area guides)
    3. `Safe-Zone: Dead Zones + Word-Sync Focus` (keeps dead-zone mask active and focuses/scrolls the Word-Sync ASS Tape panel)
  * **Exact Dead-Zone Coordinates (`1080x1920`):**
    * Top Chrome Dead Zone: `x: 0..1080, y: 0..220` (`y < 220`)
    * Bottom Chrome Dead Zone: `x: 0..1080, y: 1500..1920` (`y > 1500`)
    * Right Engagement Rail: `x: 900..1080, y: 860..1500` (`x > 900 && y: 860..1500`)
    * Left Overscan Margin: `x: 0..72, y: 0..1920` (`x < 72`)
    * Safe Reference Guides (dashed outline): Subtitle Safe Box `x: 180..900, y: 1220..1440` (`MarginL=180, MarginR=180, MarginV=480`); Thumbnail Headline Safe Box `x: 96..984, y: 1060..1380`.
* **Audio Solo/Mute Cycle (`m`) & Ducking Envelope:**
  * Pressing `m` cycles 3 states with an explicit pill indicator (`Final Mix (-14 LUFS)` -> `Solo Narration` -> `Muted`):
    1. `Final Mix (-14 LUFS)`: `<video>` unmuted, secondary `<audio>` (`narration_v1.wav`) paused.
    2. `Solo Narration`: `<video>` muted (`video.muted = true`), synchronized `<audio>` (`narration_v1.wav` via HTTP 206 proxy) plays in lockstep (`currentTime` & `playbackRate` synced on `play`/`pause`/`seeked`/`ratechange`) so operator can isolate TTS pronunciation and WhisperX alignment without BGM.
    3. `Muted`: Both `<video>` and `<audio>` muted.
  * Below the timeline scrubber, `audio_envelope.json` renders a lightweight inline SVG loudness/ducking strip illustrating narration peaks vs. `-14 LUFS` sidechain-compressed BGM.

### 5.6 Structured Rejection Taxonomy & 5-Second Undo Toast

* **Rejection Reason Popover / Dialog (`x`):**
  * Pressing `x` (or clicking `Reject`) opens the structured rejection form requiring a `reason_code` radio selection from the exact CNPG `review_decisions.reason_code` enum:
    * `hallucination` (Factual error or fabricated claim in script)
    * `visual_artifact` (Deformed limbs, flicker, or off-prompt generation)
    * `subtitle_desync` (Timing drift or unrecovered alignment error)
    * `audio_issue` (TTS clipping, mispronunciation, or BGM imbalance)
    * `policy_risk` (Monetization, copyright, or YouTube Shorts policy concern)
    * `low_hook` (Weak opening 2s hook or pacing drop-off)
    * `other` (Requires explanatory note)
  * Optional `notes` `<textarea>` (required if `reason_code == "other"`).
* **5-Second Undo Toast Contract (`a` & `x`):**
  * Confirming `Approve` (`a`) or submitting `Reject` (`x`) does **not** immediately mutate Temporal workflow state in the first `5,000 ms`.
  * Instead, the UI enters an optimistic pending banner and renders a toast inside `#toast-region` (`role="status"`, `aria-live="polite"`):
    * Message: `Queued Approval for <channel>/<short_id> -- dispatching in 5s` (or `Queued Rejection (<reason_code>) -- dispatching in 5s`) with a deterministic linear countdown indicator (`5s -> 0s`) and a focusable `[Undo]` button (`Escape` also triggers undo when no modal is open).
    * Clicking `[Undo]` cancels the `setTimeout` buffer, restores the run card to active triage, and announces `Action canceled`.
    * Upon timer expiration (or `beforeunload` / explicit navigation flush via `navigator.sendBeacon` or synchronous `fetch` `keepalive: true`), the client executes `POST /api/runs/{wf_id}/approve-script`, `approve-publish`, or `reject`.

### 5.7 Telegram Handoff & Stale Callback Reconciliation Contract

* **Notification Payload:** `NotifyReviewActivity` sends `< 400 KB` `2x4` keyframe contact-sheet PNG (`contact_sheet_v1.png`) with caption showing channel slug, title, gate stage (`SCRIPT GATE` or `FINAL GATE`), `render_provenance`, and expiry deadline (PT).
* **HMAC-SHA256 Signed Callbacks:** Inline keyboard buttons (`Approve`, `Reject`, `Inspect`) encode `workflow_id`, `gate_version`, `action`, and an HMAC-SHA256 signature (`TELEGRAM_WEBHOOK_SECRET`) inside `callback_data`.
* **Stale Click Reconciliation:** When `/webhooks/telegram` receives a callback, it verifies the HMAC signature and compares `payload.gate_version` and current `runs.state` in CNPG. If the Short was already approved/rejected/edited via the desktop Dashboard (`gate_version` mismatch or non-awaiting state), the webhook **does not** send a duplicate Temporal Signal; instead it calls Telegram `editMessageCaption` / `editMessageReplyMarkup` in place to replace stale buttons with `Already resolved via Dashboard (<STATE>) at <HH:MM PT>`.
* **Deep Link:** `Inspect` button opens `https://shorts.paulojauregui.com/review/<wf_id>?gate=<stage>&src=tg`, triggering mobile `375px` thumb-zone layout when viewed on mobile.

### 5.8 Manual `TriggerUrgentRender` Override (`/health`)

* Available on `/health` (and linked from `/review` when GPU queue has urgent items outside `00:30-05:45 PT`).
* Clicking `Trigger Urgent Render` opens a native `<dialog>` confirmation modal containing:
  * Explicit warning: `Daytime vLLM Interference Warning: Triggering an out-of-window render executes PauseLLM on happy:8000, stopping or sleeping vllm-qwen38 (Qwen3.8-Flash-Next-FP4-Local). Interactive services (@spark-coder, langfuse, mealie) will be unavailable until RestoreLLM completes (5-45 minutes depending on queued scenes).`
  * Selection of specific `READY_FOR_VIDEO_WINDOW` run(s) or full urgent drain.
  * Required acknowledgment checkbox (`I understand daytime vllm-qwen38 on happy:8000 will pause`) enabling the `Confirm Urgent Render` submit button (`POST /api/health/urgent-render`).

---

## 6. Unified Conflict-Free Keyboard Map

All shortcuts are implemented in `internal/web/static/js/triage-keys.js` (`< 80` lines of logic target, zero external dependencies) with zero key collisions across views.

### 6.1 Keybindings Table

| Key / Chord | Scope | Action | Visual / ARIA Feedback |
| :--- | :--- | :--- | :--- |
| `j` | `/review` | Focus next item in active queue list | Moves `.is-focused` ring + `scrollIntoView({block: 'nearest'})` |
| `k` | `/review` | Focus previous item in active queue list | Moves `.is-focused` ring + `scrollIntoView({block: 'nearest'})` |
| `Enter` | `/review` | Open focused run in `/review/{wf_id}` | Navigates to Short Inspector |
| `Space` | `/review/{wf_id}` | Play / Pause `<video>` (or narration `<audio>` in Script Gate) | Updates Play/Pause button `aria-pressed` |
| `,` | `/review/{wf_id}` | Step backward 1 frame (`-1/30s` = `-0.0333s`, pauses video) | Updates `.tnum` timecode readout |
| `.` | `/review/{wf_id}` | Step forward 1 frame (`+1/30s` = `+0.0333s`, pauses video) | Updates `.tnum` timecode readout |
| `[` | `/review/{wf_id}` | Jump to previous scene boundary (`scene_idx - 1`) | Seeks `currentTime`, highlights active scene card |
| `]` | `/review/{wf_id}` | Jump to next scene boundary (`scene_idx + 1`) | Seeks `currentTime`, highlights active scene card |
| `1` - `9` | `/review/{wf_id}` | Jump directly to scene `1`..`9` (if scene exists) | Seeks `currentTime`, selects scene card |
| `<` (`Shift+,`) | `/review/{wf_id}` | Decrease playback speed (`2.0x -> 1.5x -> 1.0x -> 0.5x`) | Updates speed badge (`.tnum`) |
| `>` (`Shift+.`) | `/review/{wf_id}` | Increase playback speed (`0.5x -> 1.0x -> 1.5x -> 2.0x`) | Updates speed badge (`.tnum`) |
| `a` | `/review` (focused), `/review/{wf_id}` | Approve current gate (`ApproveScriptSignal` or `ApprovePublishSignal`) | Buffers 5s behind undoable `aria-live="polite"` toast |
| `x` | `/review` (focused), `/review/{wf_id}` | Open Reject Reason popover (`reason_code` + `notes`) | Focuses first `reason_code` radio inside popover/dialog |
| `r` | `/review/{wf_id}` | Open Scene Regen Drawer for currently active scene | Opens drawer, focuses scope selector (`swap_stock`, etc.) |
| `s` | `/review/{wf_id}` | Cycle Safe-Zone SVG Mask (`Off -> Dead Zones -> Dead Zones + Word-Sync Focus`) | Updates SVG overlay visibility & `aria-pressed` pill |
| `m` | `/review/{wf_id}` | Cycle Audio Mode (`Final Mix (-14 LUFS) -> Solo Narration -> Muted`) | Updates audio mode badge & syncs `<audio>` track |
| `Shift+J` | `/review` (`QUOTA_DEFERRED`) | Demote focused `QUOTA_DEFERRED` run priority (`priority_rank + 10`) | Posts `/priority`, preserves focus on moved row |
| `Shift+K` | `/review` (`QUOTA_DEFERRED`) | Promote focused `QUOTA_DEFERRED` run priority (`priority_rank - 10`) | Posts `/priority`, preserves focus on moved row |
| `Cmd+K` / `Ctrl+K` / `/` | Global (all 5 views) | Open Command Palette / Search & Filter Modal (`<dialog>`) | Traps focus inside search `<input>` |
| `?` (`Shift+/`) | Global (all 5 views) | Open Keyboard Shortcut Cheat Sheet (`<dialog>`) | Displays full keymap table inside native `<dialog>` |
| `Escape` | Global (all 5 views) | Close topmost `<dialog>`, drawer, or popover (or cancel active 5s undo toast) | Closes overlay and restores focus to prior element |

### 6.2 Input-Focus Suppression & Focus Restoration Invariants

1. **Input-Focus Suppression:** Single-character and Shift-letter shortcuts (`j`, `k`, `Space`, `,`, `.`, `[`, `]`, `1`-`9`, `<`, `>`, `a`, `x`, `r`, `s`, `m`, `Shift+J`, `Shift+K`, `/`, `?`) MUST be suppressed (`return` immediately) whenever `event.target` or `document.activeElement` matches `input, textarea, select, [contenteditable="true"]` (including inline Word-Sync ASS Tape lexical editing and Rejection `notes`).
2. **Modifier Guard:** Unmodified letter shortcuts (`a`, `r`, `s`, `m`, `x`, `j`, `k`) MUST also ignore events when `event.ctrlKey || event.metaKey || event.altKey` is true so native browser shortcuts (`Cmd+R`, `Ctrl+A`, `Cmd+C`) are never hijacked.
3. **Focus Restoration on `Escape`:** Before opening any `<dialog>`, Scene Regen Drawer, Reject Popover, Command Palette, or Cheat Sheet, `triage-keys.js` records `lastTriggerEl = document.activeElement`. Closing via `Escape` or Close button restores `lastTriggerEl.focus()` if `lastTriggerEl` remains connected in the DOM.

---

## 7. 5-State Component Matrix (All 5 Views)

Every view must render deterministically across all five states (`Empty`, `Loading`, `Nominal`, `Degraded`, `Error`) without blank containers, layout shift, or dead-end error pages.

### 7.1 `/review` (Queue & Dispatch Workspace)

| State | Trigger Condition | Exact UI Presentation & Recovery Action |
| :--- | :--- | :--- |
| **1. Empty** | Zero runs in `Needs Triage`, `Today's 6 Slots` open, and zero `QUOTA_DEFERRED` | Renders structured empty panel (`check-circle` glyph): `Triage Queue Clear -- 0 Shorts awaiting review`, displays next Temporal discovery schedule timestamp (`schedule-sync` PT run), and links to `/channels` (trigger/verify schedules) and `/analytics`. |
| **2. Loading** | Initial HTMX partial swap or filter change (`hx-indicator`) | Geometry-matched `CLS = 0` skeletons: fixed-height quota strip placeholder (`72px`), 5 fixed-height queue row skeletons (`height: 68px`, `gap: 8px`), and 6 slot card placeholders (`min-height: 88px`). Animations respect `prefers-reduced-motion`. |
| **3. Nominal** | CNPG + Temporal healthy; runs loaded | Full Two-Tier workspace (`Needs Triage` + `Today's 6 Slots` + `QUOTA_DEFERRED` backlog), live PT reset countdown, filter controls, and conditional Backpressure Banner if `total_queued > 18`. |
| **4. Degraded** | `happy` GPU unreachable (runs using `stock_fallback` / `wan22_ti2v_5b` / `Kokoro-82M`), OR HTMX polling reconnect | Persistent top amber banner (`DEGRADED` triad): `DGX Spark (happy) GPU Fallback Active -- New renders using stock_fallback / Kokoro-82M CPU pipeline` (or `Live queue refresh delayed -- retrying in 15s`). Affected rows show `DEGRADED` `render_provenance` pill with `degraded_reason`. |
| **5. Error** | CNPG or Temporal Frontend unreachable (`503`), or channel `YT_OAUTH_EXPIRED` blocking dispatch | `aria-live="assertive"` error panel with HTTP/backend code (e.g., `TEMPORAL_UNREACHABLE`, `DB_UNAVAILABLE`, or `YT_OAUTH_EXPIRED`), human-readable root cause, `[Retry Connection]` HTMX button (`hx-get="/review/fragment"`), and direct `[Repair OAuth in /channels]` CTA when OAuth-blocked. |

### 7.2 `/review/{wf_id}` (Short Inspector)

| State | Trigger Condition | Exact UI Presentation & Recovery Action |
| :--- | :--- | :--- |
| **1. Empty** | `wf_id` exists in pre-Stage-4A state (`DISCOVERED` / `SCRIPTING`, no keyframes/video yet) OR unknown `wf_id` (`404`) | For `404`: structured `Run Not Found` view with `[Back to /review]` CTA. For pre-Stage-4A run: renders topic metadata + `Awaiting Stage 4A Artifacts` empty stage (`aspect-ratio: 9 / 16` placeholder) with workflow state pill. |
| **2. Loading** | Media metadata loading or HTMX inspector panel swap | `CLS = 0` stage container locked explicitly to `aspect-ratio: 9 / 16` (`max-height: 76vh`), fixed-height transport scrubber (`56px`), and fixed-line skeleton rows in Script/Word-Tape pane. |
| **3. Nominal** | All stage artifacts (`final_vN.mp4` or `keyframes/*` + `word_timings.json`) accessible via 206 proxy | Full 9:16 stage, HTTP 206 scrubbable transport, `s` safe-zone SVG mask, `m` audio mode cycle, synchronized clickable/editable Word-Sync ASS tape, `r` scene regen drawer, `a`/`x` 5s undo actions, and `375px` mobile sticky `64px` thumb-zone bar. |
| **4. Degraded** | `render_provenance` is `wan22_ti2v_5b`, `stock_fallback`, or `mixed_degraded`, OR `word_timings.json` missing (`subtitles` unavailable) | Stage header renders `DEGRADED` badge naming exact `degraded_reason` (e.g., `Scene 3: Wan2.2 OOM -> stock_fallback`) and highlights affected scene card so operator can accept or `swap_stock`. Missing `word_timings.json` disables inline edit with `Alignment metadata unavailable -- full script shown` fallback. |
| **5. Error** | `MEDIA_403_EXPIRED`, S3 `404`/`502` on media stream, or Signal dispatch failure | **`MEDIA_403_EXPIRED`:** Automatic silent `POST /api/runs/{wf_id}/media-token` refresh preserving `video.currentTime` and playback state; only shows error banner with `[Reload Media]` CTA if token refresh fails. **Signal Error:** Cancels optimistic state, preserves form inputs (`reason_code`, `notes`, or edited words), and surfaces `aria-live="assertive"` error banner with `[Retry Action]`. |

### 7.3 `/channels` (7-Channel & OAuth2 Brand Account Manager)

| State | Trigger Condition | Exact UI Presentation & Recovery Action |
| :--- | :--- | :--- |
| **1. Empty** | `channels` table unseeded (`0` rows prior to `schedule-sync` PostSync Job) | Renders `No Channels Configured` panel explaining `config/channels.yaml` + `cmd/schedule-sync` job status, with CLI/operator guidance and `[Refresh]` CTA. |
| **2. Loading** | OAuth verification probe or schedule pause/resume in flight | `CLS = 0` 7-row channel table skeleton (`height: 76px` per row) with button-level `aria-busy="true"` spinner on active row. |
| **3. Nominal** | All 7 Brand Accounts loaded with `oauth_status = VALID` | 7-row dense table showing slug, niche, `gate_policy`, `timeout_action`, `reserved_daily_slots`, `priority_weight`, `publish_cadence_hours`, `brand_tokens` swatch/font/LUT summary, Temporal Schedule status (`ACTIVE`/`PAUSED`), `last_verified_at` (`.tnum`), and `[Test OAuth (1 unit)]` button. |
| **4. Degraded** | Channel Temporal Schedule manually paused (backpressure) OR token expiring within `< 24h` (`EXPIRING_SOON`) | Row displays `PAUSED` or `PENDING` warning badge with `[Resume Schedule]` or `[Proactive Re-Auth]` button; remaining healthy channels stay fully operational. |
| **5. Error** | `YT_OAUTH_EXPIRED` (`invalid_grant` / `oauth_status = EXPIRED`) on 1+ channels | Top `aria-live="assertive"` banner + per-row `FAILED` triad (`YT_OAUTH_EXPIRED` + `last_error` timestamp). Provides exact recovery flow: (1) `[Re-Authorize Brand Account]` CTA launching OAuth2 consent/token paste into encrypted CNPG `channel_oauth_tokens`, (2) `[Verify (1-unit Probe)]` button (`POST /api/channels/{slug}/oauth-verify`) executing `channels.list?mine=true`, and (3) automatic dispatch of `OAuthRestoredSignal` to resume blocked upload workflows. |

### 7.4 `/health` (Overnight GPU Window, vLLM & Worker Health SSE)

| State | Trigger Condition | Exact UI Presentation & Recovery Action |
| :--- | :--- | :--- |
| **1. Empty** | No historical `GPUWindowBatchWorkflow` runs recorded yet (fresh install) | Renders live worker heartbeats and vLLM probe card alongside `No Overnight Batch History Yet` panel showing next scheduled `00:30 America/Los_Angeles` window and expected `05:30 PT` cutoff / `05:45 PT` hard end. |
| **2. Loading** | Initial SSE connection handshake before first `health_snapshot` frame | `CLS = 0` fixed-size cards (`min-height: 160px`) for `vLLM Daytime Service (happy:8000)`, `GPU Window Batch Status`, `yt-cpu-queue`, `yt-gpu-queue`, and `Stage Progress`. |
| **3. Nominal** | SSE connected; `vllm-qwen38` `HTTP 200` (daytime) or intentionally paused inside `00:30-05:45 PT` window | Real-time SSE updates: `vllm-qwen38` status (`ONLINE` / `PAUSED FOR WINDOW`), `PauseMode` (`sleep_l2` / `systemd_stop` / `k8s_scale_zero`), `MemAvailable` GiB (`.tnum`), active `StageSpec` JSON progress (`scene`, `step/total_steps`, `mem_gib`, `elapsed_sec`), queued `READY_FOR_VIDEO_WINDOW` count (`<= 6/night`), and `[Trigger Urgent Render]` button (opens confirmation `<dialog>`). |
| **4. Degraded** | SSE disconnected (auto-reconnecting via `EventSource` backoff), OR `happy` unreachable outside window (daytime CPU fallback active) | Persistent `DEGRADED` status strip: `Live Telemetry Disconnected -- Reconnecting...` with `[Force Poll Now]` fallback button, or `happy:8000 Unreachable -- Daytime CPU Fallback Active (Kokoro-82M / faster-whisper small.en)`. |
| **5. Error** | `VLLM_RESTORE_FAILED` after overnight batch (`RestoreLLM` exhausted retries), OR `gpu-worker` orphan lock conflict | Critical `aria-live="assertive"` `FAILED` alert banner: `VLLM_RESTORE_FAILED: vllm-qwen38 on happy:8000 did not return HTTP 200 after GPU batch. Daytime LLM inference (@spark-coder, langfuse, mealie) impacted.` Displays last lock state (`/run/youtube-factory/gpu-lock.json` / `PauseMode`), diagnostic command hint, and `[Re-Probe vLLM (:8000)]` + `[Retry RestoreLLM]` recovery buttons. |

### 7.5 `/analytics` (YouTube Engaged Views, AVD, VVSA & Estimated RPM)

| State | Trigger Condition | Exact UI Presentation & Recovery Action |
| :--- | :--- | :--- |
| **1. Empty** | Zero rows in `video_metrics` (no published Shorts synced yet, including dry-run mode) | Renders `No Published YouTube Analytics Yet` card explaining daily YouTube Analytics sync cadence and `PUBLISHED` vs `PUBLISHED_MANUAL` eligibility, with link to `/review`. |
| **2. Loading** | Date-range (`7d` / `30d` / `90d`) or channel filter HTMX query | `CLS = 0` KPI summary strip (`4` cards x `96px` height) + `7`-row channel breakdown skeleton + `10`-row video metrics table skeleton. |
| **3. Nominal** | `video_metrics` + `review_decisions` loaded | KPI strip + per-channel and per-Short sortable table formatted strictly with `.tnum`: `Views`, `Engaged Views`, `AVD (sec)` & `Avg View %`, `VVSA %` (Viewed vs. Swiped Away), `Estimated RPM ($)` (converted from `estimated_rpm_micros`), `Render Provenance`, and Rejection `reason_code` distribution bar. |
| **4. Degraded** | Stale YouTube Analytics sync (`MAX(synced_at) > 48h` ago) or 1+ channels excluded due to `YT_OAUTH_EXPIRED` | Amber `DEGRADED` banner: `Analytics snapshot last synced <N>h ago (YouTube Analytics API reporting lag or expired channel OAuth)` with `[Go to /channels]` link for affected channels. |
| **5. Error** | Analytics query failure or invalid filter range | Structured error panel (`ANALYTICS_QUERY_FAILED`) with root cause text and `[Reset Filters & Retry]` button. |

---

## 8. WCAG 2.2 AA Accessibility & Security Contracts

### 8.1 Semantic HTML5 & Landmark Invariants (Verified by `M23` & `M30` Tests)

1. **Document Landmarks:** Every page rendered from `base.html` MUST contain:
   - Skip-to-content link as first focusable child of `<body>`: `<a class="skip-link" href="#main-content">Skip to main content</a>`.
   - `<header>` containing site identity, PT quota/GPU telemetry pill, and `<nav aria-label="Primary">` with explicit `aria-current="page"` on the active route.
   - `<main id="main-content" tabindex="-1">` wrapping view content.
   - `<section aria-label="...">` for discrete logical tiers (`Needs Triage`, `Today's 6 Slots`, `QUOTA_DEFERRED Backlog`) and `<aside aria-label="...">` for secondary inspector drawers/metadata.
   - Native `<dialog>` elements (`showModal()`) for `TriggerUrgentRender` confirmation, Command Palette (`Cmd+K`/`/`), Keyboard Cheat Sheet (`?`), Manual Studio Export, and mobile Rejection modal.
2. **ARIA Live Regions:**
   - `#toast-region` (`role="status"`, `aria-live="polite"`, `aria-atomic="true"`): 5-second undoable approval/rejection toasts, clipboard copy confirmations, silent `MEDIA_403_EXPIRED` token refreshes.
   - `#alert-region` (`role="alert"`, `aria-live="assertive"`, `aria-atomic="true"`): critical failures (`VLLM_RESTORE_FAILED`, `YT_OAUTH_EXPIRED`, Temporal/CNPG unreachable, failed signal dispatches).
   - Dynamic state attributes: `aria-busy="true"` on HTMX-swapped containers during requests; `aria-expanded="true|false"` on Regen Drawer, Reject Popover, and collapsible sections; `aria-pressed="true|false"` on Safe-Zone mask (`s`), Audio mode (`m`), and Play/Pause toggles.

### 8.2 Visual, Contrast, Motion & Non-Color Encoding Contracts

1. **Contrast Ratios (WCAG 2.2 AA):**
   - Primary & secondary body text against `--bg-canvas` / `--bg-surface` / `--bg-elevated`: minimum `4.5:1` contrast ratio.
   - Large headings (`>= 24px` or `>= 18.67px` bold), UI control borders, status glyph icons, and `:focus-visible` outlines: minimum `3.0:1` contrast ratio.
2. **Focus Management:**
   - Visible `:focus-visible` ring (`2px solid` accent token, `2px` offset) on all interactive controls, links, queue rows, and word-tape tokens; never `outline: none` without an equivalent or stronger replacement.
   - Native `<dialog>` provides automatic browser focus trapping and top-layer backdrop; `triage-keys.js` enforces focus restoration to the invoking control on `Escape`.
3. **Non-Color Redundant Status Encodings:**
   - Color alone NEVER conveys status. Every status badge (`APPROVED`, `PENDING`, `GENERATING`, `QUOTA DEFERRED`, `DEGRADED`, `FAILED`) pairs:
     1. Semantic background/border/text color token (`tokens.css`)
     2. Distinct inline SVG glyph (`check-circle`, `clock`, `pulse`, `pause-circle`, `alert-triangle`, `x-octagon`)
     3. Explicit uppercase text label (`APPROVED`, `SCRIPT GATE`, `FINAL GATE`, `GENERATING`, `QUOTA DEFERRED`, `DEGRADED`, `FAILED`)
4. **Reduced Motion (`prefers-reduced-motion: reduce`):**
   - Disables skeleton shimmer animations, toast slide animations, and smooth-scroll behavior on the Word-Sync ASS tape (switches to instant `behavior: 'auto'`).
5. **Touch & Target Sizing:**
   - All interactive controls on `375px` mobile (especially sticky bottom `Approve`/`Reject` bar and Telegram handoff controls) MUST maintain minimum `48px x 48px` hit areas (exceeding WCAG 2.2 AA `24px` minimum).
   - All numeric counts, timestamps, quota units, duration readouts, file sizes, WER %, AVD, VVSA, and RPM columns MUST carry `.tnum` (`font-variant-numeric: tabular-nums`).

### 8.3 Content Security Policy (CSP) & Zero-CDN Security Contract

1. **Strict CSP HTTP Response Headers (Enforced in `cmd/dashboard`):**
   ```text
   Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self'; connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'; form-action 'self'
   ```
2. **Zero External CDN Dependencies:**
   - `htmx-2.0.4.min.js`, `tokens.css`, `components.css`, `triage-keys.js`, and all UI/channel fonts or icons are embedded directly in the Go binary via `//go:embed`.
   - Zero inline `<script>` blocks and zero `style="..."` inline attributes that violate `script-src 'self'` / `style-src 'self'`; dynamic widths/positions (such as timeline progress or `audio_envelope` SVG) use `<svg>` attributes, `<progress>`/`<input type="range">`, or CSS classes/data attributes rather than inline `eval` or unhashed script tags.
3. **Zero Raw Color Literals Outside `tokens.css`:**
   - `components.css` and all `html/template` files MUST reference CSS custom properties defined in `tokens.css` exclusively (enforced by automated `TestTokenEnforcement` unit test in `M23`).
4. **Zero Emojis:**
   - Zero Unicode emojis appear anywhere in `docs/UX_SPEC.md`, templates, CSS, JS, or Go source/comments.
