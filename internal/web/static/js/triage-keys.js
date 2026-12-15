/* triage-keys.js
 *
 * Keyboard triage layer for /review (queue) and /review/{wf_id} (inspector);
 * every listener delegates from `document` so HTMX swaps need no rebinding.
 *
 * Pre-conditions:
 *   - Browser supports addEventListener and dialog.showModal.
 *   - Markup matches base.html, queue.html, detail.html, inspector_panels.html
 *     with ids command-palette, palette-search, shortcut-dialog, action-modal,
 *     manual-export-dialog, urgent-render-dialog, detail-workspace (data-wf-id,
 *     data-gate-stage, data-media-token-endpoint), ass-word-tape,
 *     scene-regen-drawer, toast-region; queue cards expose data-wf-id, an
 *     optional data-deferred flag and delta inputs.
 *   - Stylesheets own all visuals; this module toggles only the classes
 *     is-focused / hidden plus ARIA attributes.
 * Post-conditions:
 *   - No shortcut fires while an editable element owns focus, and any dialog
 *     opened here restores focus to its trigger on close.
 *   - A queued approval is always flushed (timer or beforeunload) or explicitly
 *     canceled, never silently dropped.
 *   - "[" / "]" move relative to the current stop (jumpBy) and "1".."9" jump to
 *     an absolute stop index (jumpTo); the two never share a contract.
 *   - "<" / ">" move playbackRate inside RATES, clamped to both ends.
 *   - Shift+J / Shift+K fire only while bare(ev) holds, so Ctrl+Shift+J and
 *     Cmd+Shift+K stay with the browser.
 *   - A MEDIA_403_EXPIRED media failure re-arms the token refresh; the only
 *     network traffic is approval flushes and media token refreshes.
 */
(function () {
  "use strict";
  var FRAME = 1 / 30, UNDO_MS = 5000, TOKEN_FLAG = "MEDIA_403_EXPIRED";
  var RATES = [0.5, 1.0, 1.5, 2.0], ZONES = ["off", "dead_zones", "word_sync"];
  var MODES = ["final_mix", "solo_narration", "muted"];
  var EDITABLE = "input, textarea, select, [contenteditable=\"true\"]";
  var BARE_KEYS = ["j", "k", " ", ",", ".", "[", "]", "<", ">", "a", "x", "r", "s", "m", "/", "?"]
    .concat("123456789".split(""));
  var lastTrigger = null, pending = null, refreshing = false, source = null;
  var ZONE_LABELS = {
    "off": "Safe-Zone: Off",
    "dead_zones": "Safe-Zone: HUD Dead Zones",
    "word_sync": "Safe-Zone: Dead Zones + Word-Sync Focus"
  };
  var MODE_LABELS = {
    "final_mix": "Final Mix",
    "solo_narration": "Solo Narration",
    "muted": "Muted"
  };

  function id(name) { return document.getElementById(name); }
  function root() { return id("detail-workspace") || document; }
  function q(node, sel) { return node ? node.querySelector(sel) : null; }
  function qAll(node, sel) { return node ? Array.prototype.slice.call(node.querySelectorAll(sel)) : []; }
  function bare(ev) { return !ev.ctrlKey && !ev.metaKey && !ev.altKey; }
  function pick(items, index) { return items[Math.min(Math.max(index, 0), items.length - 1)]; }
  function reduced() { return Boolean(window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches); }
  function soft(el) { if (el && el.scrollIntoView) { el.scrollIntoView({ block: "nearest", behavior: reduced() ? "auto" : "smooth" }); } }
  function say(message) { var region = id("toast-region"); if (region) { region.textContent = message; } return region; }
  function focusField(field) { if (field && field.focus) { field.focus(); } return Boolean(field); }
  function editableHit(el) { return Boolean(el && el.matches && (el.matches(EDITABLE) || el.isContentEditable === true)); }
  function editable(target) { return Boolean(editableHit(target) || editableHit(document.activeElement)); }

  function open(dialogId) {
    var dialog = id(dialogId);
    if (!dialog || typeof dialog.showModal !== "function") { return null; }
    lastTrigger = document.activeElement; dialog.showModal(); return dialog;
  }
  function shut(dialog) { if (typeof dialog.close === "function") { dialog.close(); } else { dialog.removeAttribute("open"); } }
  function topDialog() { var all = qAll(document, "dialog[open]"); return all.length ? all[all.length - 1] : null; }
  function restoreFocus() { if (lastTrigger && lastTrigger.isConnected && lastTrigger.focus) { lastTrigger.focus(); } lastTrigger = null; }

  function palette() {
    var dialog = open("command-palette"), search = id("palette-search");
    if (dialog && search && search.focus) { search.focus(); if (search.select) { search.select(); } }
  }
  function paletteLinks() { return qAll(id("command-palette"), "nav a"); }
  function matches(link, needle) {
    var label = (link.textContent || "").trim().toLowerCase();
    return label.indexOf(needle) !== -1 || (link.getAttribute("href") || "").toLowerCase().indexOf(needle) !== -1;
  }
  function filterPalette(query) {
    var needle = (query || "").trim().toLowerCase();
    paletteLinks().forEach(function (link) { link.classList.toggle("hidden", Boolean(needle) && !matches(link, needle)); });
  }
  function submitPalette(query) {
    var needle = (query || "").trim(), box = id("command-palette");
    var hit = needle ? paletteLinks().filter(function (link) { return !link.classList.contains("hidden"); })[0] : null;
    var href = hit && hit.getAttribute("href");
    if (box) { shut(box); }
    window.location.assign(href || "/review?q=" + encodeURIComponent(needle));
  }

  function cards() { return qAll(document, ".queue-card[data-wf-id]"); }
  function activeCard() {
    var focused = q(document, ".queue-card.is-focused"), active = document.activeElement;
    return focused || (active && active.closest ? active.closest(".queue-card") : null);
  }
  function focusCard(delta) {
    var all = cards(); if (!all.length) { return false; }
    var current = activeCard(), target = pick(all, (current ? all.indexOf(current) : -1) + delta);
    all.forEach(function (card) { card.classList.toggle("is-focused", card === target); });
    if (target.focus) { target.focus({ preventScroll: true }); }
    soft(target); return true;
  }
  function openCard() {
    var card = activeCard(); if (!card) { return false; }
    var link = q(card, "a[href*=\"/review/\"]");
    window.location.assign((link && link.getAttribute("href")) || "/review/" + encodeURIComponent(card.getAttribute("data-wf-id") || ""));
    return true;
  }
  function shiftCard(value) {
    var card = activeCard();
    if (!card || card.getAttribute("data-deferred") !== "true") { return false; }
    var input = q(card, "input[name=\"delta\"][value=\"" + value + "\"]");
    var form = (input && input.form) || q(card, "form");
    if (!form) { return false; }
    if (input && input.form) { input.checked = true; }
    if (typeof form.requestSubmit === "function") { form.requestSubmit(); } else if (typeof form.submit === "function") { form.submit(); }
    return true;
  }

  function stages() {
    var box = root();
    return { video: q(box, "video.video-stage__media"), audio: q(box, "audio") };
  }
  function media() { var pair = stages(); return pair.video || pair.audio || null; }
  function markPlay(playing) {
    var button = q(root(), ".video-stage button[aria-pressed]") ||
      q(root(), "button[aria-pressed][data-signal=\"play_pause\"]");
    if (button) { button.setAttribute("aria-pressed", playing ? "true" : "false"); }
  }
  function clamp(el, value) {
    var max = Number(el.duration), next = Number(value);
    if (!isFinite(max) || max <= 0) { max = Number(el.getAttribute("data-duration-sec")) || 0; }
    if (!isFinite(next) || next < 0) { next = 0; }
    return max > 0 && next > max ? max : next;
  }
  function togglePlay() {
    var el = media(); if (!el) { return false; }
    var playing = el.paused, act = playing ? el.play : el.pause;
    if (typeof act === "function") { act.call(el); }
    markPlay(playing); return true;
  }
  function step(direction) {
    var el = media(); if (!el) { return false; }
    if (typeof el.pause === "function") { el.pause(); }
    markPlay(false);
    el.currentTime = clamp(el, Number(el.currentTime || 0) + direction * FRAME);
    return true;
  }
  /* Pre: delta is negative to slow down, positive to speed up.
   * Post: playbackRate becomes RATES[i] with i clamped to the list ends. */
  function cycleRate(delta) {
    var el = media(); if (!el) { return false; }
    var current = Number(el.playbackRate) || 1, index = 0, best = Infinity;
    RATES.forEach(function (rate, at) { var distance = Math.abs(rate - current); if (distance < best) { best = distance; index = at; } });
    el.playbackRate = RATES[Math.min(Math.max(index + (Number(delta) < 0 ? -1 : 1), 0), RATES.length - 1)];
    return true;
  }
  function stops() {
    var box = root(), all = qAll(box, "[data-scene-number]");
    return all.length ? all : qAll(box, ".word-token[data-start]");
  }
  function stopTime(stop) {
    var raw = stop.getAttribute("data-start-sec");
    if (raw === null || raw === "") { raw = stop.getAttribute("data-start"); }
    var value = parseFloat(raw); return isFinite(value) ? value : 0;
  }
  function seekTo(stop) {
    var el = media(); if (!el || !stop) { return false; }
    el.currentTime = clamp(el, stopTime(stop));
    stops().forEach(function (candidate) {
      if (candidate === stop) { candidate.setAttribute("aria-current", "true"); } else { candidate.removeAttribute("aria-current"); }
    });
    soft(stop); return true;
  }
  /* Pre: delta is a signed offset from the aria-current stop.
   * Post: the neighbour stop index+delta, clamped to the list, is seeked to. */
  function jumpBy(delta) {
    var all = stops(); if (!all.length) { return false; }
    var index = -1;
    all.forEach(function (stop, at) { if (stop.getAttribute("aria-current") === "true") { index = at; } });
    return seekTo(pick(all, index + (Number(delta) < 0 ? -1 : 1)));
  }
  /* Pre: index is an absolute zero-based stop position (keys 1..9 -> 0..8).
   * Post: an out-of-range or missing stop reports unhandled and never wraps. */
  function jumpTo(index) {
    var all = stops(), at = Number(index);
    if (!all.length || !isFinite(at) || at < 0 || at >= all.length) { return false; }
    return seekTo(all[at]);
  }

  function toggleButton(signal) {
    var box = root();
    return q(box, "button[aria-pressed][data-signal=\"" + signal + "\"]") ||
      q(box, "button[aria-pressed][data-toggle=\"" + signal + "\"]");
  }
  function pressed(signal, on) { var button = toggleButton(signal); if (button) { button.setAttribute("aria-pressed", on ? "true" : "false"); } }
  function cycleZone() {
    var overlay = q(root(), "svg.safezone-overlay"); if (!overlay) { return false; }
    var next = ZONES[(ZONES.indexOf(overlay.getAttribute("data-safezone-mode") || ZONES[0]) + 1 + ZONES.length) % ZONES.length];
    overlay.setAttribute("data-safezone-mode", next);
    overlay.classList.toggle("hidden", next === "off");
    pressed("safe_zone", next !== "off");
    var lbl = q(root(), "[data-toggle-label=\"safe_zone\"]");
    if (lbl && ZONE_LABELS[next]) { lbl.textContent = ZONE_LABELS[next]; }
    if (next === "word_sync") { soft(id("ass-word-tape")); }
    return true;
  }
  function applyMode(el, next, video, player) {
    el.setAttribute("data-audio-mode", next);
    el.muted = next === "muted" || (video && next === "solo_narration");
    el.volume = el.muted ? 0 : 1;
    if (video) { return; }
    if (next === "muted" && typeof el.pause === "function") { el.pause(); }
    else if (next !== "muted" && player && !player.paused && typeof el.play === "function") { el.play(); }
  }
  function cycleMode() {
    var pair = stages(); if (!pair.video && !pair.audio) { return false; }
    var keep = pair.audio || pair.video;
    var next = MODES[(MODES.indexOf(keep.getAttribute("data-audio-mode") || MODES[0]) + 1 + MODES.length) % MODES.length];
    if (pair.video) { applyMode(pair.video, next, true, null); }
    if (pair.audio) { applyMode(pair.audio, next, false, pair.video); }
    pressed("audio_mode", next !== "final_mix");
    var lbl = q(root(), "[data-toggle-label=\"audio_mode\"]");
    if (lbl && MODE_LABELS[next]) { lbl.textContent = MODE_LABELS[next]; }
    return true;
  }
  function focusReason() {
    var field = q(root(), "input[name=\"reason_code\"]") || q(document, "input[name=\"reason_code\"]");
    if (!field) { return false; }
    soft(field); return focusField(field);
  }
  function openRegen() {
    var drawer = id("scene-regen-drawer"); if (!drawer) { return false; }
    lastTrigger = document.activeElement;
    drawer.setAttribute("aria-expanded", "true");
    return focusField(q(drawer, "input[name=\"scope\"]:not([disabled])") ||
      q(drawer, "select[name=\"scene_number\"]:not([disabled])"));
  }
  function closeRegen() {
    var drawer = id("scene-regen-drawer");
    if (!drawer || drawer.getAttribute("aria-expanded") !== "true") { return false; }
    drawer.setAttribute("aria-expanded", "false"); return true;
  }

  function flush() {
    if (!pending) { return; }
    var entry = pending; pending = null;
    window.clearTimeout(entry.timer);
    if (entry.region) { entry.region.textContent = "Approval dispatched"; }
    var fd = new FormData(entry.form);
    if (typeof fd.set === "function") { fd.set("defer_undo", "false"); }
    window.fetch(entry.form.action, { method: "POST", body: fd,
      credentials: "same-origin", keepalive: true }).catch(function () {
      /* The next poll renders the server-side failure toast. */
    });
  }
  function cancel() {
    if (!pending) { return false; }
    window.clearTimeout(pending.timer);
    if (pending.region) { pending.region.textContent = "Action canceled"; }
    pending = null; return true;
  }
  function queueApproval() {
    var box = root();
    var button = q(box, "[data-signal=\"approve_script\"]") || q(box, "[data-signal=\"approve_publish\"]") ||
      q(document, "[data-signal=\"approve_script\"]") || q(document, "[data-signal=\"approve_publish\"]");
    var form = button && (button.form || (button.closest ? button.closest("form") : null));
    var region = form && form.action ? say("Queued Approval -- dispatching in 5s") : null;
    if (!region) { return false; }
    if (pending) { window.clearTimeout(pending.timer); }
    var undo = document.createElement("button");
    undo.type = "button"; undo.textContent = "Undo";
    undo.setAttribute("data-undo", "approval");
    undo.addEventListener("click", cancel);
    region.appendChild(undo);
    pending = { form: form, region: region, timer: window.setTimeout(flush, UNDO_MS) };
    return true;
  }

  function refreshToken(endpoint) {
    return window.fetch(endpoint, { method: "POST", credentials: "same-origin",
      headers: { "Accept": "application/json" } }).then(function (response) {
      return response.ok ? response.json().catch(function () { return null; }) : null;
    });
  }
  function refresh(el) {
    var workspace = id("detail-workspace");
    var endpoint = workspace ? workspace.getAttribute("data-media-token-endpoint") : null;
    if (!endpoint || refreshing) { return; }
    refreshing = true;
    var wasPlaying = !el.paused, keepTime = Number(el.currentTime) || 0, keepRate = Number(el.playbackRate) || 1;
    refreshToken(endpoint).then(function (payload) {
      var token = payload ? (payload.token || payload.media_token || "") : "";
      if (!token) { return; }
      el.src = (el.getAttribute("src") || "").split("?")[0] + "?token=" + encodeURIComponent(token);
      el.addEventListener("loadedmetadata", function once() {
        el.removeEventListener("loadedmetadata", once);
        el.currentTime = clamp(el, keepTime); el.playbackRate = keepRate;
        if (wasPlaying && typeof el.play === "function") { el.play(); }
      });
      if (typeof el.load === "function") { el.load(); }
      say("Media session refreshed");
    }).catch(function () {
      /* Element stays errored; the next failure re-arms the refresh. */
    }).then(function () { refreshing = false; });
  }
  function expired(el) {
    var flagged = (el.getAttribute("data-error-code") || "") + " " + (el.error && el.error.message ? el.error.message : "");
    return flagged.indexOf(TOKEN_FLAG) !== -1;
  }
  function onMediaError(event) {
    var el = event.target;
    if (!el || (el.tagName !== "VIDEO" && el.tagName !== "AUDIO")) { return; }
    if (expired(el)) { refreshing = false; }
    refresh(el);
  }

  function onEscape(ev) {
    var dialog = topDialog();
    if (dialog) { ev.preventDefault(); shut(dialog); restoreFocus(); return; }
    if (closeRegen()) { ev.preventDefault(); restoreFocus(); return; }
    if (editable(ev.target)) { return; }
    if (cancel()) { ev.preventDefault(); return; }
    restoreFocus();
  }
  var KEYS = {
    "j": function () { return focusCard(1); }, "k": function () { return focusCard(-1); },
    "Enter": openCard, " ": function () { return id("detail-workspace") ? togglePlay() : false; },
    ",": function () { return step(-1); }, ".": function () { return step(1); },
    "<": function () { return cycleRate(-1); }, ">": function () { return cycleRate(1); },
    "[": function () { return jumpBy(-1); }, "]": function () { return jumpBy(1); },
    "a": queueApproval, "x": focusReason, "r": openRegen, "s": cycleZone, "m": cycleMode
  };
  function onKey(ev) {
    if (ev.defaultPrevented) { return; }
    if (ev.key === "Escape") { onEscape(ev); return; }
    if (editable(ev.target)) { return; }
    var key = ev.key, letter = key.toLowerCase(), handled = false;
    if (letter === "k" && (ev.ctrlKey || ev.metaKey) && !ev.altKey && !ev.shiftKey) {
      ev.preventDefault(); palette(); return;
    }
    if (BARE_KEYS.indexOf(key) !== -1 && !bare(ev)) { return; }
    if (key === "?" && bare(ev)) { handled = Boolean(open("shortcut-dialog")); }
    else if (key === "/" && bare(ev)) { palette(); handled = true; }
    else if (ev.shiftKey && letter === "j" && bare(ev)) { handled = shiftCard("10") || focusCard(1); }
    else if (ev.shiftKey && letter === "k" && bare(ev)) { handled = shiftCard("-10") || focusCard(-1); }
    else if (key.length === 1 && key >= "1" && key <= "9") { handled = jumpTo(Number(key) - 1); }
    else if (KEYS[key]) { handled = Boolean(KEYS[key]()); }
    if (handled) { ev.preventDefault(); }
  }

  function onClick(ev) {
    var origin = ev.target && ev.target.closest ? ev.target : null;
    if (!origin) { return; }
    var trigger = origin.closest("[data-dialog-target]");
    if (trigger) { ev.preventDefault(); open(trigger.getAttribute("data-dialog-target")); return; }
    var toggle = origin.closest("[data-toggle]");
    if (toggle) {
      var kind = toggle.getAttribute("data-toggle");
      if (kind === "safe_zone") { ev.preventDefault(); cycleZone(); return; }
      if (kind === "audio_mode") { ev.preventDefault(); cycleMode(); return; }
      if (kind === "regen_drawer") {
        ev.preventDefault();
        var drawer = id("scene-regen-drawer");
        if (drawer && drawer.getAttribute("aria-expanded") === "true") { closeRegen(); restoreFocus(); } else { openRegen(); }
        return;
      }
    }
    var action = origin.closest("[data-action]");
    if (action) {
      var act = action.getAttribute("data-action");
      if (act === "approve") { ev.preventDefault(); queueApproval(); return; }
      if (act === "reject") { ev.preventDefault(); focusReason(); return; }
    }
    var sig = origin.closest("[data-signal=\"approve_script\"], [data-signal=\"approve_publish\"]");
    if (sig) { ev.preventDefault(); queueApproval(); return; }
    var token = origin.closest(".word-token[data-start]");
    if (token) { seekTo(token); }
  }
  function onInput(ev) { if (ev.target && ev.target.id === "palette-search") { filterPalette(ev.target.value); } }
  function onPaletteKey(ev) {
    if (ev.target && ev.target.id === "palette-search" && ev.key === "Enter") {
      ev.preventDefault(); submitPalette(ev.target.value);
    }
  }
  function onClose(ev) { if (ev.target && ev.target.tagName === "DIALOG") { restoreFocus(); } }
  function setSSEField(name, text) {
    var el = q(document, "[data-sse-field=\"" + name + "\"]");
    if (el) { el.textContent = text; }
  }
  function toggleSSEBanner(show) {
    var banner = q(document, "[data-sse-banner]");
    if (banner) { banner.classList.toggle("hidden", !show); }
  }
  function bindSSE() {
    var health = id("ops-health-workspace");
    var sseURL = health ? health.getAttribute("data-sse-endpoint") : "";
    if (!sseURL || typeof window.EventSource !== "function") { return; }
    source = new window.EventSource(sseURL);
    source.addEventListener("health_snapshot", function (ev) {
      toggleSSEBanner(false);
      try {
        var snap = JSON.parse(ev.data);
        if (snap && snap.VLLM && typeof snap.VLLM.MemAvailableGiB === "number") {
          setSSEField("mem-available", snap.VLLM.MemAvailableGiB.toFixed(1) + " GiB");
        }
        if (snap && typeof snap.QueuedReadyCount === "number") {
          setSSEField("queued-ready", String(snap.QueuedReadyCount));
        }
      } catch (e) { /* Ignore malformed SSE JSON payload. */ }
    });
    source.addEventListener("stage_progress", function () {
      toggleSSEBanner(false);
    });
    source.onerror = function () {
      toggleSSEBanner(true);
      say("Live Telemetry Disconnected -- Reconnecting...");
    };
  }
  function bind() {
    [["keydown", onKey, false], ["keydown", onPaletteKey, false], ["click", onClick, false],
      ["input", onInput, false], ["error", onMediaError, true], ["close", onClose, true]]
      .forEach(function (entry) { document.addEventListener(entry[0], entry[1], entry[2]); });
    bindSSE();
    window.addEventListener("beforeunload", function () {
      if (pending) { flush(); }
      if (source && typeof source.close === "function") { source.close(); source = null; }
    });
  }
  if (document.readyState === "loading") { document.addEventListener("DOMContentLoaded", bind); } else { bind(); }
})();
