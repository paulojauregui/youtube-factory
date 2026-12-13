// Package web: focused pass 2A (Part 1 of 2) test suite for the M24 review
// queue workspace.
//
// This file pins the HTTP contract declared by handlers_queue.go: the full
// page, the HTMX polling fragment, the five rendering states, the PT quota
// strip and the generation backpressure boundary. Part 2 extends
// TestQueueHandler with the priority endpoint and the remaining subtests.
//
// The doubles below are the only fixtures: no database, no Temporal client and
// no filesystem access is performed, so every subtest is parallel safe.
package web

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

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
)

// -----------------------------------------------------------------------------
// Fixtures
// -----------------------------------------------------------------------------

// testQueueNow is the frozen wall clock handed to every handler under test.
//
// Pre-conditions:
//   - Expressed in UTC; the handler owns the PT conversion.
//   - Chosen as an afternoon PT instant so the PT calendar day is unambiguous.
//
// Post-conditions:
//   - All expiry, countdown and cadence assertions in this file derive from
//     this instant, keeping the suite deterministic across runs.
var testQueueNow = time.Date(2026, time.December, 6, 23, 30, 0, 0, time.UTC)

// testQueueBaseTime is the anchor used to derive monotonic StartedAt values.
//
// Pre-conditions:
//   - Strictly earlier than testQueueNow.
//
// Post-conditions:
//   - makeQueuedRun offsets this instant by the rank in minutes, so a stable
//     StartedAt ordering exists without any caller-supplied clock.
var testQueueBaseTime = time.Date(2026, time.December, 6, 4, 0, 0, 0, time.UTC)

// stubQueueProvider is a thread-safe QueueDataProvider test double.
//
// Pre-conditions:
//   - Constructed by newStubQueueProvider; the zero value is usable but always
//     returns the zero snapshot with a nil error.
//   - Safe for concurrent use by multiple goroutines, mirroring the contract
//     documented on QueueDataProvider.
//
// Post-conditions:
//   - Every LoadQueueSnapshot call increments the call counter and records the
//     caller context error, letting tests prove short-circuit paths such as
//     ?state=loading never touch the provider.
//   - Stored and returned snapshots are cloned so neither side can observe the
//     other's slice mutations.
type stubQueueProvider struct {
	// mu guards every mutable field declared below.
	// Pre-conditions: acquired for all reads and writes of those fields.
	// Post-conditions: never held while blocking on channels or user code.
	mu sync.Mutex
	// snapshot is the projection handed back by LoadQueueSnapshot.
	// Pre-conditions: callers supply a usable projection through SetSnapshot.
	// Post-conditions: slices are cloned on store and on load.
	snapshot QueueSnapshot
	// err is the error handed back by LoadQueueSnapshot, when set.
	// Pre-conditions: sentinel-wrapped errors are preferred so the handler can
	// classify the failure.
	// Post-conditions: when non-nil the snapshot is ignored by the handler.
	err error
	// calls is the number of LoadQueueSnapshot invocations observed.
	// Pre-conditions: mutated only while mu is held.
	// Post-conditions: monotonically non-decreasing until Reset.
	calls int
	// lastCtxErr records ctx.Err() at the most recent call.
	// Pre-conditions: mutated only while mu is held.
	// Post-conditions: nil when the caller supplied a live context.
	lastCtxErr error
}

// newStubQueueProvider builds a provider double serving the given snapshot.
//
// Pre-conditions:
//   - snapshot may be the zero value for empty or failure scenarios.
//
// Post-conditions:
//   - A non-nil provider with a zero call counter is returned and the stored
//     snapshot is a clone of the argument.
func newStubQueueProvider(snapshot QueueSnapshot) *stubQueueProvider {
	return &stubQueueProvider{snapshot: cloneQueueSnapshot(snapshot)}
}

// LoadQueueSnapshot returns the programmed projection or error.
//
// Pre-conditions:
//   - ctx may be any context, including a cancelled one; the double honours no
//     deadline but records ctx.Err() for assertions.
//
// Post-conditions:
//   - The call counter is incremented exactly once per invocation and the
//     returned snapshot is a clone of the programmed value.
//   - When an error is programmed it is returned verbatim alongside the zero
//     snapshot, matching the interface contract.
func (s *stubQueueProvider) LoadQueueSnapshot(ctx context.Context) (QueueSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls++
	if ctx != nil {
		s.lastCtxErr = ctx.Err()
	}
	if s.err != nil {
		return QueueSnapshot{}, s.err
	}

	return cloneQueueSnapshot(s.snapshot), nil
}

// SetSnapshot replaces the programmed projection.
//
// Pre-conditions:
//   - Safe to call from any goroutine, including while requests are in flight.
//
// Post-conditions:
//   - Subsequent loads observe a clone of snapshot and never a previously
//     stored slice element.
func (s *stubQueueProvider) SetSnapshot(snapshot QueueSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.snapshot = cloneQueueSnapshot(snapshot)
}

// SetErr programs the error returned by subsequent loads.
//
// Pre-conditions:
//   - err should wrap one of the queue sentinel errors when the handler is
//     expected to classify the failure.
//
// Post-conditions:
//   - A nil err restores successful snapshot delivery.
func (s *stubQueueProvider) SetErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.err = err
}

// CallCount reports the number of observed loads.
//
// Pre-conditions:
//   - Safe for concurrent use.
//
// Post-conditions:
//   - The value equals the number of completed LoadQueueSnapshot entries since
//     construction or the last Reset.
func (s *stubQueueProvider) CallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.calls
}

// LastContextErr reports the context error captured at the most recent load.
//
// Pre-conditions:
//   - Safe for concurrent use.
//
// Post-conditions:
//   - Returns nil when no load happened or when the last context was live.
func (s *stubQueueProvider) LastContextErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lastCtxErr
}

// Reset zeroes the call counter and the captured context error.
//
// Pre-conditions:
//   - Called only while no request is in flight, for deterministic counts.
//
// Post-conditions:
//   - CallCount returns 0 and LastContextErr returns nil; the programmed
//     snapshot and error are preserved.
func (s *stubQueueProvider) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = 0
	s.lastCtxErr = nil
}

// stubPriorityUpdater is a thread-safe QueuePriorityUpdater test double.
//
// Pre-conditions:
//   - Constructed by newStubPriorityUpdater; the zero value answers with a rank
//     derived from baseRank 0.
//   - Safe for concurrent use by multiple goroutines.
//
// Post-conditions:
//   - Every accepted request is appended to an ordered log so tests can assert
//     payload shape, handler-side validation and mutation idempotence.
//   - When an error is programmed the log stays empty, proving the updater was
//     never consulted for rejected input.
type stubPriorityUpdater struct {
	// mu guards every mutable field declared below.
	// Pre-conditions: acquired for all reads and writes of those fields.
	// Post-conditions: never held while blocking on channels or user code.
	mu sync.Mutex
	// baseRank seeds the rank echoed back by UpdateRunPriority.
	// Pre-conditions: assigned once at construction time.
	// Post-conditions: never mutated, so results stay reproducible.
	baseRank int
	// err is the error handed back by UpdateRunPriority, when set.
	// Pre-conditions: wrap a queue sentinel error to exercise status mapping.
	// Post-conditions: when non-nil no request is logged.
	err error
	// calls logs every accepted request in arrival order.
	// Pre-conditions: mutated only while mu is held.
	// Post-conditions: entries are copies of the caller payload.
	calls []PriorityUpdateRequest
}

// newStubPriorityUpdater builds an updater double anchored at baseRank.
//
// Pre-conditions:
//   - baseRank is the rank echoed for mutations that do not carry an explicit
//     absolute rank.
//
// Post-conditions:
//   - A non-nil updater with an empty call log is returned.
func newStubPriorityUpdater(baseRank int) *stubPriorityUpdater {
	return &stubPriorityUpdater{baseRank: baseRank}
}

// UpdateRunPriority records the request and echoes a deterministic rank.
//
// Pre-conditions:
//   - ctx may be any context; req carries the workflow identifier and, once the
//     handler validated the payload, exactly one of Delta or PriorityRank.
//
// Post-conditions:
//   - With no programmed error the request is appended to the log and a result
//     carrying the absolute rank, or baseRank plus Delta, is returned.
//   - With a programmed error nothing is logged and the error is returned
//     verbatim alongside a zero result.
func (s *stubPriorityUpdater) UpdateRunPriority(ctx context.Context, req PriorityUpdateRequest) (PriorityUpdateResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	_ = ctx
	if s.err != nil {
		return PriorityUpdateResult{}, s.err
	}

	s.calls = append(s.calls, req)

	rank := s.baseRank
	switch {
	case req.PriorityRank != nil:
		rank = *req.PriorityRank
	case req.Delta != nil:
		rank = s.baseRank + *req.Delta
	}

	return PriorityUpdateResult{WorkflowID: req.WorkflowID, PriorityRank: rank}, nil
}

// SetErr programs the error returned by subsequent mutations.
//
// Pre-conditions:
//   - err should wrap ErrQueueRunNotFound, ErrQueueRunNotDeferred,
//     ErrQueueInvalidInput or a generic error to exercise status mapping.
//
// Post-conditions:
//   - A nil err restores successful mutation handling.
func (s *stubPriorityUpdater) SetErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.err = err
}

// CallCount reports the number of accepted mutations.
//
// Pre-conditions:
//   - Safe for concurrent use.
//
// Post-conditions:
//   - Rejected or failed mutations are not counted.
func (s *stubPriorityUpdater) CallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.calls)
}

// Calls returns a copy of the accepted request log.
//
// Pre-conditions:
//   - Safe for concurrent use.
//
// Post-conditions:
//   - The returned slice is a caller-owned copy in arrival order and never
//     aliases the internal log.
func (s *stubPriorityUpdater) Calls() []PriorityUpdateRequest {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]PriorityUpdateRequest, len(s.calls))
	copy(out, s.calls)
	return out
}

// cloneQueueSnapshot deep-enough copies a snapshot.
//
// Pre-conditions:
//   - in may be the zero value; scalar pointer fields are shared because
//     production code never mutates them.
//
// Post-conditions:
//   - The returned snapshot owns independent Channels and Runs slices, so the
//     double and the test can never corrupt each other.
func cloneQueueSnapshot(in QueueSnapshot) QueueSnapshot {
	out := in

	if in.Channels != nil {
		out.Channels = make([]ChannelBacklogEntry, len(in.Channels))
		copy(out.Channels, in.Channels)
	}
	if in.Runs != nil {
		out.Runs = make([]QueueRunRecord, len(in.Runs))
		copy(out.Runs, in.Runs)
	}

	return out
}

// makeQueuedRun builds one queue run record for fixture snapshots.
//
// Pre-conditions:
//   - id is the workflow identifier, channelSlug the owning channel slug,
//     state the persisted db.RunState, exp the optional gate expiry and rank
//     the priority rank.
//   - exp may be nil for rows that must not render an expiry countdown.
//
// Post-conditions:
//   - The record carries channel dispatch policy, a monotonic StartedAt derived
//     from rank, and an empty RenderProvenance unless the caller overrides it.
func makeQueuedRun(id string, channelSlug string, state db.RunState, exp *time.Time, rank int) QueueRunRecord {
	started := testQueueBaseTime.Add(time.Duration(rank) * time.Minute)

	return QueueRunRecord{
		Run: db.Run{
			WorkflowID:   id,
			ChannelID:    int64(rank + 1),
			State:        state,
			PriorityRank: rank,
			ExpiresAt:    exp,
			StartedAt:    started,
		},
		TopicTitle:                 fmt.Sprintf("Topic %s", id),
		ChannelSlug:                channelSlug,
		ChannelFontFamily:          "Inter",
		ChannelTimeoutAction:       config.TimeoutActionAutoAdvance,
		ChannelReservedSlots:       2,
		ChannelPriorityWeight:      50 + rank,
		ChannelPublishCadenceHours: 4,
		ChannelMaxDailyUploads:     6,
		UploadsToday:               2,
		Recent7DUploads:            21,
		DescriptionPreview:         fmt.Sprintf("Preview for %s", id),
	}
}

// makeBackpressureRuns builds count queued records spread over channels.
//
// Pre-conditions:
//   - count >= 0; slugs carries the channel slugs to round-robin over, and the
//     default slug is used when slugs is empty.
//
// Post-conditions:
//   - Every record is in AWAITING_SCRIPT_GATE, the first state counted by the
//     backpressure total, with identifiers "<prefix>-<nn>" and ascending ranks.
func makeBackpressureRuns(prefix string, count int, slugs []string) []QueueRunRecord {
	if count < 0 {
		count = 0
	}
	if len(slugs) == 0 {
		slugs = []string{"tech-tomorrow"}
	}

	runs := make([]QueueRunRecord, 0, count)
	for i := 0; i < count; i++ {
		slug := slugs[i%len(slugs)]
		runs = append(runs, makeQueuedRun(fmt.Sprintf("%s-%02d", prefix, i), slug,
			db.RunStateAwaitingScriptGate, nil, i))
	}

	return runs
}

// makeBacklog builds one backlog entry per slug with the given queued counts.
//
// Pre-conditions:
//   - slugs and queued should have equal length; a missing or negative queued
//     count is clamped to zero.
//
// Post-conditions:
//   - Entries carry ACTIVE OAuth status and unpaused schedules, which is the
//     nominal production shape unless the caller mutates them.
func makeBacklog(slugs []string, queued []int) []ChannelBacklogEntry {
	entries := make([]ChannelBacklogEntry, 0, len(slugs))
	for i, slug := range slugs {
		count := 0
		if i < len(queued) && queued[i] > 0 {
			count = queued[i]
		}
		entries = append(entries, ChannelBacklogEntry{
			Slug:                slug,
			Niche:               fmt.Sprintf("niche-%s", slug),
			OAuthStatus:         db.OAuthStatusActive,
			QueuedCount:         count,
			SchedulePaused:      false,
			ReservedDailySlots:  2,
			PriorityWeight:      50 + i,
			PublishCadenceHours: 4,
			MaxDailyUploads:     6,
		})
	}

	return entries
}

// tagDegraded attaches a degraded render provenance to a record.
//
// Pre-conditions:
//   - provenance is one of the degraded classes; reason is plain text without
//     quotes so attribute assertions stay literal.
//
// Post-conditions:
//   - The record's Run carries both RenderProvenance and DegradedReason.
func tagDegraded(rec QueueRunRecord, provenance string, reason string) QueueRunRecord {
	provenanceCopy := provenance
	reasonCopy := reason
	rec.Run.RenderProvenance = provenanceCopy
	rec.Run.DegradedReason = &reasonCopy

	return rec
}

// tagDeferred attaches the quota-deferred eligibility instant.
//
// Pre-conditions:
//   - until is the instant at which the run becomes eligible again.
//
// Post-conditions:
//   - The record's Run carries QuotaDeferredUntil and no expiry, which is the
//     timer-freeze precondition of Tier 2B rows.
func tagDeferred(rec QueueRunRecord, until time.Time) QueueRunRecord {
	untilCopy := until
	rec.Run.QuotaDeferredUntil = &untilCopy
	rec.Run.ExpiresAt = nil

	return rec
}

// nominalQueueSnapshot builds a small healthy projection.
//
// Pre-conditions:
//   - now anchors the PT ledger row and must be a non-zero instant.
//
// Post-conditions:
//   - The snapshot carries one channel, four runs covering the four queued
//     states, an idle healthy GPU window and a partially consumed quota ledger,
//     and stays below BackpressureQueueThreshold.
func nominalQueueSnapshot(now time.Time) QueueSnapshot {
	expiring := now.Add(2 * time.Hour)
	deferUntil := now.Add(3 * time.Hour)

	scriptGate := makeQueuedRun("wf-script-1", "tech-tomorrow", db.RunStateAwaitingScriptGate, &expiring, 1)
	scriptGate.Run.RenderProvenance = "wan22_a14b"

	return QueueSnapshot{
		Channels: makeBacklog([]string{"tech-tomorrow"}, []int{4}),
		Runs: []QueueRunRecord{
			scriptGate,
			makeQueuedRun("wf-final-1", "tech-tomorrow", db.RunStateAwaitingFinalReview, nil, 2),
			makeQueuedRun("wf-window-1", "tech-tomorrow", db.RunStateReadyForVideoWindow, nil, 3),
			tagDeferred(makeQueuedRun("wf-deferred-1", "tech-tomorrow", db.RunStateQuotaDeferred, nil, 4), deferUntil),
		},
		Quota: db.QuotaLedger{
			UsageDatePT:   now.UTC(),
			UnitsConsumed: 4200,
			UploadsCount:  2,
			UpdatedAt:     now,
		},
		DailyQuotaLimit: 10000,
		UploadQuotaCost: 1600,
		GPU: GPUWindowTelemetry{
			Active:         false,
			OverrideSet:    false,
			FallbackActive: false,
			RefreshDelayed: false,
		},
	}
}

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

// newTestQueueHandler builds a handler over the supplied doubles.
//
// Pre-conditions:
//   - provider must be non-nil; updater may be nil to model a disabled priority
//     endpoint; now must be a non-zero instant.
//
// Post-conditions:
//   - The test fails fast on a construction error or on a nil handler;
//     otherwise a ready-to-serve *QueueHandler frozen at now is returned.
func newTestQueueHandler(t *testing.T, provider QueueDataProvider, updater QueuePriorityUpdater, now time.Time) *QueueHandler {
	t.Helper()

	if provider == nil {
		t.Fatalf("newTestQueueHandler: nil QueueDataProvider")
	}
	if now.IsZero() {
		t.Fatalf("newTestQueueHandler: zero clock instant")
	}

	clock := func() time.Time { return now }

	handler, err := NewQueueHandler(QueueHandlerConfig{
		Provider:        provider,
		PriorityUpdater: updater,
		Clock:           clock,
	})
	if err != nil {
		t.Fatalf("NewQueueHandler: %v", err)
	}
	if handler == nil {
		t.Fatalf("NewQueueHandler returned a nil handler with a nil error")
	}

	return handler
}

// doQueueRequest performs an in-process request against a handler.
//
// Pre-conditions:
//   - method is an HTTP method, target an absolute path with optional query,
//     and headers may be nil or carry HTMX headers such as "HX-Request".
//
// Post-conditions:
//   - The recorder holds the status, headers and body written by handler; no
//     listener or network access is involved.
func doQueueRequest(t *testing.T, handler http.Handler, method string, target string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, target, nil)
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	return rec
}

// requireQueueStatus asserts the response status code.
//
// Pre-conditions:
//   - label names the scenario and rec holds a completed response.
//
// Post-conditions:
//   - A mismatch is reported together with the leading 240 body bytes so
//     failures stay diagnosable without dumping full documents.
func requireQueueStatus(t *testing.T, label string, rec *httptest.ResponseRecorder, want int) {
	t.Helper()

	if rec.Code != want {
		body := rec.Body.String()
		if len(body) > 240 {
			body = body[:240]
		}
		t.Errorf("%s: status = %d, want %d; body prefix %q", label, rec.Code, want, body)
	}
}

// requireQueueSecurityHeaders asserts the shared hardened header set.
//
// Pre-conditions:
//   - rec holds a completed queue response, including error and 405 responses.
//
// Post-conditions:
//   - One failure is reported per header deviating from the values emitted by
//     SecurityHeadersMiddleware.
func requireQueueSecurityHeaders(t *testing.T, label string, rec *httptest.ResponseRecorder) {
	t.Helper()

	headers := rec.Header()
	if got := headers.Get("Content-Security-Policy"); got != StrictCSPHeader {
		t.Errorf("%s: Content-Security-Policy = %q, want %q", label, got, StrictCSPHeader)
	}
	if got := headers.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("%s: X-Content-Type-Options = %q, want %q", label, got, "nosniff")
	}
	if got := headers.Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("%s: X-Frame-Options = %q, want %q", label, got, "DENY")
	}
	if got := headers.Get("Referrer-Policy"); got != "no-referrer" {
		t.Errorf("%s: Referrer-Policy = %q, want %q", label, got, "no-referrer")
	}
}

// queueOpeningTag returns the opening tag of the element carrying id.
//
// Pre-conditions:
//   - body is rendered markup; id is an element identifier without quotes.
//
// Post-conditions:
//   - The first element whose id attribute matches is returned from its "<"
//     through the next ">", and ok is false when no such element exists.
func queueOpeningTag(body string, id string) (string, bool) {
	needle := `id="` + id + `"`
	idx := strings.Index(body, needle)
	if idx < 0 {
		return "", false
	}

	open := strings.LastIndex(body[:idx], "<")
	closeRel := strings.Index(body[idx:], ">")
	if open < 0 || closeRel < 0 {
		return "", false
	}

	return body[open : idx+closeRel+1], true
}

// queueElementAttribute returns one attribute of the element carrying id.
//
// Pre-conditions:
//   - body is rendered markup; attr is an attribute name without quotes.
//
// Post-conditions:
//   - The unquoted attribute value is returned, or "" when the element or the
//     attribute is absent.
func queueElementAttribute(body string, id string, attr string) string {
	tag, ok := queueOpeningTag(body, id)
	if !ok {
		return ""
	}

	needle := attr + `="`
	start := strings.Index(tag, needle)
	if start < 0 {
		return ""
	}
	rest := tag[start+len(needle):]
	end := strings.Index(rest, `"`)
	if end < 0 {
		return ""
	}

	return rest[:end]
}

// requireQueueState asserts the data-state attribute of #queue-workspace.
//
// Pre-conditions:
//   - body is a rendered queue page or fragment.
//
// Post-conditions:
//   - A failure is reported when #queue-workspace is missing or carries a state
//     other than want.
func requireQueueState(t *testing.T, label string, body string, want QueueViewState) {
	t.Helper()

	if !strings.Contains(body, `id="queue-workspace"`) {
		t.Errorf("%s: rendered markup must contain #queue-workspace", label)
		return
	}
	if got := queueElementAttribute(body, "queue-workspace", "data-state"); got != string(want) {
		t.Errorf("%s: #queue-workspace data-state = %q, want %q", label, got, string(want))
	}
}

// requireQuotaStrip asserts the PT quota strip content contract.
//
// Pre-conditions:
//   - body is a full page or a fragment that carries the quota strip.
//
// Post-conditions:
//   - Failures are reported for a missing #quota-strip element, for absent
//     daily upload or API unit labels, for any missing Slot 1..N cell, and for
//     a missing reset countdown or next dispatch label.
func requireQuotaStrip(t *testing.T, label string, body string) {
	t.Helper()

	if !strings.Contains(body, `id="quota-strip"`) {
		t.Errorf("%s: rendered markup must contain #quota-strip", label)
	}

	needles := []string{
		"Daily Uploads",
		"API Units",
		"Resets in",
		"Next dispatch: 00:05 PT",
	}
	for slot := 1; slot <= DailyUploadSlotLimit; slot++ {
		needles = append(needles, fmt.Sprintf("Slot %d", slot))
	}
	assertContainsAll(t, body, needles)
}

// requireQuotaStripOOBSwap asserts the out-of-band quota strip swap marker.
//
// Pre-conditions:
//   - body is a queue fragment render.
//
// Post-conditions:
//   - A failure is reported unless the #quota-strip opening tag itself carries
//     hx-swap-oob="outerHTML".
func requireQuotaStripOOBSwap(t *testing.T, label string, body string) {
	t.Helper()

	tag, ok := queueOpeningTag(body, "quota-strip")
	if !ok {
		t.Errorf("%s: fragment must render #quota-strip for the out-of-band swap", label)
		return
	}
	if !strings.Contains(tag, `hx-swap-oob="outerHTML"`) {
		t.Errorf("%s: #quota-strip opening tag %q must carry hx-swap-oob=%q",
			label, tag, "outerHTML")
	}
}

// requireNoDocumentShell asserts the body is a bare fragment.
//
// Pre-conditions:
//   - body is a queue fragment render produced by the HTMX path.
//
// Post-conditions:
//   - A case-insensitive doctype probe is performed on the raw bytes and any
//     hit is reported, proving only the partial rendered.
func requireNoDocumentShell(t *testing.T, label string, body []byte) {
	t.Helper()

	if bytes.Contains(bytes.ToUpper(body), []byte("<!DOCTYPE HTML>")) {
		t.Errorf("%s: fragment must not contain the base document doctype", label)
	}
}

// requireCount asserts the exact number of needle occurrences in body.
//
// Pre-conditions:
//   - needle is a non-empty literal.
//
// Post-conditions:
//   - A single failure is reported when the observed count differs from want.
func requireCount(t *testing.T, label string, body string, needle string, want int) {
	t.Helper()

	if needle == "" {
		t.Fatalf("requireCount: empty needle for %s", label)
	}
	if got := strings.Count(body, needle); got != want {
		t.Errorf("%s: %q occurs %d times, want %d", label, needle, got, want)
	}
}

// requireAbsent asserts needle is missing from body.
//
// Pre-conditions:
//   - label names the scenario and needle is a non-empty literal.
//
// Post-conditions:
//   - One failure is reported when the needle is present.
func requireAbsent(t *testing.T, label string, body string, needle string) {
	t.Helper()

	if strings.Contains(body, needle) {
		t.Errorf("%s: rendered markup must not contain %q", label, needle)
	}
}

// requireFragmentContract asserts the expectations shared by every fragment
// render: security headers, the no-store policy, no document shell and the
// out-of-band quota strip swap.
//
// Pre-conditions:
//   - label names the scenario and rec holds a completed fragment response.
//
// Post-conditions:
//   - Failures are reported for any deviation from the fragment contract and
//     the body is returned unchanged for further assertions.
func requireFragmentContract(t *testing.T, label string, rec *httptest.ResponseRecorder) string {
	t.Helper()

	requireQueueSecurityHeaders(t, label, rec)
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("%s: Cache-Control = %q, want %q", label, got, "no-store")
	}
	if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("%s: Content-Type = %q, want %q", label, got, "text/html; charset=utf-8")
	}

	body := rec.Body.String()
	requireNoDocumentShell(t, label, rec.Body.Bytes())
	requireQuotaStripOOBSwap(t, label, body)
	assertNoEmojiRunes(t, label, body)

	return body
}

// queueRouter adapts a *QueueHandler to http.Handler by binding the routes the
// handler declares, mirroring what RegisterRoutes does for the production mux.
//
// Pre-conditions:
//   - h MUST be non-nil and is expected to be built by newTestQueueHandler.
//
// Post-conditions:
//   - ServeHTTP dispatches QueueRoute to HandleReview and QueueFragmentRoute to
//     HandleReviewFragment, preserving the request method so HEAD and the
//     HTMX header variants reach the same handler as GET.
//   - Paths under /api/runs/ ending in /priority reach HandleUpdatePriority,
//     mirroring the RunPriorityRoutePattern binding of the production mux, so
//     the endpoint can be exercised without a ServeMux.
//   - Every other path answers 404 so a typo in a test target cannot silently
//     exercise the wrong handler.
type queueRouter struct {
	h *QueueHandler
}

// ServeHTTP routes req to the queue handler method matching its path.
//
// Pre-conditions:
//   - w and req are non-nil, as guaranteed by net/http.
//
// Post-conditions:
//   - Exactly one of HandleReview, HandleReviewFragment, HandleUpdatePriority
//     or http.NotFound has written the response.
func (r queueRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	switch {
	case req.URL.Path == QueueRoute:
		r.h.HandleReview(w, req)
	case req.URL.Path == QueueFragmentRoute:
		r.h.HandleReviewFragment(w, req)
	case strings.HasPrefix(req.URL.Path, "/api/runs/") && strings.HasSuffix(req.URL.Path, "/priority"):
		r.h.HandleUpdatePriority(w, req)
	default:
		http.NotFound(w, req)
	}
}

// queueHandlerRoutes returns h wrapped as an http.Handler.
//
// Pre-conditions:
//   - h MUST be non-nil.
//
// Post-conditions:
//   - The returned value serves the two queue routes through queueRouter.
func queueHandlerRoutes(h *QueueHandler) http.Handler {
	return queueRouter{h: h}
}

// doQueueRequestWithBody performs an in-process request carrying a payload.
//
// Pre-conditions:
//   - method is an HTTP method and target an absolute path with optional query.
//   - contentType names the payload media type; pass "" to omit the header.
//   - payload may be nil for a body-less call; headers may be nil or carry HTMX
//     headers such as "HX-Request".
//
// Post-conditions:
//   - The recorder holds the status, headers and body written by handler, with
//     payload delivered verbatim as the request body and no listener or network
//     access involved.
func doQueueRequestWithBody(t *testing.T, handler http.Handler, method string, target string, contentType string, payload []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()

	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}

	req := httptest.NewRequest(method, target, body)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	return rec
}

// requireQueueHeader asserts one response header value.
//
// Pre-conditions:
//   - label names the scenario, rec holds a completed response and key is a
//     canonical header name.
//
// Post-conditions:
//   - One failure is reported when the header value differs from want.
func requireQueueHeader(t *testing.T, label string, rec *httptest.ResponseRecorder, key string, want string) {
	t.Helper()

	if got := rec.Header().Get(key); got != want {
		t.Errorf("%s: %s = %q, want %q", label, key, got, want)
	}
}

// queueSectionFrom returns the rendered markup of a single workspace tier.
//
// Pre-conditions:
//   - body is a rendered queue page; heading is the tier's visible heading text
//     and terminator is the next tier's heading text or "" for the last tier.
//
// Post-conditions:
//   - The markup from the first occurrence of heading up to the next occurrence
//     of terminator is returned, and "" is returned when heading is absent, so
//     tier assertions never leak markup from neighbouring tiers.
func queueSectionFrom(body string, heading string, terminator string) string {
	start := strings.Index(body, heading)
	if start < 0 {
		return ""
	}

	rest := body[start:]
	if terminator == "" {
		return rest
	}
	if end := strings.Index(rest[len(heading):], terminator); end >= 0 {
		return rest[:len(heading)+end]
	}

	return rest
}

// queueSegmentBetween returns the markup between two literal row markers.
//
// Pre-conditions:
//   - body is rendered markup; from is the marker opening the segment and to is
//     the marker starting the following one, or "" to run to the end.
//
// Post-conditions:
//   - The segment spans from the first occurrence of from up to the next
//     occurrence of to, and "" is returned when from is absent, so per-row
//     assertions never observe a neighbouring row's badges.
func queueSegmentBetween(body string, from string, to string) string {
	start := strings.Index(body, from)
	if start < 0 {
		return ""
	}

	if to == "" {
		return body[start:]
	}
	if end := strings.Index(body[start+len(from):], to); end >= 0 {
		return body[start : start+len(from)+end]
	}

	return body[start:]
}

// queuePTInstant resolves an America/Los_Angeles wall clock instant.
//
// Pre-conditions:
//   - year, month, day, hour and minute name a PT wall clock reading; the
//     embedded time/tzdata database imported by handlers_queue.go guarantees
//     the lookup, so an error is a hard test failure rather than a skip.
//
// Post-conditions:
//   - The returned instant carries the PT offset in effect at that reading,
//     which makes the spring-forward and fall-back days distinguishable.
func queuePTInstant(t *testing.T, year int, month time.Month, day int, hour int, minute int) time.Time {
	t.Helper()

	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatalf("queuePTInstant: time.LoadLocation(America/Los_Angeles): %v", err)
	}

	return time.Date(year, month, day, hour, minute, 0, 0, loc)
}

// makeDeferredRows builds count QUOTA_DEFERRED records for Tier 2B fixtures.
//
// Pre-conditions:
//   - prefix names the identifier prefix, count the number of rows, until the
//     shared Run.QuotaDeferredUntil value and expiry the optional expiry
//     instant force-attached to every row.
//
// Post-conditions:
//   - Rows carry identifiers "<prefix>-<n>" for n in [1, count] with ascending
//     ranks, QuotaDeferredUntil set and ExpiresAt exactly expiry, which is how
//     the timer-freeze invariant is exercised with an imminent expiry present.
func makeDeferredRows(prefix string, count int, until time.Time, expiry *time.Time) []QueueRunRecord {
	runs := make([]QueueRunRecord, 0, count)
	for i := 1; i <= count; i++ {
		rec := tagDeferred(makeQueuedRun(fmt.Sprintf("%s-%d", prefix, i), "tech-tomorrow",
			db.RunStateQuotaDeferred, nil, i), until)
		rec.Run.ExpiresAt = expiry
		runs = append(runs, rec)
	}

	return runs
}

// -----------------------------------------------------------------------------
// Behavioural contract (focused pass 2A, first five subtests)
// -----------------------------------------------------------------------------

// TestQueueHandler pins the HTTP contract declared by handlers_queue.go for the
// review queue workspace.
//
// Pre-conditions:
//   - Every subtest builds its own doubles through newStubQueueProvider and
//     newStubPriorityUpdater, so no state leaks between scenarios and no
//     subtest touches a database, a Temporal client or the filesystem.
//   - Snapshots come from nominalQueueSnapshot, makeBackpressureRuns,
//     makeBacklog, tagDegraded and tagDeferred only, so the rendered markup is
//     a pure function of the frozen testQueueNow instant.
//   - Requests are issued in process through doQueueRequest, so header and
//     body assertions observe exactly what the handler wrote.
//
// Post-conditions:
//   - NewQueueHandlerValidation: a nil Provider is rejected with an error
//     satisfying errors.Is(err, ErrQueueInvalidInput) and a nil handler, while
//     a complete configuration yields a servable handler.
//   - FullPageReviewAndSecurityHeaders: the full page answers 200 with the
//     hardened header set, the document shell, the active navigation marker,
//     the PT quota strip, the idle GPU window label and zero emoji runes; HEAD
//     answers 200 with an empty body.
//   - HTMXFragmentAndPollingRoute: the HTMX page request and the fragment route
//     both satisfy requireFragmentContract and bind the 15 second poll on
//     #queue-workspace.
//   - FiveStatesMatrix: empty, loading, nominal, degraded and error snapshots
//     render their declared partial, status code and ARIA contract, and a
//     nominal snapshot carrying an expired channel renders the non-fatal OAuth
//     alert inside #alert-region.
//   - BackpressureBoundary: the banner stays absent at exactly the threshold
//     and activates above it, including under a channel filter, with the
//     schedule pause and resume actions for the unpaused and paused channels.
//   - TriageOrderingAndT4hWarning: the four triage rows render in the declared
//     ExpiresAt/PriorityRank/StartedAt/WorkflowID order, a row with at most
//     four hours left carries its "T-HH:MM EXPIRING" badge and its exact
//     TimeoutActionHint, and a row beyond the window renders no EXPIRING badge.
//   - QuotaDeferredTimerFreezeAndManualExport: a QUOTA_DEFERRED row with an
//     imminent expiry still renders EXPIRY FROZEN and its Next eligible label
//     without any EXPIRING badge, alongside the Tomorrow Slot 1..6 DRR
//     projection, the delta priority controls and the Manual Studio Export
//     dialog links.
//   - QueryFilters: the channel, gate, provenance and free text query controls
//     narrow the Needs Triage tier to the matching rows and echo the submitted
//     values back into the form.
//   - PTResetCountdownAndGPUWindowDST: the reset countdown and GPU window label
//     are derived from the PT wall clock across the spring-forward and
//     fall-back instants and during a daytime idle window.
//   - UpdatePriorityEndpoint: form and JSON deltas answer 200 with the
//     PriorityUpdateResult JSON, HTMX callers answer 200 with the fragment plus
//     HX-Trigger: priorityUpdated, and malformed, unknown, missing or failed
//     mutations answer 400, 404, 409, 503 or 405 with the declared Allow header.
//   - RoutesAndMethodGuards: RegisterRoutes binds "GET /" to a 302 redirect to
//     QueueRoute carrying the security headers, while POST on the two GET-only
//     routes answers 405 with "Allow: GET, HEAD" and StrictCSPHeader.
//   - ConcurrentRendering: sixteen goroutines render the page, the fragment and
//     the priority endpoint at once, so "go test -race" proves the handler and
//     the doubles are free of data races.
func TestQueueHandler(t *testing.T) {
	// htmxHeaders marks a request as issued by the htmx runtime.
	htmxHeaders := func() map[string]string {
		return map[string]string{"HX-Request": "true"}
	}

	t.Run("NewQueueHandlerValidation", func(t *testing.T) {
		label := "NewQueueHandlerValidation"
		provider := newStubQueueProvider(nominalQueueSnapshot(testQueueNow))
		updater := newStubPriorityUpdater(100)
		clock := func() time.Time { return testQueueNow }

		if _, err := NewQueueHandler(QueueHandlerConfig{Provider: nil, PriorityUpdater: updater, Clock: clock}); !errors.Is(err, ErrQueueInvalidInput) {
			t.Errorf("%s: NewQueueHandler(nil Provider) error = %v, want errors.Is(err, ErrQueueInvalidInput)", label, err)
		}
		if handler, err := NewQueueHandler(QueueHandlerConfig{Provider: nil, PriorityUpdater: updater, Clock: clock}); err != nil && handler != nil {
			t.Errorf("%s: NewQueueHandler(nil Provider) returned handler %v alongside error %v, want a nil handler", label, handler, err)
		}

		valid := newTestQueueHandler(t, provider, updater, testQueueNow)
		if valid == nil {
			t.Fatalf("%s: NewQueueHandler(valid config) returned a nil handler", label)
		}
		if provider.CallCount() != 0 {
			t.Errorf("%s: construction must not consult the provider, CallCount = %d, want 0", label, provider.CallCount())
		}
	})

	t.Run("FullPageReviewAndSecurityHeaders", func(t *testing.T) {
		label := "FullPageReviewAndSecurityHeaders"
		provider := newStubQueueProvider(nominalQueueSnapshot(testQueueNow))
		handler := newTestQueueHandler(t, provider, newStubPriorityUpdater(100), testQueueNow)

		rec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label, rec, http.StatusOK)
		requireQueueSecurityHeaders(t, label, rec)
		if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
			t.Errorf("%s: Content-Type = %q, want %q", label, got, "text/html; charset=utf-8")
		}

		body := rec.Body.String()
		assertContainsAll(t, body, []string{
			"<!DOCTYPE html>",
			`aria-current="page"`,
			"GPU WINDOW: IDLE (NEXT 00:30 PT)",
		})
		requireQuotaStrip(t, label, body)
		assertNoEmojiRunes(t, label, body)

		head := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodHead, QueueRoute, nil)
		requireQueueStatus(t, label+" HEAD", head, http.StatusOK)
		requireQueueSecurityHeaders(t, label+" HEAD", head)
		if got := head.Body.String(); got != "" {
			t.Errorf("%s: HEAD must write headers only, body = %q, want empty", label, got)
		}
	})

	t.Run("HTMXFragmentAndPollingRoute", func(t *testing.T) {
		label := "HTMXFragmentAndPollingRoute"
		provider := newStubQueueProvider(nominalQueueSnapshot(testQueueNow))
		handler := newTestQueueHandler(t, provider, newStubPriorityUpdater(100), testQueueNow)

		rec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, QueueRoute, htmxHeaders())
		requireQueueStatus(t, label+" HX-Request", rec, http.StatusOK)
		requireFragmentContract(t, label+" HX-Request", rec)

		pollRec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, QueueFragmentRoute, nil)
		requireQueueStatus(t, label+" Fragment", pollRec, http.StatusOK)
		fragmentBody := requireFragmentContract(t, label+" Fragment", pollRec)

		assertContainsAll(t, fragmentBody, []string{`id="queue-workspace"`})
		if got := queueElementAttribute(fragmentBody, "queue-workspace", "hx-get"); got != QueueFragmentRoute {
			t.Errorf("%s: #queue-workspace hx-get = %q, want %q", label, got, QueueFragmentRoute)
		}
		if got := queueElementAttribute(fragmentBody, "queue-workspace", "hx-trigger"); got != "every 15s" {
			t.Errorf("%s: #queue-workspace hx-trigger = %q, want %q", label, got, "every 15s")
		}
	})

	t.Run("FiveStatesMatrix", func(t *testing.T) {
		label := "FiveStatesMatrix"

		// Empty: the unfiltered projection carries no runs at all.
		emptyProvider := newStubQueueProvider(QueueSnapshot{})
		emptyHandler := newTestQueueHandler(t, emptyProvider, newStubPriorityUpdater(100), testQueueNow)
		emptyRec := doQueueRequest(t, queueHandlerRoutes(emptyHandler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label+" Empty", emptyRec, http.StatusOK)
		emptyBody := emptyRec.Body.String()
		requireQueueState(t, label+" Empty", emptyBody, QueueStateEmpty)
		assertContainsAll(t, emptyBody, []string{
			"Triage Queue Clear -- 0 Shorts awaiting review",
			`href="/channels"`,
			`href="/analytics"`,
		})
		assertNoEmojiRunes(t, label+" Empty", emptyBody)

		// Loading: ?state=loading short circuits the provider entirely.
		loadingProvider := newStubQueueProvider(nominalQueueSnapshot(testQueueNow))
		loadingHandler := newTestQueueHandler(t, loadingProvider, newStubPriorityUpdater(100), testQueueNow)
		loadingRec := doQueueRequest(t, queueHandlerRoutes(loadingHandler), http.MethodGet, QueueRoute+"?state=loading", nil)
		requireQueueStatus(t, label+" Loading", loadingRec, http.StatusOK)
		loadingBody := loadingRec.Body.String()
		requireQueueState(t, label+" Loading", loadingBody, QueueStateLoading)
		assertContainsAll(t, loadingBody, []string{
			`aria-busy="true"`,
			"skeleton-quota-strip",
		})
		requireCount(t, label+" Loading", loadingBody, "skeleton-queue-card", 5)
		requireCount(t, label+" Loading", loadingBody, "skeleton-slot-card", 6)
		if got := loadingProvider.CallCount(); got != 0 {
			t.Errorf("%s: ?state=loading must not consult the provider, CallCount = %d, want 0", label, got)
		}
		assertNoEmojiRunes(t, label+" Loading", loadingBody)

		// Nominal: the healthy two-tier workspace.
		nominalProvider := newStubQueueProvider(nominalQueueSnapshot(testQueueNow))
		nominalHandler := newTestQueueHandler(t, nominalProvider, newStubPriorityUpdater(100), testQueueNow)
		nominalRec := doQueueRequest(t, queueHandlerRoutes(nominalHandler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label+" Nominal", nominalRec, http.StatusOK)
		nominalBody := nominalRec.Body.String()
		requireQueueState(t, label+" Nominal", nominalBody, QueueStateNominal)
		assertContainsAll(t, nominalBody, []string{
			"Needs Triage",
			"Today's 6 Slots",
			"QUOTA_DEFERRED Backlog",
			"slots used",
			"slots open",
		})
		assertNoEmojiRunes(t, label+" Nominal", nominalBody)

		// Degraded: the stock fallback pipeline and the stalled live feed.
		fallbackSnapshot := nominalQueueSnapshot(testQueueNow)
		fallbackSnapshot.GPU.FallbackActive = true
		fallbackSnapshot.GPU.FallbackDetail = "Kokoro-82M CPU audio fallback"
		fallbackSnapshot.Runs[0] = tagDegraded(fallbackSnapshot.Runs[0], "wan22_ti2v_5b", "5B Ti2V fallback render")

		fallbackProvider := newStubQueueProvider(fallbackSnapshot)
		fallbackHandler := newTestQueueHandler(t, fallbackProvider, newStubPriorityUpdater(100), testQueueNow)
		fallbackRec := doQueueRequest(t, queueHandlerRoutes(fallbackHandler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label+" Degraded", fallbackRec, http.StatusOK)
		fallbackBody := fallbackRec.Body.String()
		requireQueueState(t, label+" Degraded", fallbackBody, QueueStateDegraded)
		assertContainsAll(t, fallbackBody, []string{
			"DEGRADED PIPELINE",
			"Kokoro-82M CPU audio fallback",
			"wan22_ti2v_5b",
			`title="5B Ti2V fallback render"`,
		})
		assertNoEmojiRunes(t, label+" Degraded", fallbackBody)

		delayedSnapshot := nominalQueueSnapshot(testQueueNow)
		delayedSnapshot.GPU.RefreshDelayed = true
		delayedProvider := newStubQueueProvider(delayedSnapshot)
		delayedHandler := newTestQueueHandler(t, delayedProvider, newStubPriorityUpdater(100), testQueueNow)
		delayedRec := doQueueRequest(t, queueHandlerRoutes(delayedHandler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label+" RefreshDelayed", delayedRec, http.StatusOK)
		delayedBody := delayedRec.Body.String()
		requireQueueState(t, label+" RefreshDelayed", delayedBody, QueueStateDegraded)
		assertContainsAll(t, delayedBody, []string{"Live queue refresh delayed -- retrying in 15s"})
		assertNoEmojiRunes(t, label+" RefreshDelayed", delayedBody)

		// Error: each classified provider failure answers 503 with its code.
		errorCases := []struct {
			name  string
			err   error
			needs []string
		}{
			{
				name:  "DBUnavailable",
				err:   fmt.Errorf("store down: %w", ErrQueueDBUnavailable),
				needs: []string{"DB_UNAVAILABLE"},
			},
			{
				name:  "TemporalUnreachable",
				err:   fmt.Errorf("frontend dial: %w", ErrQueueTemporalUnreachable),
				needs: []string{"TEMPORAL_UNREACHABLE"},
			},
			{
				name:  "OAuthExpired",
				err:   fmt.Errorf("channel grant: %w", ErrQueueOAuthExpired),
				needs: []string{"YT_OAUTH_EXPIRED", "Repair OAuth in /channels"},
			},
		}
		for _, tc := range errorCases {
			caseLabel := label + " Error " + tc.name
			errProvider := newStubQueueProvider(QueueSnapshot{})
			errProvider.SetErr(tc.err)
			errHandler := newTestQueueHandler(t, errProvider, newStubPriorityUpdater(100), testQueueNow)

			errRec := doQueueRequest(t, queueHandlerRoutes(errHandler), http.MethodGet, QueueRoute, nil)
			requireQueueStatus(t, caseLabel, errRec, http.StatusServiceUnavailable)
			requireQueueSecurityHeaders(t, caseLabel, errRec)
			errBody := errRec.Body.String()
			requireQueueState(t, caseLabel, errBody, QueueStateError)
			needs := append([]string{
				`aria-live="assertive"`,
				"Retry Connection",
				`hx-get="/review/fragment"`,
			}, tc.needs...)
			assertContainsAll(t, errBody, needs)
			assertNoEmojiRunes(t, caseLabel, errBody)
		}

		// NonFatalOAuthAlert: a healthy projection with one lapsed channel grant.
		oauthSnapshot := nominalQueueSnapshot(testQueueNow)
		oauthSnapshot.Channels[0].OAuthStatus = db.OAuthStatusExpired
		oauthProvider := newStubQueueProvider(oauthSnapshot)
		oauthHandler := newTestQueueHandler(t, oauthProvider, newStubPriorityUpdater(100), testQueueNow)

		oauthRec := doQueueRequest(t, queueHandlerRoutes(oauthHandler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label+" NonFatalOAuthAlert", oauthRec, http.StatusOK)
		oauthBody := oauthRec.Body.String()
		requireQueueState(t, label+" NonFatalOAuthAlert", oauthBody, QueueStateNominal)

		alertRegion := func(regionLabel string, body string) string {
			t.Helper()

			start := strings.Index(body, `id="alert-region"`)
			if start < 0 {
				t.Errorf("%s: rendered markup must contain #alert-region", regionLabel)
				return ""
			}
			end := strings.Index(body[start:], `id="toast-region"`)
			if end < 0 {
				t.Errorf("%s: #toast-region must follow #alert-region", regionLabel)
				return body[start:]
			}

			return body[start : start+end]
		}

		region := alertRegion(label+" NonFatalOAuthAlert", oauthBody)
		assertContainsAll(t, region, []string{
			"YT_OAUTH_EXPIRED",
			oauthSnapshot.Channels[0].Slug,
			"Repair OAuth in /channels",
		})
		assertNoEmojiRunes(t, label+" NonFatalOAuthAlert", oauthBody)
	})

	t.Run("BackpressureBoundary", func(t *testing.T) {
		label := "BackpressureBoundary"
		slugs := []string{"tech-tomorrow", "history"}

		// Exactly at the exclusive threshold the banner stays hidden.
		atLimit := nominalQueueSnapshot(testQueueNow)
		atLimit.Runs = makeBackpressureRuns("bp-at", BackpressureQueueThreshold, slugs)
		atLimit.Channels = makeBacklog(slugs, []int{9, 9})

		atLimitProvider := newStubQueueProvider(atLimit)
		atLimitHandler := newTestQueueHandler(t, atLimitProvider, newStubPriorityUpdater(100), testQueueNow)
		atLimitRec := doQueueRequest(t, queueHandlerRoutes(atLimitHandler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label+" AtLimit", atLimitRec, http.StatusOK)
		atLimitBody := atLimitRec.Body.String()
		requireAbsent(t, label+" AtLimit", atLimitBody, "BACKPRESSURE WARNING")

		// One run above the threshold the banner activates even when a user
		// channel filter hides most of the rows.
		overLimit := nominalQueueSnapshot(testQueueNow)
		overLimit.Runs = makeBackpressureRuns("bp-over", BackpressureQueueThreshold+1, slugs)
		overLimit.Channels = makeBacklog(slugs, []int{10, 9})
		overLimit.Channels[1].SchedulePaused = true

		overProvider := newStubQueueProvider(overLimit)
		overHandler := newTestQueueHandler(t, overProvider, newStubPriorityUpdater(100), testQueueNow)
		overRec := doQueueRequest(t, queueHandlerRoutes(overHandler), http.MethodGet, QueueRoute+"?channel=history", nil)
		requireQueueStatus(t, label+" OverLimit", overRec, http.StatusOK)
		overBody := overRec.Body.String()
		assertContainsAll(t, overBody, []string{
			"BACKPRESSURE WARNING",
			fmt.Sprintf("%d queued &gt; %d cap", BackpressureQueueThreshold+1, BackpressureQueueThreshold),
			fmt.Sprintf("/api/channels/%s/schedule-pause", slugs[0]),
			fmt.Sprintf("/api/channels/%s/schedule-resume", slugs[1]),
		})
		requireCount(t, label+" OverLimit", overBody, "BACKPRESSURE WARNING", 1)
		assertNoEmojiRunes(t, label+" OverLimit", overBody)
	})
}

// TestQueueHandlerPriorityAndRoutes pins the priority mutation endpoint, the
// ServeMux route bindings and the thread safety of the rendering path.
//
// Pre-conditions:
//   - Only the doubles declared above are used: no database, Temporal client or
//     filesystem access happens, so every subtest is parallel safe.
//   - newTestQueueHandler accepts a nil updater to model a deployment with the
//     priority endpoint disabled, and newStubPriorityUpdater echoes
//     baseRank plus Delta for delta payloads or the absolute rank otherwise.
//   - The request payloads stay inside the handler's own bounds so a failure
//     reports a contract break rather than a fixture mistake.
//
// Post-conditions:
//   - UpdatePriorityEndpoint proves the form and JSON success shapes, the HTMX
//     fragment contract with HX-Trigger: priorityUpdated, and the 400/404/409/
//     503/405 error mapping, all wrapped in the security headers.
//   - RoutesAndMethodGuards proves RegisterRoutes serves the root redirect and
//     rejects POST on the two read-only routes with an explicit Allow header.
//   - ConcurrentRendering proves 16 simultaneous readers and writers all reach
//     200 without racing.
func TestQueueHandlerPriorityAndRoutes(t *testing.T) {
	t.Parallel()

	const (
		priorityTarget   = "/api/runs/wf-1/priority"
		concurrentTarget = "/api/runs/wf-concurrent/priority"
		formContentType  = "application/x-www-form-urlencoded"
		jsonContentType  = "application/json"
		baseRank         = 100
	)

	// requirePriorityResult decodes the JSON body and pins both result fields.
	//
	// Pre-conditions:
	//   - label names the scenario and rec holds a successful JSON response.
	//
	// Post-conditions:
	//   - A decode failure aborts the subtest; a field mismatch reports one
	//     failure per differing field.
	requirePriorityResult := func(label string, rec *httptest.ResponseRecorder, want PriorityUpdateResult) {
		t.Helper()

		var got PriorityUpdateResult
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("%s: decode priority result: %v", label, err)
		}
		if got.WorkflowID != want.WorkflowID {
			t.Errorf("%s: WorkflowID = %q, want %q", label, got.WorkflowID, want.WorkflowID)
		}
		if got.PriorityRank != want.PriorityRank {
			t.Errorf("%s: PriorityRank = %d, want %d", label, got.PriorityRank, want.PriorityRank)
		}
	}

	// newPriorityRoutes builds a routed handler over one optional updater double.
	//
	// Pre-conditions:
	//   - updater may be nil to model the disabled endpoint.
	//
	// Post-conditions:
	//   - The returned handler serves the queue routes over a fresh nominal
	//     snapshot frozen at testQueueNow.
	newPriorityRoutes := func(updater QueuePriorityUpdater) http.Handler {
		t.Helper()

		provider := newStubQueueProvider(nominalQueueSnapshot(testQueueNow))
		return queueHandlerRoutes(newTestQueueHandler(t, provider, updater, testQueueNow))
	}

	t.Run("UpdatePriorityEndpoint", func(t *testing.T) {
		t.Parallel()

		handler := newPriorityRoutes(newStubPriorityUpdater(baseRank))

		formRec := doQueueRequestWithBody(t, handler, http.MethodPost, priorityTarget, formContentType, []byte("delta=-10"), nil)
		requireQueueStatus(t, "priority form delta", formRec, http.StatusOK)
		requireQueueSecurityHeaders(t, "priority form delta", formRec)
		requireQueueHeader(t, "priority form delta", formRec, "Content-Type", "application/json; charset=utf-8")
		requirePriorityResult("priority form delta", formRec, PriorityUpdateResult{WorkflowID: "wf-1", PriorityRank: baseRank - 10})

		jsonRec := doQueueRequestWithBody(t, handler, http.MethodPost, priorityTarget, jsonContentType, []byte(`{"priority_rank":42}`), nil)
		requireQueueStatus(t, "priority json rank", jsonRec, http.StatusOK)
		requireQueueSecurityHeaders(t, "priority json rank", jsonRec)
		requireQueueHeader(t, "priority json rank", jsonRec, "Content-Type", "application/json; charset=utf-8")
		requirePriorityResult("priority json rank", jsonRec, PriorityUpdateResult{WorkflowID: "wf-1", PriorityRank: 42})

		htmxRec := doQueueRequestWithBody(t, handler, http.MethodPost, priorityTarget, formContentType, []byte("delta=-10"), map[string]string{"HX-Request": "true"})
		requireQueueStatus(t, "priority htmx", htmxRec, http.StatusOK)
		requireFragmentContract(t, "priority htmx", htmxRec)
		requireQueueHeader(t, "priority htmx", htmxRec, "HX-Trigger", "priorityUpdated")

		errorCases := []struct {
			label       string
			method      string
			target      string
			contentType string
			payload     []byte
			updaterErr  error
			nilUpdater  bool
			wantStatus  int
			wantAllow   string
		}{
			{label: "delta zero", method: http.MethodPost, target: priorityTarget, contentType: formContentType, payload: []byte("delta=0"), wantStatus: http.StatusBadRequest},
			{label: "delta out of range", method: http.MethodPost, target: priorityTarget, contentType: formContentType, payload: []byte("delta=1001"), wantStatus: http.StatusBadRequest},
			{label: "malformed json", method: http.MethodPost, target: priorityTarget, contentType: jsonContentType, payload: []byte("{"), wantStatus: http.StatusBadRequest},
			{label: "unknown json field", method: http.MethodPost, target: priorityTarget, contentType: jsonContentType, payload: []byte(`{"delta":-10,"extra":1}`), wantStatus: http.StatusBadRequest},
			{label: "traversal workflow id", method: http.MethodPost, target: "/api/runs/../priority", contentType: formContentType, payload: []byte("delta=-10"), wantStatus: http.StatusBadRequest},
			{label: "encoded traversal workflow id", method: http.MethodPost, target: "/api/runs/%2e%2e/priority", contentType: formContentType, payload: []byte("delta=-10"), wantStatus: http.StatusBadRequest},
			{label: "run not found", method: http.MethodPost, target: priorityTarget, contentType: formContentType, payload: []byte("delta=-10"), updaterErr: ErrQueueRunNotFound, wantStatus: http.StatusNotFound},
			{label: "run not deferred", method: http.MethodPost, target: priorityTarget, contentType: formContentType, payload: []byte("delta=-10"), updaterErr: ErrQueueRunNotDeferred, wantStatus: http.StatusConflict},
			{label: "updater disabled", method: http.MethodPost, target: priorityTarget, contentType: formContentType, payload: []byte("delta=-10"), nilUpdater: true, wantStatus: http.StatusServiceUnavailable},
			{label: "updater generic error", method: http.MethodPost, target: priorityTarget, contentType: formContentType, payload: []byte("delta=-10"), updaterErr: errors.New("queue backend unavailable"), wantStatus: http.StatusServiceUnavailable},
			{label: "method not allowed", method: http.MethodGet, target: priorityTarget, wantAllow: "POST", wantStatus: http.StatusMethodNotAllowed},
		}

		for _, tc := range errorCases {
			tc := tc
			t.Run(tc.label, func(t *testing.T) {
				t.Parallel()

				var updater QueuePriorityUpdater
				if !tc.nilUpdater {
					double := newStubPriorityUpdater(baseRank)
					if tc.updaterErr != nil {
						double.SetErr(tc.updaterErr)
					}
					updater = double
				}

				rec := doQueueRequestWithBody(t, newPriorityRoutes(updater), tc.method, tc.target, tc.contentType, tc.payload, nil)
				requireQueueStatus(t, tc.label, rec, tc.wantStatus)
				requireQueueSecurityHeaders(t, tc.label, rec)
				if tc.wantAllow != "" {
					requireQueueHeader(t, tc.label, rec, "Allow", tc.wantAllow)
				}
			})
		}
	})

	t.Run("RoutesAndMethodGuards", func(t *testing.T) {
		t.Parallel()

		handler := newTestQueueHandler(t, newStubQueueProvider(nominalQueueSnapshot(testQueueNow)), newStubPriorityUpdater(baseRank), testQueueNow)
		mux := http.NewServeMux()
		handler.RegisterRoutes(mux)

		rootRec := doQueueRequest(t, mux, http.MethodGet, "/", nil)
		requireQueueStatus(t, "root redirect", rootRec, http.StatusFound)
		requireQueueSecurityHeaders(t, "root redirect", rootRec)
		requireQueueHeader(t, "root redirect", rootRec, "Location", QueueRoute)

		for _, target := range []string{QueueRoute, QueueFragmentRoute} {
			target := target
			t.Run("POST "+target, func(t *testing.T) {
				t.Parallel()

				rec := doQueueRequest(t, mux, http.MethodPost, target, nil)
				requireQueueStatus(t, "post "+target, rec, http.StatusMethodNotAllowed)
				requireQueueSecurityHeaders(t, "post "+target, rec)
				requireQueueHeader(t, "post "+target, rec, "Allow", "GET, HEAD")
			})
		}
	})

	t.Run("ConcurrentRendering", func(t *testing.T) {
		t.Parallel()

		handler := newTestQueueHandler(t, newStubQueueProvider(nominalQueueSnapshot(testQueueNow)), newStubPriorityUpdater(baseRank), testQueueNow)
		routes := queueHandlerRoutes(handler)

		const workers = 16

		var wg sync.WaitGroup
		wg.Add(workers)
		for worker := 0; worker < workers; worker++ {
			go func(worker int) {
				defer wg.Done()

				label := fmt.Sprintf("concurrent worker %d", worker)

				pageRec := doQueueRequest(t, routes, http.MethodGet, QueueRoute, nil)
				requireQueueStatus(t, label+" page", pageRec, http.StatusOK)

				fragmentRec := doQueueRequest(t, routes, http.MethodGet, QueueFragmentRoute, map[string]string{"HX-Request": "true"})
				requireQueueStatus(t, label+" fragment", fragmentRec, http.StatusOK)

				priorityRec := doQueueRequestWithBody(t, routes, http.MethodPost, concurrentTarget, formContentType, []byte("delta=-10"), nil)
				requireQueueStatus(t, label+" priority", priorityRec, http.StatusOK)
			}(worker)
		}
		wg.Wait()
	})
}

// TestQueueHandlerTriageAndDeferred pins the Needs Triage ordering contract and
// the QUOTA_DEFERRED tier's timer freeze plus manual export affordances.
//
// Pre-conditions:
//   - Both subtests build their own doubles through newStubQueueProvider and
//     newStubPriorityUpdater over the frozen testQueueNow instant, so no
//     database, Temporal client or filesystem access happens and the markup is
//     a pure function of the fixture snapshot.
//   - TriageOrderingAndT4hWarning supplies its four rows out of order in
//     snapshot.Runs, so the ordering assertions below can only pass when the
//     handler sorts rather than rendering storage order.
//   - QuotaDeferredTimerFreezeAndManualExport keeps QuotaDeferredUntil nil on
//     the first deferred row while handing it an imminent expiry, which is the
//     freeze case; the rows stay far below BackpressureQueueThreshold.
//
// Post-conditions:
//   - TriageOrderingAndT4hWarning: the Needs Triage tier renders
//     wf-exp-soon, wf-exp-adv, wf-exp-later and wf-no-exp in strictly
//     ascending position, the two rows inside the four hour window carry the
//     "T-HH:MM EXPIRING" badge with the exact TimeoutActionHint sentence for
//     their channel policy, and the row beyond the window carries no badge.
//   - QuotaDeferredTimerFreezeAndManualExport: the QUOTA_DEFERRED tier renders
//     EXPIRY FROZEN and its Next eligible PT label with no EXPIRING badge even
//     though an imminent expiry exists, the Tomorrow Slot 1..6 DRR projection,
//     the -10/+10 priority controls, and the final media, thumbnail and
//     mark-manual-upload links for the size-bearing row.
//   - Both tiers render zero emoji runes.
func TestQueueHandlerTriageAndDeferred(t *testing.T) {
	t.Parallel()

	// expAt returns a pointer to an instant offset from the frozen clock, so a
	// zero or negative offset models a row without any gate expiry.
	expAt := func(offset time.Duration) *time.Time {
		if offset <= 0 {
			return nil
		}
		at := testQueueNow.Add(offset)

		return &at
	}

	t.Run("TriageOrderingAndT4hWarning", func(t *testing.T) {
		label := "TriageOrderingAndT4hWarning"

		soon := makeQueuedRun("wf-exp-soon", "tech-tomorrow", db.RunStateAwaitingScriptGate, expAt(2*time.Hour), 50)
		soon.ChannelTimeoutAction = config.TimeoutActionExpireAndArchive

		adv := makeQueuedRun("wf-exp-adv", "history", db.RunStateAwaitingScriptGate, expAt(3*time.Hour+30*time.Minute), 10)
		adv.ChannelTimeoutAction = config.TimeoutActionAutoAdvance

		later := makeQueuedRun("wf-exp-later", "tech-tomorrow", db.RunStateAwaitingFinalReview, expAt(6*time.Hour), 5)
		later.ChannelTimeoutAction = config.TimeoutActionExpireAndArchive

		noExpiry := makeQueuedRun("wf-no-exp", "history", db.RunStateAwaitingFinalReview, nil, 1)

		snapshot := nominalQueueSnapshot(testQueueNow)
		snapshot.Channels = makeBacklog([]string{"tech-tomorrow", "history"}, []int{2, 2})
		// Storage order is deliberately scrambled: the handler owns sorting.
		snapshot.Runs = []QueueRunRecord{later, noExpiry, adv, soon}

		handler := newTestQueueHandler(t, newStubQueueProvider(snapshot), newStubPriorityUpdater(100), testQueueNow)
		rec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label, rec, http.StatusOK)

		body := rec.Body.String()
		triageSection := queueSectionFrom(body, "Needs Triage", "Today's 6 Slots")
		if triageSection == "" {
			t.Fatalf("%s: rendered markup must contain the Needs Triage tier", label)
		}

		// indexOf reports a row's position in the tier and fails loudly when a
		// row is dropped entirely rather than silently reordering.
		indexOf := func(marker string) int {
			t.Helper()

			idx := strings.Index(triageSection, marker)
			if idx < 0 {
				t.Errorf("%s: Needs Triage tier must render row %q", label, marker)
			}

			return idx
		}

		soonIdx := indexOf("wf-exp-soon")
		advIdx := indexOf("wf-exp-adv")
		laterIdx := indexOf("wf-exp-later")
		noExpiryIdx := indexOf("wf-no-exp")
		if !(soonIdx < advIdx && advIdx < laterIdx && laterIdx < noExpiryIdx) {
			t.Errorf("%s: triage row order = soon %d, adv %d, later %d, no-exp %d; want strictly ascending by ExpiresAt, PriorityRank, StartedAt, WorkflowID",
				label, soonIdx, advIdx, laterIdx, noExpiryIdx)
		}

		// Inside the four hour window the badge and the policy hint must both
		// be present, spelled per the row's own channel TimeoutAction.
		soonSegment := queueSegmentBetween(triageSection, "wf-exp-soon", "wf-exp-adv")
		assertContainsAll(t, soonSegment, []string{
			"EXPIRING",
			"T-02:",
			"Auto-expires to EXPIRED_UNREVIEWED at",
		})

		advSegment := queueSegmentBetween(triageSection, "wf-exp-adv", "wf-exp-later")
		assertContainsAll(t, advSegment, []string{
			"EXPIRING",
			"Auto-advances to READY_FOR_VIDEO_WINDOW at",
		})

		// Beyond the window no countdown badge may leak into the row.
		laterSegment := queueSegmentBetween(triageSection, "wf-exp-later", "wf-no-exp")
		requireAbsent(t, label+" BeyondWindow", laterSegment, "EXPIRING")

		assertNoEmojiRunes(t, label, triageSection)
	})

	t.Run("QuotaDeferredTimerFreezeAndManualExport", func(t *testing.T) {
		label := "QuotaDeferredTimerFreezeAndManualExport"

		const (
			wf1 = "wf-defer-history-1"
			wf2 = "wf-defer-tomorrow-1"
		)

		finalSize := int64(28_400_000)

		// The frozen row keeps an imminent expiry on purpose: the tier must
		// still show a frozen timer rather than a countdown.
		first := makeQueuedRun(wf1, "history", db.RunStateQuotaDeferred, expAt(30*time.Minute), 3)
		first.ChannelReservedSlots = 1
		first.ChannelPriorityWeight = 90
		first.UploadsToday = 0
		first.Recent7DUploads = 1
		first.Run.FinalSizeBytes = &finalSize
		first.Run.QuotaDeferredUntil = nil

		second := makeQueuedRun(wf2, "tech-tomorrow", db.RunStateQuotaDeferred, nil, 2)
		second.ChannelReservedSlots = 0
		second.ChannelPriorityWeight = 50
		second.UploadsToday = 0
		second.Recent7DUploads = 5

		snapshot := nominalQueueSnapshot(testQueueNow)
		snapshot.Channels = makeBacklog([]string{"history", "tech-tomorrow"}, []int{1, 3})
		snapshot.Runs = []QueueRunRecord{second, first}

		handler := newTestQueueHandler(t, newStubQueueProvider(snapshot), newStubPriorityUpdater(100), testQueueNow)
		rec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, QueueRoute, nil)
		requireQueueStatus(t, label, rec, http.StatusOK)

		body := rec.Body.String()
		deferredSection := queueSectionFrom(body, "QUOTA_DEFERRED Backlog", "")
		if deferredSection == "" {
			t.Fatalf("%s: rendered markup must contain the QUOTA_DEFERRED Backlog tier", label)
		}

		assertContainsAll(t, deferredSection, []string{
			"EXPIRY FROZEN",
			"Next eligible:",
			"00:05 PT",
			"Tomorrow Slot 1",
			"Tomorrow Slot 2",
			`value="-10"`,
			`value="10"`,
			"/api/runs/" + wf1 + "/media/final_v1.mp4?download=1",
			"/api/runs/" + wf1 + "/media/thumbnail_v1.png?download=1",
			"/api/runs/" + wf1 + "/mark-manual-upload",
		})
		requireAbsent(t, label+" TimerFreeze", deferredSection, "EXPIRING")
		assertNoEmojiRunes(t, label, deferredSection)
	})
}

// TestQueueHandlerFiltersAndPTClock pins the query filter round trip and the
// PT-derived reset countdown plus GPU window label.
//
// Pre-conditions:
//   - Both subtests serve through the in-process doubles only, so no database,
//     Temporal client or filesystem access happens and the markup is a pure
//     function of the fixture snapshot and the frozen handler clock.
//   - QueryFilters builds three triage rows over the "history" and
//     "tech-tomorrow" channels with distinct gates, render provenances and
//     topic titles, all far below BackpressureQueueThreshold.
//   - PTResetCountdownAndGPUWindowDST freezes the clock on three
//     America/Los_Angeles wall clock readings: the 23 hour spring-forward day,
//     the 25 hour fall-back day and an ordinary December afternoon, each over
//     the nominal idle GPU telemetry.
//
// Post-conditions:
//   - QueryFilters: the channel, gate, provenance and free text filters each
//     narrow the Needs Triage tier to the matching workflow identifiers while
//     dropping the non-matching rows, and the filter form echoes the submitted
//     channel and free text values back into their inputs.
//   - PTResetCountdownAndGPUWindowDST: the reset countdown equals the remaining
//     PT wall clock time to the next midnight, which is 22:30:00 on the
//     spring-forward day, 24:30:00 on the fall-back day and 12:00:00 on an
//     ordinary afternoon, with the GPU window ACTIVE inside the 00:30 PT window
//     and IDLE with its next start label outside it.
//   - Both subtests render zero emoji runes.
func TestQueueHandlerFiltersAndPTClock(t *testing.T) {
	t.Parallel()

	const (
		historyScript = "wf-filters-history-script"
		historyFinal  = "wf-filters-history-final"
		techPreview   = "wf-filters-tech-preview"
		queryTerm     = "Aqueduct"
	)

	t.Run("QueryFilters", func(t *testing.T) {
		label := "QueryFilters"

		scriptRow := makeQueuedRun(historyScript, "history", db.RunStateAwaitingScriptGate, nil, 3)
		scriptRow.TopicTitle = "Roman Aqueduct Engineering"
		scriptRow = tagDegraded(scriptRow, "wan22_a14b", "primary render path")

		finalRow := makeQueuedRun(historyFinal, "history", db.RunStateAwaitingFinalReview, nil, 2)
		finalRow.TopicTitle = "Fall of Rome Timeline"
		finalRow = tagDegraded(finalRow, "stock_fallback", "stock footage fallback render")

		previewRow := makeQueuedRun(techPreview, "tech-tomorrow", db.RunStateAwaitingScriptGate, nil, 1)
		previewRow.TopicTitle = "Silicon Lithography Forecast"
		previewRow = tagDegraded(previewRow, "wan22_ti2v_5b", "5B Ti2V fallback render")

		snapshot := nominalQueueSnapshot(testQueueNow)
		snapshot.Channels = makeBacklog([]string{"history", "tech-tomorrow"}, []int{2, 1})
		snapshot.Runs = []QueueRunRecord{scriptRow, finalRow, previewRow}

		handler := newTestQueueHandler(t, newStubQueueProvider(snapshot), newStubPriorityUpdater(100), testQueueNow)

		cases := []struct {
			name      string
			target    string
			want      []string
			absent    []string
			formValue string
		}{
			{
				name:      "Channel",
				target:    QueueRoute + "?channel=history",
				want:      []string{historyScript, historyFinal},
				absent:    []string{techPreview},
				formValue: `value="history"`,
			},
			{
				name:   "GateScript",
				target: QueueRoute + "?gate=script",
				want:   []string{historyScript, techPreview},
				absent: []string{historyFinal},
			},
			{
				name:   "GateFinal",
				target: QueueRoute + "?gate=final",
				want:   []string{historyFinal},
				absent: []string{historyScript, techPreview},
			},
			{
				name:   "Provenance",
				target: QueueRoute + "?provenance=stock_fallback",
				want:   []string{historyFinal},
				absent: []string{historyScript, techPreview},
			},
			{
				name:      "FreeText",
				target:    QueueRoute + "?q=" + queryTerm,
				want:      []string{historyScript},
				absent:    []string{historyFinal, techPreview},
				formValue: `value="` + queryTerm + `"`,
			},
		}

		for _, tc := range cases {
			caseLabel := label + " " + tc.name

			rec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, tc.target, nil)
			requireQueueStatus(t, caseLabel, rec, http.StatusOK)

			body := rec.Body.String()
			triageSection := queueSectionFrom(body, "Needs Triage", "Today's 6 Slots")
			if triageSection == "" {
				t.Fatalf("%s: rendered markup must contain the Needs Triage tier", caseLabel)
			}

			assertContainsAll(t, triageSection, tc.want)
			for _, needle := range tc.absent {
				requireAbsent(t, caseLabel, triageSection, needle)
			}
			if tc.formValue != "" {
				assertContainsAll(t, body, []string{tc.formValue})
			}

			assertNoEmojiRunes(t, caseLabel, triageSection)
		}
	})

	t.Run("PTResetCountdownAndGPUWindowDST", func(t *testing.T) {
		cases := []struct {
			name  string
			now   time.Time
			want  []string
			label string
		}{
			{
				name:  "SpringForwardShortDay",
				now:   queuePTInstant(t, 2026, time.March, 8, 0, 30),
				label: "PTResetCountdownAndGPUWindowDST SpringForwardShortDay",
				want: []string{
					"Resets in 22:30:00 (00:00 PT)",
					"GPU WINDOW: ACTIVE (vLLM PAUSED)",
				},
			},
			{
				name:  "FallBackLongDay",
				now:   queuePTInstant(t, 2026, time.November, 1, 0, 30),
				label: "PTResetCountdownAndGPUWindowDST FallBackLongDay",
				want: []string{
					"Resets in 24:30:00 (00:00 PT)",
					"GPU WINDOW: ACTIVE (vLLM PAUSED)",
				},
			},
			{
				name:  "DaytimeIdle",
				now:   queuePTInstant(t, 2026, time.December, 6, 12, 0),
				label: "PTResetCountdownAndGPUWindowDST DaytimeIdle",
				want: []string{
					"Resets in 12:00:00 (00:00 PT)",
					"GPU WINDOW: IDLE (NEXT 00:30 PT)",
				},
			},
		}

		for _, tc := range cases {
			snapshot := nominalQueueSnapshot(tc.now)
			handler := newTestQueueHandler(t, newStubQueueProvider(snapshot), newStubPriorityUpdater(100), tc.now)

			rec := doQueueRequest(t, queueHandlerRoutes(handler), http.MethodGet, QueueRoute, nil)
			requireQueueStatus(t, tc.label, rec, http.StatusOK)

			body := rec.Body.String()
			assertContainsAll(t, body, tc.want)
			assertNoEmojiRunes(t, tc.label, body)
		}
	})
}
