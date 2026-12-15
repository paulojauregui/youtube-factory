package web

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/script"
)

const (
	detailTestWorkflow = "wf-1"
	detailTestZone     = "Asia/Shanghai"
)

// detailTestLocation returns the fixed Asia/Shanghai location used by the view-model tests.
// Pre-conditions: none. Post-conditions: returns a non-nil *time.Location or fails the test.
func detailTestLocation(t *testing.T) *time.Location {
	t.Helper()

	loc, err := time.LoadLocation(detailTestZone)
	if err != nil {
		t.Fatalf("LoadLocation(%q): %v", detailTestZone, err)
	}

	return loc
}

// detailStrPtr allocates a string pointer for optional db fields.
// Pre-conditions: none. Post-conditions: returns a pointer to a copy of s.
func detailStrPtr(s string) *string {
	v := s
	return &v
}

// detailTestFloat returns a pointer copy of f, for optional metrics.
// Pre-conditions: none. Post-conditions: returns a non-nil *float64 equal to f.
func detailTestFloat(f float64) *float64 {
	v := f
	return &v
}

// detailValidScript builds a minimal two-scene short script.
// Pre-conditions: none. Post-conditions: returns a non-nil script with two scenes and nonzero durations.
func detailValidScript() *script.ShortScript {
	return &script.ShortScript{
		Title:       "Test Short",
		Hook:        "hook",
		Description: "desc",
		Tags:        []string{"a", "b"},
		Scenes: []script.Scene{
			{SceneNumber: 1, Narration: "n1", VisualPrompt: "v1", DurationSec: 12, BRollSearchQuery: "broll"},
			{SceneNumber: 2, Narration: "n2", VisualPrompt: "v2", DurationSec: 18, BRollSearchQuery: "broll"},
		},
	}
}

// detailBaseSnapshot builds a snapshot for the given run state with an optional expiry instant.
// Pre-conditions: state is a db.RunState value; expiresAt may be the zero time.
// Post-conditions: returned snapshot carries detailTestWorkflow, a channel and a quota ledger.
func detailBaseSnapshot(state db.RunState, expiresAt time.Time) DetailSnapshot {
	snap := DetailSnapshot{
		Run: db.Run{
			WorkflowID: detailTestWorkflow,
			State:      state,
		},
		Channel:    db.Channel{Slug: "chan", BrandTokens: config.BrandTokens{FontFamily: "Space Grotesk"}},
		Quota:      db.QuotaLedger{UploadsCount: 2},
		TopicTitle: "topic",
	}

	if !expiresAt.IsZero() {
		utc := expiresAt.UTC()
		snap.Run.ExpiresAt = &utc
	}

	return snap
}

// detailBaseQuery builds a nominal final-gate query, optionally selecting a scene.
// Pre-conditions: scene >= 0. Post-conditions: returns a DetailQuery with no forced loading state.
func detailBaseQuery(scene int) DetailQuery {
	return DetailQuery{
		Gate:          "final",
		SelectedScene: scene,
		SafeZone:      SafeZoneModeOff,
		Audio:         AudioModeFinalMix,
	}
}

func TestDetailViewModelSafeZoneGeometry(t *testing.T) {
	// Pre-conditions: none.
	// Post-conditions: safe-zone parsing/cycling, overlay geometry and dead-zone hit tests all hold.
	loc := detailTestLocation(t)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, loc)

	if got := ThumbSafeBoxX; got != 96 {
		t.Fatalf("ThumbSafeBoxX = %d, want 96", got)
	}
	if got := ASSSafeBoxH; got != 220 {
		t.Fatalf("ASSSafeBoxH = %d, want 220", got)
	}

	rawModes := []struct {
		raw  string
		want SafeZoneMode
	}{
		{"", SafeZoneModeOff},
		{"off", SafeZoneModeOff},
		{"dead_zones", SafeZoneModeDeadZones},
		{"word_sync", SafeZoneModeWordSync},
		{"bogus", SafeZoneModeOff},
	}
	for _, tc := range rawModes {
		if got := ParseSafeZoneMode(tc.raw); got != tc.want {
			t.Errorf("ParseSafeZoneMode(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	cycle := []struct {
		from, to SafeZoneMode
	}{
		{SafeZoneModeOff, SafeZoneModeDeadZones},
		{SafeZoneModeDeadZones, SafeZoneModeWordSync},
		{SafeZoneModeWordSync, SafeZoneModeOff},
	}
	for _, tc := range cycle {
		if got := NextSafeZoneMode(tc.from); got != tc.to {
			t.Errorf("NextSafeZoneMode(%q) = %q, want %q", tc.from, got, tc.to)
		}
	}

	off := BuildSafeZoneOverlay(SafeZoneModeOff)
	if off.Visible {
		t.Error("off overlay Visible = true, want false")
	}
	if off.WordSyncFocus {
		t.Error("off overlay WordSyncFocus = true, want false")
	}
	if off.ViewBox != "0 0 1080 1920" {
		t.Errorf("off overlay ViewBox = %q", off.ViewBox)
	}
	if off.Label == "" {
		t.Error("off overlay Label is empty")
	}
	if len(off.DeadZones) != 4 || len(off.SafeGuides) != 2 {
		t.Errorf("off overlay has %d dead zones / %d guides, want 4 / 2", len(off.DeadZones), len(off.SafeGuides))
	}

	deadZones := map[string]SafeZoneRect{
		"Top":    {Class: "sz-dead", X: 0, Y: 0, Width: 1080, Height: 220},
		"Bottom": {Class: "sz-dead", X: 0, Y: 1500, Width: 1080, Height: 420},
		"Right":  {Class: "sz-dead", X: 900, Y: 860, Width: 180, Height: 640},
		"Left":   {Class: "sz-dead", X: 0, Y: 220, Width: 72, Height: 1280},
	}
	for _, mode := range []SafeZoneMode{SafeZoneModeOff, SafeZoneModeDeadZones, SafeZoneModeWordSync} {
		overlay := BuildSafeZoneOverlay(mode)
		if wantVisible := mode != SafeZoneModeOff; overlay.Visible != wantVisible {
			t.Fatalf("overlay(%q) Visible = %v, want %v", mode, overlay.Visible, wantVisible)
		}
		if overlay.WordSyncFocus != (mode == SafeZoneModeWordSync) {
			t.Errorf("overlay(%q) WordSyncFocus = %v", mode, overlay.WordSyncFocus)
		}
		if overlay.ViewBox != "0 0 1080 1920" {
			t.Errorf("overlay(%q) ViewBox = %q", mode, overlay.ViewBox)
		}
		if len(overlay.DeadZones) != 4 {
			t.Fatalf("overlay(%q) dead zones = %d, want 4", mode, len(overlay.DeadZones))
		}
		for _, got := range overlay.DeadZones {
			want, ok := deadZones[got.Label]
			if !ok {
				t.Errorf("overlay(%q) unexpected dead zone label %q", mode, got.Label)
				continue
			}
			if got.X != want.X || got.Y != want.Y || got.Width != want.Width || got.Height != want.Height {
				t.Errorf("dead zone %s rect = {%d,%d,%d,%d}, want {%d,%d,%d,%d}",
					got.Label, got.X, got.Y, got.Width, got.Height, want.X, want.Y, want.Width, want.Height)
			}
			if got.Class != "sz-dead" {
				t.Errorf("dead zone %s Class = %q, want sz-dead", got.Label, got.Class)
			}
		}
		if len(overlay.SafeGuides) != 2 {
			t.Fatalf("overlay(%q) safe guides = %d, want 2", mode, len(overlay.SafeGuides))
		}
		for _, got := range overlay.SafeGuides {
			switch got.Label {
			case "Thumb":
				if got.X != ThumbSafeBoxX || got.Y != ThumbSafeBoxY || got.Width != ThumbSafeBoxW || got.Height != ThumbSafeBoxH {
					t.Errorf("Thumb guide = {%d,%d,%d,%d}", got.X, got.Y, got.Width, got.Height)
				}
				if got.DashArray != "10 8" || got.Class != "sz-thumb" {
					t.Errorf("Thumb guide class/dash = %q/%q", got.Class, got.DashArray)
				}
			case "ASS":
				if got.X != ASSSafeBoxX || got.Y != ASSSafeBoxY || got.Width != ASSSafeBoxW || got.Height != ASSSafeBoxH {
					t.Errorf("ASS guide = {%d,%d,%d,%d}", got.X, got.Y, got.Width, got.Height)
				}
				if got.Class != "sz-ass" {
					t.Errorf("ASS guide class = %q, want sz-ass", got.Class)
				}
			default:
				t.Errorf("unexpected safe guide label %q", got.Label)
			}
		}
	}

	points := []struct {
		x, y   int
		inZone bool
	}{
		{500, 219, true},
		{500, 220, false},
		{500, 1499, false},
		{500, 1500, true},
		{899, 1000, false},
		{900, 1000, true},
		{71, 500, true},
		{72, 500, false},
		{540, 1300, false},
		{-1, 500, true},
		{1080, 500, true},
	}
	for _, pt := range points {
		in, label := IsPointInDeadZone(pt.x, pt.y)
		if in != pt.inZone {
			t.Errorf("IsPointInDeadZone(%d,%d) = %v (%q), want %v", pt.x, pt.y, in, label, pt.inZone)
		}
		if in && label == "" {
			t.Errorf("IsPointInDeadZone(%d,%d) hit with empty label", pt.x, pt.y)
		}
	}

	data := BuildDetailPageData(detailBaseSnapshot(db.RunStateAwaitingFinalReview, time.Time{}),
		detailBaseQuery(0), MediaToken{}, now, loc, true)
	if data.SafeZone.ViewBox == "" {
		t.Error("page data SafeZone.ViewBox is empty")
	}
	if !data.IsFragment {
		t.Error("IsFragment = false, want true")
	}
}

func TestDetailViewModelAudioAndEnvelope(t *testing.T) {
	// Pre-conditions: none.
	// Post-conditions: audio-mode helpers, envelope SVG bounds and reason-code options are valid.
	rawModes := []struct {
		raw  string
		want AudioMode
	}{
		{"", AudioModeFinalMix},
		{"final_mix", AudioModeFinalMix},
		{"solo_narration", AudioModeSoloNarration},
		{"muted", AudioModeMuted},
		{"nope", AudioModeFinalMix},
	}
	for _, tc := range rawModes {
		if got := ParseAudioMode(tc.raw); got != tc.want {
			t.Errorf("ParseAudioMode(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	cycle := []struct {
		from, to AudioMode
	}{
		{AudioModeFinalMix, AudioModeSoloNarration},
		{AudioModeSoloNarration, AudioModeMuted},
		{AudioModeMuted, AudioModeFinalMix},
	}
	for _, tc := range cycle {
		if got := NextAudioMode(tc.from); got != tc.to {
			t.Errorf("NextAudioMode(%q) = %q, want %q", tc.from, got, tc.to)
		}
		if label := AudioModeLabel(tc.from); label == "" {
			t.Errorf("AudioModeLabel(%q) is empty", tc.from)
		}
	}

	cases := []struct {
		name      string
		env       *composite.AudioEnvelope
		available bool
		bars      int
	}{
		{name: "nil", env: nil, available: false},
		{name: "empty peaks", env: &composite.AudioEnvelope{TargetLUFS: -16, DurationSec: 4}, available: false},
		{
			name: "peaks", available: true, bars: 4,
			env: &composite.AudioEnvelope{
				TargetLUFS:     -14,
				DurationSec:    12.5,
				NarrationPeaks: []float64{0.2, 0.8, 0.5, 1.0},
				DuckingGain:    []float64{1.0, 0.4, 0.7, 0.3},
			},
		},
	}
	for _, tc := range cases {
		view := BuildAudioEnvelopeSVG(tc.env)
		if view.Available != tc.available {
			t.Errorf("%s: Available = %v, want %v", tc.name, view.Available, tc.available)
			continue
		}
		if !tc.available {
			if len(view.NarrationBars) != 0 {
				t.Errorf("%s: NarrationBars = %d, want 0", tc.name, len(view.NarrationBars))
			}
			continue
		}
		if view.ViewBox != "0 0 360 48" {
			t.Errorf("%s: ViewBox = %q, want %q", tc.name, view.ViewBox, "0 0 360 48")
		}
		if len(view.NarrationBars) != tc.bars {
			t.Fatalf("%s: NarrationBars = %d, want %d", tc.name, len(view.NarrationBars), tc.bars)
		}
		for i, bar := range view.NarrationBars {
			if bar.Width <= 0 || bar.Height <= 0 {
				t.Errorf("%s: bar %d size = %dx%d, want positive", tc.name, i, bar.Width, bar.Height)
			}
			if bar.X < 0 || bar.Y < 0 || bar.X+bar.Width > EnvelopeSVGWidth || bar.Y+bar.Height > EnvelopeSVGHeight {
				t.Errorf("%s: bar %d out of bounds: %+v", tc.name, i, bar)
			}
		}
		if view.DuckingPoints == "" {
			t.Errorf("%s: DuckingPoints is empty", tc.name)
		}
	}

	options := DefaultReasonCodeOptions()
	if len(options) != 7 {
		t.Fatalf("DefaultReasonCodeOptions len = %d, want 7", len(options))
	}
	for _, opt := range options {
		if !opt.Code.Valid() {
			t.Errorf("reason code %v is invalid", opt.Code)
		}
	}
}

func TestDetailViewModelQueryAndFiveStates(t *testing.T) {
	// Pre-conditions: none.
	// Post-conditions: query parsing maps every param and each run state maps to its DetailViewState.
	q := url.Values{}
	q.Set("gate", "final")
	q.Set("src", "tg")
	q.Set("safezone", "dead_zones")
	q.Set("audio", "solo_narration")
	q.Set("scene", "2")
	q.Set("state", "loading")

	parsed := ParseDetailQuery(q)
	if !parsed.ForceLoading {
		t.Error("ForceLoading = false, want true")
	}
	if parsed.Source != "tg" {
		t.Errorf("Source = %q, want tg", parsed.Source)
	}
	if parsed.SelectedScene != 2 {
		t.Errorf("SelectedScene = %d, want 2", parsed.SelectedScene)
	}
	if parsed.SafeZone != SafeZoneModeDeadZones {
		t.Errorf("SafeZone = %q", parsed.SafeZone)
	}
	if parsed.Audio != AudioModeSoloNarration {
		t.Errorf("Audio = %q", parsed.Audio)
	}

	negative := url.Values{}
	negative.Set("scene", "-5")
	if got := ParseDetailQuery(negative); got.SelectedScene != 0 {
		t.Errorf("SelectedScene = %d for scene=-5, want 0", got.SelectedScene)
	}

	loc := detailTestLocation(t)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, loc)

	loadingQuery := detailBaseQuery(1)
	loadingQuery.ForceLoading = true

	emptyQuery := detailBaseQuery(0)
	emptyQuery.Gate = "script"

	nominal := detailBaseSnapshot(db.RunStateAwaitingFinalReview, time.Time{})
	nominal.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
	nominal.Run.RenderProvenance = "deterministic"
	nominal.WordTimingsAvailable = true
	nominal.Script = detailValidScript()
	nominal.WERPercent = detailTestFloat(3.5)

	degraded := detailBaseSnapshot(db.RunStateAwaitingFinalReview, time.Time{})
	degraded.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
	degraded.Script = detailValidScript()
	degraded.Run.RenderProvenance = "stock_fallback"
	degraded.WordTimingsAvailable = true

	scriptGate := detailBaseSnapshot(db.RunStateAwaitingScriptGate, time.Time{})
	scriptGate.Run.ContactSheetS3Key = detailStrPtr("runs/wf-1/contact_sheet_v1.png")
	scriptGate.Script = detailValidScript()
	scriptGateQuery := detailBaseQuery(0)
	scriptGateQuery.Gate = "script"
	scriptGateQuery.Source = "tg"

	cases := []struct {
		name  string
		snap  DetailSnapshot
		query DetailQuery
		state DetailViewState
		check func(t *testing.T, d DetailPageData)
	}{
		{
			name: "loading", snap: detailBaseSnapshot(db.RunStateAwaitingFinalReview, time.Time{}),
			query: loadingQuery, state: DetailStateLoading,
			check: func(t *testing.T, d DetailPageData) {
				if d.WorkflowID != detailTestWorkflow {
					t.Errorf("WorkflowID = %q", d.WorkflowID)
				}
			},
		},
		{
			name: "empty", snap: detailBaseSnapshot(db.RunStateScripting, time.Time{}),
			query: emptyQuery, state: DetailStateEmpty,
			check: func(t *testing.T, d DetailPageData) {
				if d.HasVideo || d.HasKeyframes {
					t.Errorf("HasVideo/HasKeyframes = %v/%v, want false/false", d.HasVideo, d.HasKeyframes)
				}
			},
		},
		{
			name: "nominal", snap: nominal, query: detailBaseQuery(1), state: DetailStateNominal,
			check: func(t *testing.T, d DetailPageData) {
				if d.ActiveNav != "review" {
					t.Errorf("ActiveNav = %q, want review", d.ActiveNav)
				}
				if d.QuotaUsed != 2 || d.QuotaLimit != 6 {
					t.Errorf("quota = %d/%d, want 2/6", d.QuotaUsed, d.QuotaLimit)
				}
				if d.GateStage != "final" {
					t.Errorf("GateStage = %q, want final", d.GateStage)
				}
				if d.IsReadOnly {
					t.Error("IsReadOnly = true, want false")
				}
				if !strings.HasPrefix(d.FinalVideoURL, "/api/runs/wf-1/media/final_v1.mp4") {
					t.Errorf("FinalVideoURL = %q", d.FinalVideoURL)
				}
				for _, bad := range []string{"http://", "https://"} {
					if strings.Contains(d.FinalVideoURL, bad) {
						t.Errorf("FinalVideoURL %q contains %q", d.FinalVideoURL, bad)
					}
				}
				if d.ApproveEndpoint != "/api/runs/wf-1/approve-publish" {
					t.Errorf("ApproveEndpoint = %q", d.ApproveEndpoint)
				}
				if len(d.Scenes) != 2 || d.SelectedScene == nil {
					t.Fatalf("Scenes = %d, SelectedScene nil = %v", len(d.Scenes), d.SelectedScene == nil)
				}
				if !d.HasVideo || d.IsDegraded {
					t.Errorf("HasVideo/IsDegraded = %v/%v, want true/false", d.HasVideo, d.IsDegraded)
				}
				if d.ProvenanceBadge.State != "approved" {
					t.Errorf("ProvenanceBadge.State = %q, want approved", d.ProvenanceBadge.State)
				}
				if d.Panels.WorkflowID != detailTestWorkflow {
					t.Errorf("Panels.WorkflowID = %q, want %q", d.Panels.WorkflowID, detailTestWorkflow)
				}
				if d.Panels.GateStage != "final" {
					t.Errorf("Panels.GateStage = %q, want final", d.Panels.GateStage)
				}
			},
		},
		{
			name: "degraded", snap: degraded, query: detailBaseQuery(0), state: DetailStateDegraded,
			check: func(t *testing.T, d DetailPageData) {
				if !d.IsDegraded {
					t.Error("IsDegraded = false, want true")
				}
			},
		},
		{
			name: "script gate", snap: scriptGate, query: scriptGateQuery, state: DetailStateNominal,
			check: func(t *testing.T, d DetailPageData) {
				if d.GateStage != "script" {
					t.Errorf("GateStage = %q, want script", d.GateStage)
				}
				if !d.IsTelegramHandoff {
					t.Error("IsTelegramHandoff = false, want true")
				}
				if !d.HasKeyframes {
					t.Error("HasKeyframes = false, want true")
				}
				if d.ApproveEndpoint != "/api/runs/wf-1/approve-script" {
					t.Errorf("ApproveEndpoint = %q", d.ApproveEndpoint)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := BuildDetailPageData(tc.snap, tc.query, MediaToken{}, now, loc, false)
			if data.State != tc.state {
				t.Fatalf("State = %q, want %q", data.State, tc.state)
			}
			tc.check(t, data)
		})
	}
}

func TestDetailViewModelQuotaDeferredAndScenes(t *testing.T) {
	// Pre-conditions: none.
	// Post-conditions: quota-deferred and expiring-soon renderings hold and scene parsing is panic free.
	loc := detailTestLocation(t)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, loc)

	deferred := detailBaseSnapshot(db.RunStateQuotaDeferred, now.Add(6*time.Hour))
	deferred.Script = detailValidScript()
	data := BuildDetailPageData(deferred, detailBaseQuery(1), MediaToken{}, now, loc, false)
	if !data.ExpiryFrozen {
		t.Error("ExpiryFrozen = false, want true")
	}
	if data.IsExpiringSoon {
		t.Error("IsExpiringSoon = true for quota deferred")
	}
	if data.ExpiringBadge != "" {
		t.Errorf("ExpiringBadge = %q, want empty", data.ExpiringBadge)
	}
	if data.StatusBadge.Key != "quota" || data.StatusBadge.Label != "QUOTA DEFERRED" {
		t.Errorf("StatusBadge = %+v", data.StatusBadge)
	}
	if data.NextEligiblePT == "" {
		t.Error("NextEligiblePT is empty")
	}

	expiring := detailBaseSnapshot(db.RunStateAwaitingFinalReview, now.Add(2*time.Hour))
	expiring.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
	expiring.Script = detailValidScript()
	expiringData := BuildDetailPageData(expiring, detailBaseQuery(1), MediaToken{}, now, loc, false)
	if !expiringData.IsExpiringSoon {
		t.Error("IsExpiringSoon = false, want true")
	}
	if expiringData.ExpiringBadge != "T-02:00 EXPIRING" {
		t.Errorf("ExpiringBadge = %q, want T-02:00 EXPIRING", expiringData.ExpiringBadge)
	}
	if expiringData.TimeoutActionHint == "" {
		t.Error("TimeoutActionHint is empty")
	}

	structuredSnap := detailBaseSnapshot(db.RunStateAwaitingScriptGate, now.Add(2*time.Hour))
	structuredSnap.Run.ActiveSceneVersions = json.RawMessage(`{"1":{"keyframe_version":2,"keyframe_s3_key":"runs/wf-1/keyframes/scene_01_v2.png"},"2":{"keyframe_version":1,"keyframe_s3_key":"runs/wf-1/keyframes/scene_02_v1.png"}}`)
	structuredSnap.Script = detailValidScript()
	structuredData := BuildDetailPageData(structuredSnap, detailBaseQuery(1), MediaToken{Token: "tok"}, now, loc, false)
	if structuredData.SelectedScene == nil || structuredData.SelectedScene.ActiveVersion != "v2" {
		t.Fatalf("structured ActiveVersion = %#v, want v2", structuredData.SelectedScene)
	}
	if !strings.Contains(structuredData.SelectedScene.KeyframeURL, "/api/runs/wf-1/media/keyframes/scene_01_v2.png?token=tok") {
		t.Errorf("structured KeyframeURL = %q, want scene_01_v2.png", structuredData.SelectedScene.KeyframeURL)
	}

	for _, raw := range []string{`{"1":"v2","2":"stock_1"}`, `{bad`} {
		run := detailBaseSnapshot(db.RunStateAwaitingFinalReview, time.Time{})
		run.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
		run.Run.ActiveSceneVersions = json.RawMessage(raw)
		run.WordTimingsAvailable = true
		run.Script = detailValidScript()

		for scene := 1; scene <= 2; scene++ {
			built := BuildDetailPageData(run, detailBaseQuery(scene), MediaToken{}, now, loc, false)
			if built.SelectedScene == nil {
				t.Fatalf("versions %q: SelectedScene nil for scene %d", raw, scene)
			}
			if built.SelectedScene.Number != scene {
				t.Errorf("versions %q: SelectedScene.Number = %d, want %d", raw, built.SelectedScene.Number, scene)
			}
			if built.State != DetailStateNominal {
				t.Errorf("versions %q: State = %q, want nominal", raw, built.State)
			}
		}
	}
}

func TestDetailViewModelConcurrency(t *testing.T) {
	// Pre-conditions: none.
	// Post-conditions: concurrent BuildDetailPageData/BuildSafeZoneOverlay calls are race free and consistent.
	loc := detailTestLocation(t)
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, loc)

	snap := detailBaseSnapshot(db.RunStateAwaitingFinalReview, now.Add(3*time.Hour))
	snap.Run.FinalS3Key = detailStrPtr("runs/wf-1/final_v1.mp4")
	snap.Run.ActiveSceneVersions = json.RawMessage(`{"1":"v2","2":"stock_1"}`)
	snap.Script = detailValidScript()
	snap.WordTimingsAvailable = true

	const workers = 16
	var wg sync.WaitGroup
	// Buffered for two sends per worker (page data + overlay checks) so no
	// goroutine can block on errs before wg.Wait() returns.
	errs := make(chan error, workers*2)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			data := BuildDetailPageData(snap, detailBaseQuery(i%2+1), MediaToken{}, now, loc, i%2 == 0)
			switch {
			case data.State != DetailStateNominal:
				errs <- errors.New("unexpected state: " + string(data.State))
			case len(data.Scenes) != 2:
				errs <- errors.New("unexpected scene count")
			}

			overlay := BuildSafeZoneOverlay(NextSafeZoneMode(SafeZoneModeOff))
			if !overlay.Visible || len(overlay.DeadZones) != 4 {
				errs <- errors.New("unexpected overlay geometry")
			}
		}(i)
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}
}
