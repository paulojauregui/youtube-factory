// Package web freezes the Run Detail Review view-model contract (Milestone M25).
// Pre-conditions: symbols here are consumed by the detail handler, detail.html and Pass 2 tests.
// Post-conditions: every name, type and signature declared here stays frozen across later passes.
package web

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/script"
)

// Preview overlay geometry in the 1080x1920 frame space of internal/composite/safezone.go.
// Pre-conditions: values are compile-time geometry constants.
// Post-conditions: both boxes lie inside [0,FrameWidth]x[0,FrameHeight] and the envelope viewBox is EnvelopeSVGWidth x EnvelopeSVGHeight.
const (
	ThumbSafeBoxX = 96   // left edge of the thumbnail legibility safe box
	ThumbSafeBoxY = 1060 // top edge of the thumbnail legibility safe box
	ThumbSafeBoxW = 888  // width of the thumbnail legibility safe box
	ThumbSafeBoxH = 320  // height of the thumbnail legibility safe box

	ASSSafeBoxX = 180  // left edge of the ASS subtitle safe box
	ASSSafeBoxY = 1220 // top edge of the ASS subtitle safe box
	ASSSafeBoxW = 720  // width of the ASS subtitle safe box
	ASSSafeBoxH = 220  // height of the ASS subtitle safe box

	EnvelopeSVGWidth  = 360 // viewBox width of the rendered audio envelope
	EnvelopeSVGHeight = 48  // viewBox height of the rendered audio envelope
)

// DetailViewState enumerates the five partial-rendering states of the detail panel.
// Pre-conditions: values are emitted verbatim as data-state attributes.
// Post-conditions: exactly one state is rendered per fragment response.
type DetailViewState string

const (
	DetailStateEmpty    DetailViewState = "empty"
	DetailStateLoading  DetailViewState = "loading"
	DetailStateNominal  DetailViewState = "nominal"
	DetailStateDegraded DetailViewState = "degraded"
	DetailStateError    DetailViewState = "error"
)

// SafeZoneMode enumerates the preview overlay display modes.
// Pre-conditions: only the declared constants leave ParseSafeZoneMode.
// Post-conditions: NextSafeZoneMode walks the closed cycle off -> dead_zones -> word_sync -> off.
type SafeZoneMode string

const (
	SafeZoneModeOff       SafeZoneMode = "off"
	SafeZoneModeDeadZones SafeZoneMode = "dead_zones"
	SafeZoneModeWordSync  SafeZoneMode = "word_sync"
)

// AudioMode enumerates the preview audio dispositions.
// Pre-conditions: only the declared constants leave ParseAudioMode.
// Post-conditions: NextAudioMode walks the closed cycle final_mix -> solo_narration -> muted -> final_mix.
type AudioMode string

const (
	AudioModeFinalMix      AudioMode = "final_mix"
	AudioModeSoloNarration AudioMode = "solo_narration"
	AudioModeMuted         AudioMode = "muted"
)

// SafeZoneRect is one stroked rectangle drawn over the preview frame.
// Pre-conditions: X, Y, Width and Height are frame-space pixels.
// Post-conditions: DashArray is an SVG stroke-dasharray value, or empty for a solid stroke.
type SafeZoneRect struct {
	Class, Label        string
	X, Y, Width, Height int
	DashArray           string
}

// SafeZoneOverlay is the full overlay model rendered onto the preview frame.
// Pre-conditions: Mode is a declared SafeZoneMode constant.
// Post-conditions: ViewBox is "0 0 FrameWidth FrameHeight"; rects are empty and Visible is false when Mode is SafeZoneModeOff.
type SafeZoneOverlay struct {
	Mode                    SafeZoneMode
	Label                   string
	Visible, WordSyncFocus  bool
	ViewBox                 string
	FrameWidth, FrameHeight int
	DeadZones, SafeGuides   []SafeZoneRect
}

// EnvelopeBar is one vertical bar of the audio envelope sparkline.
// Pre-conditions: Width is positive and X+Width fits EnvelopeSVGWidth.
// Post-conditions: Y and Height are pre-computed so bars grow upward from the baseline without template maths.
type EnvelopeBar struct {
	X, Y, Width, Height int
}

// AudioEnvelopeView is the template-ready projection of composite.AudioEnvelope.
// Pre-conditions: built only from a possibly nil *composite.AudioEnvelope.
// Post-conditions: Available is false for a nil or bucket-less envelope, with every label and slice zero-valued.
type AudioEnvelopeView struct {
	Available       bool
	ViewBox         string
	TargetLUFSLabel string
	DurationLabel   string
	NarrationBars   []EnvelopeBar
	DuckingPoints   string
}

// DetailBadge is a status pill rendered in the detail header.
// Pre-conditions: State is a CSS modifier token and Key is stable for tests.
// Post-conditions: Label is the human-readable pill text.
type DetailBadge struct {
	State, Key, Label string
}

// DetailQuery is the normalised query string of a detail fragment request.
// Pre-conditions: built from url.Values parsed out of an incoming request.
// Post-conditions: SafeZone and Audio are always declared constants, SelectedScene is non-negative, ForceLoading forces DetailStateLoading.
type DetailQuery struct {
	Gate, Source  string
	SafeZone      SafeZoneMode
	Audio         AudioMode
	SelectedScene int
	ForceLoading  bool
}

// DetailSnapshot is the aggregate read model handed to the detail builder.
// Pre-conditions: Run and Channel come from db.Store lookups; Script and Envelope are optional artefacts and may be nil.
// Post-conditions: WERPercent is nil with no persisted measurement, and Prev/NextWorkflowID are empty at the rail boundaries.
type DetailSnapshot struct {
	Run                            db.Run
	Channel                        db.Channel
	TopicTitle                     string
	Script                         *script.ShortScript
	Envelope                       *composite.AudioEnvelope
	WordTimingsAvailable           bool
	WERPercent                     *float64
	PrevWorkflowID, NextWorkflowID string
	Quota                          db.QuotaLedger
	GPU                            GPUWindowTelemetry
}

// DetailSceneView is one row of the scene rail.
// Pre-conditions: Number is the 1-based scene number.
// Post-conditions: StartFormatted and DurationFormatted are mm:ss strings and VersionPills holds candidates alongside ActiveVersion.
type DetailSceneView struct {
	Number                            int
	Selected                          bool
	Narration, VisualPrompt           string
	StartSec, DurationSec             int
	StartFormatted, DurationFormatted string
	KeyframeURL, ActiveVersion        string
	VersionPills                      []string
	IsDegraded                        bool
}

// ReasonCodeOption is one selectable rejection reason in the reject drawer.
// Pre-conditions: Code satisfies db.ReasonCode.Valid.
// Post-conditions: Label and Description are non-empty UI strings.
type ReasonCodeOption struct {
	Code               db.ReasonCode
	Label, Description string
}

// DetailPageData is the fully projected detail fragment payload.
// Pre-conditions: built exclusively by BuildDetailPageData.
// Post-conditions: State is non-empty and IsFragment selects the bare-partial path; under DetailStateError only ErrorCode and ErrorMessage are meaningful, while nominal and degraded states populate the media, scene and overlay blocks.
type DetailPageData struct {
	ActiveNav                   string
	QuotaUsed, QuotaLimit       int
	GPUWindowLabel              string
	State                       DetailViewState
	IsFragment, NotFound        bool
	ErrorCode, ErrorMessage     string
	WorkflowID, ChannelSlug     string
	ChannelFontFamily           string
	TopicTitle, ScriptTitle     string
	Hook, Description, TagsText string
	RunState                    db.RunState
	GateStage, Source           string
	IsTelegramHandoff           bool
	IsReadOnly                  bool
	GateVersion                 int

	StatusBadge, ProvenanceBadge DetailBadge
	RenderProvenance             string
	IsDegraded                   bool
	DegradedReason               string
	DegradedReasons              []string
	WordTimingsAvailable         bool

	ExpiryFrozen, IsExpiringSoon                        bool
	ExpiringBadge, TimeoutActionHint, NextEligiblePT    string
	FinalSizeFormatted, DurationFormatted, WERFormatted string

	HasVideo, HasKeyframes                              bool
	FinalVideoURL, DownloadVideoURL, NarrationAudioURL  string
	ThumbnailURL, DownloadThumbnailURL, ContactSheetURL string
	MediaToken, MediaTokenExpiresAt                     string

	SafeZone       SafeZoneOverlay
	AudioMode      AudioMode
	AudioModeLabel string
	AudioEnvelope  AudioEnvelopeView
	Scenes         []DetailSceneView
	SelectedScene  *DetailSceneView
	ReasonCodes    []ReasonCodeOption
	Panels         InspectorPanelsData

	ApproveEndpoint, ApproveLabel string
	RejectEndpoint, RegenEndpoint string
	ManualUploadEndpoint          string
	MediaTokenEndpoint            string

	PrevWorkflowID, NextWorkflowID string
	NowPT                          string
	GeneratedAt                    time.Time
}

// ParseSafeZoneMode normalises a raw query token to a SafeZoneMode.
// Pre-conditions: raw may be empty or arbitrary user input.
// Post-conditions: returns the matching constant, or SafeZoneModeOff for unknown values; never empty.
func ParseSafeZoneMode(raw string) SafeZoneMode {
	switch SafeZoneMode(raw) {
	case SafeZoneModeDeadZones:
		return SafeZoneModeDeadZones
	case SafeZoneModeWordSync:
		return SafeZoneModeWordSync
	default:
		return SafeZoneModeOff
	}
}

// NextSafeZoneMode returns the mode following mode in the overlay cycle.
// Pre-conditions: mode is a declared SafeZoneMode constant.
// Post-conditions: the result is a declared constant that differs from mode.
func NextSafeZoneMode(mode SafeZoneMode) SafeZoneMode {
	switch mode {
	case SafeZoneModeOff:
		return SafeZoneModeDeadZones
	case SafeZoneModeDeadZones:
		return SafeZoneModeWordSync
	default:
		return SafeZoneModeOff
	}
}

// BuildSafeZoneOverlay projects the overlay frame geometry for a display mode.
// Pre-conditions: mode is a declared SafeZoneMode constant.
// Post-conditions: ViewBox, FrameWidth and FrameHeight always mirror composite; every mode carries a non-empty Label and populates the four chrome dead zones plus the two safe guides, so client-side toggling always has the complete 1080x1920 geometry; SafeZoneModeOff keeps Visible and WordSyncFocus false.
func BuildSafeZoneOverlay(mode SafeZoneMode) SafeZoneOverlay {
	overlay := SafeZoneOverlay{
		Mode:        mode,
		ViewBox:     fmt.Sprintf("0 0 %d %d", composite.FrameWidth, composite.FrameHeight),
		FrameWidth:  composite.FrameWidth,
		FrameHeight: composite.FrameHeight,
	}
	switch mode {
	case SafeZoneModeOff:
		overlay.Label = "Safe-Zone: Off"
	case SafeZoneModeDeadZones:
		overlay.Label = "Safe-Zone: HUD Dead Zones"
		overlay.Visible = true
	case SafeZoneModeWordSync:
		overlay.Label = "Safe-Zone: Dead Zones + Word-Sync Focus"
		overlay.Visible = true
		overlay.WordSyncFocus = true
	}
	overlay.DeadZones = []SafeZoneRect{
		{Class: "sz-dead", Label: "Top", X: 0, Y: 0, Width: composite.FrameWidth, Height: composite.TopDeadZoneMaxY},
		{Class: "sz-dead", Label: "Bottom", X: 0, Y: composite.BottomDeadZoneMinY, Width: composite.FrameWidth, Height: composite.FrameHeight - composite.BottomDeadZoneMinY},
		{Class: "sz-dead", Label: "Right", X: composite.RightDeadZoneMinX, Y: composite.RightRailMinY, Width: composite.FrameWidth - composite.RightDeadZoneMinX, Height: composite.RightRailMaxY - composite.RightRailMinY},
		{Class: "sz-dead", Label: "Left", X: 0, Y: composite.TopDeadZoneMaxY, Width: composite.LeftOverscanMaxX, Height: composite.BottomDeadZoneMinY - composite.TopDeadZoneMaxY},
	}
	overlay.SafeGuides = []SafeZoneRect{
		{Class: "sz-thumb", Label: "Thumb", X: ThumbSafeBoxX, Y: ThumbSafeBoxY, Width: ThumbSafeBoxW, Height: ThumbSafeBoxH, DashArray: "10 8"},
		{Class: "sz-ass", Label: "ASS", X: ASSSafeBoxX, Y: ASSSafeBoxY, Width: ASSSafeBoxW, Height: ASSSafeBoxH},
	}
	return overlay
}

// IsPointInDeadZone reports whether a frame-space point falls under YouTube chrome.
// Pre-conditions: x and y are pixel offsets within the composited frame.
// Post-conditions: returns false and an empty reason for a playable point, otherwise true and a stable machine-readable zone identifier; off-frame points report "out_of_bounds".
func IsPointInDeadZone(x, y int) (bool, string) {
	switch {
	case x < 0 || x >= composite.FrameWidth || y < 0 || y >= composite.FrameHeight:
		return true, "out_of_bounds"
	case y < composite.TopDeadZoneMaxY:
		return true, "top_chrome"
	case y >= composite.BottomDeadZoneMinY:
		return true, "bottom_chrome"
	case x >= composite.RightDeadZoneMinX && y >= composite.RightRailMinY && y < composite.RightRailMaxY:
		return true, "right_rail"
	case x < composite.LeftOverscanMaxX:
		return true, "left_overscan"
	default:
		return false, ""
	}
}

// ParseAudioMode normalises a raw query token to an AudioMode.
// Pre-conditions: raw may be empty or arbitrary user input.
// Post-conditions: returns the matching constant, or AudioModeFinalMix for unknown values; never empty.
func ParseAudioMode(raw string) AudioMode {
	switch AudioMode(raw) {
	case AudioModeSoloNarration:
		return AudioModeSoloNarration
	case AudioModeMuted:
		return AudioModeMuted
	default:
		return AudioModeFinalMix
	}
}

// NextAudioMode returns the mode following mode in the audio cycle.
// Pre-conditions: mode is a declared AudioMode constant.
// Post-conditions: the result is a declared constant that differs from mode.
func NextAudioMode(mode AudioMode) AudioMode {
	switch mode {
	case AudioModeFinalMix:
		return AudioModeSoloNarration
	case AudioModeSoloNarration:
		return AudioModeMuted
	default:
		return AudioModeFinalMix
	}
}

// AudioModeLabel returns the UI label for an audio mode.
// Pre-conditions: mode is a declared AudioMode constant.
// Post-conditions: the returned label is non-empty for every mode.
func AudioModeLabel(mode AudioMode) string {
	switch mode {
	case AudioModeSoloNarration:
		return "Solo narration"
	case AudioModeMuted:
		return "Muted"
	default:
		return "Final mix"
	}
}

// BuildAudioEnvelopeSVG projects an audio envelope into a sparkline model.
// Pre-conditions: env may be nil or carry bucket-aligned peak slices.
// Post-conditions: a nil or bucket-less envelope yields Available false and no bars; otherwise ViewBox is "0 0 EnvelopeSVGWidth EnvelopeSVGHeight", every bar sits inside the viewBox with positive size, and DuckingPoints is a non-empty polyline.
func BuildAudioEnvelopeSVG(env *composite.AudioEnvelope) AudioEnvelopeView {
	if env == nil || len(env.NarrationPeaks) == 0 {
		return AudioEnvelopeView{}
	}
	n := len(env.NarrationPeaks)
	bars := make([]EnvelopeBar, 0, n)
	for i, peak := range env.NarrationPeaks {
		x0 := i * EnvelopeSVGWidth / n
		x1 := (i + 1) * EnvelopeSVGWidth / n
		w := x1 - x0 - 1
		if w < 1 {
			w = 1
		}
		if x0+w > EnvelopeSVGWidth {
			w = EnvelopeSVGWidth - x0
		}
		p := clamp01(peak)
		h := int(math.Round(p * float64(EnvelopeSVGHeight)))
		if h < 1 {
			h = 1
		}
		y := EnvelopeSVGHeight - h
		bars = append(bars, EnvelopeBar{X: x0, Y: y, Width: w, Height: h})
	}
	duckingPoints := "0,24 360,24"
	if len(env.DuckingGain) > 0 {
		var b strings.Builder
		for i, gain := range env.DuckingGain {
			if i > 0 {
				b.WriteByte(' ')
			}
			px := 0
			if len(env.DuckingGain) > 1 {
				px = i * EnvelopeSVGWidth / (len(env.DuckingGain) - 1)
			}
			py := EnvelopeSVGHeight - 1 - int(math.Round(clamp01(gain)*float64(EnvelopeSVGHeight-2)))
			fmt.Fprintf(&b, "%d,%d", px, py)
		}
		duckingPoints = b.String()
	}
	return AudioEnvelopeView{
		Available:       true,
		ViewBox:         fmt.Sprintf("0 0 %d %d", EnvelopeSVGWidth, EnvelopeSVGHeight),
		TargetLUFSLabel: fmt.Sprintf("%.1f LUFS", env.TargetLUFS),
		DurationLabel:   fmt.Sprintf("%.1fs", env.DurationSec),
		NarrationBars:   bars,
		DuckingPoints:   duckingPoints,
	}
}

// clamp01 constrains a normalised sample to the unit interval.
// Pre-conditions: v is a finite sample.
// Post-conditions: the result is in [0,1] and equals v when v already is.
func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// DefaultReasonCodeOptions returns the reject-drawer palette.
// Pre-conditions: none.
// Post-conditions: one option per whitelisted db.ReasonCode in whitelist order, each with a non-empty Label and Description.
func DefaultReasonCodeOptions() []ReasonCodeOption {
	return []ReasonCodeOption{
		{Code: db.ReasonHallucination, Label: "Hallucination", Description: "Claim not supported by the source."},
		{Code: db.ReasonVisualArtifact, Label: "Visual artifact", Description: "Rendering defect in keyframes or final video."},
		{Code: db.ReasonSubtitleDesync, Label: "Subtitle desync", Description: "Captions drift from the narration."},
		{Code: db.ReasonAudioIssue, Label: "Audio issue", Description: "Loudness, ducking or glitch problem."},
		{Code: db.ReasonPolicyRisk, Label: "Policy risk", Description: "Monetisation or community-guideline exposure."},
		{Code: db.ReasonLowHook, Label: "Low hook", Description: "Opening fails to hold retention."},
		{Code: db.ReasonOther, Label: "Other", Description: "Free-form reviewer reason."},
	}
}

// ParseDetailQuery normalises a detail fragment query string.
// Pre-conditions: q may be nil or contain arbitrary keys.
// Post-conditions: SafeZone and Audio are declared constants, SelectedScene is non-negative and parsed from "scene", Gate and Source are trimmed with Source falling back to "source", ForceLoading is set by "state=loading" or a truthy "loading".
func ParseDetailQuery(q url.Values) DetailQuery {
	selected := 0
	if raw := q.Get("scene"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			selected = n
		}
	}
	gate := strings.TrimSpace(q.Get("gate"))
	src := strings.TrimSpace(q.Get("src"))
	if src == "" {
		src = strings.TrimSpace(q.Get("source"))
	}
	loading := strings.EqualFold(strings.TrimSpace(q.Get("state")), "loading")
	switch strings.ToLower(strings.TrimSpace(q.Get("loading"))) {
	case "1", "true", "yes", "on":
		loading = true
	}
	return DetailQuery{
		Gate: gate, Source: src,
		SafeZone:      ParseSafeZoneMode(q.Get("safezone")),
		Audio:         ParseAudioMode(q.Get("audio")),
		SelectedScene: selected,
		ForceLoading:  loading,
	}
}

// BuildDetailPageData projects a snapshot and query into a renderable payload.
// Pre-conditions: snapshot carries an existing run; now is the request time; loc is the Pacific display location (nil falls back to the packaged Pacific location); token is the freshly minted media token; isFragment selects the bare partial.
// Post-conditions: GateStage is "script", "final" or "archive"; State is DetailStateLoading under query.ForceLoading, DetailStateEmpty for an in-flight run without artefacts, DetailStateDegraded under a degraded provenance, reason or missing final timings and DetailStateNominal otherwise; QuotaUsed mirrors the non-negative ledger count, QuotaLimit mirrors DailyUploadSlotLimit, SafeZone, AudioMode, AudioModeLabel and ReasonCodes are always populated, and every media and action endpoint is root-relative and only set when the workflow ID is known.
func BuildDetailPageData(snapshot DetailSnapshot, query DetailQuery, token MediaToken, now time.Time, loc *time.Location, isFragment bool) DetailPageData {
	if loc == nil {
		loc = loadPacificLocation()
	}
	wfID := snapshot.Run.WorkflowID

	quotaUsed := snapshot.Quota.UploadsCount
	if quotaUsed < 0 {
		quotaUsed = 0
	}

	gateStage := "archive"
	switch {
	case snapshot.Run.State == db.RunStateAwaitingFinalReview:
		gateStage = "final"
	case snapshot.Run.State == db.RunStateAwaitingScriptGate ||
		(strings.EqualFold(query.Gate, "script") && snapshot.Run.State != db.RunStateAwaitingFinalReview && !snapshot.Run.State.IsTerminal()):
		gateStage = "script"
	}

	finalRel := stripRunPrefix(wfID, derefString(snapshot.Run.FinalS3Key))
	thumbRel := stripRunPrefix(wfID, derefString(snapshot.Run.ThumbnailS3Key))
	contactRel := stripRunPrefix(wfID, derefString(snapshot.Run.ContactSheetS3Key))
	hasVideo := finalRel != ""
	hasKeyframes := contactRel != "" || thumbRel != "" ||
		(gateStage == "script" && snapshot.Script != nil && len(snapshot.Script.Scenes) > 0)

	prov := normalizeProvenance(snapshot.Run.RenderProvenance)
	degraded := derefString(snapshot.Run.DegradedReason)
	provDegraded := isDegradedProvenance(prov)
	missingTimings := gateStage == "final" && !snapshot.WordTimingsAvailable
	isDegraded := provDegraded || degraded != "" || missingTimings

	provBadgeState := "approved"
	if provDegraded {
		provBadgeState = "degraded"
	} else if prov == "pending" {
		provBadgeState = "pending"
	}

	var degradedReasons []string
	if degraded != "" {
		degradedReasons = append(degradedReasons, degraded)
	}
	if provDegraded {
		degradedReasons = append(degradedReasons, prov)
	}
	if missingTimings {
		degradedReasons = append(degradedReasons, "Alignment metadata unavailable -- full script shown")
	}

	state := DetailStateNominal
	switch {
	case query.ForceLoading:
		state = DetailStateLoading
	case (snapshot.Run.State == db.RunStateDiscovering || snapshot.Run.State == db.RunStateScripting || snapshot.Run.State == db.RunStatePreProd) && !hasVideo && !hasKeyframes:
		state = DetailStateEmpty
	case isDegraded:
		state = DetailStateDegraded
	}

	data := DetailPageData{
		ActiveNav: "review", State: state, IsFragment: isFragment,
		WorkflowID:           wfID,
		ChannelSlug:          snapshot.Channel.Slug,
		ChannelFontFamily:    snapshot.Channel.BrandTokens.FontFamily,
		TopicTitle:           snapshot.TopicTitle,
		RunState:             snapshot.Run.State,
		GateStage:            gateStage,
		Source:               query.Source,
		GateVersion:          snapshot.Run.GateVersion,
		QuotaUsed:            quotaUsed,
		QuotaLimit:           DailyUploadSlotLimit,
		GPUWindowLabel:       formatGPUWindowLabel(now, loc, snapshot.GPU),
		IsTelegramHandoff:    strings.EqualFold(query.Source, "tg"),
		IsReadOnly:           gateStage == "archive" || snapshot.Run.State.IsTerminal(),
		StatusBadge:          detailStatusBadge(snapshot.Run.State),
		ProvenanceBadge:      DetailBadge{State: provBadgeState, Key: provBadgeState, Label: strings.ToUpper(prov)},
		RenderProvenance:     prov,
		IsDegraded:           isDegraded,
		DegradedReason:       degraded,
		DegradedReasons:      degradedReasons,
		WordTimingsAvailable: snapshot.WordTimingsAvailable,
		HasVideo:             hasVideo,
		HasKeyframes:         hasKeyframes,
		FinalSizeFormatted:   formatByteSize(snapshot.Run.FinalSizeBytes),
		SafeZone:             BuildSafeZoneOverlay(query.SafeZone),
		AudioMode:            query.Audio,
		AudioModeLabel:       AudioModeLabel(query.Audio),
		AudioEnvelope:        BuildAudioEnvelopeSVG(snapshot.Envelope),
		ReasonCodes:          DefaultReasonCodeOptions(),
		PrevWorkflowID:       snapshot.PrevWorkflowID,
		NextWorkflowID:       snapshot.NextWorkflowID,
		NowPT:                now.In(loc).Format("15:04 PT"),
		GeneratedAt:          now,
	}

	switch {
	case snapshot.Run.State == db.RunStateQuotaDeferred:
		data.ExpiryFrozen = true
		data.NextEligiblePT = formatNextEligiblePT(now, snapshot.Run.QuotaDeferredUntil, loc)
	case snapshot.Run.ExpiresAt != nil:
		data.IsExpiringSoon, data.ExpiringBadge = formatExpiringBadge(now, *snapshot.Run.ExpiresAt)
		data.TimeoutActionHint = formatTimeoutActionHint(snapshot.Channel.TimeoutAction, snapshot.Run.ExpiresAt, loc)
	}

	data.WERFormatted = "--"
	if snapshot.WERPercent != nil {
		data.WERFormatted = fmt.Sprintf("%.1f%%", *snapshot.WERPercent)
	}

	data.MediaToken = token.Token
	if !token.ExpiresAt.IsZero() {
		data.MediaTokenExpiresAt = token.ExpiresAt.In(loc).Format(time.RFC3339)
	}

	if wfID != "" {
		if finalRel != "" {
			data.FinalVideoURL = MediaURL(wfID, finalRel, token.Token, false)
			data.DownloadVideoURL = MediaURL(wfID, finalRel, token.Token, true)
		}
		if hasVideo || hasKeyframes {
			data.NarrationAudioURL = MediaURL(wfID, "narration_v1.wav", token.Token, false)
		}
		if thumbRel != "" {
			data.ThumbnailURL = MediaURL(wfID, thumbRel, token.Token, false)
			data.DownloadThumbnailURL = MediaURL(wfID, thumbRel, token.Token, true)
		}
		if contactRel != "" {
			data.ContactSheetURL = MediaURL(wfID, contactRel, token.Token, false)
		}
		data.MediaTokenEndpoint = "/api/runs/" + wfID + "/media-token"
		data.RejectEndpoint = "/api/runs/" + wfID + "/reject"
		data.RegenEndpoint = "/api/runs/" + wfID + "/regenerate"
		data.ManualUploadEndpoint = "/api/runs/" + wfID + "/manual-upload"
		switch gateStage {
		case "script":
			data.ApproveEndpoint = "/api/runs/" + wfID + "/approve-script"
			data.ApproveLabel = "APPROVE SCRIPT"
		case "final":
			data.ApproveEndpoint = "/api/runs/" + wfID + "/approve-publish"
			data.ApproveLabel = "APPROVE PUBLISH"
		}
	}

	if snapshot.Script != nil {
		data.ScriptTitle = snapshot.Script.Title
		data.Hook = snapshot.Script.Hook
		data.Description = snapshot.Script.Description
		data.TagsText = strings.Join(snapshot.Script.Tags, ", ")
	}
	data.Scenes, data.SelectedScene, data.DurationFormatted = buildDetailScenes(
		wfID, snapshot.Script, snapshot.Run.ActiveSceneVersions, token.Token, query.SelectedScene, isDegraded)

	selectedSceneNum := 1
	if data.SelectedScene != nil && data.SelectedScene.Number > 0 {
		selectedSceneNum = data.SelectedScene.Number
	}
	data.Panels = InspectorPanelsData{
		WorkflowID:          wfID,
		ChannelSlug:         snapshot.Channel.Slug,
		RunState:            snapshot.Run.State,
		GateStage:           gateStage,
		GateVersion:         snapshot.Run.GateVersion,
		IsReadOnly:          data.IsReadOnly,
		UndoWindowSec:       DefaultUndoWindowSec,
		SelectedScene:       selectedSceneNum,
		SceneCount:          len(data.Scenes),
		Scenes:              data.Scenes,
		StockCandidateCount: MaxStockCandidateIndex,
		RegenScopes:         BuildRegenScopeOptions(snapshot.Run.State),
		ReasonCodes:         data.ReasonCodes,
		ASSTape:             BuildASSTapeView(nil, 0, data.IsReadOnly),
	}
	if wfID != "" {
		data.Panels.ApproveScriptEndpoint = "/api/runs/" + wfID + "/approve-script"
		data.Panels.ApprovePublishEndpoint = "/api/runs/" + wfID + "/approve-publish"
		data.Panels.RejectEndpoint = data.RejectEndpoint
		data.Panels.RegenSceneEndpoint = "/api/runs/" + wfID + "/regen-scene"
		data.Panels.ReburnSubtitlesEndpoint = "/api/runs/" + wfID + "/reburn-subtitles"
		data.Panels.MarkManualUploadEndpoint = data.ManualUploadEndpoint
	}

	return data
}

// derefString unwraps an optional string column for view projection.
// Pre-conditions: s may be nil.
// Post-conditions: returns the empty string for nil, otherwise the pointed-to value.
func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// stripRunPrefix removes the workflow run prefix from a stored object key.
// Pre-conditions: wfID and key are raw values from the run row or media manifest; key may be empty.
// Post-conditions: a non-empty wfID strips a leading "runs/<wfID>/" and a leading "/" is always trimmed; other content is returned untouched.
func stripRunPrefix(wfID, key string) string {
	if wfID != "" {
		key = strings.TrimPrefix(key, "runs/"+wfID+"/")
	}
	return strings.TrimPrefix(key, "/")
}

// formatMMSS renders a duration as a zero-padded mm:ss label.
// Pre-conditions: totalSec is a whole-second duration.
// Post-conditions: non-positive input yields "00:00", otherwise the result is "MM:SS" with minute rollover past an hour.
func formatMMSS(totalSec int) string {
	if totalSec <= 0 {
		return "00:00"
	}
	return fmt.Sprintf("%02d:%02d", totalSec/60, totalSec%60)
}

// detailStatusBadge maps a run state onto its header status pill.
// Pre-conditions: state is a db.RunState value read from the run row.
// Post-conditions: State and Key are CSS modifier tokens matched to the state class and Label is never empty.
func detailStatusBadge(state db.RunState) DetailBadge {
	switch state {
	case db.RunStateQuotaDeferred:
		return DetailBadge{State: "quota", Key: "quota", Label: "QUOTA DEFERRED"}
	case db.RunStateAwaitingScriptGate:
		return DetailBadge{State: "pending", Key: "pending", Label: "SCRIPT GATE"}
	case db.RunStateAwaitingFinalReview:
		return DetailBadge{State: "pending", Key: "pending", Label: "FINAL GATE"}
	case db.RunStatePublished, db.RunStatePublishedManual:
		return DetailBadge{State: "approved", Key: "approved", Label: string(state)}
	case db.RunStateRejected, db.RunStateExpiredUnreviewed, db.RunStateFailed:
		return DetailBadge{State: "failed", Key: "failed", Label: string(state)}
	default:
		return DetailBadge{State: "generating", Key: "generating", Label: string(state)}
	}
}

// buildDetailScenes projects a script's scenes into the scene rail model.
// Pre-conditions: sc may be nil; rawVersions may be empty or malformed JSON; selectedScene is a 1-based scene number and token an optional media token.
// Post-conditions: nil or scene-less scripts yield (nil, nil, "--"); otherwise every scene carries cumulative mm:ss offsets, an active version from the persisted map (default "v1"), a matching keyframe URL and exactly one Selected row (unmatched selections fall back to the first scene), alongside that row and the total duration label.
type rawSceneVersionEntry struct {
	KeyframeVersion int    `json:"keyframe_version"`
	KeyframeS3Key   string `json:"keyframe_s3_key"`
}

func buildDetailScenes(wfID string, sc *script.ShortScript, rawVersions json.RawMessage, token string, selectedScene int, degraded bool) ([]DetailSceneView, *DetailSceneView, string) {
	if sc == nil || len(sc.Scenes) == 0 {
		return nil, nil, "--"
	}
	legacyVersions := map[string]string{}
	_ = json.Unmarshal(rawVersions, &legacyVersions)
	structuredVersions := map[string]rawSceneVersionEntry{}
	_ = json.Unmarshal(rawVersions, &structuredVersions)

	scenes := make([]DetailSceneView, 0, len(sc.Scenes))
	selIdx := 0
	totalSec := 0
	for i, s := range sc.Scenes {
		key := strconv.Itoa(s.SceneNumber)
		ver := legacyVersions[key]
		relPath := ""
		if entry, ok := structuredVersions[key]; ok {
			if entry.KeyframeVersion > 0 {
				ver = fmt.Sprintf("v%d", entry.KeyframeVersion)
			}
			relPath = stripRunPrefix(wfID, strings.TrimSpace(entry.KeyframeS3Key))
		}
		if ver == "" {
			ver = "v1"
		}
		if relPath == "" {
			relPath = fmt.Sprintf("keyframes/scene_%02d_%s.png", s.SceneNumber, ver)
		}
		scene := DetailSceneView{
			Number:            s.SceneNumber,
			Narration:         s.Narration,
			VisualPrompt:      s.VisualPrompt,
			StartSec:          totalSec,
			DurationSec:       s.DurationSec,
			StartFormatted:    formatMMSS(totalSec),
			DurationFormatted: formatMMSS(s.DurationSec),
			ActiveVersion:     ver,
			VersionPills:      []string{ver},
			KeyframeURL:       MediaURL(wfID, relPath, token, false),
			IsDegraded:        degraded,
		}
		if s.SceneNumber == selectedScene {
			scene.Selected = true
			selIdx = i
		}
		scenes = append(scenes, scene)
		totalSec += s.DurationSec
	}
	return scenes, &scenes[selIdx], formatMMSS(totalSec)
}
