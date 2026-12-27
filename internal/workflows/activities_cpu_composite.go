// CPU-side Temporal compositing and subtitle reburn activities for the YouTube
// Shorts factory pipeline.
//
// Pre-conditions: CPUActivities instances must be constructed via
// NewCPUActivities; LUT and font directories must resolve channel brand assets
// before FFmpeg compositing executes.
// Post-conditions: per-invocation scratch directories are always removed on exit;
// safe-zone violations are returned as non-retryable temporal.ApplicationError
// values carrying ErrTypeSafeZoneViolation.
package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/composite"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"go.temporal.io/sdk/temporal"
)

// CompositeVideoInput is the FFmpeg assembly request for one final version.
//
// Pre-conditions: WorkflowID, NarrationS3Key and SubtitlesS3Key must be non-empty,
// SceneClipS3Keys must be non-empty and ordered by ascending scene number,
// KeyframeS3Keys may be empty or shorter than SceneClipS3Keys, SceneDurationsSec
// when non-empty must align one-to-one with SceneClipS3Keys with finite
// non-negative durations in seconds, BGMS3Key may be empty for a music-free
// render, and FinalVersion <= 0 selects version 1.
// Post-conditions: the payload references stored objects only, never local paths
// and never credentials, so the same input replayed on another worker produces the
// same artefacts.
type CompositeVideoInput struct {
	WorkflowID        string               `json:"workflow_id"`
	Channel           config.ChannelConfig `json:"channel"`
	SceneClipS3Keys   []string             `json:"scene_clip_s3_keys"`
	KeyframeS3Keys    []string             `json:"keyframe_s3_keys,omitempty"`
	SceneDurationsSec []float64            `json:"scene_durations_sec,omitempty"`
	NarrationS3Key    string               `json:"narration_s3_key"`
	SubtitlesS3Key    string               `json:"subtitles_s3_key"`
	BGMS3Key          string               `json:"bgm_s3_key,omitempty"`
	FinalVersion      int                  `json:"final_version,omitempty"`
}

// CompositeVideoOutput carries the stored final render and its review artefacts.
//
// Pre-conditions: the activity only returns this value after the final video has
// been uploaded successfully; the optional keys stay empty when the compositor did
// not produce the matching artefact.
// Post-conditions: every key is authoritative, FinalSizeBytes is the byte size of
// the stored final video, and ASSDialogueCount/ASSWarnings mirror the subtitle
// report so the reviewer workflow can react without re-parsing the ASS document.
type CompositeVideoOutput struct {
	FinalS3Key         string   `json:"final_s3_key"`
	ContactSheetS3Key  string   `json:"contact_sheet_s3_key,omitempty"`
	AudioEnvelopeS3Key string   `json:"audio_envelope_s3_key,omitempty"`
	FinalSizeBytes     int64    `json:"final_size_bytes"`
	ASSDialogueCount   int      `json:"ass_dialogue_count,omitempty"`
	ASSWarnings        []string `json:"ass_warnings,omitempty"`
}

// CompositeVideoActivity downloads every input artefact, renders the final short
// with FFmpeg and uploads the final video, contact sheet and audio envelope.
//
// Pre-conditions: a.compositor and a.store must be configured; in.WorkflowID,
// in.NarrationS3Key and in.SubtitlesS3Key must be non-empty; in.SceneClipS3Keys
// must be non-empty; a.lutDir and a.fontsDir must resolve the assets named by
// in.Channel.BrandTokens; FinalVersion <= 0 selects version 1.
// Post-conditions: a scratch directory is created under a.tempDir and always
// removed before returning; on success the final video is stored under
// s3store.FinalVideoKey, the contact sheet under s3store.ContactSheetKey and the
// audio envelope under s3store.AudioEnvelopeKey whenever the compositor produced
// them, and the reported sizes and subtitle report match the render; a
// composite.ErrSafeZoneViolation breach is reported as a non-retryable
// temporal.ApplicationError carrying ErrTypeSafeZoneViolation, unusable input as
// ErrInvalidInput, missing collaborators as ErrInvalidConfig, and anything else as
// a retryable wrapped error; keyframe download failures only degrade the contact
// sheet, they never fail the render.
func (a *CPUActivities) CompositeVideoActivity(ctx context.Context, in CompositeVideoInput) (CompositeVideoOutput, error) {
	if err := requireDependency(a.compositor, "CPUActivitiesConfig.Compositor"); err != nil {
		return CompositeVideoOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return CompositeVideoOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.WorkflowID is required", ErrInvalidInput)
	}
	if len(in.SceneClipS3Keys) == 0 {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.SceneClipS3Keys is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.NarrationS3Key) == "" {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.NarrationS3Key is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.SubtitlesS3Key) == "" {
		return CompositeVideoOutput{}, fmt.Errorf("%w: CompositeVideoInput.SubtitlesS3Key is required", ErrInvalidInput)
	}
	version := in.FinalVersion
	if version <= 0 {
		version = cpuDefaultVersion
	}
	dir, err := a.newWorkDir("composite")
	if err != nil {
		return CompositeVideoOutput{}, err
	}
	defer func() {
		_ = os.RemoveAll(dir)
	}()

	clips := make([]string, 0, len(in.SceneClipS3Keys))
	for i, key := range in.SceneClipS3Keys {
		if strings.TrimSpace(key) == "" {
			return CompositeVideoOutput{}, fmt.Errorf("%w: scene clip %d has an empty s3 key", ErrInvalidInput, i+1)
		}
		path := filepath.Join(dir, fmt.Sprintf("clip_%03d.mp4", i+1))
		if _, err := a.downloadToFile(ctx, key, path); err != nil {
			return CompositeVideoOutput{}, err
		}
		clips = append(clips, path)
	}
	narrationPath := filepath.Join(dir, "narration.wav")
	if _, err := a.downloadToFile(ctx, in.NarrationS3Key, narrationPath); err != nil {
		return CompositeVideoOutput{}, err
	}
	subtitlesPath := filepath.Join(dir, "subtitles.ass")
	if _, err := a.downloadToFile(ctx, in.SubtitlesS3Key, subtitlesPath); err != nil {
		return CompositeVideoOutput{}, err
	}
	bgmPath := ""
	if strings.TrimSpace(in.BGMS3Key) != "" {
		bgmPath = filepath.Join(dir, "bgm.audio")
		if _, err := a.downloadToFile(ctx, in.BGMS3Key, bgmPath); err != nil {
			return CompositeVideoOutput{}, err
		}
	}
	contactSheetInputs := make([]string, 0, len(in.KeyframeS3Keys))
	for i, key := range in.KeyframeS3Keys {
		if strings.TrimSpace(key) == "" {
			continue
		}
		path := filepath.Join(dir, fmt.Sprintf("keyframe_%03d.png", i+1))
		if _, err := a.downloadToFile(ctx, key, path); err != nil {
			// The contact sheet is a reviewer convenience; a missing keyframe still
			// yields a valid final render, so degrade instead of failing the run.
			safeRecordHeartbeat(ctx, "keyframe_contact_sheet_skipped", i+1, err.Error())
			continue
		}
		contactSheetInputs = append(contactSheetInputs, path)
	}
	lutPath, err := composite.ResolveLUTPath(a.lutDir, in.Channel.BrandTokens)
	if err != nil {
		return CompositeVideoOutput{}, fmt.Errorf("%w: resolve lut for %q: %s", ErrInvalidInput, in.Channel.Slug, err)
	}

	req := composite.CompositeRequest{
		Clips:              clips,
		SceneDurationsSec:  in.SceneDurationsSec,
		NarrationPath:      narrationPath,
		BGMPath:            bgmPath,
		SubtitlesPath:      subtitlesPath,
		LUTPath:            lutPath,
		FontsDir:           a.fontsDir,
		OutputVideoPath:    filepath.Join(dir, fmt.Sprintf("final_v%d.mp4", version)),
		ContactSheetPath:   filepath.Join(dir, fmt.Sprintf("contact_sheet_v%d.png", version)),
		ContactSheetInputs: contactSheetInputs,
		AudioEnvelopePath:  filepath.Join(dir, "audio_envelope.json"),
		EnvelopeBuckets:    defaultEnvelopeBuckets,
		CRF:                defaultCompositeCRF,
		Preset:             defaultCompositePreset,
		BGMVolume:          defaultBGMVolume,
	}
	safeRecordHeartbeat(ctx, "composite_started", version, len(clips))
	res, err := a.compositor.Composite(ctx, req)
	if err != nil {
		if errors.Is(err, composite.ErrSafeZoneViolation) {
			return CompositeVideoOutput{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeSafeZoneViolation, err)
		}
		return CompositeVideoOutput{}, fmt.Errorf("workflows: composite video %q v%d: %w", in.WorkflowID, version, err)
	}
	if res == nil {
		return CompositeVideoOutput{}, fmt.Errorf("workflows: composite video %q v%d: compositor returned no result", in.WorkflowID, version)
	}
	if !cpuFileExists(res.OutputVideoPath) {
		return CompositeVideoOutput{}, fmt.Errorf("workflows: composite video %q v%d: compositor produced no output file", in.WorkflowID, version)
	}

	finalKey, err := s3store.FinalVideoKey(in.WorkflowID, version)
	if err != nil {
		return CompositeVideoOutput{}, fmt.Errorf("%w: final video key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	finalPut, err := a.uploadFile(ctx, res.OutputVideoPath, finalKey, youtube.ContentTypeMP4)
	if err != nil {
		return CompositeVideoOutput{}, err
	}
	out := CompositeVideoOutput{FinalS3Key: finalKey, FinalSizeBytes: res.VideoSizeBytes}
	if out.FinalSizeBytes <= 0 && finalPut != nil {
		out.FinalSizeBytes = finalPut.Size
	}
	if out.FinalSizeBytes <= 0 {
		if info, statErr := os.Stat(res.OutputVideoPath); statErr == nil {
			out.FinalSizeBytes = info.Size()
		}
	}
	if res.ASSReport != nil {
		out.ASSDialogueCount = res.ASSReport.DialogueCount
		out.ASSWarnings = res.ASSReport.Warnings
	}
	if cpuFileExists(req.ContactSheetPath) {
		contactKey, keyErr := s3store.ContactSheetKey(in.WorkflowID, version)
		if keyErr != nil {
			return CompositeVideoOutput{}, fmt.Errorf("%w: contact sheet key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
		}
		if _, putErr := a.uploadFile(ctx, req.ContactSheetPath, contactKey, youtube.ContentTypePNG); putErr != nil {
			return CompositeVideoOutput{}, putErr
		}
		out.ContactSheetS3Key = contactKey
	}
	if cpuFileExists(req.AudioEnvelopePath) {
		envelopeKey, keyErr := s3store.AudioEnvelopeKey(in.WorkflowID)
		if keyErr != nil {
			return CompositeVideoOutput{}, fmt.Errorf("%w: audio envelope key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
		}
		if _, putErr := a.uploadFile(ctx, req.AudioEnvelopePath, envelopeKey, s3store.ContentTypeJSON); putErr != nil {
			return CompositeVideoOutput{}, putErr
		}
		out.AudioEnvelopeS3Key = envelopeKey
	}
	safeRecordHeartbeat(ctx, "composite_stored", out.FinalS3Key, out.FinalSizeBytes)
	return out, nil
}

// ReburnSubtitlesInput requests a subtitle-only re-render at a new version.
//
// Pre-conditions: WorkflowID must be the executing workflow id, SubtitlesASS must
// be a complete ASS document that satisfies composite.ValidateASS, NewVersion <= 0
// selects version 1, and WordTimingsJSON may be empty to keep the stored word
// timings untouched.
// Post-conditions: the payload carries text only, never media bytes and never
// credentials, and replays deterministically against the same S3 keys.
type ReburnSubtitlesInput struct {
	WorkflowID      string `json:"workflow_id"`
	NewVersion      int    `json:"new_version,omitempty"`
	WordTimingsJSON []byte `json:"word_timings_json,omitempty"`
	SubtitlesASS    string `json:"subtitles_ass"`
}

// ReburnSubtitlesOutput carries the stored subtitle artefacts of the new version.
//
// Pre-conditions: the activity only returns this value after the ASS document has
// been stored; WordTimingsS3Key stays empty when no replacement timings were
// supplied.
// Post-conditions: DialogueCount is the number of validated ASS dialogue events,
// giving the reviewer workflow a cheap desync sanity check.
type ReburnSubtitlesOutput struct {
	WordTimingsS3Key string `json:"word_timings_s3_key,omitempty"`
	SubtitlesS3Key   string `json:"subtitles_s3_key"`
	DialogueCount    int    `json:"dialogue_count"`
}

// ReburnSubtitlesActivity validates a reviewer-supplied ASS document and stores the
// new subtitle version together with optional replacement word timings.
//
// Pre-conditions: a.store must be configured; in.WorkflowID must be non-empty;
// in.SubtitlesASS must be non-empty and safe-zone compliant; in.NewVersion <= 0
// selects version 1; when present in.WordTimingsJSON must be valid JSON.
// Post-conditions: the ASS document is stored under s3store.SubtitlesKey for the
// requested version and, when replacement timings were supplied, the timings are
// stored as JSON under s3store.WordTimingsKey; a composite.ErrSafeZoneViolation
// breach is reported as a non-retryable temporal.ApplicationError carrying
// ErrTypeSafeZoneViolation, malformed input as ErrInvalidInput, a missing
// dependency as ErrInvalidConfig, and any store failure as a retryable wrapped
// error; no media is re-rendered by this activity.
func (a *CPUActivities) ReburnSubtitlesActivity(ctx context.Context, in ReburnSubtitlesInput) (ReburnSubtitlesOutput, error) {
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return ReburnSubtitlesOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: ReburnSubtitlesInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.SubtitlesASS) == "" {
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: ReburnSubtitlesInput.SubtitlesASS is required", ErrInvalidInput)
	}
	report, err := composite.ValidateASS(in.SubtitlesASS)
	if err != nil {
		if errors.Is(err, composite.ErrSafeZoneViolation) {
			return ReburnSubtitlesOutput{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeSafeZoneViolation, err)
		}
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: validate subtitles for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	version := in.NewVersion
	if version <= 0 {
		version = cpuDefaultVersion
	}
	out := ReburnSubtitlesOutput{}
	if report != nil {
		out.DialogueCount = report.DialogueCount
	}
	if len(in.WordTimingsJSON) > 0 {
		wtKey, keyErr := s3store.WordTimingsKey(in.WorkflowID)
		if keyErr != nil {
			return ReburnSubtitlesOutput{}, fmt.Errorf("%w: word timings key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
		}
		if _, putErr := a.store.PutJSON(ctx, wtKey, json.RawMessage(in.WordTimingsJSON)); putErr != nil {
			return ReburnSubtitlesOutput{}, fmt.Errorf("workflows: store word timings %q: %w", wtKey, putErr)
		}
		out.WordTimingsS3Key = wtKey
	}
	subKey, keyErr := s3store.SubtitlesKey(in.WorkflowID, version)
	if keyErr != nil {
		return ReburnSubtitlesOutput{}, fmt.Errorf("%w: subtitles key for %q: %s", ErrInvalidInput, in.WorkflowID, keyErr)
	}
	if _, putErr := a.store.PutObject(ctx, subKey, strings.NewReader(in.SubtitlesASS), s3store.ContentTypeOctetStream, nil); putErr != nil {
		return ReburnSubtitlesOutput{}, fmt.Errorf("workflows: store subtitles %q: %w", subKey, putErr)
	}
	out.SubtitlesS3Key = subKey
	safeRecordHeartbeat(ctx, "subtitles_reburned", subKey, out.DialogueCount)
	return out, nil
}
