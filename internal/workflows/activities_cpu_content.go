// CPU-side Temporal content sourcing activities (topic discovery, script
// generation, stock B-roll and background music selection) for the YouTube Shorts
// factory pipeline.
//
// Pre-conditions: CPUActivities instances must be constructed via
// NewCPUActivities; individual activities validate their required collaborators
// before invoking external providers or object storage.
// Post-conditions: validated scripts and stock candidates are persisted in object
// storage under deterministic keys without embedding provider credentials in
// payloads, keys or errors.
package workflows

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/broll"
	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/discovery"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/script"
)

// DiscoverTopicInput selects the next topic to produce for a channel.
//
// Pre-conditions: ChannelID must be a positive primary key, Niche must name a
// declared discovery niche, and Limit may be zero to request the default window.
// Post-conditions: the struct carries no credentials and is safe to display in the
// Temporal UI.
type DiscoverTopicInput struct {
	ChannelID int64  `json:"channel_id"`
	Niche     string `json:"niche"`
	Limit     int    `json:"limit,omitempty"`
}

// DiscoverTopicOutput carries the claimed topic.
//
// Pre-conditions: the activity only returns this value after a successful
// discovery call, so Topic.ID and Topic.SourceURLHash are populated.
// Post-conditions: the payload holds metadata only (no page content) and never
// carries credentials.
type DiscoverTopicOutput struct {
	Topic db.Topic `json:"topic"`
}

// DiscoverTopicActivity claims the highest scoring available topic for a channel.
//
// Pre-conditions: a.discoverer must be configured; in.ChannelID must be positive
// and in.Niche must be non-empty; in.Limit <= 0 selects DefaultDiscoveryLimit.
// Post-conditions: returns the topic claimed by this run so a concurrent run never
// receives the same row, or a wrapped error: ErrInvalidInput for unusable input,
// ErrInvalidConfig for a missing dependency, and any discovery failure verbatim so
// Temporal retries it.
func (a *CPUActivities) DiscoverTopicActivity(ctx context.Context, in DiscoverTopicInput) (DiscoverTopicOutput, error) {
	if err := requireDependency(a.discoverer, "CPUActivitiesConfig.Discoverer"); err != nil {
		return DiscoverTopicOutput{}, err
	}
	if in.ChannelID <= 0 {
		return DiscoverTopicOutput{}, fmt.Errorf("%w: DiscoverTopicInput.ChannelID must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Niche) == "" {
		return DiscoverTopicOutput{}, fmt.Errorf("%w: DiscoverTopicInput.Niche is required", ErrInvalidInput)
	}
	limit := in.Limit
	if limit <= 0 {
		limit = DefaultDiscoveryLimit
	}
	topic, err := a.discoverer.SelectTopTopic(ctx, in.ChannelID, discovery.Niche(in.Niche), limit)
	if err != nil {
		return DiscoverTopicOutput{}, fmt.Errorf("workflows: discover topic for channel %d: %w", in.ChannelID, err)
	}
	return DiscoverTopicOutput{Topic: topic}, nil
}

// GenerateScriptInput is the script generation request for one topic.
//
// Pre-conditions: WorkflowID must be the executing workflow id, TopicTitle must be
// non-empty, and Version may be zero to select version 1; BrandTokens may be nil
// when the channel has no brand constraints.
// Post-conditions: the struct carries topic text and brand styling only, never
// provider API keys, so it is safe to persist in the workflow history.
type GenerateScriptInput struct {
	WorkflowID   string              `json:"workflow_id"`
	TopicTitle   string              `json:"topic_title"`
	TopicSummary string              `json:"topic_summary,omitempty"`
	Niche        string              `json:"niche"`
	BrandTokens  *config.BrandTokens `json:"brand_tokens,omitempty"`
	Version      int                 `json:"version,omitempty"`
}

// GenerateScriptOutput carries the generated script plus its stored location.
//
// Pre-conditions: the activity only returns this value for a script that passed
// (*script.ShortScript).Validate().
// Post-conditions: ScriptS3Key is the authoritative s3store key of the stored JSON
// document and SHA256 is the checksum reported by the object store, so downstream
// stages can verify integrity without re-reading the script.
type GenerateScriptOutput struct {
	Script      script.ShortScript `json:"script"`
	ScriptS3Key string             `json:"script_s3_key"`
	SHA256      string             `json:"sha256,omitempty"`
}

// GenerateScriptActivity generates, validates and stores the narrated script.
//
// Pre-conditions: a.generator and a.store must be configured; in.WorkflowID,
// in.TopicTitle and in.Niche must be non-empty; in.Version <= 0 selects version 1.
// Post-conditions: the returned script satisfies (*script.ShortScript).Validate()
// and is stored as JSON under s3store.ScriptKey(in.WorkflowID, version); the
// returned SHA256 is the checksum reported by the store (empty when the store does
// not compute one); failures are returned as ErrInvalidInput, ErrInvalidConfig or a
// wrapped retryable error, and no partially validated script is ever stored.
func (a *CPUActivities) GenerateScriptActivity(ctx context.Context, in GenerateScriptInput) (GenerateScriptOutput, error) {
	if err := requireDependency(a.generator, "CPUActivitiesConfig.Generator"); err != nil {
		return GenerateScriptOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return GenerateScriptOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return GenerateScriptOutput{}, fmt.Errorf("%w: GenerateScriptInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.TopicTitle) == "" {
		return GenerateScriptOutput{}, fmt.Errorf("%w: GenerateScriptInput.TopicTitle is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Niche) == "" {
		return GenerateScriptOutput{}, fmt.Errorf("%w: GenerateScriptInput.Niche is required", ErrInvalidInput)
	}
	version := in.Version
	if version <= 0 {
		version = cpuDefaultVersion
	}
	gen, err := a.generator.Generate(ctx, script.GenerateRequest{
		Topic:       in.TopicTitle,
		Summary:     in.TopicSummary,
		Niche:       in.Niche,
		BrandTokens: in.BrandTokens,
	})
	if err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("workflows: generate script for %q: %w", in.WorkflowID, err)
	}
	if gen == nil {
		return GenerateScriptOutput{}, fmt.Errorf("workflows: generate script for %q: generator returned no script", in.WorkflowID)
	}
	if err := gen.Validate(); err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("%w: validate script for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	key, err := s3store.ScriptKey(in.WorkflowID, version)
	if err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("%w: script key for %q: %s", ErrInvalidInput, in.WorkflowID, err)
	}
	put, err := a.store.PutJSON(ctx, key, gen)
	if err != nil {
		return GenerateScriptOutput{}, fmt.Errorf("workflows: store script %q: %w", key, err)
	}
	out := GenerateScriptOutput{Script: *gen, ScriptS3Key: key}
	if put != nil {
		out.SHA256 = put.SHA256
	}
	safeRecordHeartbeat(ctx, "script_stored", key)
	return out, nil
}

// FetchFallbackBRollInput requests stock footage and background music.
//
// Pre-conditions: WorkflowID must be the executing workflow id, Script must carry
// at least one scene with a positive SceneNumber, and CandidatesPerScene may be
// zero to request DefaultStockCandidatesPerScene.
// Post-conditions: the struct carries configuration and the script only, never
// provider credentials, so it is safe to expose in the workflow history.
type FetchFallbackBRollInput struct {
	WorkflowID         string               `json:"workflow_id"`
	Channel            config.ChannelConfig `json:"channel"`
	Script             script.ShortScript   `json:"script"`
	CandidatesPerScene int                  `json:"candidates_per_scene,omitempty"`
}

// FetchFallbackBRollOutput carries the per-scene stock candidate keys and the
// selected background music.
//
// Pre-conditions: the activity only returns this value after every requested scene
// has been fetched; a scene without usable footage yields an empty slice rather
// than a missing map entry.
// Post-conditions: keys reference objects already stored and checksum verified,
// BGMTrack is nil when no picker is configured or the selected track is unusable,
// and no bytes are inlined in the payload.
type FetchFallbackBRollOutput struct {
	SceneStockKeys map[int][]string  `json:"scene_stock_keys,omitempty"`
	BGMTrack       *broll.MusicTrack `json:"bgm_track,omitempty"`
	BGMS3Key       string            `json:"bgm_s3_key,omitempty"`
}

// FetchFallbackBRollActivity prefetches stock footage candidates per scene and the
// background music track for the run.
//
// Pre-conditions: a.broll and a.store must be configured; in.WorkflowID must be
// non-empty; in.Script must contain at least one scene with a positive SceneNumber
// and a non-empty BRollSearchQuery; in.CandidatesPerScene <= 0 selects
// DefaultStockCandidatesPerScene.
// Post-conditions: every scene in script order receives an entry in
// SceneStockKeys holding deduplicated keys of stored, checksum verified portrait
// clips (reusing existing objects rather than re-downloading them); when a music
// picker is configured the output carries the selected track and its S3 key;
// failures are returned as ErrInvalidInput, ErrInvalidConfig or a wrapped retryable
// error, and scenes with no usable footage yield an empty slice so the workflow can
// decide to downgrade the scene.
func (a *CPUActivities) FetchFallbackBRollActivity(ctx context.Context, in FetchFallbackBRollInput) (FetchFallbackBRollOutput, error) {
	if err := requireDependency(a.broll, "CPUActivitiesConfig.BRoll"); err != nil {
		return FetchFallbackBRollOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return FetchFallbackBRollOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return FetchFallbackBRollOutput{}, fmt.Errorf("%w: FetchFallbackBRollInput.WorkflowID is required", ErrInvalidInput)
	}
	if len(in.Script.Scenes) == 0 {
		return FetchFallbackBRollOutput{}, fmt.Errorf("%w: FetchFallbackBRollInput.Script must contain scenes", ErrInvalidInput)
	}
	perScene := in.CandidatesPerScene
	if perScene <= 0 {
		perScene = DefaultStockCandidatesPerScene
	}
	out := FetchFallbackBRollOutput{SceneStockKeys: make(map[int][]string, len(in.Script.Scenes))}
	for _, scene := range in.Script.Scenes {
		if scene.SceneNumber <= 0 {
			return FetchFallbackBRollOutput{}, fmt.Errorf("%w: scene number %d is invalid", ErrInvalidInput, scene.SceneNumber)
		}
		query := strings.TrimSpace(scene.BRollSearchQuery)
		if query == "" {
			// No usable search terms: hand the scene back to the workflow with an
			// empty candidate list so it can be downgraded or rejected.
			out.SceneStockKeys[scene.SceneNumber] = nil
			continue
		}
		candidates, err := a.broll.FetchSceneCandidates(ctx, a.store, broll.SceneFetchRequest{
			WorkflowID:   in.WorkflowID,
			SceneNumber:  scene.SceneNumber,
			Query:        query,
			Count:        perScene,
			Orientation:  stockOrientation,
			MinDuration:  scene.DurationSec,
			SkipExisting: true,
		})
		if err != nil {
			return FetchFallbackBRollOutput{}, fmt.Errorf("workflows: fetch b-roll scene %d: %w", scene.SceneNumber, err)
		}
		keys := make([]string, 0, len(candidates))
		seen := make(map[string]struct{}, len(candidates))
		for _, c := range candidates {
			if c.S3Key == "" {
				continue
			}
			if _, dup := seen[c.S3Key]; dup {
				continue
			}
			seen[c.S3Key] = struct{}{}
			keys = append(keys, c.S3Key)
		}
		out.SceneStockKeys[scene.SceneNumber] = keys
		safeRecordHeartbeat(ctx, "broll_scene_fetched", scene.SceneNumber, len(keys))
	}
	if !isNilDependency(a.music) {
		sel, err := a.music.SelectForChannel(in.Channel, in.WorkflowID)
		if err != nil {
			if !errors.Is(err, broll.ErrNoMusicTracks) {
				return FetchFallbackBRollOutput{}, fmt.Errorf("workflows: select background music for %q: %w", in.WorkflowID, err)
			}
		} else {
			track := sel.Track
			if track.S3Key != "" || track.FilePath != "" {
				out.BGMTrack = &track
				out.BGMS3Key = track.S3Key
			}
		}
	}
	return out, nil
}
