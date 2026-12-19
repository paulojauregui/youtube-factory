// CPU-side Temporal review notification, quota check and YouTube publishing
// activities for the YouTube Shorts factory pipeline.
//
// Pre-conditions: CPUActivities instances must be constructed via
// NewCPUActivities; individual activities validate their required collaborators
// before delivering cards, consulting quota ledgers or streaming uploads.
// Post-conditions: upload scratch workspaces are always removed on exit; quota
// exhaustion and OAuth expiry are classified as non-retryable
// temporal.ApplicationError values carrying ErrTypeQuotaExceeded and
// ErrTypeOAuthExpired without ever leaking bot tokens or OAuth secrets.
package workflows

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"go.temporal.io/sdk/temporal"
)

// NotifyReviewInput is the reviewer card request for one gate.
//
// Pre-conditions: WorkflowID, ChannelSlug and Title must be non-empty, Gate must be
// notify.GateScript or notify.GateFinal, GateVersion must be non-negative, and
// ContactSheetS3Key must reference a stored PNG when non-empty.
// Post-conditions: the payload carries presentation metadata only and never
// credentials such as bot tokens.
type NotifyReviewInput struct {
	WorkflowID        string      `json:"workflow_id"`
	ChannelSlug       string      `json:"channel_slug"`
	Title             string      `json:"title"`
	Gate              notify.Gate `json:"gate"`
	GateVersion       int         `json:"gate_version"`
	RenderProvenance  string      `json:"render_provenance,omitempty"`
	DegradedReason    string      `json:"degraded_reason,omitempty"`
	ExpiresAt         time.Time   `json:"expires_at,omitempty"`
	IsExpiryWarning   bool        `json:"is_expiry_warning,omitempty"`
	ContactSheetS3Key string      `json:"contact_sheet_s3_key,omitempty"`
}

// NotifyReviewOutput carries the delivered reviewer message.
//
// Pre-conditions: the activity only returns this value after the notifier accepted
// the delivery.
// Post-conditions: MessageID, ChatID and DeepLink identify the delivered card so the
// dashboard can link straight back to the awaiting run.
type NotifyReviewOutput struct {
	MessageID int64  `json:"message_id"`
	ChatID    string `json:"chat_id,omitempty"`
	DeepLink  string `json:"deep_link,omitempty"`
}

// NotifyReviewActivity delivers a review card for the awaiting gate, attaching the
// contact sheet from S3 when one exists.
//
// Pre-conditions: a.notifier must be configured, and a.store must be configured
// whenever in.ContactSheetS3Key is non-empty; in.WorkflowID, in.ChannelSlug and
// in.Title must be non-empty; in.Gate must be a declared notify.Gate value and
// in.GateVersion must be non-negative.
// Post-conditions: exactly one card is delivered per call, taken from
// Notifier.SendReviewCardFromS3 when a contact sheet key was supplied and from
// Notifier.SendReviewCard otherwise; the returned identifiers describe the
// delivered message; unusable input yields ErrInvalidInput, a missing collaborator
// yields ErrInvalidConfig, and transport failures are returned raw as retryable
// errors that never echo bot tokens.
func (a *CPUActivities) NotifyReviewActivity(ctx context.Context, in NotifyReviewInput) (NotifyReviewOutput, error) {
	if err := requireDependency(a.notifier, "CPUActivitiesConfig.Notifier"); err != nil {
		return NotifyReviewOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.WorkflowID is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.ChannelSlug) == "" {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.ChannelSlug is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Title) == "" {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.Title is required", ErrInvalidInput)
	}
	if in.Gate != notify.GateScript && in.Gate != notify.GateFinal {
		return NotifyReviewOutput{}, fmt.Errorf("%w: notify gate %q is unsupported", ErrInvalidInput, in.Gate)
	}
	if in.GateVersion < 0 {
		return NotifyReviewOutput{}, fmt.Errorf("%w: NotifyReviewInput.GateVersion must not be negative", ErrInvalidInput)
	}
	card := notify.ReviewCard{
		WorkflowID:       in.WorkflowID,
		ChannelSlug:      in.ChannelSlug,
		Title:            in.Title,
		Gate:             in.Gate,
		GateVersion:      in.GateVersion,
		RenderProvenance: in.RenderProvenance,
		DegradedReason:   in.DegradedReason,
		ExpiresAt:        in.ExpiresAt,
		IsExpiryWarning:  in.IsExpiryWarning,
	}
	var (
		sent notify.SentMessage
		err  error
	)
	if strings.TrimSpace(in.ContactSheetS3Key) != "" {
		if err = requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
			return NotifyReviewOutput{}, err
		}
		sent, err = a.notifier.SendReviewCardFromS3(ctx, a.store, card, in.ContactSheetS3Key)
	} else {
		sent, err = a.notifier.SendReviewCard(ctx, card)
	}
	if err != nil {
		return NotifyReviewOutput{}, fmt.Errorf("workflows: notify review card for %q gate %s: %w", in.WorkflowID, in.Gate, err)
	}
	return NotifyReviewOutput{MessageID: sent.MessageID, ChatID: sent.ChatID, DeepLink: sent.DeepLink}, nil
}

// CheckQuotaInput is the pre-upload budget question.
//
// Pre-conditions: WithThumbnail must reflect whether the pending upload also posts a
// thumbnail so the reserved cost matches reality.
// Post-conditions: the payload carries a single flag and never credentials.
type CheckQuotaInput struct {
	WithThumbnail bool `json:"with_thumbnail,omitempty"`
}

// CheckQuotaOutput reports the admission decision and the ledger snapshot.
//
// Pre-conditions: the activity only returns this value after a successful quota
// consultation.
// Post-conditions: Allowed is true only when the pending upload fits the remaining
// daily budget, and Status carries the PT-aligned ledger used by the workflow to
// compute its deferral deadline.
type CheckQuotaOutput struct {
	Allowed bool                `json:"allowed"`
	Status  youtube.QuotaStatus `json:"status"`
}

// CheckQuotaActivity consults the YouTube daily upload budget before dispatch.
//
// Pre-conditions: a.quota must be configured and its ledger table reachable.
// Post-conditions: returns Allowed together with the current youtube.QuotaStatus
// without reserving or consuming any units; ErrInvalidConfig is returned when the
// quota guard is missing and ledger or API failures are returned raw as retryable
// errors.
func (a *CPUActivities) CheckQuotaActivity(ctx context.Context, in CheckQuotaInput) (CheckQuotaOutput, error) {
	if err := requireDependency(a.quota, "CPUActivitiesConfig.Quota"); err != nil {
		return CheckQuotaOutput{}, err
	}
	allowed, status, err := a.quota.CanUpload(ctx, in.WithThumbnail)
	if err != nil {
		return CheckQuotaOutput{}, fmt.Errorf("workflows: check upload quota: %w", err)
	}
	return CheckQuotaOutput{Allowed: allowed, Status: status}, nil
}

// UploadYouTubeInput is the publish request for the finished short.
//
// Pre-conditions: WorkflowID, FinalS3Key and PrivacyStatus must be non-empty;
// PrivacyStatus must be one of the declared youtube.Privacy* values; Title must be
// non-empty; ChannelID must be positive; ThumbnailS3Key may be empty to skip the
// thumbnail; PublishAt may be nil for an immediate publish.
// Post-conditions: the payload carries metadata plus object keys only, never OAuth
// tokens, so the workflow history stays safe to read.
type UploadYouTubeInput struct {
	WorkflowID             string     `json:"workflow_id"`
	ChannelID              int64      `json:"channel_id"`
	Title                  string     `json:"title"`
	Description            string     `json:"description,omitempty"`
	Tags                   []string   `json:"tags,omitempty"`
	FinalS3Key             string     `json:"final_s3_key"`
	ThumbnailS3Key         string     `json:"thumbnail_s3_key,omitempty"`
	PrivacyStatus          string     `json:"privacy_status"`
	PublishAt              *time.Time `json:"publish_at,omitempty"`
	ContainsSyntheticMedia bool       `json:"contains_synthetic_media,omitempty"`
}

// UploadYouTubeOutput carries the published video metadata.
//
// Pre-conditions: the activity only returns this value after the upload completed
// successfully.
// Post-conditions: Result reports the published VideoID, the bytes actually sent and
// the quota units consumed, and never carries credentials.
type UploadYouTubeOutput struct {
	Result youtube.UploadResult `json:"result"`
}

// UploadYouTubeActivity streams the final short (and optionally its thumbnail) to
// YouTube, heartbeating upload progress and classifying permanent failures.
//
// Pre-conditions: a.uploader and a.store must be configured; in.WorkflowID,
// in.ChannelID, in.Title, in.FinalS3Key and a valid in.PrivacyStatus must be
// supplied; in.FinalS3Key must reference a stored MP4 object.
// Post-conditions: the final video is materialised in a scratch file so it satisfies
// io.ReadSeeker together with an exact VideoSize, the scratch directory is always
// removed, and progress is forwarded to activity.RecordHeartbeat (outside an
// activity context those heartbeats are silently dropped); on success the published
// youtube.UploadResult is returned; an upstream quota rejection reconciles the
// ledger through Quota.RecordExternalQuotaExhaustion when available and is reported
// as a non-retryable temporal.ApplicationError carrying ErrTypeQuotaExceeded; an
// OAuth failure marks the channel expired through Repo.RecordChannelOAuthError when
// available and is reported as a non-retryable error carrying ErrTypeOAuthExpired;
// every other failure is returned raw so Temporal retries it.
func (a *CPUActivities) UploadYouTubeActivity(ctx context.Context, in UploadYouTubeInput) (UploadYouTubeOutput, error) {
	if err := requireDependency(a.uploader, "CPUActivitiesConfig.Uploader"); err != nil {
		return UploadYouTubeOutput{}, err
	}
	if err := requireDependency(a.store, "CPUActivitiesConfig.Store"); err != nil {
		return UploadYouTubeOutput{}, err
	}
	if strings.TrimSpace(in.WorkflowID) == "" {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.WorkflowID is required", ErrInvalidInput)
	}
	if in.ChannelID <= 0 {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.ChannelID must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(in.Title) == "" {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.Title is required", ErrInvalidInput)
	}
	if strings.TrimSpace(in.FinalS3Key) == "" {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: UploadYouTubeInput.FinalS3Key is required", ErrInvalidInput)
	}
	switch in.PrivacyStatus {
	case youtube.PrivacyPublic, youtube.PrivacyUnlisted, youtube.PrivacyPrivate:
	default:
		return UploadYouTubeOutput{}, fmt.Errorf("%w: unsupported privacy status %q", ErrInvalidInput, in.PrivacyStatus)
	}
	dir, err := a.newWorkDir("upload")
	if err != nil {
		return UploadYouTubeOutput{}, err
	}
	defer func() {
		_ = os.RemoveAll(dir)
	}()

	videoPath := filepath.Join(dir, "final.mp4")
	size, err := a.downloadToFile(ctx, in.FinalS3Key, videoPath)
	if err != nil {
		return UploadYouTubeOutput{}, err
	}
	if size <= 0 {
		return UploadYouTubeOutput{}, fmt.Errorf("%w: final video %q is empty", ErrInvalidInput, in.FinalS3Key)
	}
	videoFile, err := os.Open(videoPath)
	if err != nil {
		return UploadYouTubeOutput{}, fmt.Errorf("workflows: open final video: %w", err)
	}
	defer func() {
		_ = videoFile.Close()
	}()

	var (
		thumbnail        io.Reader
		thumbnailType    string
		thumbnailPresent bool
	)
	if strings.TrimSpace(in.ThumbnailS3Key) != "" {
		data, _, getErr := a.store.GetObjectBytes(ctx, in.ThumbnailS3Key, false)
		if getErr != nil {
			return UploadYouTubeOutput{}, fmt.Errorf("workflows: download thumbnail %q: %w", in.ThumbnailS3Key, getErr)
		}
		thumbnail = bytes.NewReader(data)
		thumbnailType = youtube.ContentTypePNG
		thumbnailPresent = true
	}

	req := youtube.UploadRequest{
		ChannelID:               in.ChannelID,
		Title:                   in.Title,
		Description:             in.Description,
		Tags:                    in.Tags,
		CategoryID:              youtube.DefaultCategoryID,
		DefaultLanguage:         youtube.DefaultLanguage,
		PrivacyStatus:           in.PrivacyStatus,
		PublishAt:               in.PublishAt,
		SelfDeclaredMadeForKids: false,
		ContainsSyntheticMedia:  youtube.BoolPtr(in.ContainsSyntheticMedia),
		Video:                   videoFile,
		VideoSize:               size,
		VideoContentType:        youtube.ContentTypeMP4,
		Thumbnail:               thumbnail,
		ThumbnailContentType:    thumbnailType,
		OnProgress: func(uploadedBytes, totalBytes int64) {
			safeRecordHeartbeat(ctx, "youtube_upload_progress", uploadedBytes, totalBytes)
		},
	}
	safeRecordHeartbeat(ctx, "youtube_upload_started", in.FinalS3Key, size, thumbnailPresent)
	result, err := a.uploader.UploadShort(ctx, req)
	if err != nil {
		return UploadYouTubeOutput{}, a.classifyUploadError(ctx, in.ChannelID, err)
	}
	if result == nil {
		return UploadYouTubeOutput{}, fmt.Errorf("workflows: upload short %q: uploader returned no result", in.WorkflowID)
	}
	safeRecordHeartbeat(ctx, "youtube_upload_completed", result.VideoID)
	return UploadYouTubeOutput{Result: *result}, nil
}

// classifyUploadError maps uploader failures onto Temporal error semantics.
//
// Pre-conditions: err must be the error returned by YouTubeUploader.UploadShort;
// channelID must identify the channel the upload targeted.
// Post-conditions: quota rejections reconcile the local ledger through
// Quota.RecordExternalQuotaExhaustion (best effort, secondary failures ignored) and
// are returned as a non-retryable temporal.ApplicationError carrying
// ErrTypeQuotaExceeded; OAuth failures mark the channel OAuthStatusExpired through
// Repo.RecordChannelOAuthError (best effort, secondary failures ignored) and are
// returned as a non-retryable error carrying ErrTypeOAuthExpired; every other error
// is returned unchanged so the retry policy stays in charge. The returned errors
// never contain OAuth tokens or client secrets.
func (a *CPUActivities) classifyUploadError(ctx context.Context, channelID int64, err error) error {
	if errors.Is(err, youtube.ErrQuotaExceeded) || errors.Is(err, db.ErrQuotaExceeded) {
		if !isNilDependency(a.quota) {
			_, _ = a.quota.RecordExternalQuotaExhaustion(ctx)
		}
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeQuotaExceeded, err)
	}
	if errors.Is(err, youtube.ErrOAuthInvalidGrant) || errors.Is(err, youtube.ErrOAuthNotConfigured) {
		if !isNilDependency(a.repo) {
			_ = a.repo.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, oauthExpiredMessage)
		}
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeOAuthExpired, err)
	}
	return fmt.Errorf("workflows: upload short: %w", err)
}
