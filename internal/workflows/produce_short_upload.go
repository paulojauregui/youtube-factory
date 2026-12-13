package workflows

import (
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/notify"
	"github.com/paulojauregui/youtube-factory/internal/youtube"
	"go.temporal.io/sdk/workflow"
)

// awaitQuotaSlot parks the workflow in QuotaDeferred until the dispatcher hands
// back a slot or a reviewer finalises the run.
//
// Pre-conditions: ctx is a valid workflow context; nextWindow may be zero.
// Post-conditions: without terminal, quotaDeferredUntil is cleared and the
// returned publish time (possibly nil) is the dispatcher suggestion; with
// terminal, a reviewer signal finalised the run and waitErr is its result.
func (r *shortRunner) awaitQuotaSlot(ctx workflow.Context, nextWindow time.Time) (*time.Time, bool, error) {
	if nextWindow.IsZero() {
		nextWindow = youtube.NextDispatcherWindowPT(workflow.Now(ctx))
	}
	r.quotaDeferredUntil = &nextWindow
	r.expiresAt = nil
	if err := r.syncState(ctx, db.RunStateQuotaDeferred, false, nil, nil); err != nil {
		return nil, false, err
	}
	var scheduledPublishAt *time.Time
	var terminal bool
	var waitErr error
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(workflow.GetSignalChannel(ctx, SignalDispatchQuotaSlot), func(c workflow.ReceiveChannel, _ bool) {
		var sig DispatchQuotaSlotSignalPayload
		c.Receive(ctx, &sig)
		r.quotaDeferredUntil = nil
		scheduledPublishAt = sig.ScheduledPublishAt
	})
	sel.AddReceive(workflow.GetSignalChannel(ctx, SignalMarkManuallyUploaded), func(c workflow.ReceiveChannel, _ bool) {
		var sig MarkManuallyUploadedSignalPayload
		c.Receive(ctx, &sig)
		terminal = true
		waitErr = r.completeManualUpload(ctx, sig)
	})
	sel.AddReceive(workflow.GetSignalChannel(ctx, SignalRejectShort), func(c workflow.ReceiveChannel, _ bool) {
		var sig RejectShortSignalPayload
		c.Receive(ctx, &sig)
		terminal = true
		waitErr = r.completeRejection(ctx, notify.GateFinal, sig)
	})
	sel.Select(ctx)
	return scheduledPublishAt, terminal, waitErr
}

// awaitOAuthRestore records the OAuth-expired error detail and blocks until the
// channel credentials are restored or a reviewer finalises the run.
//
// Pre-conditions: ctx is a valid workflow context; r.state is the current state.
// Post-conditions: when terminal is true a reviewer signal finalised the run and
// waitErr is its result; a nil waitErr with terminal false means credentials were
// restored and the upload may be retried.
func (r *shortRunner) awaitOAuthRestore(ctx workflow.Context) (bool, error) {
	errMsg := ErrTypeOAuthExpired
	if err := r.syncState(ctx, r.state, false, &errMsg, nil); err != nil {
		return false, err
	}
	var terminal bool
	var waitErr error
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(workflow.GetSignalChannel(ctx, SignalOAuthRestored), func(c workflow.ReceiveChannel, _ bool) {
		var sig OAuthRestoredSignalPayload
		c.Receive(ctx, &sig)
	})
	sel.AddReceive(workflow.GetSignalChannel(ctx, SignalMarkManuallyUploaded), func(c workflow.ReceiveChannel, _ bool) {
		var sig MarkManuallyUploadedSignalPayload
		c.Receive(ctx, &sig)
		terminal = true
		waitErr = r.completeManualUpload(ctx, sig)
	})
	sel.AddReceive(workflow.GetSignalChannel(ctx, SignalRejectShort), func(c workflow.ReceiveChannel, _ bool) {
		var sig RejectShortSignalPayload
		c.Receive(ctx, &sig)
		terminal = true
		waitErr = r.completeRejection(ctx, notify.GateFinal, sig)
	})
	sel.Select(ctx)
	return terminal, waitErr
}

// runUploadDispatch checks quota, waits for a dispatcher slot when required and
// uploads the rendered short; quota and OAuth failures re-enter the loop rather
// than failing the workflow.
//
// Pre-conditions: ctx is a valid workflow context; cpuActs is initialised;
// r.finalKey is set and r.script/r.topic carry the publishing metadata.
// Post-conditions: on success r.ytVideoID is set and the run is Published; any
// other error aborts the workflow with the activity or state error.
func (r *shortRunner) runUploadDispatch(ctx workflow.Context) error {
	var scheduledPublishAt *time.Time
	for {
		var qOut CheckQuotaOutput
		if err := workflow.ExecuteActivity(r.cpuCtx(ctx, 30*time.Second, 0, 3), cpuActs.CheckQuotaActivity, CheckQuotaInput{WithThumbnail: r.thumbnailKey != ""}).Get(ctx, &qOut); err != nil {
			return err
		}
		if !qOut.Allowed {
			pubAt, terminal, err := r.awaitQuotaSlot(ctx, qOut.Status.NextDispatcherWindowPT)
			if err != nil || terminal {
				return err
			}
			scheduledPublishAt = pubAt
			continue
		}
		if r.in.DryRunUpload {
			r.ytVideoID = "dry-run-" + r.wfID
			return r.syncState(ctx, db.RunStatePublished, false, nil, nil)
		}
		if err := r.syncState(ctx, db.RunStateUploading, false, nil, nil); err != nil {
			return err
		}
		privacy := strings.TrimSpace(r.in.PrivacyStatus)
		if privacy == "" {
			privacy = youtube.PrivacyPublic
		}
		title := r.script.Title
		if title == "" {
			title = r.topic.Title
		}
		var upOut UploadYouTubeOutput
		upIn := UploadYouTubeInput{
			WorkflowID:             r.wfID,
			ChannelID:              r.in.ChannelID,
			Title:                  title,
			Description:            r.script.Description,
			Tags:                   r.script.Tags,
			FinalS3Key:             r.finalKey,
			ThumbnailS3Key:         r.thumbnailKey,
			PrivacyStatus:          privacy,
			PublishAt:              scheduledPublishAt,
			ContainsSyntheticMedia: true,
		}
		err := workflow.ExecuteActivity(r.cpuCtx(ctx, 10*time.Minute, 30*time.Second, 3, ErrTypeQuotaExceeded, ErrTypeOAuthExpired, ErrTypeInvalidInput), cpuActs.UploadYouTubeActivity, upIn).Get(ctx, &upOut)
		if err == nil {
			r.ytVideoID = upOut.Result.VideoID
			return r.syncState(ctx, db.RunStatePublished, false, nil, nil)
		}
		if isAppErrType(err, ErrTypeQuotaExceeded) {
			pubAt, terminal, waitErr := r.awaitQuotaSlot(ctx, youtube.NextDispatcherWindowPT(workflow.Now(ctx)))
			if waitErr != nil || terminal {
				return waitErr
			}
			scheduledPublishAt = pubAt
			continue
		}
		if isAppErrType(err, ErrTypeOAuthExpired) {
			terminal, waitErr := r.awaitOAuthRestore(ctx)
			if waitErr != nil || terminal {
				return waitErr
			}
			continue
		}
		return err
	}
}
