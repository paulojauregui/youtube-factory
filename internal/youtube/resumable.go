package youtube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// thumbnailResponseLimitBytes caps how much of an upload response body is read.
const thumbnailResponseLimitBytes int64 = 1 << 20

// SetThumbnail uploads thumbnail bytes for an existing video via a media upload.
//
// Pre-conditions: u non-nil, channelID > 0, videoID non-blank, thumbnail non-nil,
// contentType empty, "image/png" or "image/jpeg". Post-conditions: nil on 2xx;
// ErrInvalidInput/ErrThumbnailTooLarge on bad input; APIError or ErrAPIRequest otherwise.
func (u *Uploader) SetThumbnail(ctx context.Context, channelID int64, videoID string, thumbnail io.Reader, contentType string) error {
	if u == nil {
		return fmt.Errorf("%w: uploader is nil", ErrInvalidInput)
	}
	if channelID <= 0 {
		return fmt.Errorf("%w: channelID must be positive", ErrInvalidInput)
	}
	if strings.TrimSpace(videoID) == "" {
		return fmt.Errorf("%w: videoID is required", ErrInvalidInput)
	}
	if thumbnail == nil {
		return fmt.Errorf("%w: thumbnail reader is required", ErrInvalidInput)
	}

	ct := strings.TrimSpace(contentType)
	if ct == "" {
		ct = ContentTypePNG
	}
	if ct != ContentTypePNG && ct != ContentTypeJPEG {
		return fmt.Errorf("%w: unsupported thumbnail content type %q", ErrInvalidInput, ct)
	}

	thumbBytes, err := readThumbnailBounded(thumbnail)
	if err != nil {
		return err
	}

	token, err := u.ensureAccessToken(ctx, channelID, false)
	if err != nil {
		return err
	}

	return u.setThumbnailBytes(ctx, channelID, strings.TrimSpace(videoID), thumbBytes, ct, token)
}

// setThumbnailBytes POSTs pre-read thumbnail bytes to thumbnails/set with retries.
//
// Pre-conditions: u non-nil, thumbBytes non-empty, contentType valid, token issued.
// Post-conditions: nil on 200/201; ErrOAuthInvalidGrant after a failed refresh;
// ErrQuotaExceeded recorded and returned for quota failures; other APIError on non-2xx.
func (u *Uploader) setThumbnailBytes(ctx context.Context, channelID int64, videoID string, thumbBytes []byte, contentType string, token string) error {
	if u == nil {
		return fmt.Errorf("%w: uploader is nil", ErrInvalidInput)
	}
	if len(thumbBytes) == 0 {
		return fmt.Errorf("%w: thumbnail is empty", ErrInvalidInput)
	}

	endpoint := u.uploadBaseURL + "/upload/youtube/v3/thumbnails/set?uploadType=media&videoId=" + url.QueryEscape(videoID)

	refreshed401 := false
	for attempt := 0; attempt <= u.maxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(thumbBytes))
		if err != nil {
			return fmt.Errorf("%w: build thumbnails set request: %s", ErrAPIRequest, sanitizeErrorMessage(err.Error(), token, u.oauthClient.ClientSecret))
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", contentType)

		resp, err := u.httpClient.Do(req)
		if err != nil {
			msg := sanitizeErrorMessage(fmt.Sprintf("thumbnails set request to %s failed: %v", redactURL(endpoint), err), token, u.oauthClient.ClientSecret)
			if attempt < u.maxRetries {
				if sleepErr := u.waitBeforeRetry(ctx, retryBackoff(u.retryBaseDelay, attempt)); sleepErr != nil {
					return sleepErr
				}
				continue
			}
			return fmt.Errorf("%w: %s", ErrAPIRequest, msg)
		}

		body, readErr := io.ReadAll(io.LimitReader(resp.Body, thumbnailResponseLimitBytes))
		closeErr := resp.Body.Close()
		if readErr != nil {
			return fmt.Errorf("%w: read thumbnails set response: %s", ErrAPIRequest, sanitizeErrorMessage(readErr.Error(), token, u.oauthClient.ClientSecret))
		}
		if closeErr != nil {
			return fmt.Errorf("%w: close thumbnails set response: %s", ErrAPIRequest, sanitizeErrorMessage(closeErr.Error(), token, u.oauthClient.ClientSecret))
		}

		switch {
		case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
			return nil
		case resp.StatusCode == http.StatusUnauthorized:
			if !refreshed401 {
				refreshed401 = true
				refreshed, refreshErr := u.ensureAccessToken(ctx, channelID, true)
				if refreshErr != nil {
					return refreshErr
				}
				token = refreshed
				attempt-- // A forced refresh is a recovery step, not a retry budget burn.
				continue
			}
			_ = u.store.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, "youtube thumbnails.set returned HTTP 401 after token refresh")
			return &APIError{StatusCode: http.StatusUnauthorized, Message: "unauthorized after token refresh", Sentinel: ErrOAuthInvalidGrant}
		case resp.StatusCode >= 500:
			if attempt < u.maxRetries {
				if sleepErr := u.waitBeforeRetry(ctx, retryBackoff(u.retryBaseDelay, attempt)); sleepErr != nil {
					return sleepErr
				}
				continue
			}
			return classifyGoogleAPIError(resp.StatusCode, body, false, token, u.oauthClient.ClientSecret)
		default:
			apiErr := classifyGoogleAPIError(resp.StatusCode, body, false, token, u.oauthClient.ClientSecret)
			if errors.Is(apiErr, ErrQuotaExceeded) && u.quota != nil {
				_, _ = u.quota.RecordExternalQuotaExhaustion(ctx)
			}
			return apiErr
		}
	}

	return fmt.Errorf("%w: thumbnails set retries exhausted", ErrAPIRequest)
}

// waitBeforeRetry sleeps d unless the context is done first.
//
// Pre-conditions: d >= 0. Post-conditions: nil after sleeping, or the ctx error when
// cancellation interrupts the wait.
func (u *Uploader) waitBeforeRetry(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	if u.sleep != nil {
		return u.sleep(ctx, d)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// readThumbnailBounded reads a thumbnail, rejecting empty or oversized payloads.
//
// Pre-conditions: r non-nil. Post-conditions: 0 < len(b) <= MaxThumbnailBytes, or
// ErrInvalidInput for an empty payload and ErrThumbnailTooLarge beyond the limit.
func readThumbnailBounded(r io.Reader) ([]byte, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: thumbnail reader is nil", ErrInvalidInput)
	}

	b, err := io.ReadAll(io.LimitReader(r, MaxThumbnailBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read thumbnail: %w", err)
	}
	if int64(len(b)) > MaxThumbnailBytes {
		return nil, ErrThumbnailTooLarge
	}
	if len(b) == 0 {
		return nil, fmt.Errorf("%w: thumbnail is empty", ErrInvalidInput)
	}
	return b, nil
}

// retryBackoff returns exponential backoff for attempt, capped at DefaultMaxRetryDelay.
//
// Pre-conditions: base >= 0. Post-conditions: 0 <= d <= DefaultMaxRetryDelay.
func retryBackoff(base time.Duration, attempt int) time.Duration {
	if base <= 0 || attempt < 0 {
		return 0
	}
	d := base << attempt
	if d <= 0 || d > DefaultMaxRetryDelay {
		return DefaultMaxRetryDelay
	}
	return d
}

// uploadResponseLimitBytes bounds the size of JSON or error bodies read from
// the resumable upload endpoints.
const uploadResponseLimitBytes int64 = 1 << 20

// resumableContinueStatusCode is the HTTP 308 value YouTube returns while a
// resumable upload session is still accepting bytes.
const resumableContinueStatusCode = 308

// resumableInitPath is the resumable session initiation path appended to the
// configured upload base URL.
const resumableInitPath = "/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status"

// resumableUploadPayload is the videos.insert metadata envelope sent when
// creating a resumable upload session.
//
// Pre-conditions: none; the struct is built by UploadShort from validated
// inputs.
// Post-conditions: the made-for-kids and synthetic-media booleans are always
// serialized, so YouTube never falls back to its own defaults for them.
type resumableUploadPayload struct {
	Snippet struct {
		Title                string   `json:"title"`
		Description          string   `json:"description"`
		Tags                 []string `json:"tags"`
		CategoryID           string   `json:"categoryId"`
		DefaultLanguage      string   `json:"defaultLanguage"`
		DefaultAudioLanguage string   `json:"defaultAudioLanguage"`
	} `json:"snippet"`
	Status struct {
		PrivacyStatus           string `json:"privacyStatus"`
		PublishAt               string `json:"publishAt,omitempty"`
		SelfDeclaredMadeForKids bool   `json:"selfDeclaredMadeForKids"`
		ContainsSyntheticMedia  bool   `json:"containsSyntheticMedia"`
	} `json:"status"`
}

// UploadShort creates a Short via a resumable session, uploads the video in
// chunks and optionally sets the custom thumbnail.
//
// Pre-conditions: u non-nil; req.ChannelID > 0; req.Video non-nil;
// req.VideoSize > 0; req.PublishAt only set with PrivacyPrivate.
// Post-conditions: on success a fully populated result is returned with
// QuotaUnitsReserved == cost and ThumbnailApplied reflecting the set call; on
// failure before reservation no quota is burned, and a thumbnail failure still
// returns the result carrying the uploaded VideoID.
func (u *Uploader) UploadShort(ctx context.Context, req UploadRequest) (*UploadResult, error) {
	if u == nil {
		return nil, fmt.Errorf("%w: uploader is nil", ErrInvalidInput)
	}
	if req.ChannelID <= 0 || req.Video == nil || req.VideoSize <= 0 {
		return nil, fmt.Errorf("%w: channel id, video reader and positive size are required", ErrInvalidInput)
	}

	title, err := NormalizeShortsTitle(req.Title)
	if err != nil {
		return nil, err
	}
	desc := NormalizeShortsDescription(req.Description)
	tags := NormalizeShortsTags(req.Tags)

	categoryID := strings.TrimSpace(req.CategoryID)
	if categoryID == "" {
		categoryID = DefaultCategoryID
	}
	defaultLang := strings.TrimSpace(req.DefaultLanguage)
	if defaultLang == "" {
		defaultLang = DefaultLanguage
	}
	defaultAudioLang := strings.TrimSpace(req.DefaultAudioLanguage)
	if defaultAudioLang == "" {
		defaultAudioLang = DefaultLanguage
	}
	privacy := strings.TrimSpace(req.PrivacyStatus)
	if privacy == "" {
		privacy = PrivacyPrivate
	}
	if privacy != PrivacyPrivate && privacy != PrivacyUnlisted && privacy != PrivacyPublic {
		return nil, fmt.Errorf("%w: unsupported privacy status %q", ErrInvalidInput, privacy)
	}
	if req.PublishAt != nil && privacy != PrivacyPrivate {
		return nil, fmt.Errorf("%w: publishAt requires private privacy status", ErrInvalidInput)
	}
	var publishAtUTC *time.Time
	if req.PublishAt != nil {
		t := req.PublishAt.UTC()
		publishAtUTC = &t
	}
	videoCT := strings.TrimSpace(req.VideoContentType)
	if videoCT == "" {
		videoCT = ContentTypeMP4
	}
	containsSynthetic := true
	if req.ContainsSyntheticMedia != nil {
		containsSynthetic = *req.ContainsSyntheticMedia
	}

	var thumbBytes []byte
	thumbCT := ""
	if req.Thumbnail != nil {
		thumbCT = strings.TrimSpace(req.ThumbnailContentType)
		if thumbCT == "" {
			thumbCT = ContentTypePNG
		}
		if thumbCT != ContentTypePNG && thumbCT != ContentTypeJPEG {
			return nil, fmt.Errorf("%w: unsupported thumbnail content type %q", ErrInvalidInput, thumbCT)
		}
		b, readErr := readThumbnailBounded(req.Thumbnail)
		if readErr != nil {
			return nil, readErr
		}
		thumbBytes = b
	}

	withThumb := len(thumbBytes) > 0
	cost := UploadCost(withThumb)
	if u.quota != nil {
		cost = u.quota.CostForUpload(withThumb)
	}
	if u.quota != nil {
		ok, _, quotaErr := u.quota.CanConsume(ctx, cost)
		if quotaErr != nil {
			return nil, quotaErr
		}
		if !ok {
			return nil, ErrQuotaExceeded
		}
	}

	token, err := u.ensureAccessToken(ctx, req.ChannelID, false)
	if err != nil {
		return nil, err
	}

	reservedUnits := 0
	if u.quota != nil {
		if _, reserveErr := u.quota.Reserve(ctx, cost, 1); reserveErr != nil {
			return nil, reserveErr
		}
		reservedUnits = cost
	}

	var payload resumableUploadPayload
	payload.Snippet.Title = title
	payload.Snippet.Description = desc
	payload.Snippet.Tags = tags
	payload.Snippet.CategoryID = categoryID
	payload.Snippet.DefaultLanguage = defaultLang
	payload.Snippet.DefaultAudioLanguage = defaultAudioLang
	payload.Status.PrivacyStatus = privacy
	if publishAtUTC != nil {
		payload.Status.PublishAt = publishAtUTC.Format("2006-01-02T15:04:05Z")
	}
	payload.Status.SelfDeclaredMadeForKids = req.SelfDeclaredMadeForKids
	payload.Status.ContainsSyntheticMedia = containsSynthetic

	payloadBytes, marshalErr := json.Marshal(payload)
	if marshalErr != nil {
		return nil, fmt.Errorf("%w: encode upload metadata: %v", ErrInvalidInput, marshalErr)
	}

	sessionURI, initErr := u.initiateResumableUpload(ctx, req.ChannelID, &token, payloadBytes, videoCT, req.VideoSize)
	if initErr != nil {
		return nil, initErr
	}

	videoID, uploadErr := u.uploadResumableChunks(ctx, req.ChannelID, sessionURI, &token, req.Video, req.VideoSize, videoCT, req.OnProgress)
	if uploadErr != nil {
		return nil, uploadErr
	}

	result := &UploadResult{
		VideoID:                 videoID,
		ChannelID:               req.ChannelID,
		Title:                   title,
		Description:             desc,
		Tags:                    tags,
		PrivacyStatus:           privacy,
		PublishAt:               publishAtUTC,
		ContainsSyntheticMedia:  containsSynthetic,
		SelfDeclaredMadeForKids: req.SelfDeclaredMadeForKids,
		ThumbnailApplied:        false,
		BytesUploaded:           req.VideoSize,
		QuotaUnitsReserved:      reservedUnits,
	}

	if withThumb {
		if thumbErr := u.setThumbnailBytes(ctx, req.ChannelID, videoID, thumbBytes, thumbCT, token); thumbErr != nil {
			return result, thumbErr
		}
		result.ThumbnailApplied = true
	}

	return result, nil
}

// initiateResumableUpload creates the resumable upload session for a video.
//
// Pre-conditions: token holds a usable access token and may be replaced in
// place on a 401 refresh; payload is the encoded metadata JSON.
// Post-conditions: an absolute session URI is returned, or an *APIError with a
// package sentinel is returned after at most one forced token refresh and
// u.maxRetries transport/5xx backoff attempts.
func (u *Uploader) initiateResumableUpload(ctx context.Context, channelID int64, token *string, payload []byte, videoCT string, videoSize int64) (string, error) {
	endpoint := u.uploadBaseURL + resumableInitPath
	refreshed401 := false

	for attempt := 0; ; attempt++ {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return "", fmt.Errorf("%w: build resumable init request: %v", ErrInvalidInput, err)
		}
		httpReq.Header.Set("Authorization", "Bearer "+*token)
		httpReq.Header.Set("Content-Type", "application/json; charset=UTF-8")
		httpReq.Header.Set("X-Upload-Content-Type", videoCT)
		httpReq.Header.Set("X-Upload-Content-Length", strconv.FormatInt(videoSize, 10))

		resp, doErr := u.httpClient.Do(httpReq)
		if doErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			if attempt >= u.maxRetries {
				return "", fmt.Errorf("%w: resumable init transport failure: %v", ErrAPIRequest, doErr)
			}
			if waitErr := u.waitBeforeRetry(ctx, retryBackoff(u.retryBaseDelay, attempt)); waitErr != nil {
				return "", waitErr
			}
			continue
		}

		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
			loc := resp.Header.Get("Location")
			_ = resp.Body.Close()
			sessionURI, locErr := resolveLocationURL(u.uploadBaseURL, loc)
			if locErr != nil {
				return "", locErr
			}
			return sessionURI, nil
		}

		body, readErr := io.ReadAll(io.LimitReader(resp.Body, uploadResponseLimitBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return "", fmt.Errorf("%w: read resumable init response: %v", ErrAPIRequest, readErr)
		}

		switch {
		case resp.StatusCode == http.StatusUnauthorized:
			if !refreshed401 {
				refreshed401 = true
				fresh, refreshErr := u.ensureAccessToken(ctx, channelID, true)
				if refreshErr != nil {
					return "", refreshErr
				}
				*token = fresh
				continue
			}
			_ = u.store.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, "youtube videos resumable init returned HTTP 401 after token refresh")
			return "", &APIError{
				StatusCode: http.StatusUnauthorized,
				Message:    "unauthorized after token refresh",
				Sentinel:   ErrOAuthInvalidGrant,
			}
		case resp.StatusCode >= http.StatusInternalServerError:
			if attempt >= u.maxRetries {
				return "", classifyGoogleAPIError(resp.StatusCode, body, false, *token, u.oauthClient.ClientSecret)
			}
			if waitErr := u.waitBeforeRetry(ctx, retryBackoff(u.retryBaseDelay, attempt)); waitErr != nil {
				return "", waitErr
			}
		default:
			apiErr := classifyGoogleAPIError(resp.StatusCode, body, false, *token, u.oauthClient.ClientSecret)
			if errors.Is(apiErr, ErrQuotaExceeded) && u.quota != nil {
				_, _ = u.quota.RecordExternalQuotaExhaustion(ctx)
			}
			return "", apiErr
		}
	}
}

// uploadResumableChunks sends the video in Content-Range chunks until YouTube
// returns the created video id.
//
// Pre-conditions: sessionURI is an absolute resumable session URL, video is
// seekable and holds exactly videoSize bytes, token may be replaced in place on
// a 401 refresh.
// Post-conditions: the created video id is returned once YouTube answers 200
// or 201, with onProgress called using the server-confirmed offset; failures
// return an empty id plus a sentinel-bearing error.
func (u *Uploader) uploadResumableChunks(ctx context.Context, channelID int64, sessionURI string, token *string, video io.ReadSeeker, videoSize int64, videoCT string, onProgress func(int64, int64)) (string, error) {
	if _, err := video.Seek(0, io.SeekStart); err != nil {
		return "", fmt.Errorf("%w: seek video start: %v", ErrInvalidInput, err)
	}

	chunkSize := int64(u.chunkSize)
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	var offset int64
	retries := 0
	refreshed401 := false

	for offset < videoSize {
		chunkLen := min(chunkSize, videoSize-offset)
		buf := make([]byte, chunkLen)
		if _, err := io.ReadFull(video, buf); err != nil {
			return "", fmt.Errorf("%w: read video chunk: %v", ErrInvalidInput, err)
		}

		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPut, sessionURI, bytes.NewReader(buf))
		if err != nil {
			return "", fmt.Errorf("%w: build chunk request: %v", ErrInvalidInput, err)
		}
		httpReq.Header.Set("Authorization", "Bearer "+*token)
		httpReq.Header.Set("Content-Type", videoCT)
		httpReq.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+chunkLen-1, videoSize))

		resp, doErr := u.httpClient.Do(httpReq)
		if doErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			if retries >= u.maxRetries {
				return "", fmt.Errorf("%w: chunk transport failure at offset %d: %v", ErrAPIRequest, offset, doErr)
			}
			retries++
			if waitErr := u.waitBeforeRetry(ctx, retryBackoff(u.retryBaseDelay, retries-1)); waitErr != nil {
				return "", waitErr
			}
			probeOffset, probeID, done, probeErr := u.probeResumableOffset(ctx, channelID, sessionURI, token, videoSize)
			if probeErr != nil {
				return "", probeErr
			}
			if done {
				if onProgress != nil {
					onProgress(videoSize, videoSize)
				}
				return probeID, nil
			}
			offset = probeOffset
			if _, seekErr := video.Seek(offset, io.SeekStart); seekErr != nil {
				return "", seekErr
			}
			continue
		}

		switch {
		case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, uploadResponseLimitBytes))
			_ = resp.Body.Close()
			if readErr != nil {
				return "", fmt.Errorf("%w: read chunk completion response: %v", ErrAPIRequest, readErr)
			}
			id, idErr := parseUploadVideoID(body)
			if idErr != nil {
				return "", idErr
			}
			if onProgress != nil {
				onProgress(videoSize, videoSize)
			}
			return id, nil

		case resp.StatusCode == resumableContinueStatusCode:
			_ = resp.Body.Close()
			retries = 0
			next := offset + chunkLen
			if last, ok := parseRangeLastByte(resp.Header.Get("Range")); ok && last+1 > offset && last+1 <= videoSize {
				next = last + 1
			}
			offset = next
			if _, seekErr := video.Seek(offset, io.SeekStart); seekErr != nil {
				return "", seekErr
			}
			if onProgress != nil {
				onProgress(offset, videoSize)
			}

		case resp.StatusCode == http.StatusUnauthorized:
			_ = resp.Body.Close()
			if !refreshed401 {
				refreshed401 = true
				fresh, refreshErr := u.ensureAccessToken(ctx, channelID, true)
				if refreshErr != nil {
					return "", refreshErr
				}
				*token = fresh
				if _, seekErr := video.Seek(offset, io.SeekStart); seekErr != nil {
					return "", seekErr
				}
				continue
			}
			_ = u.store.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, "youtube videos resumable PUT returned HTTP 401 after token refresh")
			return "", ErrOAuthInvalidGrant

		case resp.StatusCode >= http.StatusInternalServerError:
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, uploadResponseLimitBytes))
			_ = resp.Body.Close()
			if readErr != nil {
				return "", fmt.Errorf("%w: read chunk error response: %v", ErrAPIRequest, readErr)
			}
			if retries >= u.maxRetries {
				return "", classifyGoogleAPIError(resp.StatusCode, body, true, *token, u.oauthClient.ClientSecret)
			}
			retries++
			if waitErr := u.waitBeforeRetry(ctx, retryBackoff(u.retryBaseDelay, retries-1)); waitErr != nil {
				return "", waitErr
			}
			probeOffset, probeID, done, probeErr := u.probeResumableOffset(ctx, channelID, sessionURI, token, videoSize)
			if probeErr != nil {
				return "", probeErr
			}
			if done {
				if onProgress != nil {
					onProgress(videoSize, videoSize)
				}
				return probeID, nil
			}
			offset = probeOffset
			if _, seekErr := video.Seek(offset, io.SeekStart); seekErr != nil {
				return "", seekErr
			}

		default:
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, uploadResponseLimitBytes))
			_ = resp.Body.Close()
			if readErr != nil {
				return "", fmt.Errorf("%w: read chunk error response: %v", ErrAPIRequest, readErr)
			}
			apiErr := classifyGoogleAPIError(resp.StatusCode, body, true, *token, u.oauthClient.ClientSecret)
			if errors.Is(apiErr, ErrQuotaExceeded) && u.quota != nil {
				_, _ = u.quota.RecordExternalQuotaExhaustion(ctx)
			}
			return "", apiErr
		}
	}

	return "", fmt.Errorf("%w: resumable upload finished without a video id", ErrAPIRequest)
}

// probeResumableOffset asks the upload session for its authoritative received
// offset, or for the final video id when the session is already complete.
//
// Pre-conditions: sessionURI is the active session URL and token may be
// replaced in place by a refresh performed by the caller.
// Post-conditions: done is true only with a non-empty video id; otherwise
// offset is the next byte to send (0 when the server gave no usable Range).
func (u *Uploader) probeResumableOffset(ctx context.Context, channelID int64, sessionURI string, token *string, videoSize int64) (int64, string, bool, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPut, sessionURI, bytes.NewReader(nil))
	if err != nil {
		return 0, "", false, fmt.Errorf("%w: build probe request: %v", ErrInvalidInput, err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+*token)
	httpReq.Header.Set("Content-Range", fmt.Sprintf("bytes */%d", videoSize))
	httpReq.ContentLength = 0

	resp, doErr := u.httpClient.Do(httpReq)
	if doErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, "", false, ctxErr
		}
		return 0, "", false, fmt.Errorf("%w: probe resumable offset: %v", ErrAPIRequest, doErr)
	}

	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, uploadResponseLimitBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return 0, "", false, fmt.Errorf("%w: read probe response: %v", ErrAPIRequest, readErr)
		}
		id, idErr := parseUploadVideoID(body)
		if idErr != nil {
			return 0, "", false, idErr
		}
		return videoSize, id, true, nil

	case resp.StatusCode == resumableContinueStatusCode:
		_ = resp.Body.Close()
		if last, ok := parseRangeLastByte(resp.Header.Get("Range")); ok && last+1 >= 0 && last+1 <= videoSize {
			return last + 1, "", false, nil
		}
		return 0, "", false, nil

	default:
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, uploadResponseLimitBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return 0, "", false, fmt.Errorf("%w: read probe error response: %v", ErrAPIRequest, readErr)
		}
		apiErr := classifyGoogleAPIError(resp.StatusCode, body, true, *token, u.oauthClient.ClientSecret)
		if errors.Is(apiErr, ErrQuotaExceeded) && u.quota != nil {
			_, _ = u.quota.RecordExternalQuotaExhaustion(ctx)
		}
		return 0, "", false, apiErr
	}
}

// parseUploadVideoID decodes the video id from a completion response body.
//
// Pre-conditions: body is a JSON object from a 200/201 upload response.
// Post-conditions: a non-empty id is returned, or an ErrAPIRequest-wrapped
// error when the id field is absent or blank.
func parseUploadVideoID(body []byte) (string, error) {
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("%w: decode upload response: %v", ErrAPIRequest, err)
	}
	id := strings.TrimSpace(out.ID)
	if id == "" {
		return "", fmt.Errorf("%w: upload response missing video id", ErrAPIRequest)
	}
	return id, nil
}

// parseRangeLastByte extracts the last byte index from a Range header.
//
// Pre-conditions: header has the form "bytes=0-262143"; other shapes are
// rejected rather than guessed.
// Post-conditions: ok is true only when both bounds parse as non-negative
// integers with last >= first.
func parseRangeLastByte(header string) (int64, bool) {
	trimmed := strings.TrimSpace(header)
	if len(trimmed) < len("bytes=") || !strings.EqualFold(trimmed[:len("bytes=")], "bytes=") {
		return 0, false
	}
	spec := strings.TrimSpace(trimmed[len("bytes="):])
	firstStr, lastStr, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, false
	}
	first, err := strconv.ParseInt(strings.TrimSpace(firstStr), 10, 64)
	if err != nil || first < 0 {
		return 0, false
	}
	last, err := strconv.ParseInt(strings.TrimSpace(lastStr), 10, 64)
	if err != nil || last < 0 || last < first {
		return 0, false
	}
	return last, true
}

// resolveLocationURL turns the initiation response Location header into an
// absolute session URL.
//
// Pre-conditions: base is the normalised upload base URL and loc may be empty,
// relative or absolute.
// Post-conditions: an absolute http/https URL is returned, or an
// ErrUploadSessionExpired-wrapped error when no usable URL can be derived.
func resolveLocationURL(base string, loc string) (string, error) {
	trimmed := strings.TrimSpace(loc)
	if trimmed == "" {
		return "", fmt.Errorf("%w: upload session Location header is missing", ErrUploadSessionExpired)
	}
	baseURL, err := url.Parse(strings.TrimSpace(base))
	if err != nil || baseURL.Scheme == "" || baseURL.Host == "" {
		return "", fmt.Errorf("%w: invalid upload base URL", ErrInvalidInput)
	}
	locURL, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: invalid upload session Location %q", ErrUploadSessionExpired, redactURL(trimmed))
	}
	resolved := baseURL.ResolveReference(locURL)
	if resolved.Scheme != "http" && resolved.Scheme != "https" {
		return "", fmt.Errorf("%w: unsupported upload session scheme %q", ErrUploadSessionExpired, resolved.Scheme)
	}
	return resolved.String(), nil
}
