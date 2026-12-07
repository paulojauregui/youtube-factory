package youtube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// maxOAuthResponseBytes bounds the size of any token-endpoint or API response
// body that this package reads into memory.
const maxOAuthResponseBytes int64 = 1 << 20

// maxSanitizedMessageBytes caps how much of an upstream error message is
// retained after sanitization.
const maxSanitizedMessageBytes = 256

// oauthTokenPayload models the JSON body returned by the OAuth token endpoint.
type oauthTokenPayload struct {
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int64  `json:"expires_in"`
	RefreshToken     string `json:"refresh_token"`
	Scope            string `json:"scope"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

// googleAPIErrorDetail models the structured "error" object of a Google APIs
// error response.
type googleAPIErrorDetail struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Errors  []struct {
		Domain  string `json:"domain"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	} `json:"errors"`
}

// googleAPIErrorEnvelope models both the structured Google APIs error shape and
// the flat OAuth error shape ({"error":"...","error_description":"..."}) that
// token-style endpoints emit. The "error" member is polymorphic, so it is kept
// as raw JSON and decoded on demand.
type googleAPIErrorEnvelope struct {
	Error            json.RawMessage `json:"error"`
	ErrorDescription string          `json:"error_description"`
}

// channelLock returns the per-channel mutex used to serialize token refreshes
// and probes for a single channel.
//
// Pre-conditions: u is non-nil.
// Post-conditions: the returned mutex is owned exclusively by channelID and is
// stable for the lifetime of the Uploader.
func (u *Uploader) channelLock(channelID int64) *sync.Mutex {
	u.locksMu.Lock()
	defer u.locksMu.Unlock()

	if u.chanLocks == nil {
		u.chanLocks = make(map[int64]*sync.Mutex)
	}
	if mu, ok := u.chanLocks[channelID]; ok {
		return mu
	}
	mu := &sync.Mutex{}
	u.chanLocks[channelID] = mu
	return mu
}

// AccessToken returns a currently valid OAuth access token for channelID,
// refreshing it when it is missing or nearing expiry.
//
// Pre-conditions: u is non-nil, channelID > 0, ctx is non-nil.
// Post-conditions: on success a non-empty bearer token is returned; on failure
// a sentinel-wrapped error (ErrInvalidInput, ErrOAuthNotConfigured,
// ErrOAuthInvalidGrant or ErrAPIRequest) is returned.
func (u *Uploader) AccessToken(ctx context.Context, channelID int64) (string, error) {
	if u == nil {
		return "", fmt.Errorf("%w: nil uploader", ErrInvalidInput)
	}
	if channelID <= 0 {
		return "", fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}
	return u.ensureAccessToken(ctx, channelID, false)
}

// ensureAccessToken loads, and when needed refreshes, the stored OAuth token
// for channelID. A per-channel mutex guarantees a single in-flight refresh.
//
// Pre-conditions: channelID > 0, ctx is non-nil, u.store and u.oauthClient are
// configured, force requests a refresh even for an unexpired token.
// Post-conditions: a non-empty access token is returned and, when refreshed,
// the persisted token row and expiry reflect the newly issued token. Invalid
// grants are persisted as expired; failures carry a package sentinel.
func (u *Uploader) ensureAccessToken(ctx context.Context, channelID int64, force bool) (string, error) {
	mu := u.channelLock(channelID)
	mu.Lock()
	defer mu.Unlock()

	row, err := u.store.GetChannelOAuthToken(ctx, channelID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return "", fmt.Errorf("%w: channel %d", ErrOAuthNotConfigured, channelID)
		}
		return "", fmt.Errorf("youtube: load oauth token for channel %d: %w", channelID, err)
	}

	tok, err := DecodeOAuthToken(row.TokenJSON)
	if err != nil {
		return "", fmt.Errorf("%w: channel %d token undecodable: %v", ErrOAuthInvalidGrant, channelID, err)
	}

	if !force && tok.AccessToken != "" && (tok.Expiry.IsZero() || u.clock().Add(u.tokenRefreshSkew).Before(tok.Expiry)) {
		return tok.AccessToken, nil
	}

	if strings.TrimSpace(tok.RefreshToken) == "" {
		reason := "oauth refresh failed: missing refresh token"
		_ = u.store.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, reason)
		return "", fmt.Errorf("%w: channel %d missing refresh token", ErrOAuthInvalidGrant, channelID)
	}

	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("client_id", u.oauthClient.ClientID)
	form.Set("client_secret", u.oauthClient.ClientSecret)
	form.Set("refresh_token", tok.RefreshToken)

	endpoint := redactURL(u.oauthClient.TokenURI)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.oauthClient.TokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("%w: build token request to %s: %s", ErrAPIRequest, endpoint, sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret, tok.RefreshToken, tok.AccessToken))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := u.httpClient.Do(req)
	if err != nil {
		safe := sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret, tok.RefreshToken, tok.AccessToken)
		return "", fmt.Errorf("%w: token request to %s failed: %s", ErrAPIRequest, endpoint, safe)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxOAuthResponseBytes))
		_ = resp.Body.Close()
	}()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthResponseBytes))
	if err != nil {
		safe := sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret, tok.RefreshToken, tok.AccessToken)
		return "", fmt.Errorf("%w: read token response from %s: %s", ErrAPIRequest, endpoint, safe)
	}

	var payload oauthTokenPayload
	if len(strings.TrimSpace(string(body))) > 0 {
		if err := json.Unmarshal(body, &payload); err != nil {
			safe := sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret, tok.RefreshToken, tok.AccessToken)
			return "", fmt.Errorf("%w: decode token response from %s: %s", ErrAPIRequest, endpoint, safe)
		}
	}

	if resp.StatusCode >= http.StatusBadRequest || payload.Error != "" {
		classErr := classifyOAuthTokenError(resp.StatusCode, payload.Error, payload.ErrorDescription, u.oauthClient.ClientSecret, tok.RefreshToken, tok.AccessToken)
		if errors.Is(classErr, ErrOAuthInvalidGrant) {
			reason := sanitizeErrorMessage(classErr.Error(), u.oauthClient.ClientSecret, tok.RefreshToken, tok.AccessToken)
			_ = u.store.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, reason)
		}
		return "", classErr
	}

	if strings.TrimSpace(payload.AccessToken) == "" {
		return "", fmt.Errorf("%w: channel %d token response missing access token", ErrAPIRequest, channelID)
	}

	tok.AccessToken = payload.AccessToken
	if tokenType := strings.TrimSpace(payload.TokenType); tokenType != "" {
		tok.TokenType = tokenType
	} else {
		tok.TokenType = "Bearer"
	}
	if payload.ExpiresIn > 0 {
		tok.Expiry = u.clock().UTC().Add(time.Duration(payload.ExpiresIn) * time.Second)
	}
	if scope := strings.TrimSpace(payload.Scope); scope != "" {
		tok.Scope = scope
	}
	if strings.TrimSpace(payload.RefreshToken) != "" {
		tok.RefreshToken = payload.RefreshToken
	}

	encoded, err := EncodeOAuthToken(tok)
	if err != nil {
		return "", fmt.Errorf("youtube: encode oauth token for channel %d: %w", channelID, err)
	}

	var expiryPtr *time.Time
	if !tok.Expiry.IsZero() {
		expiry := tok.Expiry
		expiryPtr = &expiry
	}
	if err := u.store.UpsertChannelOAuthToken(ctx, channelID, encoded, expiryPtr); err != nil {
		return "", fmt.Errorf("youtube: persist oauth token for channel %d: %w", channelID, err)
	}

	return tok.AccessToken, nil
}

// classifyOAuthTokenError maps a token-endpoint failure onto a package
// sentinel; invalid-grant class failures become ErrOAuthInvalidGrant.
//
// Pre-conditions: statusCode is the HTTP status of the token response, oauthErr
// and desc are the raw (possibly empty) error fields, secrets are values that
// must never appear in the returned message.
// Post-conditions: an *APIError with a sanitized Message and a non-nil Sentinel
// is returned.
func classifyOAuthTokenError(statusCode int, oauthErr, desc string, secrets ...string) error {
	safeDesc := sanitizeErrorMessage(desc, secrets...)

	switch strings.ToLower(strings.TrimSpace(oauthErr)) {
	case "invalid_grant", "invalid_client", "unauthorized_client":
		return &APIError{
			StatusCode: statusCode,
			OAuthError: oauthErr,
			Message:    safeDesc,
			Sentinel:   ErrOAuthInvalidGrant,
		}
	}

	if statusCode == http.StatusBadRequest || statusCode == http.StatusUnauthorized {
		if strings.Contains(strings.ToLower(safeDesc), "invalid_grant") {
			return &APIError{
				StatusCode: statusCode,
				OAuthError: oauthErr,
				Message:    safeDesc,
				Sentinel:   ErrOAuthInvalidGrant,
			}
		}
	}

	return &APIError{
		StatusCode: statusCode,
		OAuthError: oauthErr,
		Message:    safeDesc,
		Sentinel:   ErrAPIRequest,
	}
}

// quotaExceededReasons enumerates the Google API error reasons that indicate
// quota exhaustion rather than a permission problem.
var quotaExceededReasons = map[string]struct{}{
	"quotaExceeded":           {},
	"dailyLimitExceeded":      {},
	"dailyLimitExceededUnreg": {},
	"userRateLimitExceeded":   {},
	"rateLimitExceeded":       {},
}

// classifyGoogleAPIError maps a Google API error response onto a package
// sentinel, preserving the reported code, reason, domain and message.
//
// Pre-conditions: statusCode is the HTTP status, body is the raw (possibly
// empty or non-JSON) response body, sessionPUT reports whether the failed call
// was an upload-session PUT, secrets are values to strip from the message.
// Post-conditions: an *APIError with a sanitized Message and a non-nil Sentinel
// from this package's sentinel set is returned.
func classifyGoogleAPIError(statusCode int, body []byte, sessionPUT bool, secrets ...string) error {
	var env googleAPIErrorEnvelope
	_ = json.Unmarshal(body, &env)

	var (
		detail    googleAPIErrorDetail
		flatError string
	)
	if len(env.Error) > 0 {
		if err := json.Unmarshal(env.Error, &detail); err != nil {
			var s string
			if errStr := json.Unmarshal(env.Error, &s); errStr == nil {
				flatError = s
			}
		}
	}

	var reason, domain string
	message := detail.Message
	if len(detail.Errors) > 0 {
		reason = detail.Errors[0].Reason
		domain = detail.Errors[0].Domain
		if message == "" {
			message = detail.Errors[0].Message
		}
	}
	if message == "" {
		message = flatError
	}
	if message == "" {
		message = env.ErrorDescription
	}
	if message == "" {
		message = http.StatusText(statusCode)
	}

	safeMessage := sanitizeErrorMessage(message, secrets...)

	if statusCode == http.StatusForbidden {
		_, isQuota := quotaExceededReasons[reason]
		if isQuota || strings.Contains(string(body), "quotaExceeded") {
			return &APIError{
				StatusCode: statusCode,
				Reason:     reason,
				Domain:     domain,
				Message:    safeMessage,
				Sentinel:   ErrQuotaExceeded,
			}
		}
		return &APIError{
			StatusCode: statusCode,
			Reason:     reason,
			Domain:     domain,
			Message:    safeMessage,
			Sentinel:   ErrForbidden,
		}
	}

	if (statusCode == http.StatusBadRequest || statusCode == http.StatusUnauthorized) &&
		strings.ToLower(strings.TrimSpace(flatError)) == "invalid_grant" {
		return &APIError{
			StatusCode: statusCode,
			Reason:     reason,
			Domain:     domain,
			OAuthError: flatError,
			Message:    safeMessage,
			Sentinel:   ErrOAuthInvalidGrant,
		}
	}

	if sessionPUT && (statusCode == http.StatusNotFound || statusCode == http.StatusGone) {
		return &APIError{
			StatusCode: statusCode,
			Reason:     reason,
			Domain:     domain,
			Message:    safeMessage,
			Sentinel:   ErrUploadSessionExpired,
		}
	}

	return &APIError{
		StatusCode: statusCode,
		Reason:     reason,
		Domain:     domain,
		Message:    safeMessage,
		Sentinel:   ErrAPIRequest,
	}
}

// sanitizeErrorMessage removes secret material from msg and normalizes it for
// logging or persistence.
//
// Pre-conditions: msg may contain arbitrary upstream text, secrets may contain
// empty strings which are ignored.
// Post-conditions: the result contains no occurrence of any non-empty secret,
// no newlines or runs of whitespace, and is at most maxSanitizedMessageBytes
// bytes long.
func sanitizeErrorMessage(msg string, secrets ...string) string {
	out := msg
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		out = strings.ReplaceAll(out, secret, "[REDACTED]")
	}

	out = strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ", "\t", " ").Replace(out)
	out = strings.Join(strings.Fields(out), " ")
	out = strings.TrimSpace(out)

	if len(out) > maxSanitizedMessageBytes {
		out = out[:maxSanitizedMessageBytes]
	}
	return out
}

// redactURL returns a copy of raw with credentials, query and fragment
// stripped, for safe inclusion in logs and error messages.
//
// Pre-conditions: raw is a URL string, possibly malformed or empty.
// Post-conditions: the returned string never contains user info, query or
// fragment; unparseable input is replaced by a generic placeholder.
func redactURL(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return raw
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "[REDACTED_URL]"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String()
}

// channelsListResponse models the subset of channels.list used by the probe.
type channelsListResponse struct {
	Items []struct {
		ID      string `json:"id"`
		Snippet struct {
			Title string `json:"title"`
		} `json:"snippet"`
	} `json:"items"`
}

// VerifyChannel confirms the channel's credentials by calling channels.list
// with mine=true and returning the identified YouTube channel.
//
// Pre-conditions: u is non-nil, channelID > 0, ctx is non-nil, and the channel
// has a stored OAuth token.
// Post-conditions: on success a non-nil ChannelVerification with a non-empty
// YTChannelID and UTC VerifiedAt is returned; quota is reserved before the call
// and failures carry a package sentinel.
func (u *Uploader) VerifyChannel(ctx context.Context, channelID int64) (*ChannelVerification, error) {
	if u == nil {
		return nil, fmt.Errorf("%w: nil uploader", ErrInvalidInput)
	}
	if channelID <= 0 {
		return nil, fmt.Errorf("%w: channel id must be positive", ErrInvalidInput)
	}

	if u.quota != nil {
		ok, _, err := u.quota.CanConsume(ctx, ChannelProbeQuotaCost)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrQuotaExceeded
		}
	}

	token, err := u.ensureAccessToken(ctx, channelID, false)
	if err != nil {
		return nil, err
	}

	if u.quota != nil {
		if _, err := u.quota.Reserve(ctx, ChannelProbeQuotaCost, 0); err != nil {
			return nil, err
		}
	}

	probe := func(bearer string) (*http.Response, []byte, error) {
		endpoint := u.apiBaseURL + "/youtube/v3/channels?part=id,snippet&mine=true"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: build channels probe request to %s: %s", ErrAPIRequest, redactURL(endpoint), sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret))
		}
		req.Header.Set("Authorization", "Bearer "+bearer)
		req.Header.Set("Accept", "application/json")

		resp, err := u.httpClient.Do(req)
		if err != nil {
			safe := sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret, bearer)
			return nil, nil, fmt.Errorf("%w: channels probe request to %s failed: %s", ErrAPIRequest, redactURL(endpoint), safe)
		}
		defer func() { _ = resp.Body.Close() }()

		body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthResponseBytes))
		if err != nil {
			safe := sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret, bearer)
			return nil, nil, fmt.Errorf("%w: read channels probe response: %s", ErrAPIRequest, safe)
		}
		return resp, body, nil
	}

	resp, body, err := probe(token)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusUnauthorized {
		refreshed, refreshErr := u.ensureAccessToken(ctx, channelID, true)
		if refreshErr != nil {
			return nil, refreshErr
		}
		resp, body, err = probe(refreshed)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusUnauthorized {
			_ = u.store.RecordChannelOAuthError(ctx, channelID, db.OAuthStatusExpired, "youtube channels probe returned HTTP 401 after token refresh")
			return nil, &APIError{
				StatusCode: http.StatusUnauthorized,
				Message:    "unauthorized after token refresh",
				Sentinel:   ErrOAuthInvalidGrant,
			}
		}
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		apiErr := classifyGoogleAPIError(resp.StatusCode, body, false, u.oauthClient.ClientSecret)
		if errors.Is(apiErr, ErrQuotaExceeded) && u.quota != nil {
			_, _ = u.quota.RecordExternalQuotaExhaustion(ctx)
		}
		return nil, apiErr
	}

	var parsed channelsListResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("%w: decode channels probe response: %s", ErrAPIRequest, sanitizeErrorMessage(err.Error(), u.oauthClient.ClientSecret))
	}
	if len(parsed.Items) == 0 {
		return nil, fmt.Errorf("%w: channel %d owns no youtube channel", ErrAPIRequest, channelID)
	}
	if strings.TrimSpace(parsed.Items[0].ID) == "" {
		return nil, fmt.Errorf("%w: channel %d probe returned empty channel id", ErrAPIRequest, channelID)
	}

	return &ChannelVerification{
		ChannelID:   channelID,
		YTChannelID: parsed.Items[0].ID,
		Title:       parsed.Items[0].Snippet.Title,
		VerifiedAt:  u.clock().UTC(),
	}, nil
}
