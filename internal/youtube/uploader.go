// Package youtube implements YouTube Data API v3 upload orchestration for
// Shorts: resumable uploads, chunked transport, OAuth token refresh, quota
// accounting and channel verification caching.
package youtube

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/db"
)

// Transport, retry and content policy constants for the uploader.
//
// Pre-conditions: none; these are immutable package level literals.
// Post-conditions: consumers must treat these values as read-only defaults and
// override them through UploaderConfig rather than mutating them.
const (
	// DefaultUploadBaseURL is the Google APIs upload host used for resumable
	// uploads (the /upload/apis/... path is appended by the uploader).
	DefaultUploadBaseURL = "https://www.googleapis.com"
	// DefaultAPIBaseURL is the Google APIs host used for JSON read/write calls
	// such as thumbnails.set and videos.list.
	DefaultAPIBaseURL = "https://www.googleapis.com"
	// DefaultOAuthTokenURI is the Google OAuth 2.0 token endpoint used when a
	// client configuration does not declare token_uri.
	DefaultOAuthTokenURI = "https://oauth2.googleapis.com/token"
	// ResumableChunkGranularity is the required multiple for chunk sizes per
	// the resumable upload protocol (256 KiB).
	ResumableChunkGranularity = 256 * 1024
	// DefaultChunkSize is the preferred upload chunk size (4 MiB), a multiple
	// of ResumableChunkGranularity that balances round trips and buffering.
	DefaultChunkSize = 4 * 1024 * 1024
	// DefaultTokenRefreshSkew is how early an access token is considered
	// expired so that in-flight requests never use a dying token.
	DefaultTokenRefreshSkew = 5 * time.Minute
	// DefaultMaxRetries is the number of additional attempts after the first
	// for transient HTTP failures.
	DefaultMaxRetries = 3
	// DefaultRetryBaseDelay is the first exponential backoff interval.
	DefaultRetryBaseDelay = 250 * time.Millisecond
	// DefaultMaxRetryDelay caps exponential backoff between attempts.
	DefaultMaxRetryDelay = 5 * time.Second
	// MaxTitleRunes is the YouTube Data API hard limit for video titles.
	MaxTitleRunes = 100
	// MaxThumbnailBytes is the YouTube thumbnail size ceiling (2 MiB).
	MaxThumbnailBytes int64 = 2 << 20
	// DefaultCategoryID is the "Education" video category identifier.
	DefaultCategoryID = "27"
	// DefaultLanguage is the default content language code.
	DefaultLanguage = "en"
	// PrivacyPrivate keeps an upload visible only to the channel owner.
	PrivacyPrivate = "private"
	// PrivacyUnlisted hides an upload from search and channel listings.
	PrivacyUnlisted = "unlisted"
	// PrivacyPublic publishes an upload openly.
	PrivacyPublic = "public"
	// ContentTypeMP4 is the media type for MP4 video payloads.
	ContentTypeMP4 = "video/mp4"
	// ContentTypePNG is the media type for PNG thumbnail payloads.
	ContentTypePNG = "image/png"
	// ContentTypeJPEG is the media type for JPEG thumbnail payloads.
	ContentTypeJPEG = "image/jpeg"
	// ShortsHashtag is the discovery hashtag appended to Shorts metadata.
	ShortsHashtag = "#Shorts"
)

// Sentinel errors surfaced by the uploader. Callers should branch on these
// with errors.Is rather than on message text or HTTP status codes.
//
// Pre-conditions: none; these values are immutable after package init.
// Post-conditions: every wrapped transport/API failure keeps one of these
// reachable through errors.Is, including inside *APIError.Sentinel.
var (
	// ErrOAuthInvalidGrant means the refresh token was expired or revoked.
	ErrOAuthInvalidGrant = errors.New("youtube: oauth refresh token expired or revoked (invalid_grant)")
	// ErrOAuthNotConfigured means a channel has no stored OAuth token.
	ErrOAuthNotConfigured = errors.New("youtube: channel oauth token not configured")
	// ErrForbidden means the API rejected the call with HTTP 403 and the
	// failure is not quota related.
	ErrForbidden = errors.New("youtube: api request forbidden")
	// ErrUploadSessionExpired means the resumable session must be recreated.
	ErrUploadSessionExpired = errors.New("youtube: resumable upload session expired")
	// ErrThumbnailTooLarge means a thumbnail exceeds MaxThumbnailBytes.
	ErrThumbnailTooLarge = errors.New("youtube: thumbnail exceeds 2 MiB limit")
	// ErrAPIRequest is the generic sentinel for failed API requests.
	ErrAPIRequest = errors.New("youtube: api request failed")
)

// APIError carries a parsed Google API error response so callers can inspect
// the reason, domain and OAuth error code without re-reading the body.
//
// Pre-conditions: built only from responses the uploader has read fully; any
// field may be empty when the server omitted it.
// Post-conditions: Error and Unwrap are nil-receiver safe, and Unwrap returns
// the mapped sentinel (or nil) so errors.Is works on wrapped failures.
type APIError struct {
	// StatusCode is the HTTP status returned by the API.
	StatusCode int
	// Reason is the error reason token (e.g. "quotaExceeded").
	Reason string
	// Domain is the error domain token (e.g. "usageLimits").
	Domain string
	// OAuthError is the OAuth "error" field from a token endpoint failure.
	OAuthError string
	// Message is the operator-facing description from the API.
	Message string
	// Sentinel is the package sentinel this failure maps to.
	Sentinel error
}

// Error renders a concise ASCII description of the API failure.
//
// Pre-conditions: receiver may be nil.
// Post-conditions: returned string never contains the access token, the
// request body, or non-ASCII characters; zero valued receivers yield a
// generic description.
func (e *APIError) Error() string {
	if e == nil {
		return "youtube: api error"
	}
	var b strings.Builder
	b.WriteString("youtube: api request failed: status=")
	fmt.Fprintf(&b, "%d", e.StatusCode)
	if e.Reason != "" {
		b.WriteString(" reason=")
		b.WriteString(e.Reason)
	}
	if e.Domain != "" {
		b.WriteString(" domain=")
		b.WriteString(e.Domain)
	}
	if e.OAuthError != "" {
		b.WriteString(" oauth_error=")
		b.WriteString(e.OAuthError)
	}
	if e.Message != "" {
		b.WriteString(" message=")
		b.WriteString(e.Message)
	}
	return b.String()
}

// Unwrap exposes the mapped sentinel error for errors.Is comparisons.
//
// Pre-conditions: receiver may be nil.
// Post-conditions: returns e.Sentinel, or nil for a nil receiver or an error
// that mapped to no sentinel.
func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Sentinel
}

// TokenStore is the persistence surface the uploader needs for per-channel
// OAuth tokens. It is intentionally narrow so the uploader stays testable.
//
// Pre-conditions: implementations must be safe for concurrent use by multiple
// goroutines and must return db.ErrNotFound for unknown channels.
// Post-conditions: *db.Store satisfies this interface (asserted below); all
// contexts are honoured for cancellation and deadlines.
type TokenStore interface {
	// GetChannelOAuthToken loads the stored token row for channelID.
	GetChannelOAuthToken(ctx context.Context, channelID int64) (db.ChannelOAuthToken, error)
	// UpsertChannelOAuthToken persists tokenJSON and its expiry for channelID.
	UpsertChannelOAuthToken(ctx context.Context, channelID int64, tokenJSON []byte, expiry *time.Time) error
	// RecordChannelOAuthError records a terminal OAuth status and message.
	RecordChannelOAuthError(ctx context.Context, channelID int64, status db.OAuthStatus, errMsg string) error
}

// _ asserts at compile time that the production store satisfies TokenStore.
var _ TokenStore = (*db.Store)(nil)

// OAuthClientConfig is the installed/web client identity used to refresh
// channel access tokens at the Google OAuth 2.0 token endpoint.
//
// Pre-conditions: ClientID and ClientSecret must be non-empty before use;
// TokenURI must be an absolute http(s) URL (ParseOAuthClientConfig enforces
// this and defaults TokenURI).
// Post-conditions: String never reveals ClientSecret, so values of this type
// are safe to log through their %v form.
type OAuthClientConfig struct {
	// ClientID is the OAuth client identifier.
	ClientID string `json:"client_id"`
	// ClientSecret is the OAuth client secret, never serialized.
	ClientSecret string `json:"-"`
	// TokenURI is the token endpoint used for refresh_token grants.
	TokenURI string `json:"token_uri"`
}

// String returns a log-safe rendering of the client configuration.
//
// Pre-conditions: none.
// Post-conditions: the returned text contains ClientID and TokenURI but only
// a redaction marker in place of ClientSecret.
func (c OAuthClientConfig) String() string {
	return fmt.Sprintf("OAuthClientConfig{ClientID:%q, ClientSecret:REDACTED, TokenURI:%q}", c.ClientID, c.TokenURI)
}

// ParseOAuthClientConfig parses a Google OAuth client JSON file.
//
// Pre-conditions: raw must be valid JSON shaped as {"installed": {...}},
// {"web": {...}} or a flat object with client_id/client_secret/token_uri.
// Post-conditions: on success TokenURI is absolute http(s) (defaulting to
// DefaultOAuthTokenURI when absent) and ClientID/ClientSecret are non-empty;
// on failure the returned error never echoes ClientSecret.
func ParseOAuthClientConfig(raw []byte) (OAuthClientConfig, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return OAuthClientConfig{}, fmt.Errorf("%w: oauth client json is empty", ErrInvalidInput)
	}

	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return OAuthClientConfig{}, fmt.Errorf("%w: oauth client json is malformed", ErrInvalidInput)
	}

	inner, ok := envelope["installed"]
	if !ok {
		if inner, ok = envelope["web"]; !ok {
			// Flat layout: the payload itself is the client object.
			inner = raw
		}
	}

	// OAuthClientConfig redacts ClientSecret on the wire (json:"-"), so the
	// client object is decoded through a write-only mirror; encoding stays
	// secret-free while client_secret is still accepted from Google's JSON.
	var wire struct {
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret"`
		TokenURI     string `json:"token_uri"`
	}
	if err := json.Unmarshal(inner, &wire); err != nil {
		return OAuthClientConfig{}, fmt.Errorf("%w: oauth client object is malformed", ErrInvalidInput)
	}
	cfg := OAuthClientConfig{
		ClientID:     wire.ClientID,
		ClientSecret: wire.ClientSecret,
		TokenURI:     wire.TokenURI,
	}

	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	cfg.ClientSecret = strings.TrimSpace(cfg.ClientSecret)
	cfg.TokenURI = strings.TrimSpace(cfg.TokenURI)
	if cfg.TokenURI == "" {
		cfg.TokenURI = DefaultOAuthTokenURI
	}
	if cfg.ClientID == "" {
		return OAuthClientConfig{}, fmt.Errorf("%w: oauth client_id is required", ErrInvalidInput)
	}
	if cfg.ClientSecret == "" {
		return OAuthClientConfig{}, fmt.Errorf("%w: oauth client_secret is required", ErrInvalidInput)
	}
	if err := validateBaseURL(cfg.TokenURI, "token_uri"); err != nil {
		return OAuthClientConfig{}, err
	}
	return cfg, nil
}

// OAuthToken is the uploader's storage shape for an OAuth 2.0 token pair.
//
// Pre-conditions: at least one of AccessToken or RefreshToken must be set for
// the token to be encodable; Expiry is the absolute instant AccessToken stops
// being valid (zero when unknown).
// Post-conditions: String redacts both secrets; EncodeOAuthToken emits the
// wire layout (snake_case) consumed by DecodeOAuthToken and by google-auth
// style JSON caches.
type OAuthToken struct {
	// AccessToken is the bearer credential for API calls.
	AccessToken string `json:"-"`
	// TokenType is the token scheme, normally "Bearer".
	TokenType string `json:"token_type,omitempty"`
	// RefreshToken is the long-lived credential for renewals.
	RefreshToken string `json:"-"`
	// Expiry is the instant AccessToken lapses (zero when unknown).
	Expiry time.Time `json:"expiry,omitempty"`
	// Scope is the space separated granted scope list.
	Scope string `json:"scope,omitempty"`
}

// String returns a log-safe rendering of the token.
//
// Pre-conditions: none.
// Post-conditions: AccessToken and RefreshToken appear only as redaction
// markers, keyed by whether they are present.
func (t OAuthToken) String() string {
	access := "ABSENT"
	if t.AccessToken != "" {
		access = "REDACTED"
	}
	refresh := "ABSENT"
	if t.RefreshToken != "" {
		refresh = "REDACTED"
	}
	return fmt.Sprintf("OAuthToken{AccessToken:%s, TokenType:%q, RefreshToken:%s, Expiry:%s, Scope:%q}",
		access, t.TokenType, refresh, t.Expiry.UTC().Format(time.RFC3339Nano), t.Scope)
}

// oauthTokenWire is the on-disk/on-wire JSON layout for OAuthToken.
//
// Pre-conditions: used only by EncodeOAuthToken and DecodeOAuthToken.
// Post-conditions: field names match the Google token response so that
// google-auth caches and our own records decode identically.
type oauthTokenWire struct {
	AccessToken  string `json:"access_token,omitempty"`
	Token        string `json:"token,omitempty"`
	TokenType    string `json:"token_type,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	Expiry       string `json:"expiry,omitempty"`
	Scope        string `json:"scope,omitempty"`
}

// EncodeOAuthToken serializes a token to the wire JSON layout.
//
// Pre-conditions: tok must carry a non-empty AccessToken or RefreshToken.
// Post-conditions: the payload contains access_token, token_type (defaulting
// to "Bearer"), refresh_token, expiry (RFC3339Nano UTC) and scope; secrets are
// present in the bytes, so callers must persist them only via the TokenStore.
func EncodeOAuthToken(tok OAuthToken) ([]byte, error) {
	if strings.TrimSpace(tok.AccessToken) == "" && strings.TrimSpace(tok.RefreshToken) == "" {
		return nil, fmt.Errorf("%w: oauth token must carry an access or refresh token", ErrInvalidInput)
	}
	wire := oauthTokenWire{
		AccessToken:  tok.AccessToken,
		TokenType:    strings.TrimSpace(tok.TokenType),
		RefreshToken: tok.RefreshToken,
		Scope:        tok.Scope,
	}
	if wire.TokenType == "" {
		wire.TokenType = "Bearer"
	}
	if !tok.Expiry.IsZero() {
		wire.Expiry = tok.Expiry.UTC().Format(time.RFC3339Nano)
	}
	out, err := json.Marshal(wire)
	if err != nil {
		return nil, fmt.Errorf("%w: encode oauth token: %v", ErrInvalidInput, err)
	}
	return out, nil
}

// oauthTokenExpiryLayouts lists accepted expiry encodings, most precise first.
//
// Pre-conditions: every layout must be parseable as UTC.
// Post-conditions: DecodeOAuthToken tries these in order and never consults
// the local time zone.
var oauthTokenExpiryLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02T15:04:05.999999",
	"2006-01-02T15:04:05",
}

// DecodeOAuthToken parses stored or wire token JSON.
//
// Pre-conditions: raw may use access_token or the google-auth "token" alias,
// and expiry in any of the accepted RFC3339/second layouts.
// Post-conditions: the returned token has Expiry normalised to UTC (zero when
// absent or unparseable); a payload with neither token string yields
// ErrInvalidInput.
func DecodeOAuthToken(raw []byte) (OAuthToken, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return OAuthToken{}, fmt.Errorf("%w: oauth token payload is empty", ErrInvalidInput)
	}
	var wire oauthTokenWire
	if err := json.Unmarshal(raw, &wire); err != nil {
		return OAuthToken{}, fmt.Errorf("%w: oauth token payload is malformed", ErrInvalidInput)
	}
	access := strings.TrimSpace(wire.AccessToken)
	if access == "" {
		access = strings.TrimSpace(wire.Token)
	}
	refresh := strings.TrimSpace(wire.RefreshToken)
	if access == "" && refresh == "" {
		return OAuthToken{}, fmt.Errorf("%w: oauth token payload has no token", ErrInvalidInput)
	}
	tok := OAuthToken{
		AccessToken:  access,
		TokenType:    strings.TrimSpace(wire.TokenType),
		RefreshToken: refresh,
		Scope:        wire.Scope,
	}
	expiryText := strings.TrimSpace(wire.Expiry)
	if expiryText != "" && expiryText != "None" {
		for _, layout := range oauthTokenExpiryLayouts {
			if parsed, err := time.Parse(layout, expiryText); err == nil {
				tok.Expiry = parsed.UTC()
				break
			}
		}
	}
	return tok, nil
}

// BoolPtr returns v as a *bool so optional tri-state fields can be set.
//
// Pre-conditions: none.
// Post-conditions: the returned pointer addresses a fresh copy, so callers may
// mutate it without affecting other users of the same bool.
func BoolPtr(v bool) *bool {
	return &v
}

// NormalizeShortsTitle forces a title into YouTube's Shorts shape.
//
// Pre-conditions: title must contain non-blank content after trimming; the
// function never contacts the network or the store.
// Post-conditions: the result is <= MaxTitleRunes runes and, unless title
// already carried a case-insensitive "#shorts" tag, ends with " #Shorts";
// truncation never splits a multi-byte rune.
func NormalizeShortsTitle(title string) (string, error) {
	trimmed := strings.TrimSpace(title)
	if trimmed == "" {
		return "", fmt.Errorf("%w: title is blank", ErrInvalidInput)
	}
	if strings.Contains(strings.ToLower(trimmed), strings.ToLower(ShortsHashtag)) {
		if utf8RuneLen(trimmed) <= MaxTitleRunes {
			return trimmed, nil
		}
		// Keep the hashtag: drop leading runes from the title body so the tag
		// survives while respecting the hard API ceiling.
		tagIdx := lastHashtagIndex(trimmed)
		suffix := trimmed[tagIdx:]
		suffixRunes := utf8RuneLen(suffix)
		budget := MaxTitleRunes - suffixRunes
		if budget < 1 {
			// The tag alone consumes the budget: truncate the tag itself so a
			// tag at the start of suffix is always preserved.
			return truncateRunes(suffix, MaxTitleRunes), nil
		}
		// Reserve the joining space up front so prefix+separator+suffix stays
		// within the ceiling; prefix is trimmed so it can never end in a space.
		prefixBudget := budget
		separator := ""
		if !strings.HasPrefix(suffix, " ") {
			prefixBudget = budget - 1
			separator = " "
		}
		prefix := strings.TrimRight(trimmed[:tagIdx], " \t")
		prefix = truncateRunes(strings.TrimSpace(prefix), prefixBudget)
		if prefix == "" || strings.HasSuffix(prefix, " ") || strings.HasPrefix(suffix, " ") {
			separator = ""
		}
		out := strings.TrimRight(prefix+separator+suffix, " ")
		if out == "" {
			return ShortsHashtag, nil
		}
		return out, nil
	}
	base := truncateRunes(trimmed, MaxTitleRunes-utf8RuneLen(" "+ShortsHashtag))
	base = strings.TrimRight(base, " \t")
	if base == "" {
		return ShortsHashtag, nil
	}
	return base + " " + ShortsHashtag, nil
}

// NormalizeShortsDescription forces a description to carry the Shorts tag.
//
// Pre-conditions: none; description may be empty or whitespace only.
// Post-conditions: the result is non-empty and contains "#Shorts" (case
// sensitive output) appended after a blank line when it was missing.
func NormalizeShortsDescription(description string) string {
	trimmed := strings.TrimSpace(description)
	if trimmed == "" {
		return ShortsHashtag
	}
	if strings.Contains(strings.ToLower(trimmed), strings.ToLower(ShortsHashtag)) {
		return trimmed
	}
	return trimmed + "\n\n" + ShortsHashtag
}

// NormalizeShortsTags canonicalises a Shorts tag list.
//
// Pre-conditions: tags may be nil, contain leading '#', padding, duplicates or
// empty entries; the input slice is never mutated.
// Post-conditions: the result is deduped case-insensitively in first-seen
// order, holds no empty entries or '#' prefixes, and always includes "Shorts"
// and "YouTubeShorts".
func NormalizeShortsTags(tags []string) []string {
	out := make([]string, 0, len(tags)+2)
	seen := make(map[string]struct{}, len(tags)+2)
	add := func(tag string) {
		clean := strings.TrimSpace(strings.TrimLeft(strings.TrimSpace(tag), "#"))
		if clean == "" {
			return
		}
		key := strings.ToLower(clean)
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, clean)
	}
	for _, tag := range tags {
		add(tag)
	}
	add("Shorts")
	add("YouTubeShorts")
	return out
}

// UploadRequest describes one Shorts upload end to end.
//
// Pre-conditions: Video must be non-nil and re-readable from a stable position;
// Title must be non-blank; Thumbnail may be nil for a text-only upload.
// Post-conditions: the uploader normalises Title, Description and Tags through
// the Normalize helpers before any API call and never mutates the caller's Tags.
type UploadRequest struct {
	ChannelID               int64
	Title                   string
	Description             string
	Tags                    []string
	CategoryID              string
	DefaultLanguage         string
	DefaultAudioLanguage    string
	PrivacyStatus           string
	PublishAt               *time.Time
	SelfDeclaredMadeForKids bool
	ContainsSyntheticMedia  *bool
	Video                   io.ReadSeeker
	VideoSize               int64
	VideoContentType        string
	Thumbnail               io.Reader
	ThumbnailContentType    string
	OnProgress              func(uploadedBytes, totalBytes int64)
}

// UploadResult reports the outcome of a completed upload.
//
// Pre-conditions: populated only by the uploader; the zero value means no upload
// was attempted.
// Post-conditions: VideoID is set only when the video exists remotely and
// QuotaUnitsReserved is the cost charged against the channel daily budget.
type UploadResult struct {
	VideoID                 string     `json:"video_id"`
	ChannelID               int64      `json:"channel_id"`
	Title                   string     `json:"title"`
	Description             string     `json:"description"`
	Tags                    []string   `json:"tags"`
	PrivacyStatus           string     `json:"privacy_status"`
	PublishAt               *time.Time `json:"publish_at,omitempty"`
	ContainsSyntheticMedia  bool       `json:"contains_synthetic_media"`
	SelfDeclaredMadeForKids bool       `json:"self_declared_made_for_kids"`
	ThumbnailApplied        bool       `json:"thumbnail_applied"`
	BytesUploaded           int64      `json:"bytes_uploaded"`
	QuotaUnitsReserved      int        `json:"quota_units_reserved"`
}

// ChannelVerification caches the channel identity confirmed against the API.
//
// Pre-conditions: VerifiedAt must be set by whoever builds the value; zero means
// "never verified" and forces a refresh.
// Post-conditions: consumers treat the value as immutable and re-verify once
// VerifiedAt is older than the configured cache TTL.
type ChannelVerification struct {
	ChannelID   int64     `json:"channel_id"`
	YTChannelID string    `json:"yt_channel_id"`
	Title       string    `json:"title"`
	VerifiedAt  time.Time `json:"verified_at"`
}

// UploaderConfig configures NewUploader. Zero values select defaults.
//
// Pre-conditions: TokenStore must be non-nil and OAuthClient must carry a
// non-blank ClientID and ClientSecret; ChunkSize must be a positive multiple of
// ResumableChunkGranularity; durations and MaxRetries must be non-negative.
// Post-conditions: NewUploader normalises these into Uploader fields, so
// leaving a field zero is always safe.
type UploaderConfig struct {
	OAuthClient      OAuthClientConfig
	TokenStore       TokenStore
	QuotaGuard       *QuotaGuard
	HTTPClient       *http.Client
	UploadBaseURL    string
	APIBaseURL       string
	ChunkSize        int
	TokenRefreshSkew time.Duration
	MaxRetries       int
	RetryBaseDelay   time.Duration
	Clock            func() time.Time
	Sleep            func(ctx context.Context, d time.Duration) error
}

// Uploader performs authenticated Shorts uploads for many channels.
//
// Pre-conditions: build with NewUploader; the zero value is not usable because
// bases, chunking and retry parameters are unset.
// Post-conditions: a single Uploader is safe for concurrent use; per-channel
// mutexes in chanLocks serialise the token refresh and upload sequence for one
// channel while different channels proceed in parallel.
type Uploader struct {
	// oauthClient is the client identity used for refresh_token grants.
	oauthClient OAuthClientConfig
	// store persists channel OAuth tokens and terminal OAuth errors.
	store TokenStore
	// quota accounts for local quota consumption; nil disables accounting.
	quota *QuotaGuard
	// httpClient performs all API calls with hardened transport settings.
	httpClient *http.Client
	// uploadBaseURL is the normalised upload host.
	uploadBaseURL string
	// apiBaseURL is the normalised JSON API host.
	apiBaseURL string
	// chunkSize is the accepted upload chunk size in bytes.
	chunkSize int
	// tokenRefreshSkew is how early tokens are renewed.
	tokenRefreshSkew time.Duration
	// maxRetries is the number of extra attempts per request.
	maxRetries int
	// retryBaseDelay is the first backoff interval.
	retryBaseDelay time.Duration
	// clock returns the current time.
	clock func() time.Time
	// sleep waits for a backoff interval, honouring ctx.
	sleep func(context.Context, time.Duration) error
	// locksMu guards the chanLocks map.
	locksMu sync.Mutex
	// chanLocks holds one mutex per channel id.
	chanLocks map[int64]*sync.Mutex
}

// NewUploader validates cfg and builds a ready Uploader.
//
// Pre-conditions: cfg.TokenStore must be non-nil; cfg.OAuthClient must carry a
// non-blank ClientID and ClientSecret, and TokenURI must be empty or an
// absolute http(s) URL; non-empty bases must be absolute http(s) URLs;
// ChunkSize must be zero or a positive multiple of ResumableChunkGranularity;
// TokenRefreshSkew, MaxRetries and RetryBaseDelay must not be negative.
// Post-conditions: on success every Uploader field is populated (defaults
// applied for unset values, base URLs trimmed of trailing '/'), otherwise an
// ErrInvalidInput wrapped error is returned; the result is immediately usable
// and concurrency safe.
func NewUploader(cfg UploaderConfig) (*Uploader, error) {
	if cfg.TokenStore == nil {
		return nil, fmt.Errorf("%w: token store is required", ErrInvalidInput)
	}
	clientID := strings.TrimSpace(cfg.OAuthClient.ClientID)
	clientSecret := strings.TrimSpace(cfg.OAuthClient.ClientSecret)
	if clientID == "" {
		return nil, fmt.Errorf("%w: oauth client id is required", ErrInvalidInput)
	}
	if clientSecret == "" {
		return nil, fmt.Errorf("%w: oauth client secret is required", ErrInvalidInput)
	}
	tokenURI := strings.TrimSpace(cfg.OAuthClient.TokenURI)
	if tokenURI == "" {
		tokenURI = DefaultOAuthTokenURI
	}
	if err := validateBaseURL(tokenURI, "token_uri"); err != nil {
		return nil, err
	}
	uploadBase, err := normalizeBase(cfg.UploadBaseURL, DefaultUploadBaseURL, "upload_base_url")
	if err != nil {
		return nil, err
	}
	apiBase, err := normalizeBase(cfg.APIBaseURL, DefaultAPIBaseURL, "api_base_url")
	if err != nil {
		return nil, err
	}
	chunkSize := cfg.ChunkSize
	if chunkSize == 0 {
		chunkSize = DefaultChunkSize
	}
	if chunkSize < 0 {
		return nil, fmt.Errorf("%w: chunk size must be positive", ErrInvalidInput)
	}
	if chunkSize%ResumableChunkGranularity != 0 {
		return nil, fmt.Errorf("%w: chunk size %d must be a multiple of %d", ErrInvalidInput, chunkSize, ResumableChunkGranularity)
	}
	if cfg.TokenRefreshSkew < 0 {
		return nil, fmt.Errorf("%w: token refresh skew must not be negative", ErrInvalidInput)
	}
	skew := cfg.TokenRefreshSkew
	if skew == 0 {
		skew = DefaultTokenRefreshSkew
	}
	if cfg.MaxRetries < 0 {
		return nil, fmt.Errorf("%w: max retries must not be negative", ErrInvalidInput)
	}
	maxRetries := cfg.MaxRetries
	if maxRetries == 0 {
		maxRetries = DefaultMaxRetries
	}
	if cfg.RetryBaseDelay < 0 {
		return nil, fmt.Errorf("%w: retry base delay must not be negative", ErrInvalidInput)
	}
	retryBaseDelay := cfg.RetryBaseDelay
	if retryBaseDelay == 0 {
		retryBaseDelay = DefaultRetryBaseDelay
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Transport: &http.Transport{
				DialContext:           defaultDialContext,
				TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
				ResponseHeaderTimeout: DefaultMaxRetryDelay * 4,
				IdleConnTimeout:       90 * time.Second,
				MaxIdleConns:          32,
				MaxIdleConnsPerHost:   8,
			},
		}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = defaultSleep
	}

	return &Uploader{
		oauthClient: OAuthClientConfig{
			ClientID:     clientID,
			ClientSecret: clientSecret,
			TokenURI:     tokenURI,
		},
		store:            cfg.TokenStore,
		quota:            cfg.QuotaGuard,
		httpClient:       httpClient,
		uploadBaseURL:    uploadBase,
		apiBaseURL:       apiBase,
		chunkSize:        chunkSize,
		tokenRefreshSkew: skew,
		maxRetries:       maxRetries,
		retryBaseDelay:   retryBaseDelay,
		clock:            clock,
		sleep:            sleep,
		locksMu:          sync.Mutex{},
		chanLocks:        make(map[int64]*sync.Mutex),
	}, nil
}

// validateBaseURL asserts that raw is an absolute http(s) URL.
//
// Pre-conditions: name is the config field name used in error text; raw is the
// untrusted value supplied by the caller.
// Post-conditions: returns nil for absolute http or https URLs with a host,
// otherwise an ErrInvalidInput wrapped error naming field name.
func validateBaseURL(raw string, name string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%w: %s is required", ErrInvalidInput, name)
	}
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("%w: %s is not a valid URL", ErrInvalidInput, name)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("%w: %s must use http or https", ErrInvalidInput, name)
	}
	if parsed.Host == "" {
		return fmt.Errorf("%w: %s must include a host", ErrInvalidInput, name)
	}
	return nil
}

// normalizeBase validates a base URL, applying def and trimming trailing '/'.
//
// Pre-conditions: def must itself be a valid absolute http(s) URL; raw may be
// empty to select def.
// Post-conditions: the result is a valid base URL with no trailing slash, or an
// ErrInvalidInput wrapped error naming field.
func normalizeBase(raw string, def string, field string) (string, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		value = def
	}
	if err := validateBaseURL(value, field); err != nil {
		return "", err
	}
	return strings.TrimRight(value, "/"), nil
}

// defaultDialContext dials with a bounded connect timeout, honouring ctx.
//
// Pre-conditions: ctx must be the request context; network and address follow
// the net/http Transport contract.
// Post-conditions: connection setup is capped at 15s and TLS/headers are
// further bounded by the Transport, while no total Client.Timeout applies to
// long resumable uploads.
func defaultDialContext(ctx context.Context, network string, address string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	return dialer.DialContext(ctx, network, address)
}

// defaultSleep waits for d or until ctx is done.
//
// Pre-conditions: ctx must not be nil; d must be non-negative.
// Post-conditions: returns ctx.Err() when cancelled or expired without waiting
// the full interval, and stops the underlying timer in all paths.
func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// utf8RuneLen counts runes in s.
//
// Pre-conditions: none.
// Post-conditions: returns utf8.RuneCountInString(s), which never exceeds the
// byte length of s.
func utf8RuneLen(s string) int {
	return utf8.RuneCountInString(s)
}

// truncateRunes truncates s to at most max runes.
//
// Pre-conditions: max must be non-negative.
// Post-conditions: the result is a rune-aligned prefix of s with at most max
// runes, so no partial multi-byte sequence is ever produced.
func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	count := 0
	for index := range s {
		if count == max {
			return s[:index]
		}
		count++
	}
	return s
}

// lastHashtagIndex returns the byte index of the final "#shorts" occurrence.
//
// Pre-conditions: s must contain a case-insensitive "#shorts" substring.
// Post-conditions: the returned index is the start of that occurrence, so
// s[index:] retains the tag and nothing before it.
func lastHashtagIndex(s string) int {
	lower := strings.ToLower(s)
	tag := strings.ToLower(ShortsHashtag)
	if idx := strings.LastIndex(lower, tag); idx >= 0 {
		return idx
	}
	return 0
}
