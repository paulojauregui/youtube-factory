package web

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// Route, header, query and wire literals of the signed media range proxy.
// Pre-conditions: none (compile-time literals). Post-conditions: the two route
// patterns are the only ones RegisterRoutes binds, the query keys are the only
// ones the handlers honour, MediaErrorHeader carries a MEDIA_403_* code on
// rejections, and the media* literals drive fallback route parsing plus the
// token wire format (mediaRunsPrefix, mediaMediaMarker and mediaTokenSuffix
// locate the run id, mediaTokenSep joins expiry to signature, mediaClockField
// is the HMAC domain-separation byte and mediaUnknownSize is the unknown size).
const (
	MediaProxyRoutePattern  = "/api/runs/{wf_id}/media/{path...}"
	MediaTokenRoutePattern  = "/api/runs/{wf_id}/media-token"
	DefaultMediaTokenTTL    = 15 * time.Minute
	MediaTokenQueryParam    = "token"
	MediaDownloadQueryParam = "download"
	MediaErrorHeader        = "X-Media-Error"
	MediaErrorCodeExpired   = "MEDIA_403_EXPIRED"
	MediaErrorCodeInvalid   = "MEDIA_403_INVALID"

	mediaRunsPrefix  = "/api/runs/"
	mediaMediaMarker = "/media/"
	mediaTokenSuffix = "/media-token"
	mediaTokenSep    = "."
	mediaClockField  = "\x00"
	mediaUnknownSize = "*"
)

// Sentinel errors reported by the signer and the proxy handlers.
// Pre-conditions: none. Post-conditions: callers discriminate with errors.Is;
// the proxy maps them to 400 (path), 401 (missing credentials) or 403
// (expired/invalid token).
var (
	ErrMediaTokenMissing  = errors.New("web: media token missing")
	ErrMediaTokenInvalid  = errors.New("web: media token invalid")
	ErrMediaTokenExpired  = errors.New("web: media token expired")
	ErrMediaPathInvalid   = errors.New("web: media path invalid")
	ErrMediaInvalidConfig = errors.New("web: media proxy config invalid")
)

// MediaRangeStore is the storage surface the proxy depends on. Pre-conditions:
// implemented by *s3store.Client. Post-conditions: OpenRange returns a handle
// whose Body the caller must close, HeadObject returns metadata without a body,
// and both report s3store.ErrNotFound for absent keys.
type MediaRangeStore interface {
	OpenRange(ctx context.Context, key string, rangeHeader string) (*s3store.RangeObject, error)
	HeadObject(ctx context.Context, key string) (s3store.ObjectMeta, error)
}

// SessionAuthenticator decides whether a request carries a valid session.
// Pre-conditions: implemented by the session middleware adapter.
// Post-conditions: IsAuthenticated is side-effect free and concurrency safe; a
// false result makes the proxy answer 401.
type SessionAuthenticator interface {
	IsAuthenticated(r *http.Request) bool
}

// MediaToken is the JSON body issued by the token endpoint. Pre-conditions:
// produced by MediaTokenSigner.Sign. Post-conditions: Token is
// "<hex expiry>.<base64url hmac>" and ExpiresAt is the UTC instant at-or-after
// which Verify rejects the token.
type MediaToken struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// MediaTokenSigner mints and validates HMAC-SHA256 media tokens bound to one
// run id. Pre-conditions: built only by NewMediaTokenSigner. Post-conditions:
// the secret is a private copy, ttl is positive and clock is non-nil, so Sign
// and Verify are deterministic and safe for concurrent use.
type MediaTokenSigner struct {
	secret []byte
	ttl    time.Duration
	clock  func() time.Time
}

// NewMediaTokenSigner builds a signer for secret with the given lifetime.
// Pre-conditions: secret must be non-empty; ttl <= 0 selects
// DefaultMediaTokenTTL and a nil clock selects time.Now. Post-conditions:
// returns ErrMediaInvalidConfig when secret is empty, otherwise a signer that
// never aliases the caller's secret slice.
func NewMediaTokenSigner(secret []byte, ttl time.Duration, clock func() time.Time) (*MediaTokenSigner, error) {
	if len(secret) == 0 {
		return nil, fmt.Errorf("%w: empty signing secret", ErrMediaInvalidConfig)
	}
	if ttl <= 0 {
		ttl = DefaultMediaTokenTTL
	}
	if clock == nil {
		clock = time.Now
	}
	return &MediaTokenSigner{secret: append([]byte(nil), secret...), ttl: ttl, clock: clock}, nil
}

// Sign mints a token authorising reads of wfID for the configured lifetime.
// Pre-conditions: wfID should satisfy s3store.RunKey. Post-conditions: returns
// ErrMediaPathInvalid wrapped with the validator reason for a bad run id,
// otherwise a token expiring at clock+ttl truncated to a second whose signature
// covers wfID, the domain separator and the decimal expiry.
func (s *MediaTokenSigner) Sign(wfID string) (MediaToken, error) {
	if _, err := s3store.RunKey(wfID, "probe"); err != nil {
		return MediaToken{}, fmt.Errorf("%w: %v", ErrMediaPathInvalid, err)
	}
	exp := s.clock().Add(s.ttl).UTC().Truncate(time.Second)
	return MediaToken{Token: s.tokenFor(wfID, exp), ExpiresAt: exp}, nil
}

// Verify validates token against wfID and the current clock. Pre-conditions:
// token is the client-supplied query value and wfID the routed run id.
// Post-conditions: returns ErrMediaTokenMissing for a blank token,
// ErrMediaTokenInvalid for a foreign run, malformed encoding or signature
// mismatch, ErrMediaTokenExpired once clock >= expiry, nil otherwise.
func (s *MediaTokenSigner) Verify(wfID, token string) error {
	if strings.TrimSpace(token) == "" {
		return ErrMediaTokenMissing
	}
	if _, err := s3store.RunKey(wfID, "probe"); err != nil {
		return ErrMediaTokenInvalid
	}
	parts := strings.Split(token, mediaTokenSep)
	if len(parts) != 2 {
		return ErrMediaTokenInvalid
	}
	expUnix, err := strconv.ParseInt(parts[0], 16, 64)
	if err != nil {
		return ErrMediaTokenInvalid
	}
	exp := time.Unix(expUnix, 0).UTC()
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(sig, s.mac(wfID, exp)) {
		return ErrMediaTokenInvalid
	}
	if !s.clock().UTC().Before(exp) {
		return ErrMediaTokenExpired
	}
	return nil
}

// mac computes a token signature. Pre-conditions: wfID is already validated.
// Post-conditions: returns HMAC-SHA256(secret, wfID||0x00||decimal(exp.Unix())).
func (s *MediaTokenSigner) mac(wfID string, exp time.Time) []byte {
	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(wfID + mediaClockField + strconv.FormatInt(exp.Unix(), 10)))
	return mac.Sum(nil)
}

// tokenFor renders the wire form of a token. Pre-conditions: exp is a UTC
// instant. Post-conditions: returns hex(exp.Unix()) + "." + unpadded
// base64url(mac), a value safe to embed in a query string.
func (s *MediaTokenSigner) tokenFor(wfID string, exp time.Time) string {
	return strconv.FormatInt(exp.Unix(), 16) + mediaTokenSep +
		base64.RawURLEncoding.EncodeToString(s.mac(wfID, exp))
}

// MediaURL builds a same-origin URL for one run artifact. Pre-conditions:
// relPath is a run-relative path and token may be empty. Post-conditions: the
// result is always root-relative (never http:// or https://), every segment is
// percent-escaped, and the query carries token and download=1 only when asked.
func MediaURL(wfID, relPath, token string, download bool) string {
	segs := make([]string, 0, 4)
	for _, seg := range strings.Split(strings.Trim(relPath, "/"), "/") {
		if seg != "" {
			segs = append(segs, url.PathEscape(seg))
		}
	}
	base := strings.TrimSuffix(MediaProxyRoutePattern, "{path...}")
	u := strings.Replace(base, "{wf_id}", url.PathEscape(wfID), 1) + strings.Join(segs, "/")
	q := url.Values{}
	if token != "" {
		q.Set(MediaTokenQueryParam, token)
	}
	if download {
		q.Set(MediaDownloadQueryParam, "1")
	}
	if enc := q.Encode(); enc != "" {
		u += "?" + enc
	}
	return u
}

// RangeProxyConfig carries the collaborators of a RangeProxy. Pre-conditions:
// populated by the composition root. Post-conditions: Store and Signer are
// mandatory; a nil Clock is normalised to time.Now by NewRangeProxy.
type RangeProxyConfig struct {
	Store       MediaRangeStore
	Signer      *MediaTokenSigner
	SessionAuth SessionAuthenticator
	Clock       func() time.Time
}

// RangeProxy serves run-scoped media with range requests and signed tokens.
// Pre-conditions: built only by NewRangeProxy. Post-conditions: every response
// carries the hardened security headers and the handlers never leak upstream
// CORS, Server or S3 request-id headers.
type RangeProxy struct {
	store       MediaRangeStore
	signer      *MediaTokenSigner
	sessionAuth SessionAuthenticator
	clock       func() time.Time
}

// NewRangeProxy validates cfg and returns a ready proxy. Pre-conditions:
// cfg.Store and cfg.Signer must be non-nil; Clock may be nil. Post-conditions:
// returns ErrMediaInvalidConfig when a mandatory dependency is missing,
// otherwise a proxy whose Signer is the configured signer.
func NewRangeProxy(cfg RangeProxyConfig) (*RangeProxy, error) {
	if cfg.Store == nil || cfg.Signer == nil {
		return nil, fmt.Errorf("%w: store and signer are required", ErrMediaInvalidConfig)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &RangeProxy{store: cfg.Store, signer: cfg.Signer, sessionAuth: cfg.SessionAuth, clock: clock}, nil
}

// Signer exposes the token signer to trusted callers rendering media links.
// Pre-conditions: none. Post-conditions: never returns nil.
func (p *RangeProxy) Signer() *MediaTokenSigner { return p.signer }

// RegisterRoutes binds both media routes to mux. Pre-conditions: mux may be
// nil, in which case nothing is registered. Post-conditions:
// MediaProxyRoutePattern maps to HandleMedia and MediaTokenRoutePattern maps to
// HandleMediaToken.
func (p *RangeProxy) RegisterRoutes(mux *http.ServeMux) {
	if p == nil || mux == nil {
		return
	}
	mux.HandleFunc(MediaProxyRoutePattern, p.HandleMedia)
	mux.HandleFunc(MediaTokenRoutePattern, p.HandleMediaToken)
}

// writeMediaSecurityHeaders applies the hardened response header policy.
// Pre-conditions: w is a response writer whose headers are not yet sent.
// Post-conditions: CSP, nosniff, DENY, no-referrer and same-origin CPR are set
// and every CORS, Server or S3 request-id header is absent.
func (p *RangeProxy) writeMediaSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", StrictCSPHeader)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Cross-Origin-Resource-Policy", "same-origin")
	for _, name := range []string{"Access-Control-Allow-Origin", "Access-Control-Allow-Credentials",
		"Access-Control-Expose-Headers", "Server", "X-Amz-Request-Id", "X-Amz-Id-2"} {
		h.Del(name)
	}
}

// HandleMedia streams one run artifact, honouring single byte ranges.
// Pre-conditions: r is routed to MediaProxyRoutePattern or the equivalent
// literal path; the store is non-nil. Post-conditions: only GET and HEAD are
// served; rejections answer 405 (other methods), 400 (hostile path), 401 (no
// credentials), 403 (bad or expired token with X-Media-Error), 416
// (unsatisfiable range) and 404/502/504 (store faults); successes advertise
// Accept-Ranges bytes and answer 200 or 206.
func (p *RangeProxy) HandleMedia(w http.ResponseWriter, r *http.Request) {
	p.writeMediaSecurityHeaders(w)
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	wfID, relPath, rawPath, ok := mediaRouteParts(r, mediaMediaMarker)
	if !ok || containsEncodedTraversal(rawPath) {
		http.Error(w, "invalid media path", http.StatusBadRequest)
		return
	}
	key, err := s3store.RunKey(wfID, relPath)
	if err != nil {
		http.Error(w, "invalid media path", http.StatusBadRequest)
		return
	}
	if !p.authorizeMedia(w, r, wfID) {
		return
	}
	w.Header().Set("Accept-Ranges", s3store.AcceptRangesBytes)
	w.Header().Set("Cache-Control", "private, no-store")
	if r.URL.Query().Get(MediaDownloadQueryParam) == "1" {
		w.Header().Set("Content-Disposition", "attachment; filename=\""+sanitizeMediaName(relPath)+"\"")
	}
	rangeHeader := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHeader == "" {
		p.serveObject(w, r, key, s3store.ByteRange{}, r.Method == http.MethodHead)
		return
	}
	br, parseErr := s3store.ParseByteRange(rangeHeader)
	if parseErr != nil {
		p.write416(w, mediaUnknownSize)
		return
	}
	p.serveObject(w, r, key, br, r.Method == http.MethodHead)
}

// authorizeMedia gates a media read on the signed token or, absent one, on the
// session. Pre-conditions: wfID is the routed run id and w has unsent headers.
// Post-conditions: true when the caller may proceed; otherwise the response is
// finished with 401 (no credentials) or 403 plus X-Media-Error and
// Cache-Control no-store, and the caller must return.
func (p *RangeProxy) authorizeMedia(w http.ResponseWriter, r *http.Request, wfID string) bool {
	if tok := r.URL.Query().Get(MediaTokenQueryParam); tok != "" {
		verifyErr := p.signer.Verify(wfID, tok)
		if verifyErr == nil {
			return true
		}
		code := MediaErrorCodeInvalid
		if errors.Is(verifyErr, ErrMediaTokenExpired) {
			code = MediaErrorCodeExpired
		}
		w.Header().Set(MediaErrorHeader, code)
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusForbidden)
		return false
	}
	if p.sessionAuth == nil || !p.sessionAuth.IsAuthenticated(r) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusUnauthorized)
		return false
	}
	return true
}

// serveObject answers one media request, full or ranged, GET or HEAD.
// Pre-conditions: key is a validated object key, r.Method is GET or HEAD and br
// is either zero (full read) or a successfully parsed range. Post-conditions:
// HEAD answers metadata-only with 200 (full) or 206 (ranged) and no body, GET
// streams the body and always closes the handle, and faults map to 416 for
// unsatisfiable or out-of-bounds ranges and 404/502/504 for other store errors.
func (p *RangeProxy) serveObject(w http.ResponseWriter, r *http.Request, key string, br s3store.ByteRange, head bool) {
	full := br == (s3store.ByteRange{})
	if head {
		meta, err := p.store.HeadObject(r.Context(), key)
		if err != nil {
			writeMediaStoreError(w, err)
			return
		}
		if full {
			writeMediaMeta(w, mediaContentType(meta.ContentType, key), meta.Size, meta.ETag, meta.LastModified)
			w.WriteHeader(http.StatusOK)
			return
		}
		start, end, resolveErr := br.Resolve(meta.Size)
		if resolveErr != nil {
			p.write416(w, strconv.FormatInt(meta.Size, 10))
			return
		}
		writeMediaMeta(w, mediaContentType(meta.ContentType, key), end-start+1, meta.ETag, meta.LastModified)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
		w.WriteHeader(http.StatusPartialContent)
		return
	}
	rangeHeader := ""
	if !full {
		rangeHeader = br.Header()
	}
	obj, err := p.store.OpenRange(r.Context(), key, rangeHeader)
	if err != nil {
		if errors.Is(err, s3store.ErrInvalidRange) {
			p.write416(w, p.mediaTotalSize(r, key))
			return
		}
		writeMediaStoreError(w, err)
		return
	}
	defer func() { _ = obj.Close() }()
	if !full && (obj.Body == nil || obj.RangeStart < 0 || obj.RangeEnd < obj.RangeStart ||
		(obj.TotalSize > 0 && obj.RangeEnd >= obj.TotalSize)) {
		p.write416(w, mediaUnknownSize)
		return
	}
	writeMediaMeta(w, mediaContentType(obj.ContentType, key), obj.ContentLength, obj.ETag, obj.LastModified)
	if !full {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", obj.RangeStart, obj.RangeEnd, obj.TotalSize))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	_, _ = io.Copy(w, obj.Body)
}

// write416 answers 416 with a Content-Range total. Pre-conditions: total is a
// decimal size or mediaUnknownSize and w has unsent headers. Post-conditions:
// Content-Range is "bytes */<total>" and the status is 416.
func (p *RangeProxy) write416(w http.ResponseWriter, total string) {
	w.Header().Set("Content-Range", "bytes */"+total)
	w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
}

// mediaTotalSize best-effort resolves the object size for a 416 response.
// Pre-conditions: key is a validated object key. Post-conditions: returns the
// decimal size, or "*" when HeadObject fails or reports a non-positive size.
func (p *RangeProxy) mediaTotalSize(r *http.Request, key string) string {
	meta, err := p.store.HeadObject(r.Context(), key)
	if err != nil || meta.Size <= 0 {
		return mediaUnknownSize
	}
	return strconv.FormatInt(meta.Size, 10)
}

// HandleMediaToken issues a short-lived media token for an authenticated run.
// Pre-conditions: r is routed to MediaTokenRoutePattern or the equivalent
// literal path. Post-conditions: only POST is served; unauthenticated callers
// get 401, a hostile run id 400, and success writes an application/json
// MediaToken with Cache-Control no-store.
func (p *RangeProxy) HandleMediaToken(w http.ResponseWriter, r *http.Request) {
	p.writeMediaSecurityHeaders(w)
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if p.sessionAuth == nil || !p.sessionAuth.IsAuthenticated(r) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	wfID, _, rawPath, ok := mediaRouteParts(r, mediaTokenSuffix)
	if !ok || containsEncodedTraversal(rawPath) {
		http.Error(w, "invalid run id", http.StatusBadRequest)
		return
	}
	tok, signErr := p.signer.Sign(wfID)
	if signErr != nil {
		status := http.StatusInternalServerError
		if errors.Is(signErr, ErrMediaPathInvalid) {
			status = http.StatusBadRequest
		}
		http.Error(w, "token signing failed", status)
		return
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(tok); err != nil {
		http.Error(w, "token encoding failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf.Bytes())
}

// mediaRouteParts extracts the run id and trailing path of a media request.
// Pre-conditions: marker is mediaMediaMarker for media reads and
// mediaTokenSuffix for token requests. Post-conditions: returns
// (wfID, rest, rawPath, true) for a well-formed request, preferring ServeMux
// path values and falling back to the literal path; ok is false when neither
// yields a usable pair.
func mediaRouteParts(r *http.Request, marker string) (string, string, string, bool) {
	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if marker != mediaTokenSuffix {
		wfID, rel := r.PathValue("wf_id"), r.PathValue("path")
		if wfID != "" && rel != "" {
			return wfID, rel, rawPath, true
		}
	}
	if !strings.HasPrefix(rawPath, mediaRunsPrefix) {
		return "", "", rawPath, false
	}
	rest := strings.TrimPrefix(rawPath, mediaRunsPrefix)
	if marker == mediaTokenSuffix {
		wfID, trimmed := strings.CutSuffix(rest, mediaTokenSuffix)
		if !trimmed || strings.Contains(wfID, "/") {
			return "", "", rawPath, false
		}
		return wfID, "", rawPath, true
	}
	i := strings.Index(rest, mediaMediaMarker)
	if i <= 0 || i+len(mediaMediaMarker) >= len(rest) {
		return "", "", rawPath, false
	}
	return rest[:i], rest[i+len(mediaMediaMarker):], rawPath, true
}

// containsEncodedTraversal reports percent-encoded path escapes.
// Pre-conditions: rawPath is the undecoded request path. Post-conditions: true
// whenever %2e, %2f, %5c or %00 appear in any case.
func containsEncodedTraversal(rawPath string) bool {
	lower := strings.ToLower(rawPath)
	for _, needle := range []string{"%2e", "%2f", "%5c", "%00"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

// writeMediaMeta writes the content description headers shared by every 200 and
// 206 response. Pre-conditions: contentType is non-empty, size >= 0, etag and
// lastModified may be empty or zero. Post-conditions: Content-Type and
// Content-Length are always set, ETag and Last-Modified only when known.
func writeMediaMeta(w http.ResponseWriter, contentType string, size int64, etag string, lastModified time.Time) {
	h := w.Header()
	h.Set("Content-Type", contentType)
	if size >= 0 {
		h.Set("Content-Length", strconv.FormatInt(size, 10))
	}
	if etag != "" {
		h.Set("ETag", etag)
	}
	if !lastModified.IsZero() {
		h.Set("Last-Modified", lastModified.UTC().Format(http.TimeFormat))
	}
}

// writeMediaStoreError maps storage failures onto status codes.
// Pre-conditions: err is a non-nil store error. Post-conditions: ErrNotFound
// yields 404, cancellation or deadlines 504, anything else 502.
func writeMediaStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, s3store.ErrNotFound):
		http.Error(w, "media not found", http.StatusNotFound)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "media upstream timeout", http.StatusGatewayTimeout)
	default:
		http.Error(w, "media upstream failure", http.StatusBadGateway)
	}
}

// mediaContentType falls back to the key extension when upstream omits it.
// Pre-conditions: key is the validated object key. Post-conditions: returns
// declared when non-empty, otherwise s3store.InferContentType(key).
func mediaContentType(declared, key string) string {
	if strings.TrimSpace(declared) != "" {
		return declared
	}
	return s3store.InferContentType(key)
}

// sanitizeMediaName derives a safe download filename. Pre-conditions: relPath
// is a run-relative artifact path. Post-conditions: the result keeps only
// [A-Za-z0-9._-] characters and is never empty, so it is safe inside a quoted
// Content-Disposition.
func sanitizeMediaName(relPath string) string {
	name := path.Base(strings.ReplaceAll(relPath, "\\", "/"))
	var b strings.Builder
	for _, rn := range name {
		switch {
		case rn == '.' || rn == '_' || rn == '-' ||
			rn >= 'a' && rn <= 'z' || rn >= 'A' && rn <= 'Z' || rn >= '0' && rn <= '9':
			b.WriteRune(rn)
		default:
			b.WriteRune('_')
		}
	}
	if out := strings.Trim(b.String(), "."); out != "" {
		return out
	}
	return "media"
}
