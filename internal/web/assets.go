// Package web implements the dashboard asset layer: an embedded, read-only
// static file tree (design-token CSS and the vendored htmx bundle), the
// template tree, integrity helpers, and the security-header middleware that
// wraps every served response.
//
// All assets are compiled into the binary with go:embed so that the runtime
// image needs no on-disk asset directory and no external CDN dependency.
package web

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
)

// EmbeddedFS holds the compile-time snapshot of every dashboard asset.
//
// The tree is rooted at this package directory, so keys are of the form
// "static/css/tokens.css" and "templates/README.md".
//
// Pre-conditions:
//   - The directories "static/" and "templates/" exist under this package
//     directory at build time and are non-empty, otherwise the go tool
//     rejects the embed directive and the package does not compile.
//
// Post-conditions:
//   - EmbeddedFS is immutable for the lifetime of the process and is safe
//     for concurrent reads from any number of goroutines.
//   - No file handle or on-disk path is retained: callers never depend on
//     the working directory or on files shipped in the container image.
//
//go:embed static/* templates/*
var EmbeddedFS embed.FS

// Asset, cache-policy, and security-header constants shared by the static
// handler, the template layer, and the tests.
//
// Pre-conditions:
//   - None: these values are compile-time literals and are never mutated.
//
// Post-conditions:
//   - StaticURLPrefix is the only URL namespace served by StaticHandler.
//   - TokensCSSPath and HTMXAssetPath are slash-separated paths relative to
//     the embedded "static/" root and are accepted by ReadStaticAsset.
//   - HTMXExpectedSHA256 and HTMXExpectedBytes are the authoritative
//     integrity values for the vendored htmx release named by HTMXVersion.
//   - StrictCSPHeader contains no allow-listed external origin, so every
//     served document can only load same-origin resources.
const (
	StaticURLPrefix             = "/static/"
	TokensCSSPath               = "css/tokens.css"
	HTMXVersion                 = "2.0.4"
	HTMXAssetPath               = "vendor/htmx-2.0.4.min.js"
	HTMXExpectedSHA256          = "e209dda5c8235479f3166defc7750e1dbcd5a5c1808b7792fc2e6733768fb447"
	HTMXExpectedBytes           = 50917
	StrictCSPHeader             = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self'; connect-src 'self'; font-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
	CacheControlStatic          = "public, max-age=3600"
	CacheControlVendorImmutable = "public, max-age=31536000, immutable"
)

// Sentinel errors returned by this package. Callers must classify failures
// with errors.Is rather than by comparing error strings.
//
// Pre-conditions:
//   - None: these values are package-level and immutable.
//
// Post-conditions:
//   - ErrInvalidAssetPath is returned only for syntactically rejected
//     relative paths, before any lookup is attempted.
//   - ErrAssetNotFound is returned only after a well-formed relative path
//     failed to resolve to an embedded regular file.
//   - Wrapping preserves the underlying cause, so errors.Is(err,
//     fs.ErrNotExist) still holds for missing assets.
var (
	ErrInvalidAssetPath = errors.New("web: invalid asset path")
	ErrAssetNotFound    = errors.New("web: embedded asset not found")
)

// embeddedStaticAsset is one pre-rendered response for an indexed file.
//
// Pre-conditions:
//   - Values are produced only by buildStaticIndex and are never mutated
//     after construction.
//
// Post-conditions:
//   - data holds the full asset bytes, so serving never touches the FS.
//   - etag is a strong quoted validator derived from the SHA-256 of data.
//   - contentType and cacheControl are already normalised and are copied
//     verbatim into response headers.
type embeddedStaticAsset struct {
	data         []byte
	etag         string
	contentType  string
	cacheControl string
}

// StaticFS returns the embedded subtree rooted at "static/".
//
// Pre-conditions:
//   - None; the function takes no arguments and mutates nothing.
//
// Post-conditions:
//   - On success the returned fs.FS is rooted at the embedded "static/"
//     directory, so "css/tokens.css" resolves to the design-token sheet.
//   - On failure a non-nil error is returned and the returned fs.FS is nil.
//   - The returned fs.FS is read-only and safe for concurrent use.
func StaticFS() (fs.FS, error) {
	sub, err := fs.Sub(EmbeddedFS, "static")
	if err != nil {
		return nil, fmt.Errorf("web: open embedded static tree: %w", err)
	}
	return sub, nil
}

// TemplatesFS returns the embedded subtree rooted at "templates/".
//
// Pre-conditions:
//   - None; the function takes no arguments and mutates nothing.
//
// Post-conditions:
//   - On success the returned fs.FS is rooted at the embedded "templates/"
//     directory and holds the server-rendered template sources.
//   - On failure a non-nil error is returned and the returned fs.FS is nil.
//   - The returned fs.FS is read-only and safe for concurrent use.
func TemplatesFS() (fs.FS, error) {
	sub, err := fs.Sub(EmbeddedFS, "templates")
	if err != nil {
		return nil, fmt.Errorf("web: open embedded template tree: %w", err)
	}
	return sub, nil
}

// ReadStaticAsset returns the bytes of one file under the embedded static
// root. relPath is slash-separated and relative to "static/", for example
// "css/tokens.css".
//
// Pre-conditions:
//   - relPath is expected to be a cleaned, root-relative path; anything
//     else is rejected rather than sanitised.
//
// Post-conditions:
//   - Returns ErrInvalidAssetPath, wrapped with the offending path, when
//     relPath is empty, starts with "/", contains a backslash, contains a
//     "." or ".." segment, fails fs.ValidPath, or differs from
//     path.Clean(relPath). No lookup happens in that case.
//   - Returns ErrAssetNotFound, wrapped around the fs.ErrNotExist cause,
//     when relPath is well-formed but no such embedded file exists.
//   - On success the returned slice is a fresh copy owned by the caller and
//     err is nil; mutating it cannot affect later reads or served content.
//   - The function is safe for concurrent use and never blocks on a lock.
func ReadStaticAsset(relPath string) ([]byte, error) {
	if err := validateAssetPath(relPath); err != nil {
		return nil, err
	}

	staticFS, err := StaticFS()
	if err != nil {
		return nil, err
	}

	data, err := fs.ReadFile(staticFS, relPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %q: %w", ErrAssetNotFound, relPath, err)
		}
		return nil, fmt.Errorf("web: read embedded asset %q: %w", relPath, err)
	}
	return data, nil
}

// AssetSHA256 returns the lowercase hexadecimal SHA-256 digest of the
// embedded static asset at relPath.
//
// Pre-conditions:
//   - relPath must satisfy the validation rules of ReadStaticAsset.
//
// Post-conditions:
//   - Returns exactly 64 characters matching [0-9a-f]{64} on success, with a
//     nil error.
//   - Propagates ErrInvalidAssetPath and ErrAssetNotFound from
//     ReadStaticAsset, wrapped with context, and returns an empty string
//     alongside the error.
//   - The digest is a pure function of the embedded bytes, so repeated calls
//     are stable across processes and goroutines.
func AssetSHA256(relPath string) (string, error) {
	data, err := ReadStaticAsset(relPath)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// SecurityHeadersMiddleware returns a handler that attaches the hardened
// response headers from StrictCSPHeader and friends to every response before
// delegating to next.
//
// Pre-conditions:
//   - next may be nil, in which case http.NotFoundHandler is wrapped.
//   - next must be safe for concurrent use if the returned handler is shared
//     across goroutines.
//
// Post-conditions:
//   - Every response carries Content-Security-Policy equal to
//     StrictCSPHeader, X-Content-Type-Options equal to "nosniff",
//     X-Frame-Options equal to "DENY", and Referrer-Policy equal to
//     "no-referrer".
//   - The headers are set before next.ServeHTTP runs, so handlers that write
//     immediately (including http.NotFoundHandler) still emit them.
//   - The middleware holds no state and is safe for concurrent use.
func SecurityHeadersMiddleware(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Content-Security-Policy", StrictCSPHeader)
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("X-Frame-Options", "DENY")
		header.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

// StaticHandler returns the handler that serves the embedded static tree
// under StaticURLPrefix.
//
// The whole tree is walked once, at construction time, into an immutable map
// from slash-separated relative path to a pre-rendered embeddedStaticAsset.
// Request serving performs a single map read and never touches the
// filesystem, a mutex, or a shared mutable value.
//
// Pre-conditions:
//   - The embedded tree is complete at build time; no asset is added or
//     removed after construction.
//   - The returned handler is shared freely rather than recreated per
//     request, and any next handler used alongside it is concurrency safe.
//
// Post-conditions:
//   - Only GET and HEAD are served; any other method receives 405 Method Not
//     Allowed with "Allow: GET, HEAD".
//   - A request whose path does not start with StaticURLPrefix, or whose
//     trimmed remainder is empty, ends with "/", fails fs.ValidPath, or is
//     absent from the index (including directory paths) receives 404 Not
//     Found. Directory listings and path traversal are therefore impossible.
//   - Successful responses carry deterministic Content-Type, Cache-Control
//     (CacheControlVendorImmutable for keys under "vendor/", otherwise
//     CacheControlStatic), a strong ETag, and Content-Length, plus every
//     header from SecurityHeadersMiddleware.
//   - A matching If-None-Match (comma-separated tokens, compared after
//     trimming, or a "*" wildcard) yields 304 Not Modified with an empty
//     body.
//   - HEAD responses carry the same headers as GET with an empty body.
//   - If the embedded tree cannot be indexed, which cannot happen in a
//     well-formed build, the returned handler answers 500 Internal Server
//     Error for every request instead of panicking.
//   - The handler is safe for concurrent use across goroutines and is
//     verified under "go test -race".
func StaticHandler() http.Handler {
	index, err := buildStaticIndex()
	if err != nil {
		unavailable := err
		return SecurityHeadersMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, fmt.Sprintf("web: static index unavailable: %v", unavailable), http.StatusInternalServerError)
		}))
	}

	return SecurityHeadersMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet, http.MethodHead:
		default:
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !strings.HasPrefix(r.URL.Path, StaticURLPrefix) {
			http.NotFound(w, r)
			return
		}
		key := strings.TrimPrefix(r.URL.Path, StaticURLPrefix)
		if key == "" || strings.HasSuffix(key, "/") || !fs.ValidPath(key) {
			http.NotFound(w, r)
			return
		}

		asset, ok := index[key]
		if !ok {
			http.NotFound(w, r)
			return
		}

		header := w.Header()
		header.Set("Content-Type", asset.contentType)
		header.Set("Cache-Control", asset.cacheControl)
		header.Set("ETag", asset.etag)

		if ifNoneMatch := r.Header.Get("If-None-Match"); ifNoneMatch != "" && etagMatches(ifNoneMatch, asset.etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		header.Set("Content-Length", strconv.Itoa(len(asset.data)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		// Headers are already flushed, so a write failure can only surface to
		// the client as a truncated body; there is nothing left to report.
		_, _ = w.Write(asset.data)
	}))
}

// validateAssetPath enforces the syntactic contract for paths relative to the
// embedded static root.
//
// Pre-conditions:
//   - relPath is caller-supplied and must be treated as untrusted input.
//
// Post-conditions:
//   - Returns nil only for a cleaned, root-relative, slash-separated path
//     with no "." or ".." segment and no backslash.
//   - Otherwise returns ErrInvalidAssetPath wrapped with the offending value;
//     no filesystem lookup is attempted by this function.
func validateAssetPath(relPath string) error {
	if relPath == "" {
		return fmt.Errorf("%w: path is empty", ErrInvalidAssetPath)
	}
	if strings.HasPrefix(relPath, "/") {
		return fmt.Errorf("%w: %q must not start with %q", ErrInvalidAssetPath, relPath, "/")
	}
	if strings.Contains(relPath, "\\") {
		return fmt.Errorf("%w: %q must not contain a backslash", ErrInvalidAssetPath, relPath)
	}
	for _, segment := range strings.Split(relPath, "/") {
		if segment == "." || segment == ".." {
			return fmt.Errorf("%w: %q must not contain a %q segment", ErrInvalidAssetPath, relPath, segment)
		}
	}
	if !fs.ValidPath(relPath) {
		return fmt.Errorf("%w: %q is not a valid fs path", ErrInvalidAssetPath, relPath)
	}
	if cleaned := path.Clean(relPath); cleaned != relPath {
		return fmt.Errorf("%w: %q is not cleaned, expected %q", ErrInvalidAssetPath, relPath, cleaned)
	}
	return nil
}

// buildStaticIndex walks the embedded static tree once and pre-renders the
// response metadata for every regular file.
//
// Pre-conditions:
//   - EmbeddedFS must contain the "static/" subtree.
//
// Post-conditions:
//   - The returned map is keyed by slash-separated paths relative to
//     "static/", with no leading or trailing slash.
//   - Every value is fully populated and never mutated again, so concurrent
//     readers of the map and its byte slices need no synchronisation.
//   - Directories and other non-regular entries are omitted, so a directory
//     key can never be served.
//   - Keys under "vendor/" carry CacheControlVendorImmutable and every other
//     key carries CacheControlStatic.
//   - On any walk or read failure a non-nil error and a nil map are returned.
func buildStaticIndex() (map[string]embeddedStaticAsset, error) {
	staticFS, err := StaticFS()
	if err != nil {
		return nil, err
	}

	index := make(map[string]embeddedStaticAsset)
	walkErr := fs.WalkDir(staticFS, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("web: walk embedded static tree at %q: %w", p, err)
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}

		data, readErr := fs.ReadFile(staticFS, p)
		if readErr != nil {
			return fmt.Errorf("web: read embedded asset %q: %w", p, readErr)
		}

		digest := sha256.Sum256(data)
		hexDigest := hex.EncodeToString(digest[:])

		cacheControl := CacheControlStatic
		if strings.HasPrefix(p, "vendor/") {
			cacheControl = CacheControlVendorImmutable
		}

		index[p] = embeddedStaticAsset{
			data:         data,
			etag:         fmt.Sprintf("\"%s\"", hexDigest[:16]),
			contentType:  staticContentType(p),
			cacheControl: cacheControl,
		}
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	return index, nil
}

// staticContentType maps an asset path to the Content-Type value to serve.
//
// Pre-conditions:
//   - name is a slash-separated path with an optional dot-separated
//     extension; the lookup is extension based only and ignores directories.
//
// Post-conditions:
//   - ".css" yields "text/css; charset=utf-8", ".js" yields
//     "text/javascript; charset=utf-8", ".svg" yields "image/svg+xml", and
//     ".json" yields "application/json; charset=utf-8", regardless of the
//     host environment.
//   - Any other extension falls back to mime.TypeByExtension and finally to
//     "application/octet-stream", so the result is never empty and never
//     guessed from file contents.
//   - The mapping is pure and therefore safe for concurrent use.
func staticContentType(name string) string {
	ext := strings.ToLower(path.Ext(name))
	switch ext {
	case ".css":
		return "text/css; charset=utf-8"
	case ".js":
		return "text/javascript; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".json":
		return "application/json; charset=utf-8"
	}
	if ext != "" {
		if served := mime.TypeByExtension(ext); served != "" {
			return served
		}
	}
	return "application/octet-stream"
}

// etagMatches reports whether an If-None-Match header value matches etag.
//
// Pre-conditions:
//   - headerValue is the raw, comma-separated If-None-Match header and may be
//     empty; etag is a strong quoted validator as built by buildStaticIndex.
//
// Post-conditions:
//   - Returns true when any token, after trimming surrounding whitespace and
//     an optional "W/" weak prefix, equals etag, or when the header contains
//     the "*" wildcard.
//   - Returns false for an empty or token-less header; the function never
//     mutates its arguments and is safe for concurrent use.
func etagMatches(headerValue string, etag string) bool {
	for _, token := range strings.Split(headerValue, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		if token == "*" {
			return true
		}
		if strings.EqualFold(token, "W/"+etag) {
			return true
		}
		if token == etag {
			return true
		}
	}
	return false
}
