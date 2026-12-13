# Milestone M07 Specification: SeaweedFS S3 Client & HTTP Range Reader

**Target Repository:** `/home/tron/workspace/youtube-factory`
**Branch:** `feat/youtube-factory-v1`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `go.mod` and `go.sum` (add `aws-sdk-go-v2` dependencies)
- `internal/s3store/client.go`
- `internal/s3store/client_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/s3store && go vet ./internal/s3store/... && go test -v -race ./internal/s3store/...
```

---

## 1. Module & Dependency Contract (`go.mod` / `go.sum`)

- Module path: `github.com/paulojauregui/youtube-factory`
- Go toolchain directive: `go 1.27` (normalize with `go mod edit -go=1.27` if `go get` bumps it to a patch version).
- Add direct `aws-sdk-go-v2` dependencies (verified versions on `proxy.golang.org`):
  - `github.com/aws/aws-sdk-go-v2@v1.49.0`
  - `github.com/aws/aws-sdk-go-v2/credentials@v1.21.7`
  - `github.com/aws/aws-sdk-go-v2/service/s3@v1.117.1`
  - `github.com/aws/smithy-go@v1.28.13`
- Do NOT import `github.com/aws/aws-sdk-go-v2/config` (avoid host `~/.aws` and EC2 IMDS probing); construct `aws.Config` directly with `Region` and `credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")`, then initialize `*s3.Client` via `s3.NewFromConfig`.
- Zero external test/mock libraries (`testify`, `gomock`, etc. are prohibited); use pure Go consumer-defined interface `S3API` + in-package mocks + `net/http/httptest`.
- Run `go mod edit -go=1.27 && go mod tidy && go mod verify` after implementing `internal/s3store/client.go` and `internal/s3store/client_test.go`.

---

## 2. General Engineering Invariants (`internal/s3store/client.go`)

1. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
2. **Zero Emojis:** No emojis anywhere in source code, comments, error messages, or tests.
3. **Secret Hygiene:** Never echo `AccessKey` or `SecretKey` in error messages, struct formatting, or logs. Never retain plaintext secret fields on exported structs.
4. **SeaweedFS S3 Compatibility:** Configure `s3.NewFromConfig` with:
   - `o.BaseEndpoint = aws.String(cfg.Endpoint)`
   - `o.UsePathStyle = cfg.UsePathStyle`
   - `o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired`
   - `o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired`
   (Prevents AWS SDK v2 default `aws-chunked` trailing CRC32 checksum headers from breaking SeaweedFS S3.)
5. **Custom HTTP Transport:** Default `*http.Client` uses a cloned/configured `*http.Transport` with `DialContext` timeout `10s`, `TLSHandshakeTimeout: 10s`, `ResponseHeaderTimeout: 30s`, `IdleConnTimeout: 90s`, and NO hard `http.Client.Timeout` (so large streaming MP4 downloads/uploads respect caller `ctx` cancellation).
6. **Concurrency Safety:** `*Client` is immutable after construction and safe for concurrent calls across goroutines.

---

## 3. Constants & Sentinel Errors

### 3.1 Constants
```go
const (
	MetadataKeySHA256          = "sha256"
	ContentTypeJSON            = "application/json; charset=utf-8"
	ContentTypeOctetStream     = "application/octet-stream"
	AcceptRangesBytes          = "bytes"
	DefaultMaxJSONBytes  int64 = 16 << 20
)
```

### 3.2 Sentinel Errors
Callers MUST classify failures using `errors.Is`:
```go
var (
	ErrNotFound         = errors.New("s3store: object or bucket not found")
	ErrInvalidRange     = errors.New("s3store: invalid or unsatisfiable byte range")
	ErrInvalidKey       = errors.New("s3store: invalid object key")
	ErrInvalidInput     = errors.New("s3store: invalid input")
	ErrChecksumMismatch = errors.New("s3store: sha256 checksum mismatch")
)
```

---

## 4. Consumer Interface & Options

### 4.1 `S3API` Interface
Satisfied natively by `*s3.Client`:
```go
type S3API interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	CreateBucket(ctx context.Context, params *s3.CreateBucketInput, optFns ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
}
```

### 4.2 `ClientOption`
```go
type ClientOption func(*clientOptions)
```
- `WithHTTPClient(hc *http.Client) ClientOption`: overrides the default HTTP client when `hc != nil`.
- `WithMaxJSONBytes(n int64) ClientOption`: overrides `DefaultMaxJSONBytes` when `n > 0`.

---

## 5. Core Data Types & Range Helpers

### 5.1 `ObjectMeta`
```go
type ObjectMeta struct {
	Key          string
	Size         int64
	ContentType  string
	ETag         string
	SHA256       string
	LastModified time.Time
	Metadata     map[string]string
	AcceptRanges string
}
```
- `ETag`: surrounding double quotes `"` trimmed.
- `SHA256`: lowercase hex from metadata `sha256` lookup (case-insensitive key lookup).
- `Metadata`: fresh lowercase-keyed copy of returned metadata (never shares map references with SDK output).

### 5.2 `PutResult`
```go
type PutResult struct {
	Key         string
	Size        int64
	SHA256      string
	ETag        string
	ContentType string
}
```
- `ETag`: surrounding double quotes `"` trimmed.

### 5.3 `ByteRange`
```go
type ByteRange struct {
	Start        int64
	End          int64
	HasEnd       bool
	SuffixLength int64
}
```
- `ParseByteRange(header string) (ByteRange, error)`:
  - Parses a single RFC 9110 `bytes=...` header (`bytes=start-end`, `bytes=start-`, `bytes=-N` with `N > 0`).
  - Trims surrounding whitespace; matches `bytes=` prefix case-insensitively or strictly lowercase (`bytes=`, normalize prefix handling cleanly, reject non-`bytes` units).
  - Rejects empty spec, multi-range (contains `,`), extra hyphens, signs (`+`/`-` inside numbers), non-digits, `bytes=-0`, or `end < start` with `ErrInvalidRange`.
- `(r ByteRange) Header() string`:
  - Formats canonical `bytes=...` header (`bytes=-<SuffixLength>`, `bytes=<Start>-<End>`, or `bytes=<Start>-`).
- `(r ByteRange) Resolve(totalSize int64) (first, last int64, err error)`:
  - Returns `ErrInvalidRange` when `totalSize <= 0`, `Start < 0`, `SuffixLength < 0`, or invalid field combination.
  - For suffix range (`SuffixLength > 0`): `first = max(0, totalSize - SuffixLength)`, `last = totalSize - 1`.
  - For explicit range: if `Start >= totalSize`, returns `ErrInvalidRange`. If `HasEnd`: `if End < Start` returns `ErrInvalidRange`; clamps `last = min(End, totalSize - 1)`. If `!HasEnd`: `last = totalSize - 1`.

### 5.4 `RangeObject`
```go
type RangeObject struct {
	Body          io.ReadCloser
	ContentLength int64
	TotalSize     int64
	RangeStart    int64
	RangeEnd      int64
	ContentRange  string
	ContentType   string
	ETag          string
	SHA256        string
	LastModified  time.Time
	AcceptRanges  string
	Partial       bool
}
```
- `(r *RangeObject) Close() error`: nil-safe (`if r == nil || r.Body == nil { return nil }`; closes `r.Body`).

---

## 6. Constructors & Methods on `*Client`

### 6.1 Constructors
- `New(cfg config.S3Config, opts ...ClientOption) (*Client, error)`:
  - Validates `cfg`:
    - `Endpoint`: valid `http` or `https` URL with non-empty host.
    - `Bucket`: non-empty after trim.
    - `Region`: non-empty after trim.
    - `AccessKey`: non-empty after trim (error must never echo value).
    - `SecretKey`: non-empty after trim (error must never echo value).
  - Constructs custom `*http.Client` (unless overridden by `WithHTTPClient`) with `*http.Transport` configured with `DialContext` timeout `10s`, `TLSHandshakeTimeout: 10s`, `ResponseHeaderTimeout: 30s`, `IdleConnTimeout: 90s`, and no `http.Client.Timeout`.
  - Builds `aws.Config` directly (no `aws-sdk-go-v2/config`) with `Region`, `Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")`, and `HTTPClient`.
  - Creates `*s3.Client` via `s3.NewFromConfig` setting:
    - `o.BaseEndpoint = aws.String(cfg.Endpoint)`
    - `o.UsePathStyle = cfg.UsePathStyle`
    - `o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired`
    - `o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired`
- `NewWithAPI(bucket string, api S3API, opts ...ClientOption) (*Client, error)`:
  - Validates non-empty `bucket` (after trim) and non-nil `api`.

### 6.2 Client Methods
- `(c *Client) Bucket() string`
- `(c *Client) HealthCheck(ctx context.Context) error`:
  - Calls `HeadBucket` for `c.bucket`; maps 404/`NotFound`/`NoSuchBucket` to `ErrNotFound`.
- `(c *Client) EnsureBucket(ctx context.Context) error`:
  - Calls `HeadBucket`; if `ErrNotFound`, calls `CreateBucket`; treats `BucketAlreadyOwnedByYou` and `BucketAlreadyExists` as `nil`.
- `(c *Client) PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*PutResult, error)`:
  - Validates `key` (`ValidateKey`) and `body != nil` (`ErrInvalidInput`).
  - Computes SHA-256 hex digest and exact byte size BEFORE issuing `PutObject`:
    - If `body` implements `io.ReadSeeker`: records current offset via `Seek(0, io.SeekCurrent)`, streams into `sha256.New()` via `io.Copy`, seeks back to recorded offset via `Seek(offset, io.SeekStart)`, and passes `rs` directly as `Body` (zero full-file RAM buffer for `*os.File`).
    - Otherwise: reads into memory while hashing (`io.TeeReader` or `io.MultiWriter`) and wraps in `bytes.NewReader`.
  - Copies caller `metadata` into a fresh lowercase-keyed map (never mutating caller's map) and sets `meta[MetadataKeySHA256] = sumHex`.
  - Defaults blank `contentType` to `ContentTypeOctetStream`.
  - Calls `api.PutObject` with `Bucket`, `Key`, `Body`, `ContentLength: aws.Int64(size)`, `ContentType: aws.String(ct)`, `Metadata: meta`.
  - Returns `&PutResult{Key: key, Size: size, SHA256: sumHex, ETag: trimETag(out.ETag), ContentType: ct}`.
- `(c *Client) GetObject(ctx context.Context, key string) (io.ReadCloser, ObjectMeta, error)`:
  - Validates `key`, calls `api.GetObject`, maps 404 to `ErrNotFound`, returns `(out.Body, meta, nil)`.
- `(c *Client) GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, ObjectMeta, error)`:
  - Calls `GetObject`, defers `body.Close()`, reads all bytes, and if `verifyChecksum && meta.SHA256 != ""`, verifies SHA-256 and returns `ErrChecksumMismatch` on mismatch.
- `(c *Client) HeadObject(ctx context.Context, key string) (ObjectMeta, error)`:
  - Validates `key`, calls `api.HeadObject`, maps 404 to `ErrNotFound`, returns populated `ObjectMeta`.
- `(c *Client) DeleteObject(ctx context.Context, key string) error`:
  - Validates `key`, calls `api.DeleteObject`.
- `(c *Client) PutJSON(ctx context.Context, key string, v any) (*PutResult, error)`:
  - Rejects `v == nil` (`ErrInvalidInput`), marshals JSON, calls `PutObject` with `ContentTypeJSON`.
- `(c *Client) GetJSON(ctx context.Context, key string, dst any) (ObjectMeta, error)`:
  - Rejects `dst == nil` (`ErrInvalidInput`), calls `GetObject`, reads at most `c.maxJSONBytes + 1` bytes using `io.LimitReader` (returning error wrapping `ErrInvalidInput` if payload exceeds `c.maxJSONBytes`), verifies SHA-256 if `meta.SHA256 != ""` (returning `ErrChecksumMismatch` on mismatch), unmarshals into `dst`.
- `(c *Client) OpenRange(ctx context.Context, key string, rangeHeader string) (*RangeObject, error)`:
  - Validates `key`.
  - When `strings.TrimSpace(rangeHeader) == ""`:
    - Calls `api.GetObject` without `Range`.
    - Maps 404 to `ErrNotFound`.
    - Returns `RangeObject` with `Partial: false`, `AcceptRanges: AcceptRangesBytes`, `ContentLength: size`, `TotalSize: size`, `RangeStart: 0`, `RangeEnd: max(size-1, 0)` (`0` when `size == 0`), `ContentRange: ""`.
  - When `strings.TrimSpace(rangeHeader) != ""`:
    - Parses `rangeHeader` with `ParseByteRange` (returns `ErrInvalidRange` immediately on syntax errors without calling S3).
    - Calls `api.GetObject` with `Range: aws.String(br.Header())`.
    - Maps 404 to `ErrNotFound`, 416/`InvalidRange`/`RequestedRangeNotSatisfiable` to `ErrInvalidRange`.
    - Parses `Content-Range` (`bytes start-end/total` or `bytes start-end/*`) when present:
      - Returns `ErrInvalidRange` if `Content-Range` is present and malformed.
      - Populates `RangeStart`, `RangeEnd`, `TotalSize`, `ContentRange`, `Partial: true`, `AcceptRanges: AcceptRangesBytes`.
    - If `Content-Range` is omitted by a mock: resolves bounds safely from `br` and `ContentLength` without panicking (`Partial: true`, `AcceptRanges: AcceptRangesBytes`).

---

## 7. Checksum, Key Validation & Section 3.1 Artifact Key Helpers

### 7.1 Checksum & Key Helpers
- `ComputeSHA256(r io.Reader) (hexDigest string, size int64, err error)`:
  - Returns `ErrInvalidInput` if `r == nil`.
- `VerifySHA256(r io.Reader, expectedHex string) (actualHex string, size int64, err error)`:
  - Returns `ErrInvalidInput` if `r == nil` or `expectedHex` is not a valid 64-character hex string.
  - Compares lowercase hex digests using constant-time or exact comparison; returns `ErrChecksumMismatch` on mismatch.
- `ValidateKey(key string) error`:
  - Rejects empty/whitespace, leading or trailing `/`, `\`, `//`, `.` or `..` path segments, or ASCII control chars (`< 0x20` or `0x7f`) with `ErrInvalidKey`.
- `InferContentType(key string) string`:
  - Maps extensions (case-insensitive): `.mp4` -> `video/mp4`, `.wav` -> `audio/wav`, `.png` -> `image/png`, `.jpg`/`.jpeg` -> `image/jpeg`, `.json` -> `application/json`, `.ass` -> `text/plain; charset=utf-8`, `.cube` -> `text/plain; charset=utf-8`, `.txt` -> `text/plain; charset=utf-8`, fallback `ContentTypeOctetStream`.

### 7.2 Section 3.1 Canonical Artifact Key Builders
All builders validate `workflowID` (non-empty, no `/`, no `\`, no `..`, no control chars) and positive `>= 1` indices (`version`, `scene`, `attempt`, `candidate`), returning `ErrInvalidKey` / `ErrInvalidInput` on violation:
- `RunKey(workflowID, relPath string) (string, error)` -> `runs/<workflowID>/<relPath>`
- `StageSpecKey(workflowID, stage string, attempt int) (string, error)` -> `runs/<workflowID>/stages/<stage>_<attempt>_spec.json`
- `StageResultKey(workflowID, stage string, attempt int) (string, error)` -> `runs/<workflowID>/stages/<stage>_<attempt>_result.json`
- `ScriptKey(workflowID string, version int) (string, error)` -> `runs/<workflowID>/script_v<version>.json`
- `NarrationKey(workflowID string, version int) (string, error)` -> `runs/<workflowID>/narration_v<version>.wav`
- `WordTimingsKey(workflowID string) (string, error)` -> `runs/<workflowID>/word_timings.json`
- `SubtitlesKey(workflowID string, version int) (string, error)` -> `runs/<workflowID>/subtitles_v<version>.ass`
- `StockCandidateKey(workflowID string, scene, candidate int) (string, error)` -> `runs/<workflowID>/stock_candidates/scene_<02d>_<candidate>.mp4`
- `KeyframeKey(workflowID string, scene, version int) (string, error)` -> `runs/<workflowID>/keyframes/scene_<02d>_v<version>.png`
- `ClipKey(workflowID string, scene, version int) (string, error)` -> `runs/<workflowID>/clips/scene_<02d>_v<version>.mp4`
- `ThumbnailKey(workflowID string, version int) (string, error)` -> `runs/<workflowID>/thumbnail_v<version>.png`
- `ContactSheetKey(workflowID string, version int) (string, error)` -> `runs/<workflowID>/contact_sheet_v<version>.png`
- `AudioEnvelopeKey(workflowID string) (string, error)` -> `runs/<workflowID>/audio_envelope.json`
- `FinalVideoKey(workflowID string, version int) (string, error)` -> `runs/<workflowID>/final_v<version>.mp4`

---

## 8. Error Classification Contract

Classify S3 errors cleanly via:
1. Typed AWS S3 errors (`*types.NoSuchKey`, `*types.NotFound`, `*types.NoSuchBucket`, `*types.BucketAlreadyExists`, `*types.BucketAlreadyOwnedByYou`).
2. `smithy.APIError` codes (`NotFound`, `NoSuchKey`, `NoSuchBucket`, `404` -> `ErrNotFound`; `InvalidRange`, `RequestedRangeNotSatisfiable`, `416` -> `ErrInvalidRange`; `BucketAlreadyOwnedByYou`, `BucketAlreadyExists` -> already exists).
3. `*smithyhttp.ResponseError` HTTP status codes (`404` -> `ErrNotFound`; `416` -> `ErrInvalidRange`).

---

## 9. Unit & Wire Tests (`internal/s3store/client_test.go`)

1. `New` config validation (valid config, invalid endpoint/scheme, missing bucket/region/access/secret) + secret non-leakage assertion (error text never contains secret values).
2. `NewWithAPI` validation (empty bucket, nil API).
3. `HealthCheck` & `EnsureBucket` (exists, missing -> creates, `BucketAlreadyOwnedByYou` idempotency, unexpected error propagation).
4. `PutObject` with both `io.ReadSeeker` (including non-zero starting offset) and non-seekable `io.Reader` (`io.NopCloser` / custom reader), zero-byte object, caller metadata copy immutability + lowercase keys, SHA-256 metadata calculation, default content-type.
5. `GetObject` & `GetObjectBytes` (nominal, `verifyChecksum=true` pass, `verifyChecksum=true` corrupt payload -> `ErrChecksumMismatch`, 404 -> `ErrNotFound`, case-insensitive `SHA256` metadata key).
6. `HeadObject` & `DeleteObject` (nominal, 404 -> `ErrNotFound`, invalid key -> `ErrInvalidKey`).
7. `PutJSON` & `GetJSON` round-trip, checksum mismatch rejection, oversized payload (`WithMaxJSONBytes`) rejection, invalid JSON decode error, nil `v`/`dst` rejection.
8. `ParseByteRange` & `ByteRange.Resolve` table tests covering closed (`0-99`), open-ended (`100-`), suffix (`-50`, suffix > totalSize), clamped end (`0-9999`), empty, non-bytes unit, multi-range, inverted range, `bytes=-0`, `+5`, negative start, zero-byte totalSize.
9. `OpenRange` with mocked `S3API`: full object (empty range header -> `Partial: false`), closed range (`bytes=0-9` -> `Partial: true`, parsed `ContentRange`, `RangeStart`, `RangeEnd`, `TotalSize`), open-ended range, suffix range, invalid range header (rejected locally before calling S3), S3 416 `InvalidRange` -> `ErrInvalidRange`, S3 404 -> `ErrNotFound`, nil-safe `Close()`.
10. Real Wire-Level `httptest.Server` test with `s3store.New`: proves path-style request URLs (`/<bucket>/<key>`), `x-amz-meta-sha256` header on PUT, exact `Content-Length`, `Range: bytes=0-9` -> HTTP `206 Partial Content` + `Content-Range` decoding, and wire HTTP `404` / `416` mapping to `ErrNotFound` / `ErrInvalidRange`.
11. Key validation (`ValidateKey`), `RunKey` traversal rejection (`../etc/passwd`, `a//b`, `\`, leading `/`, control chars), all Section 3.1 artifact key helpers, and `InferContentType`.
12. Concurrent goroutine access under `-race` (`PutObject`, `GetObject`, `HeadObject`, `OpenRange`, `PutJSON`, `GetJSON`).
