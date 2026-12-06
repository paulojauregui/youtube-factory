// Package s3store implements the SeaweedFS S3 object-storage client used by
// every youtube-factory render artifact (scripts, narration, subtitles,
// keyframes, clips, contact sheets and final MP4 masters).
//
// Design notes:
//
//   - The AWS SDK v2 config package is deliberately NOT imported. aws.Config
//     is built directly from config.S3Config with static credentials so the
//     control plane never touches ~/.aws profiles, shared credential files or
//     the EC2 IMDS endpoint during boot (both are sources of multi-second
//     startup stalls and surprising credential leakage in-cluster).
//
//   - SeaweedFS compatibility: the SDK now defaults to aws-chunked uploads
//     with trailing CRC32 checksum headers that the SeaweedFS S3 gateway
//     rejects. Both RequestChecksumCalculation and ResponseChecksumValidation
//     are therefore pinned to the "when required" modes.
//
//   - Large media streaming: the default *http.Client carries no hard
//     Timeout. Streaming a multi-hundred-megabyte MP4 must be bounded by the
//     caller's context, never by a global wall clock. Per-phase transport
//     timeouts (dial, TLS handshake, response header, idle) still detect dead
//     peers promptly.
//
//   - Testability: every client call goes through the consumer-defined S3API
//     interface, so unit tests inject in-package fakes without any external
//     mocking library, while wire-level tests drive a real *s3.Client against
//     net/http/httptest.
//
// Secret hygiene: AccessKey and SecretKey are consumed during construction
// only. They are never stored on any exported struct and never appear in an
// error message, log line or String() output.
package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// Protocol and storage constants shared by the client, the key builders and
// the pipeline layer above this package.
//
// Pre-conditions: none; these are compile-time invariants.
// Post-conditions:
//   - MetadataKeySHA256 is the single lowercase user-metadata key carrying the
//     hex SHA-256 of an object body; SeaweedFS returns it as x-amz-meta-sha256.
//   - DefaultMaxJSONBytes (16 MiB) bounds every GetJSON read so a corrupted or
//     adversarial object can never exhaust control-plane memory.
//   - AcceptRangesBytes is the value advertised for ranged reads.
const (
	MetadataKeySHA256            = "sha256"
	ContentTypeJSON              = "application/json; charset=utf-8"
	ContentTypeOctetStream       = "application/octet-stream"
	AcceptRangesBytes            = "bytes"
	DefaultMaxJSONBytes    int64 = 16 << 20
)

// Sentinel errors. Callers MUST classify failures with errors.Is rather than
// string comparison.
//
// Pre-conditions: none.
// Post-conditions:
//   - Errors never embed credentials, object bodies or raw S3 request bodies.
//   - ErrNotFound covers missing keys and missing buckets so callers do not
//     have to distinguish the two absence modes.
//   - ErrInvalidRange covers both locally rejected range syntax and a service
//     side 416 response.
var (
	ErrNotFound         = errors.New("s3store: object or bucket not found")
	ErrInvalidRange     = errors.New("s3store: invalid or unsatisfiable byte range")
	ErrInvalidKey       = errors.New("s3store: invalid object key")
	ErrInvalidInput     = errors.New("s3store: invalid input")
	ErrChecksumMismatch = errors.New("s3store: sha256 checksum mismatch")
)

// Transport tuning knobs for the default HTTP client. Grouped as constants so
// the liveness/throughput trade-off is documented once.
//
// Pre-conditions: none.
// Post-conditions:
//   - dialTimeout and tlsHandshakeTimeout bound connection establishment;
//     responseHeaderTimeout bounds time-to-first-byte without bounding the
//     duration of the body stream; idleConnTimeout reclaims keep-alive
//     connections before an intermediary drops them.
const (
	dialTimeout           = 10 * time.Second
	tlsHandshakeTimeout   = 10 * time.Second
	responseHeaderTimeout = 30 * time.Second
	idleConnTimeout       = 90 * time.Second
)

// rangePrefix is the canonical lowercase Range unit emitted by
// ByteRange.Header and matched case-insensitively by ParseByteRange.
//
// Pre-conditions: none.
// Post-conditions: always equal to AcceptRangesBytes followed by '='.
const rangePrefix = "bytes="

// S3API is the consumer-defined slice of the AWS S3 client used by Client.
//
// Pre-conditions: implemented natively by *s3.Client; no adapter required.
// Post-conditions:
//   - Client only ever calls these six operations, so fakes can cover the
//     entire surface area without reflection or generated mocks.
//   - Signatures match the SDK exactly, including the variadic optFns.
type S3API interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	HeadObject(ctx context.Context, params *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	CreateBucket(ctx context.Context, params *s3.CreateBucketInput, optFns ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
}

// clientOptions is the mutable accumulator behind ClientOption.
//
// Pre-conditions: only mutated inside ClientOption closures during
// construction.
// Post-conditions: httpClient is nil unless overridden (meaning "build the
// default tuned transport"); maxJSONBytes is always positive.
type clientOptions struct {
	httpClient   *http.Client
	maxJSONBytes int64
}

// ClientOption customises a Client at construction time.
//
// Pre-conditions: options are applied in argument order, last write wins.
// Post-conditions: a Client is fully initialised before New/NewWithAPI
// returns, so options never mutate a live client.
type ClientOption func(*clientOptions)

// WithHTTPClient overrides the default tuned *http.Client.
//
// Pre-conditions: hc must be a usable client (nil is ignored so a caller may
// pass a conditionally-built client without a branch).
// Post-conditions: the supplied client is used verbatim by the underlying
// *s3.Client; the caller retains ownership and must keep it goroutine safe.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(o *clientOptions) {
		if hc != nil {
			o.httpClient = hc
		}
	}
}

// WithMaxJSONBytes overrides DefaultMaxJSONBytes for GetJSON reads.
//
// Pre-conditions: n must be greater than zero to take effect; non-positive
// values are ignored so the safe default survives a misconfigured caller.
// Post-conditions: GetJSON rejects payloads strictly larger than n bytes with
// an error wrapping ErrInvalidInput.
func WithMaxJSONBytes(n int64) ClientOption {
	return func(o *clientOptions) {
		if n > 0 {
			o.maxJSONBytes = n
		}
	}
}

// ObjectMeta is the normalised, SDK-free projection of an object's metadata.
//
// Pre-conditions: populated only by this package from HeadObject or GetObject
// outputs.
// Post-conditions:
//   - ETag carries no surrounding double quotes.
//   - SHA256 is the lowercase hex digest read from the (case-insensitive)
//     MetadataKeySHA256 user-metadata entry, or "" when absent.
//   - Metadata is a freshly allocated lowercase-keyed copy; it never aliases
//     the SDK output map, so callers may mutate it freely.
//   - AcceptRanges is the server-advertised value, defaulting to
//     AcceptRangesBytes when the gateway omits the header on a full GET.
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

// PutResult reports the outcome of a successful upload.
//
// Pre-conditions: returned only by PutObject and PutJSON.
// Post-conditions: Size and SHA256 are measured locally from the body before
// the request is issued (never trusted from the gateway), ETag is
// quote-trimmed, and ContentType is the value actually sent on the wire.
type PutResult struct {
	Key         string
	Size        int64
	SHA256      string
	ETag        string
	ContentType string
}

// ByteRange is a parsed single-byte range specification.
//
// Pre-conditions: produced by ParseByteRange, which rejects every malformed or
// multi-range input.
// Post-conditions: exactly one of the three shapes is populated:
//   - suffix form: SuffixLength > 0, Start == 0, End == 0, HasEnd == false;
//   - open-ended form: Start >= 0, HasEnd == false, SuffixLength == 0;
//   - closed form: Start >= 0, HasEnd == true, End >= Start.
type ByteRange struct {
	Start        int64
	End          int64
	HasEnd       bool
	SuffixLength int64
}

// RangeObject is a streaming handle over a full object or a single byte range.
//
// Pre-conditions: returned only by OpenRange. The caller MUST call Close
// exactly once when Body is non-nil, otherwise the HTTP connection leaks.
// Post-conditions:
//   - Partial distinguishes a 206 partial read from a full 200 read.
//   - TotalSize is the full object size (parsed from Content-Range when the
//     gateway supplies it, otherwise inferred without panicking).
//   - RangeStart/RangeEnd are inclusive offsets; ContentRange echoes the raw
//     header, or "" for a full read.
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

// Close releases the underlying response body.
//
// Pre-conditions: safe to call on a nil receiver, on a receiver with a nil
// Body, and repeatedly (io.ReadCloser implementations are required to be
// idempotent-safe).
// Post-conditions: the response body is closed and the connection returned to
// the pool; Close never panics and returns nil for nil receivers/bodies.
func (r *RangeObject) Close() error {
	if r == nil || r.Body == nil {
		return nil
	}
	return r.Body.Close()
}

// ParseByteRange parses a single RFC 9110 "bytes=..." range specification.
//
// Pre-conditions: header is a caller-supplied Range value; surrounding
// whitespace is tolerated and the unit token is matched case-insensitively.
// Post-conditions:
//   - Accepts exactly one range in the forms "bytes=start-end", "bytes=start-"
//     and "bytes=-N" with N > 0.
//   - Rejects with an error wrapping ErrInvalidRange: empty or whitespace-only
//     input, a non-bytes unit, an empty spec ("bytes="), multiple ranges (a
//     comma), extra hyphens, signs ("+5"), any non-digit byte, "bytes=-0" and
//     end < start.
//   - On success the returned ByteRange satisfies the ByteRange shape
//     invariants and round-trips through Header().
func ParseByteRange(header string) (ByteRange, error) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return ByteRange{}, fmt.Errorf("%w: empty range header", ErrInvalidRange)
	}
	if len(trimmed) < len(rangePrefix) || !strings.EqualFold(trimmed[:len(rangePrefix)], rangePrefix) {
		return ByteRange{}, fmt.Errorf("%w: unsupported range unit in %q", ErrInvalidRange, redactRangeHeader(trimmed))
	}
	spec := strings.TrimSpace(trimmed[len(rangePrefix):])
	if spec == "" {
		return ByteRange{}, fmt.Errorf("%w: missing range spec", ErrInvalidRange)
	}
	if strings.ContainsRune(spec, ',') {
		return ByteRange{}, fmt.Errorf("%w: only single ranges are supported", ErrInvalidRange)
	}
	if strings.ContainsRune(spec, '+') {
		return ByteRange{}, fmt.Errorf("%w: signed range values are not allowed", ErrInvalidRange)
	}

	if strings.Count(spec, "-") != 1 {
		return ByteRange{}, fmt.Errorf("%w: expected exactly one range separator", ErrInvalidRange)
	}
	parts := strings.SplitN(spec, "-", 2)
	startText, endText := parts[0], parts[1]

	switch {
	case startText == "" && endText == "":
		return ByteRange{}, fmt.Errorf("%w: empty range spec", ErrInvalidRange)
	case startText == "":
		// Suffix form: the final N bytes, with N a strictly positive integer.
		n, err := parseUnsigned(endText)
		if err != nil {
			return ByteRange{}, err
		}
		if n == 0 {
			return ByteRange{}, fmt.Errorf("%w: suffix length must be greater than zero", ErrInvalidRange)
		}
		return ByteRange{SuffixLength: n}, nil
	case endText == "":
		start, err := parseUnsigned(startText)
		if err != nil {
			return ByteRange{}, err
		}
		return ByteRange{Start: start}, nil
	default:
		start, err := parseUnsigned(startText)
		if err != nil {
			return ByteRange{}, err
		}
		end, err := parseUnsigned(endText)
		if err != nil {
			return ByteRange{}, err
		}
		if end < start {
			return ByteRange{}, fmt.Errorf("%w: end %d precedes start %d", ErrInvalidRange, end, start)
		}
		return ByteRange{Start: start, End: end, HasEnd: true}, nil
	}
}

// Header renders the canonical Range header value for this specification.
//
// Pre-conditions: r originates from ParseByteRange or is built with one and
// only one of the three documented shapes.
// Post-conditions: returns "bytes=-<SuffixLength>", "bytes=<Start>-<End>" or
// "bytes=<Start>-" and the output always round-trips through ParseByteRange.
func (r ByteRange) Header() string {
	switch {
	case r.SuffixLength > 0:
		return rangePrefix + "-" + strconv.FormatInt(r.SuffixLength, 10)
	case r.HasEnd:
		return rangePrefix + strconv.FormatInt(r.Start, 10) + "-" + strconv.FormatInt(r.End, 10)
	default:
		return rangePrefix + strconv.FormatInt(r.Start, 10) + "-"
	}
}

// Resolve maps this range onto the concrete inclusive byte span of an object.
//
// Pre-conditions: totalSize is the object's full size in bytes.
// Post-conditions:
//   - Returns first <= last with 0 <= first <= last < totalSize on success.
//   - Returns an error wrapping ErrInvalidRange when totalSize <= 0, when
//     Start or SuffixLength is negative, when a suffix is combined with an
//     explicit end, when Start is at or beyond totalSize, or when HasEnd is
//     set with End < Start.
//   - An End past the object end is clamped to totalSize-1 rather than
//     rejected; a suffix longer than the object starts at byte 0.
func (r ByteRange) Resolve(totalSize int64) (int64, int64, error) {
	if totalSize <= 0 {
		return 0, 0, fmt.Errorf("%w: object size %d cannot satisfy a range", ErrInvalidRange, totalSize)
	}
	if r.Start < 0 || r.SuffixLength < 0 {
		return 0, 0, fmt.Errorf("%w: negative range bound", ErrInvalidRange)
	}

	if r.SuffixLength > 0 {
		if r.HasEnd {
			return 0, 0, fmt.Errorf("%w: suffix range cannot carry an explicit end", ErrInvalidRange)
		}
		first := totalSize - r.SuffixLength
		if first < 0 {
			first = 0
		}
		return first, totalSize - 1, nil
	}

	if r.Start >= totalSize {
		return 0, 0, fmt.Errorf("%w: start %d is past the end of a %d byte object", ErrInvalidRange, r.Start, totalSize)
	}
	last := totalSize - 1
	if r.HasEnd {
		if r.End < r.Start {
			return 0, 0, fmt.Errorf("%w: end %d precedes start %d", ErrInvalidRange, r.End, r.Start)
		}
		if r.End < last {
			last = r.End
		}
	}
	return r.Start, last, nil
}

// parseUnsigned parses a strictly decimal, unsigned, non-negative int64.
//
// Pre-conditions: s is non-empty and contains no whitespace.
// Post-conditions: returns an error wrapping ErrInvalidRange for empty input,
// any sign character, any non-digit byte (including '_' separators) or
// overflow.
func parseUnsigned(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("%w: empty range value", ErrInvalidRange)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: %q is not an unsigned decimal integer", ErrInvalidRange, s)
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %q is out of range", ErrInvalidRange, s)
	}
	return v, nil
}

// redactRangeHeader bounds the size of a caller-supplied range header echoed
// into an error message.
//
// Pre-conditions: none.
// Post-conditions: the returned string is at most 67 bytes and never contains
// control characters, so malformed input cannot forge log entries.
func redactRangeHeader(header string) string {
	sanitized := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '?'
		}
		return r
	}, header)
	if len(sanitized) > 64 {
		return sanitized[:64] + "..."
	}
	return sanitized
}

// Client is the S3 facade used by the pipeline layer.
//
// Pre-conditions: built only by New or NewWithAPI, which fully validate their
// inputs; every field is immutable after construction.
// Post-conditions:
//   - All fields are private and immutable, making Client safe for concurrent
//     use by any number of goroutines (the underlying *s3.Client and
//     *http.Client are themselves goroutine safe).
//   - No field can hold an AccessKey or SecretKey: credentials are consumed by
//     New and dropped, so a Client can be logged, serialised or dumped without
//     leaking anything.
//   - maxJSONBytes is always strictly positive.
type Client struct {
	api          S3API
	bucket       string
	endpoint     string
	usePathStyle bool
	maxJSONBytes int64
}

// New builds a Client wired to a real *s3.Client.
//
// Pre-conditions:
//   - cfg.Endpoint must parse via url.Parse and carry an http or https scheme
//     plus a non-empty Host.
//   - cfg.Bucket, cfg.Region, cfg.AccessKey and cfg.SecretKey must be non-empty
//     after trimming surrounding whitespace.
//   - Any validation failure returns an error wrapping ErrInvalidInput and
//     never echoes the offending secret values.
//
// Post-conditions:
//   - On success the returned Client is non-nil, ready for concurrent use and
//     fully validated; the error is nil.
//   - Unless WithHTTPClient supplied a client, a dedicated *http.Client is built
//     from a clone of http.DefaultTransport with the dial, TLS-handshake,
//     response-header and idle-connection timeouts above and no overall
//     Timeout, so large media streams are bounded only by ctx.
//   - Checksum behaviour is pinned to "when required" in both directions, the
//     SeaweedFS-compatible mode; BaseEndpoint and UsePathStyle come from cfg.
//   - cfg.AccessKey and cfg.SecretKey are handed straight to a static
//     credentials provider and are not retained on the Client.
func New(cfg config.S3Config, opts ...ClientOption) (*Client, error) {
	endpoint, err := validateEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" {
		return nil, fmt.Errorf("%w: s3 bucket is empty", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.Region) == "" {
		return nil, fmt.Errorf("%w: s3 region is empty", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.AccessKey) == "" {
		return nil, fmt.Errorf("%w: s3 access key is empty", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, fmt.Errorf("%w: s3 secret key is empty", ErrInvalidInput)
	}

	options := clientOptions{maxJSONBytes: DefaultMaxJSONBytes}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	httpClient := options.httpClient
	if httpClient == nil {
		httpClient = newDefaultHTTPClient()
	}

	awsCfg := aws.Config{
		Region:      cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
		HTTPClient:  httpClient,
	}
	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = cfg.UsePathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})

	return &Client{
		api:          s3Client,
		bucket:       bucket,
		endpoint:     endpoint,
		usePathStyle: cfg.UsePathStyle,
		maxJSONBytes: options.maxJSONBytes,
	}, nil
}

// NewWithAPI builds a Client over an injected S3API implementation.
//
// Pre-conditions: bucket must be non-empty after trimming; api must be
// non-nil. Violations return an error wrapping ErrInvalidInput.
// Post-conditions:
//   - On success the returned Client is non-nil, its endpoint and usePathStyle
//     fields are zero values (no wire transport exists) and its error is nil.
//   - Intended for unit tests, which pass an in-package fake S3API, and for
//     callers that already own a configured *s3.Client.
func NewWithAPI(bucket string, api S3API, opts ...ClientOption) (*Client, error) {
	trimmed := strings.TrimSpace(bucket)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: s3 bucket is empty", ErrInvalidInput)
	}
	if api == nil || isTypedNil(api) {
		return nil, fmt.Errorf("%w: s3 api is nil", ErrInvalidInput)
	}

	options := clientOptions{maxJSONBytes: DefaultMaxJSONBytes}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	return &Client{
		api:          api,
		bucket:       trimmed,
		maxJSONBytes: options.maxJSONBytes,
	}, nil
}

// isTypedNil reports whether v is a nilable value (pointer, interface, map,
// slice, channel or func) that is nil, even when wrapped in a non-nil
// interface value.
//
// Pre-conditions: none; v may be any value, including an untyped nil.
// Post-conditions: returns true only for nilable kinds whose underlying value
// is nil; non-nilable kinds always report false.
func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// Bucket reports the bucket this Client targets.
//
// Pre-conditions: c must not be nil.
// Post-conditions: returns the non-empty, whitespace-trimmed bucket name
// captured at construction; the value never changes.
func (c *Client) Bucket() string {
	return c.bucket
}

// HealthCheck verifies that the target bucket is reachable.
//
// Pre-conditions: ctx must be non-nil in production; a deadline or
// cancellation is honoured by the transport.
// Post-conditions:
//   - Returns nil when HeadBucket succeeds.
//   - Returns an error wrapping ErrNotFound when the bucket is absent or the
//     gateway answers 404, and the classified transport/service error otherwise.
//   - No object data is read, so the call is cheap enough for a readiness probe.
func (c *Client) HealthCheck(ctx context.Context) error {
	_, err := c.api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.bucket)})
	if err != nil {
		return classifyError(err)
	}
	return nil
}

// EnsureBucket creates the target bucket when it does not exist yet.
//
// Pre-conditions: ctx must be non-nil in production (the SDK dereferences it
// for retries); the caller must hold credentials allowed to create buckets.
// Post-conditions:
//   - Returns nil when the bucket already exists, when it was created by this
//     call, or when a racing creator produced it concurrently (the
//     BucketAlreadyOwnedByYou / BucketAlreadyExists answers are normalised to
//     success via isBucketAlreadyExists).
//   - Returns the classified error for every other failure, including a
//     permission-denied answer.
func (c *Client) EnsureBucket(ctx context.Context) error {
	_, headErr := c.api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.bucket)})
	if headErr == nil {
		return nil
	}
	classified := classifyError(headErr)
	if !errors.Is(classified, ErrNotFound) {
		return classified
	}

	if _, createErr := c.api.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(c.bucket),
	}); createErr != nil {
		if isBucketAlreadyExists(createErr) {
			return nil
		}
		return classifyError(createErr)
	}
	return nil
}

// newDefaultHTTPClient builds the tuned transport used when the caller does not
// supply one.
//
// Pre-conditions: none.
// Post-conditions:
//   - The returned client carries no overall Timeout, so multi-hundred-megabyte
//     streams survive; liveness is guaranteed by the per-phase transport
//     timeouts instead.
//   - http.DefaultTransport is cloned rather than mutated, so no global state is
//     shared with other packages in the process.
func newDefaultHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext
	transport.TLSHandshakeTimeout = tlsHandshakeTimeout
	transport.ResponseHeaderTimeout = responseHeaderTimeout
	transport.IdleConnTimeout = idleConnTimeout

	return &http.Client{Transport: transport}
}

// validateEndpoint normalises and sanity-checks an S3 endpoint URL.
//
// Pre-conditions: raw is the operator-supplied endpoint (for example
// "http://seaweedfs:8333").
// Post-conditions:
//   - Returns the trimmed endpoint on success, requiring an http or https
//     scheme and a non-empty Host.
//   - On failure returns an error wrapping ErrInvalidInput that quotes only the
//     endpoint, never a credential.
func validateEndpoint(raw string) (string, error) {
	endpoint := strings.TrimSpace(raw)
	if endpoint == "" {
		return "", fmt.Errorf("%w: s3 endpoint is empty", ErrInvalidInput)
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("%w: s3 endpoint %q is malformed", ErrInvalidInput, endpoint)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("%w: s3 endpoint %q must use http or https", ErrInvalidInput, endpoint)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("%w: s3 endpoint %q has no host", ErrInvalidInput, endpoint)
	}
	return endpoint, nil
}

// classifyError maps AWS/Smithy error shapes onto this package's sentinels.
//
// Pre-conditions: err is an error returned by an S3API call; nil is accepted.
// Post-conditions:
//   - A typed *types.NoSuchKey, *types.NotFound or *types.NoSuchBucket, a
//     smithy.APIError whose code is NotFound/NoSuchKey/NoSuchBucket/404, or an
//     HTTP 404 from smithyhttp.ResponseError yields an error wrapping
//     ErrNotFound.
//   - A smithy.APIError whose code is InvalidRange/RequestedRangeNotSatisfiable/416
//     or an HTTP 416 yields an error wrapping ErrInvalidRange.
//   - Any other error (including context errors and transport failures) is
//     returned unchanged so callers keep their own error identity.
//   - The returned message never contains credentials or object bodies.
func classifyError(err error) error {
	if err == nil {
		return nil
	}

	var noSuchKey *types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return fmt.Errorf("%w: %s", ErrNotFound, noSuchKey.ErrorMessage())
	}
	var notFound *types.NotFound
	if errors.As(err, &notFound) {
		return fmt.Errorf("%w: %s", ErrNotFound, notFound.ErrorMessage())
	}
	var noSuchBucket *types.NoSuchBucket
	if errors.As(err, &noSuchBucket) {
		return fmt.Errorf("%w: %s", ErrNotFound, noSuchBucket.ErrorMessage())
	}

	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch strings.ToLower(strings.TrimSpace(apiErr.ErrorCode())) {
		case "notfound", "nosuchkey", "nosuchbucket", "404":
			return fmt.Errorf("%w: %s", ErrNotFound, apiErr.ErrorMessage())
		case "invalidrange", "requestedrangenotsatisfiable", "416":
			return fmt.Errorf("%w: %s", ErrInvalidRange, apiErr.ErrorMessage())
		}
	}

	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		switch respErr.HTTPStatusCode() {
		case http.StatusNotFound:
			return fmt.Errorf("%w: http status %d", ErrNotFound, http.StatusNotFound)
		case http.StatusRequestedRangeNotSatisfiable:
			return fmt.Errorf("%w: http status %d", ErrInvalidRange, http.StatusRequestedRangeNotSatisfiable)
		}
	}

	return err
}

// isBucketAlreadyExists reports whether err is a "the bucket already exists"
// answer from CreateBucket.
//
// Pre-conditions: err may be nil or any error shape.
// Post-conditions: returns true for the typed BucketAlreadyOwnedByYou and
// BucketAlreadyExists errors and for the equivalent smithy API codes; false
// otherwise, including for nil.
func isBucketAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	var owned *types.BucketAlreadyOwnedByYou
	if errors.As(err, &owned) {
		return true
	}
	var exists *types.BucketAlreadyExists
	if errors.As(err, &exists) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch strings.ToLower(strings.TrimSpace(apiErr.ErrorCode())) {
		case "bucketalreadyownedbyyou", "bucketalreadyexists":
			return true
		}
	}
	return false
}

// trimETag removes the surrounding double quotes S3 wraps around entity tags.
//
// Pre-conditions: etag is any value, including "" or a multipart tag such as
// "\"9c1a-2-of-3\"".
// Post-conditions: returns etag with every leading and trailing double quote
// removed; no other character is touched.
func trimETag(etag string) string {
	return strings.Trim(etag, "\"")
}

// copyMetadataLowercase projects SDK user metadata into an owned map.
//
// Pre-conditions: src may be nil or contain arbitrary key casing, since
// gateways differ in how they echo x-amz-meta-* names back.
// Post-conditions: the returned map is always non-nil, freshly allocated, keyed
// by strings.ToLower of the source key, and never aliases src, so callers may
// mutate it without affecting the SDK output.
func copyMetadataLowercase(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[strings.ToLower(k)] = v
	}
	return dst
}

// lookupSHA256 performs a case-insensitive lookup of the checksum metadata key.
//
// Pre-conditions: meta may be nil and may use any key casing.
// Post-conditions: returns the trimmed value stored under MetadataKeySHA256, or
// "" when the key is absent, so callers can treat "" as "no checksum stored".
func lookupSHA256(meta map[string]string) string {
	if len(meta) == 0 {
		return ""
	}
	if v, ok := meta[MetadataKeySHA256]; ok {
		return strings.TrimSpace(v)
	}
	for k, v := range meta {
		if strings.EqualFold(strings.TrimSpace(k), MetadataKeySHA256) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// defaultAcceptRanges fills in the header SeaweedFS sometimes omits.
//
// Pre-conditions: value is the raw Accept-Ranges value, possibly "".
// Post-conditions: returns the trimmed value when non-empty, otherwise
// AcceptRangesBytes; never returns "".
func defaultAcceptRanges(value string) string {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		return trimmed
	}
	return AcceptRangesBytes
}

// metaFromGet projects a GetObject output onto ObjectMeta.
//
// Pre-conditions: out is the SDK output for key and may be nil for synthetic
// test paths.
// Post-conditions: the returned ObjectMeta satisfies every invariant documented
// on ObjectMeta, including a non-nil owned Metadata map and a defaulted
// AcceptRanges value.
func metaFromGet(key string, out *s3.GetObjectOutput) ObjectMeta {
	if out == nil {
		return ObjectMeta{Key: key, Metadata: copyMetadataLowercase(nil), AcceptRanges: AcceptRangesBytes}
	}
	return ObjectMeta{
		Key:          key,
		Size:         aws.ToInt64(out.ContentLength),
		ContentType:  aws.ToString(out.ContentType),
		ETag:         trimETag(aws.ToString(out.ETag)),
		SHA256:       lookupSHA256(out.Metadata),
		LastModified: aws.ToTime(out.LastModified),
		Metadata:     copyMetadataLowercase(out.Metadata),
		AcceptRanges: defaultAcceptRanges(aws.ToString(out.AcceptRanges)),
	}
}

// metaFromHead projects a HeadObject output onto ObjectMeta.
//
// Pre-conditions: out is the SDK output for key and may be nil for synthetic
// test paths.
// Post-conditions: identical projection contract to metaFromGet, so callers
// cannot observe a difference between Head and Get metadata.
func metaFromHead(key string, out *s3.HeadObjectOutput) ObjectMeta {
	if out == nil {
		return ObjectMeta{Key: key, Metadata: copyMetadataLowercase(nil), AcceptRanges: AcceptRangesBytes}
	}
	return ObjectMeta{
		Key:          key,
		Size:         aws.ToInt64(out.ContentLength),
		ContentType:  aws.ToString(out.ContentType),
		ETag:         trimETag(aws.ToString(out.ETag)),
		SHA256:       lookupSHA256(out.Metadata),
		LastModified: aws.ToTime(out.LastModified),
		Metadata:     copyMetadataLowercase(out.Metadata),
		AcceptRanges: defaultAcceptRanges(aws.ToString(out.AcceptRanges)),
	}
}

// PutObject uploads body under key and reports the locally measured checksum.
//
// Pre-conditions:
//   - key must satisfy ValidateKey and body must be non-nil; violations return
//     an error wrapping ErrInvalidInput (or ErrInvalidKey) without touching the
//     network.
//   - contentType may be "" and is then defaulted to ContentTypeOctetStream.
//   - metadata may be nil; it is never mutated, only copied.
//
// Post-conditions:
//   - On success the returned PutResult carries the size and lowercase hex
//     SHA-256 measured locally from the body, a quote-trimmed ETag and the
//     content type actually sent; the stored object metadata contains
//     MetadataKeySHA256 = SHA256 plus every lowercased caller entry.
//   - When body implements io.ReadSeeker the current offset is recorded, the
//     body is hashed forward and rewound to that offset, so the SDK uploads the
//     exact span the caller pointed at; otherwise the body is buffered into an
//     in-memory reader.
//   - Gateway errors are passed through classifyError, so a missing bucket
//     surfaces as ErrNotFound while transport failures keep their identity.
func (c *Client) PutObject(ctx context.Context, key string, body io.Reader, contentType string, metadata map[string]string) (*PutResult, error) {
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	if body == nil {
		return nil, fmt.Errorf("%w: put body is nil for key %q", ErrInvalidInput, key)
	}

	var (
		putBody io.Reader
		size    int64
		sumHex  string
	)
	if rs, ok := body.(io.ReadSeeker); ok {
		pos, seekErr := rs.Seek(0, io.SeekCurrent)
		if seekErr != nil {
			return nil, fmt.Errorf("s3store: seek key %q: %w", key, seekErr)
		}
		hasher := sha256.New()
		written, copyErr := io.Copy(hasher, rs)
		if copyErr != nil {
			return nil, fmt.Errorf("s3store: hash key %q: %w", key, copyErr)
		}
		if _, seekErr := rs.Seek(pos, io.SeekStart); seekErr != nil {
			return nil, fmt.Errorf("s3store: rewind key %q: %w", key, seekErr)
		}
		size = written
		sumHex = hex.EncodeToString(hasher.Sum(nil))
		putBody = rs
	} else {
		data, readErr := io.ReadAll(body)
		if readErr != nil {
			return nil, fmt.Errorf("s3store: read key %q: %w", key, readErr)
		}
		sum := sha256.Sum256(data)
		size = int64(len(data))
		sumHex = hex.EncodeToString(sum[:])
		putBody = bytes.NewReader(data)
	}

	ct := strings.TrimSpace(contentType)
	if ct == "" {
		ct = ContentTypeOctetStream
	}

	meta := make(map[string]string, len(metadata)+1)
	for k, v := range metadata {
		meta[strings.ToLower(k)] = v
	}
	meta[MetadataKeySHA256] = sumHex

	out, err := c.api.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(key),
		Body:          putBody,
		ContentLength: aws.Int64(size),
		ContentType:   aws.String(ct),
		Metadata:      meta,
	})
	if err != nil {
		return nil, classifyError(err)
	}

	return &PutResult{
		Key:         key,
		Size:        size,
		SHA256:      sumHex,
		ETag:        trimETag(aws.ToString(out.ETag)),
		ContentType: ct,
	}, nil
}

// GetObject streams an object body together with its normalised metadata.
//
// Pre-conditions: key must satisfy ValidateKey; ctx must be non-nil in
// production.
// Post-conditions:
//   - On success the caller owns the returned io.ReadCloser and MUST Close it
//     exactly once, otherwise the HTTP connection leaks.
//   - ObjectMeta is fully projected: Size from ContentLength, ContentType,
//     quote-trimmed ETag, owned lowercase Metadata, SHA256 from a
//     case-insensitive metadata lookup, and AcceptRanges defaulted to
//     AcceptRangesBytes when the gateway omits it.
//   - A missing key returns an error wrapping ErrNotFound with a nil body.
func (c *Client) GetObject(ctx context.Context, key string) (io.ReadCloser, ObjectMeta, error) {
	if err := ValidateKey(key); err != nil {
		return nil, ObjectMeta{}, err
	}

	out, err := c.api.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, ObjectMeta{}, classifyError(err)
	}
	return out.Body, metaFromGet(key, out), nil
}

// GetObjectBytes reads a whole object into memory, optionally verifying the
// stored checksum.
//
// Pre-conditions: key must satisfy ValidateKey; ctx must be non-nil in
// production.
// Post-conditions:
//   - The response body is always closed before returning, so no leak is
//     possible on any path.
//   - On success the returned slice holds the exact object bytes alongside the
//     projected ObjectMeta; an empty object simply yields a zero-length slice.
//   - When verifyChecksum is true and the metadata carries a checksum, the
//     digest is compared in constant time against the lowercase expected hex and
//     a mismatch returns an error wrapping ErrChecksumMismatch.
//   - A missing key returns an error wrapping ErrNotFound.
func (c *Client) GetObjectBytes(ctx context.Context, key string, verifyChecksum bool) ([]byte, ObjectMeta, error) {
	body, meta, err := c.GetObject(ctx, key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	defer func() { _ = body.Close() }()

	data, readErr := io.ReadAll(body)
	if readErr != nil {
		return nil, ObjectMeta{}, fmt.Errorf("s3store: read key %q: %w", key, readErr)
	}

	if verifyChecksum && meta.SHA256 != "" {
		sum := sha256.Sum256(data)
		actual := hex.EncodeToString(sum[:])
		if subtle.ConstantTimeCompare([]byte(actual), []byte(strings.ToLower(meta.SHA256))) != 1 {
			return nil, ObjectMeta{}, fmt.Errorf("%w: key %q", ErrChecksumMismatch, key)
		}
	}
	return data, meta, nil
}

// HeadObject fetches an object's metadata without downloading its body.
//
// Pre-conditions: key must satisfy ValidateKey; ctx must be non-nil in
// production.
// Post-conditions:
//   - Returns the same projection as GetObject: quote-trimmed ETag, owned
//     lowercase Metadata, case-insensitive SHA256 and AcceptRanges defaulted to
//     AcceptRangesBytes.
//   - A missing key returns an error wrapping ErrNotFound.
func (c *Client) HeadObject(ctx context.Context, key string) (ObjectMeta, error) {
	if err := ValidateKey(key); err != nil {
		return ObjectMeta{}, err
	}

	out, err := c.api.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return ObjectMeta{}, classifyError(err)
	}
	return metaFromHead(key, out), nil
}

// DeleteObject removes key, tolerating an already-absent object.
//
// Pre-conditions: key must satisfy ValidateKey; ctx must be non-nil in
// production.
// Post-conditions:
//   - Returns nil when the object existed and was deleted, and also when the
//     gateway reports it as absent, because delete-then-reupload must be safe to
//     replay in the pipeline.
//   - Any other failure is returned classified, so a bad key surfaces as
//     ErrInvalidKey and transport failures keep their identity.
func (c *Client) DeleteObject(ctx context.Context, key string) error {
	if err := ValidateKey(key); err != nil {
		return err
	}

	_, err := c.api.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		classified := classifyError(err)
		if errors.Is(classified, ErrNotFound) {
			return nil
		}
		return classified
	}
	return nil
}

// PutJSON serialises v as JSON and uploads it under key.
//
// Pre-conditions: key must satisfy ValidateKey and v must not be nil; a nil v
// (including a nil pointer or a nil map passed as any) returns an error
// wrapping ErrInvalidInput rather than storing the literal "null".
// Post-conditions:
//   - On success the object is stored with ContentTypeJSON and the checksum
//     metadata written by PutObject, and the returned PutResult describes the
//     marshalled bytes (Size equals len(marshalled)).
//   - A marshalling failure (unexported or cyclic value) returns an error
//     mentioning the key and never issues a request.
func (c *Client) PutJSON(ctx context.Context, key string, v any) (*PutResult, error) {
	if v == nil {
		return nil, fmt.Errorf("%w: json value is nil for key %q", ErrInvalidInput, key)
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("s3store: marshal key %q: %w", key, err)
	}
	return c.PutObject(ctx, key, bytes.NewReader(data), ContentTypeJSON, nil)
}

// GetJSON downloads key, verifies its checksum and decodes it into dst.
//
// Pre-conditions: key must satisfy ValidateKey; dst must be a non-nil pointer
// to the decode target (a nil dst returns an error wrapping ErrInvalidInput).
// Post-conditions:
//   - The response body is always closed before returning.
//   - The read is capped at c.maxJSONBytes+1 bytes; an object strictly larger
//     than c.maxJSONBytes returns an error wrapping ErrInvalidInput without
//     attempting to decode, so a corrupted object cannot exhaust memory.
//   - When the metadata carries a checksum it is verified in constant time and a
//     mismatch returns an error wrapping ErrChecksumMismatch.
//   - On success dst holds the decoded value, the projected ObjectMeta is
//     returned and the error is nil; a malformed payload returns a decoding
//     error that names the key.
func (c *Client) GetJSON(ctx context.Context, key string, dst any) (ObjectMeta, error) {
	if dst == nil {
		return ObjectMeta{}, fmt.Errorf("%w: json destination is nil for key %q", ErrInvalidInput, key)
	}

	body, meta, err := c.GetObject(ctx, key)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer func() { _ = body.Close() }()

	data, readErr := io.ReadAll(io.LimitReader(body, c.maxJSONBytes+1))
	if readErr != nil {
		return ObjectMeta{}, fmt.Errorf("s3store: read key %q: %w", key, readErr)
	}
	if int64(len(data)) > c.maxJSONBytes {
		return ObjectMeta{}, fmt.Errorf("%w: json object %q exceeds %d byte limit", ErrInvalidInput, key, c.maxJSONBytes)
	}

	if meta.SHA256 != "" {
		sum := sha256.Sum256(data)
		actual := hex.EncodeToString(sum[:])
		if subtle.ConstantTimeCompare([]byte(actual), []byte(strings.ToLower(meta.SHA256))) != 1 {
			return ObjectMeta{}, fmt.Errorf("%w: key %q", ErrChecksumMismatch, key)
		}
	}

	if unmarshalErr := json.Unmarshal(data, dst); unmarshalErr != nil {
		return ObjectMeta{}, fmt.Errorf("s3store: unmarshal key %q: %w", key, unmarshalErr)
	}
	return meta, nil
}

// OpenRange opens a full object or a single byte range as a streaming handle.
//
// Pre-conditions: key must satisfy ValidateKey; rangeHeader is a caller-supplied
// Range value, where "" (or whitespace only) means "read the whole object".
// Post-conditions:
//   - An empty rangeHeader issues a plain GetObject and returns a RangeObject
//     with Partial == false, RangeStart == 0, RangeEnd == size-1 (0 for an empty
//     object), ContentRange == "" and AcceptRanges == AcceptRangesBytes.
//   - A non-empty rangeHeader is parsed locally first: a malformed specification
//     fails with ErrInvalidRange without any S3 call. On success the request
//     carries Range: br.Header() and the result has Partial == true.
//   - A gateway-supplied Content-Range is parsed as "bytes start-end/total" (the
//     total may be "*"); a malformed or self-contradictory value closes the
//     body and returns an error wrapping ErrInvalidRange. When the header is
//     absent (mock or minimal gateway) the span is derived from br and
//     ContentLength without panicking.
//   - Errors are classified, so a missing key yields ErrNotFound and an
//     unsatisfiable range yields ErrInvalidRange.
//   - The caller MUST Close the returned RangeObject; on every error path the
//     body is already closed.
func (c *Client) OpenRange(ctx context.Context, key string, rangeHeader string) (*RangeObject, error) {
	if err := ValidateKey(key); err != nil {
		return nil, err
	}

	if strings.TrimSpace(rangeHeader) == "" {
		out, err := c.api.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(c.bucket),
			Key:    aws.String(key),
		})
		if err != nil {
			return nil, classifyError(err)
		}
		meta := metaFromGet(key, out)
		size := aws.ToInt64(out.ContentLength)
		var rangeEnd int64
		if size > 0 {
			rangeEnd = size - 1
		}
		return &RangeObject{
			Body:          out.Body,
			ContentLength: size,
			TotalSize:     size,
			RangeStart:    0,
			RangeEnd:      rangeEnd,
			ContentRange:  "",
			ContentType:   meta.ContentType,
			ETag:          meta.ETag,
			SHA256:        meta.SHA256,
			LastModified:  meta.LastModified,
			AcceptRanges:  AcceptRangesBytes,
			Partial:       false,
		}, nil
	}

	br, parseErr := ParseByteRange(rangeHeader)
	if parseErr != nil {
		return nil, parseErr
	}

	out, err := c.api.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Range:  aws.String(br.Header()),
	})
	if err != nil {
		return nil, classifyError(err)
	}

	meta := metaFromGet(key, out)
	contentRange := strings.TrimSpace(aws.ToString(out.ContentRange))
	contentLength := aws.ToInt64(out.ContentLength)

	var (
		rangeStart int64
		rangeEnd   int64
		totalSize  int64
	)
	if contentRange != "" {
		rangeStart, rangeEnd, totalSize, err = parseContentRange(contentRange)
		if err != nil {
			_ = out.Body.Close()
			return nil, fmt.Errorf("%w: key %q: %v", ErrInvalidRange, key, err)
		}
	} else {
		// Mock or minimal gateway: derive the span locally so the caller still
		// sees a coherent, panic-free RangeObject.
		switch {
		case br.SuffixLength > 0:
			rangeStart = contentLength - br.SuffixLength
			if rangeStart < 0 {
				rangeStart = 0
			}
			rangeEnd = contentLength - 1
			totalSize = contentLength
		case br.HasEnd:
			rangeStart = br.Start
			rangeEnd = br.End
			if contentLength > 0 {
				if total := br.Start + contentLength; total > rangeEnd {
					totalSize = total
				} else {
					totalSize = rangeEnd + 1
				}
			} else {
				totalSize = rangeEnd + 1
			}
		default:
			rangeStart = br.Start
			rangeEnd = br.Start + contentLength - 1
			totalSize = br.Start + contentLength
		}
		if contentLength > 0 && rangeEnd < rangeStart {
			rangeEnd = rangeStart
		}
	}

	return &RangeObject{
		Body:          out.Body,
		ContentLength: contentLength,
		TotalSize:     totalSize,
		RangeStart:    rangeStart,
		RangeEnd:      rangeEnd,
		ContentRange:  contentRange,
		ContentType:   meta.ContentType,
		ETag:          meta.ETag,
		SHA256:        meta.SHA256,
		LastModified:  meta.LastModified,
		AcceptRanges:  AcceptRangesBytes,
		Partial:       true,
	}, nil
}

// parseContentRange parses a "bytes start-end/total" content range header.
//
// Pre-conditions: value is a non-empty, trimmed Content-Range value.
// Post-conditions:
//   - Accepts both "bytes start-end/total" and "bytes start-end/*", the unit
//     token matched case-insensitively, returning inclusive start, inclusive end
//     and total (total == -1 for the unknown "*" form).
//   - Returns an error for a wrong unit, a missing separator, a non-digit value,
//     end < start, or a total that is not greater than end.
func parseContentRange(value string) (int64, int64, int64, error) {
	unit, spec, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(strings.TrimSpace(unit), AcceptRangesBytes) {
		return 0, 0, 0, fmt.Errorf("unsupported unit in %q", redactRangeHeader(value))
	}

	span, totalText, ok := strings.Cut(spec, "/")
	if !ok {
		return 0, 0, 0, fmt.Errorf("missing total in %q", redactRangeHeader(value))
	}
	startText, endText, ok := strings.Cut(span, "-")
	if !ok {
		return 0, 0, 0, fmt.Errorf("missing range separator in %q", redactRangeHeader(value))
	}

	start, err := parseUnsigned(strings.TrimSpace(startText))
	if err != nil {
		return 0, 0, 0, err
	}
	end, err := parseUnsigned(strings.TrimSpace(endText))
	if err != nil {
		return 0, 0, 0, err
	}
	if end < start {
		return 0, 0, 0, fmt.Errorf("%w: end %d precedes start %d", ErrInvalidRange, end, start)
	}

	totalText = strings.TrimSpace(totalText)
	if totalText == "*" {
		return start, end, -1, nil
	}
	total, err := parseUnsigned(totalText)
	if err != nil {
		return 0, 0, 0, err
	}
	if total <= end {
		return 0, 0, 0, fmt.Errorf("%w: total %d does not contain end %d", ErrInvalidRange, total, end)
	}
	return start, end, total, nil
}

// ComputeSHA256 streams r through SHA-256 and reports the digest and byte count.
//
// Pre-conditions: r must be non-nil; r is consumed to EOF and must not be reused
// afterwards unless it is also a seekable reader the caller rewinds.
// Post-conditions:
//   - On success the returned string is 64 lowercase hex characters and n equals
//     the number of bytes read; an empty reader yields the well-known SHA-256 of
//     the empty input with n == 0.
//   - A read failure returns an error, a zero length and the empty digest, so a
//     partial digest can never be mistaken for a valid one.
//   - A nil r returns an error wrapping ErrInvalidInput.
func ComputeSHA256(r io.Reader) (string, int64, error) {
	if r == nil {
		return "", 0, fmt.Errorf("%w: reader is nil", ErrInvalidInput)
	}
	hasher := sha256.New()
	n, err := io.Copy(hasher, r)
	if err != nil {
		return "", 0, fmt.Errorf("s3store: compute sha256: %w", err)
	}
	return hex.EncodeToString(hasher.Sum(nil)), n, nil
}

// VerifySHA256 streams r through SHA-256 and compares it against expectedHex.
//
// Pre-conditions: r must be non-nil; expectedHex must be exactly 64 characters
// of hex (either case). Violations return an error wrapping ErrInvalidInput
// without reading r.
// Post-conditions:
//   - The comparison is done in constant time over lowercase hex, so neither the
//     expected value nor the mismatch timing leaks through the API.
//   - On success the computed digest and the number of bytes read are returned
//     with a nil error; on mismatch the actual digest is returned together with
//     an error wrapping ErrChecksumMismatch, which lets callers log what they
//     found without trusting a caller-supplied value.
func VerifySHA256(r io.Reader, expectedHex string) (string, int64, error) {
	if r == nil {
		return "", 0, fmt.Errorf("%w: reader is nil", ErrInvalidInput)
	}
	expected := strings.ToLower(strings.TrimSpace(expectedHex))
	if !isHex64(expected) {
		return "", 0, fmt.Errorf("%w: expected sha256 must be 64 hexadecimal characters", ErrInvalidInput)
	}

	actual, n, err := ComputeSHA256(r)
	if err != nil {
		return "", n, err
	}
	if subtle.ConstantTimeCompare([]byte(actual), []byte(expected)) != 1 {
		return actual, n, fmt.Errorf("%w: computed %s", ErrChecksumMismatch, actual)
	}
	return actual, n, nil
}

// isHex64 reports whether s is exactly 64 hexadecimal characters.
//
// Pre-conditions: s is already trimmed and lowercased by the caller.
// Post-conditions: returns true only when len(s) == 64 and every byte is in
// [0-9a-f]; uppercase input is therefore rejected by contract, which keeps the
// helper branch-free.
func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

// ValidateKey rejects object keys that could escape the intended prefix.
//
// Pre-conditions: key is the raw caller-supplied object key.
// Post-conditions: returns nil only when every rule below holds, otherwise an
// error wrapping ErrInvalidKey that names the violated rule:
//   - the key is non-empty after trimming and contains no ASCII control
//     characters (< 0x20 or 0x7f);
//   - it neither starts nor ends with '/', contains no backslash and contains no
//     empty "//" segment;
//   - no path segment is "." or "..", which blocks traversal outside the bucket
//     prefix on gateways that resolve them.
func ValidateKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%w: key is empty", ErrInvalidKey)
	}
	if err := rejectControlChars(key, "key"); err != nil {
		return err
	}
	if strings.HasPrefix(key, "/") {
		return fmt.Errorf("%w: key %q must not start with /", ErrInvalidKey, key)
	}
	if strings.HasSuffix(key, "/") {
		return fmt.Errorf("%w: key %q must not end with /", ErrInvalidKey, key)
	}
	if strings.ContainsRune(key, '\\') {
		return fmt.Errorf("%w: key %q must not contain a backslash", ErrInvalidKey, key)
	}
	if strings.Contains(key, "//") {
		return fmt.Errorf("%w: key %q must not contain an empty segment", ErrInvalidKey, key)
	}
	for _, segment := range strings.Split(key, "/") {
		if segment == "." || segment == ".." {
			return fmt.Errorf("%w: key %q must not contain a dot segment", ErrInvalidKey, key)
		}
	}
	return nil
}

// InferContentType maps a file extension to the content type the pipeline
// expects the gateway to serve.
//
// Pre-conditions: key is any object key; the lookup is case-insensitive on the
// extension and ignores query-like suffixes.
// Post-conditions: returns video/mp4 for .mp4, audio/wav for .wav, image/png for
// .png, image/jpeg for .jpg/.jpeg, application/json for .json,
// "text/plain; charset=utf-8" for .ass/.cube/.txt, and ContentTypeOctetStream
// for every other or missing extension. The result is never empty.
func InferContentType(key string) string {
	switch strings.ToLower(path.Ext(strings.TrimSpace(key))) {
	case ".mp4":
		return "video/mp4"
	case ".wav":
		return "audio/wav"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".json":
		// Bare media type: InferContentType only classifies, whereas ContentTypeJSON
		// is the exact header PutJSON writes.
		return "application/json"
	case ".ass", ".cube", ".txt":
		return "text/plain; charset=utf-8"
	default:
		return ContentTypeOctetStream
	}
}

// rejectControlChars rejects ASCII control characters in an identifier.
//
// Pre-conditions: kind names the value in the error message (for example
// "workflow id"), value is the raw caller-supplied string.
// Post-conditions: returns an error wrapping ErrInvalidKey when value contains a
// byte below 0x20 or 0x7f, so a value can never smuggle a newline into a key, a
// log line or a signed header; nil otherwise.
func rejectControlChars(value, kind string) error {
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 || value[i] == 0x7f {
			return fmt.Errorf("%w: %s contains a control character", ErrInvalidKey, kind)
		}
	}
	return nil
}

// validateWorkflowID checks the workflow identifier shared by every artifact key.
//
// Pre-conditions: workflowID is the caller-supplied identifier.
// Post-conditions: returns nil only when workflowID is non-empty after trimming,
// contains no '/', no '\', no '.' at all (so neither "." nor ".." nor a dotted
// traversal can appear) and no ASCII control characters; otherwise an error
// wrapping ErrInvalidKey. The trimmed value is returned for safe interpolation.
func validateWorkflowID(workflowID string) (string, error) {
	trimmed := strings.TrimSpace(workflowID)
	if trimmed == "" {
		return "", fmt.Errorf("%w: workflow id is empty", ErrInvalidKey)
	}
	if err := rejectControlChars(trimmed, "workflow id"); err != nil {
		return "", err
	}
	if strings.ContainsRune(trimmed, '/') {
		return "", fmt.Errorf("%w: workflow id %q must not contain /", ErrInvalidKey, trimmed)
	}
	if strings.ContainsRune(trimmed, '\\') {
		return "", fmt.Errorf("%w: workflow id %q must not contain a backslash", ErrInvalidKey, trimmed)
	}
	if strings.ContainsRune(trimmed, '.') {
		return "", fmt.Errorf("%w: workflow id %q must not contain a dot", ErrInvalidKey, trimmed)
	}
	return trimmed, nil
}

// validateStage checks a pipeline stage name used inside a stage artifact key.
//
// Pre-conditions: stage is the caller-supplied stage identifier.
// Post-conditions: returns nil only when stage is non-empty after trimming,
// contains no '/', no '\', no ".." substring and no ASCII control characters;
// otherwise an error wrapping ErrInvalidKey. Single dots (for example
// "scene_1.render") are permitted; the trimmed value is returned.
func validateStage(stage string) (string, error) {
	trimmed := strings.TrimSpace(stage)
	if trimmed == "" {
		return "", fmt.Errorf("%w: stage is empty", ErrInvalidKey)
	}
	if err := rejectControlChars(trimmed, "stage"); err != nil {
		return "", err
	}
	if strings.ContainsRune(trimmed, '/') {
		return "", fmt.Errorf("%w: stage %q must not contain /", ErrInvalidKey, trimmed)
	}
	if strings.ContainsRune(trimmed, '\\') {
		return "", fmt.Errorf("%w: stage %q must not contain a backslash", ErrInvalidKey, trimmed)
	}
	if strings.Contains(trimmed, "..") {
		return "", fmt.Errorf("%w: stage %q must not contain ..", ErrInvalidKey, trimmed)
	}
	return trimmed, nil
}

// validatePositiveInt checks a 1-based index used in an artifact key.
//
// Pre-conditions: n is the caller-supplied counter, kind names it in the error
// (for example "version").
// Post-conditions: returns nil only when n >= 1, so key builders never emit the
// "_0" or negative suffixes that would silently collide with another artifact;
// otherwise an error wrapping ErrInvalidKey.
func validatePositiveInt(n int, kind string) error {
	if n < 1 {
		return fmt.Errorf("%w: %s must be greater than or equal to 1, got %d", ErrInvalidKey, kind, n)
	}
	return nil
}

// runPrefix builds the validated "runs/<workflowID>" prefix.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID.
// Post-conditions: on success returns "runs/<trimmed-workflowID>" with exactly
// one leading and one trailing slash boundary; on failure forwards the
// ErrInvalidKey from validateWorkflowID.
func runPrefix(workflowID string) (string, error) {
	id, err := validateWorkflowID(workflowID)
	if err != nil {
		return "", err
	}
	return "runs/" + id, nil
}

// RunKey builds the key for an arbitrary file stored inside a run.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; relPath must be a
// valid object key per ValidateKey (no leading or trailing slash, no dot
// segments, no control characters).
// Post-conditions: returns "runs/<workflowID>/<relPath>", a key that passes
// ValidateKey, or an error wrapping ErrInvalidKey without touching the network.
func RunKey(workflowID, relPath string) (string, error) {
	prefix, err := runPrefix(workflowID)
	if err != nil {
		return "", err
	}
	trimmedRel := strings.TrimSpace(relPath)
	if err := ValidateKey(trimmedRel); err != nil {
		return "", err
	}
	return prefix + "/" + trimmedRel, nil
}

// StageSpecKey builds the key for a stage's input specification document.
//
// Pre-conditions: workflowID and stage must satisfy their validators; attempt
// must be >= 1.
// Post-conditions: returns "runs/<workflowID>/stages/<stage>_<attempt>_spec.json"
// or an error wrapping ErrInvalidKey.
func StageSpecKey(workflowID, stage string, attempt int) (string, error) {
	return stageArtifactKey(workflowID, stage, attempt, "spec", "json")
}

// StageResultKey builds the key for a stage's result document.
//
// Pre-conditions: workflowID and stage must satisfy their validators; attempt
// must be >= 1.
// Post-conditions: returns
// "runs/<workflowID>/stages/<stage>_<attempt>_result.json" or an error wrapping
// ErrInvalidKey.
func StageResultKey(workflowID, stage string, attempt int) (string, error) {
	return stageArtifactKey(workflowID, stage, attempt, "result", "json")
}

// stageArtifactKey is the shared builder behind the stage spec/result keys.
//
// Pre-conditions: workflowID and stage must satisfy their validators, attempt
// must be >= 1, suffix and ext are caller-controlled literals.
// Post-conditions: returns "runs/<workflowID>/stages/<stage>_<attempt>_<suffix>.<ext>"
// or the first ErrInvalidKey raised by the validators.
func stageArtifactKey(workflowID, stage string, attempt int, suffix, ext string) (string, error) {
	prefix, err := runPrefix(workflowID)
	if err != nil {
		return "", err
	}
	name, err := validateStage(stage)
	if err != nil {
		return "", err
	}
	if err := validatePositiveInt(attempt, "attempt"); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/stages/%s_%d_%s.%s", prefix, name, attempt, suffix, ext), nil
}

// ScriptKey builds the key for a versioned script document.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1.
// Post-conditions: returns "runs/<workflowID>/script_v<version>.json" or an
// error wrapping ErrInvalidKey.
func ScriptKey(workflowID string, version int) (string, error) {
	return runFileKey(workflowID, fmt.Sprintf("script_v%d.json", version), version)
}

// NarrationKey builds the key for a versioned narration master.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1.
// Post-conditions: returns "runs/<workflowID>/narration_v<version>.wav" or an
// error wrapping ErrInvalidKey.
func NarrationKey(workflowID string, version int) (string, error) {
	return runFileKey(workflowID, fmt.Sprintf("narration_v%d.wav", version), version)
}

// WordTimingsKey builds the key for the word-timing sidecar.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID.
// Post-conditions: returns "runs/<workflowID>/word_timings.json" or an error
// wrapping ErrInvalidKey. The key is unversioned because timings are regenerated
// in place alongside the current narration.
func WordTimingsKey(workflowID string) (string, error) {
	prefix, err := runPrefix(workflowID)
	if err != nil {
		return "", err
	}
	return prefix + "/word_timings.json", nil
}

// SubtitlesKey builds the key for a versioned subtitle script.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1.
// Post-conditions: returns "runs/<workflowID>/subtitles_v<version>.ass" or an
// error wrapping ErrInvalidKey.
func SubtitlesKey(workflowID string, version int) (string, error) {
	return runFileKey(workflowID, fmt.Sprintf("subtitles_v%d.ass", version), version)
}

// StockCandidateKey builds the key for a single downloaded stock candidate.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; scene and
// candidate must both be >= 1.
// Post-conditions: returns
// "runs/<workflowID>/stock_candidates/scene_<scene:02d>_<candidate>.mp4" with a
// zero-padded two-digit scene index for lexical ordering, or an error wrapping
// ErrInvalidKey.
func StockCandidateKey(workflowID string, scene, candidate int) (string, error) {
	if err := validatePositiveInt(candidate, "candidate"); err != nil {
		return "", err
	}
	return sceneFileKey(workflowID, "stock_candidates", scene, "", candidate, "mp4")
}

// KeyframeKey builds the key for a versioned scene keyframe still.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; scene and version
// must both be >= 1.
// Post-conditions: returns
// "runs/<workflowID>/keyframes/scene_<scene:02d>_v<version>.png" or an error
// wrapping ErrInvalidKey.
func KeyframeKey(workflowID string, scene, version int) (string, error) {
	return sceneFileKey(workflowID, "keyframes", scene, "v", version, "png")
}

// ClipKey builds the key for a versioned scene clip.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; scene and version
// must both be >= 1.
// Post-conditions: returns
// "runs/<workflowID>/clips/scene_<scene:02d>_v<version>.mp4" or an error
// wrapping ErrInvalidKey.
func ClipKey(workflowID string, scene, version int) (string, error) {
	return sceneFileKey(workflowID, "clips", scene, "v", version, "mp4")
}

// ThumbnailKey builds the key for a versioned thumbnail still.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1.
// Post-conditions: returns "runs/<workflowID>/thumbnail_v<version>.png" or an
// error wrapping ErrInvalidKey.
func ThumbnailKey(workflowID string, version int) (string, error) {
	return runFileKey(workflowID, fmt.Sprintf("thumbnail_v%d.png", version), version)
}

// ContactSheetKey builds the key for a versioned contact sheet.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1.
// Post-conditions: returns "runs/<workflowID>/contact_sheet_v<version>.png" or
// an error wrapping ErrInvalidKey.
func ContactSheetKey(workflowID string, version int) (string, error) {
	return runFileKey(workflowID, fmt.Sprintf("contact_sheet_v%d.png", version), version)
}

// AudioEnvelopeKey builds the key for the audio loudness envelope sidecar.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID.
// Post-conditions: returns "runs/<workflowID>/audio_envelope.json" or an error
// wrapping ErrInvalidKey.
func AudioEnvelopeKey(workflowID string) (string, error) {
	prefix, err := runPrefix(workflowID)
	if err != nil {
		return "", err
	}
	return prefix + "/audio_envelope.json", nil
}

// FinalVideoKey builds the key for a versioned final MP4 master.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1.
// Post-conditions: returns "runs/<workflowID>/final_v<version>.mp4" or an error
// wrapping ErrInvalidKey.
func FinalVideoKey(workflowID string, version int) (string, error) {
	return runFileKey(workflowID, fmt.Sprintf("final_v%d.mp4", version), version)
}

// runFileKey assembles a validated top-of-run file key.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; version must be
// >= 1 and is validated defensively even though name is already formatted; name
// is a literal built by this package.
// Post-conditions: returns "runs/<workflowID>/<name>" or the first ErrInvalidKey
// raised by the validators.
func runFileKey(workflowID, name string, version int) (string, error) {
	prefix, err := runPrefix(workflowID)
	if err != nil {
		return "", err
	}
	if err := validatePositiveInt(version, "version"); err != nil {
		return "", err
	}
	return prefix + "/" + name, nil
}

// sceneFileKey assembles a validated per-scene artifact key.
//
// Pre-conditions: workflowID must satisfy validateWorkflowID; dir is a
// package-controlled directory literal; scene must be >= 1; versionPrefix is "v"
// for versioned artifacts or "" for candidate files; version must be >= 1 and
// ext is the file extension literal.
// Post-conditions: returns
// "runs/<workflowID>/<dir>/scene_<scene:02d>_<versionPrefix><version>.<ext>" (the
// version token is omitted entirely when versionPrefix and version are both
// zero-valued by the caller) or the first ErrInvalidKey raised by the
// validators.
func sceneFileKey(workflowID, dir string, scene int, versionPrefix string, version int, ext string) (string, error) {
	prefix, err := runPrefix(workflowID)
	if err != nil {
		return "", err
	}
	if err := validatePositiveInt(scene, "scene"); err != nil {
		return "", err
	}
	if versionPrefix != "" {
		if err := validatePositiveInt(version, "version"); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s/%s/scene_%02d_%s%d.%s", prefix, dir, scene, versionPrefix, version, ext), nil
	}
	if err := validatePositiveInt(version, "candidate"); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/%s/scene_%02d_%d.%s", prefix, dir, scene, version, ext), nil
}
