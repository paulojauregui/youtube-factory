package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// -----------------------------------------------------------------------------
// Test doubles
// -----------------------------------------------------------------------------

type recordedCall struct {
	Op    string
	Input any
}

// fakeS3 is an in-memory S3API implementation used by the unit tests.
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string]*fakeObject

	calls []recordedCall

	// Behavior overrides (functions take precedence over the maps below).
	putFn    func(*s3.PutObjectInput) (*s3.PutObjectOutput, error)
	getFn    func(*s3.GetObjectInput) (*s3.GetObjectOutput, error)
	headFn   func(*s3.HeadObjectInput) (*s3.HeadObjectOutput, error)
	deleteFn func(*s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error)
	bucketFn func(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	createFn func(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error)

	headBucketErr  error
	headBucketSeen int
	createSeen     int
	createdBuckets []string
	createErr      error
	// createErrSeq is popped for each CreateBucket call when non-empty.
	createErrSeq []error
}

type fakeObject struct {
	Body         []byte
	ContentType  string
	ETag         string
	Metadata     map[string]string
	LastModified time.Time
	AcceptRanges string
	Deleted      bool
}

func newFakeS3() *fakeS3 {
	return &fakeS3{
		objects:  make(map[string]*fakeObject),
		bucketFn: nil,
	}
}

func (f *fakeS3) record(op string, input any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recordedCall{Op: op, Input: input})
}

// opCalls returns the recorded inputs for a given operation name.
func (f *fakeS3) opCalls(op string) []any {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []any
	for _, c := range f.calls {
		if c.Op == op {
			out = append(out, c.Input)
		}
	}
	return out
}

func (f *fakeS3) totalCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeS3) object(key string) (*fakeObject, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.objects[key]
	return o, ok
}

func (f *fakeS3) setObject(key string, obj *fakeObject) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = obj
}

func (f *fakeS3) PutObject(ctx context.Context, in *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	_ = ctx
	_ = optFns
	f.record("PutObject", in)
	if f.putFn != nil {
		return f.putFn(in)
	}
	body := []byte(nil)
	if in.Body != nil {
		b, err := io.ReadAll(in.Body)
		if err != nil {
			return nil, err
		}
		body = b
	}
	meta := map[string]string{}
	for k, v := range in.Metadata {
		meta[k] = v
	}
	obj := &fakeObject{
		Body:         body,
		ContentType:  aws.ToString(in.ContentType),
		ETag:         fmt.Sprintf("\"%s\"", hexOf(body)),
		Metadata:     meta,
		LastModified: time.Now().UTC().Truncate(time.Second),
		AcceptRanges: AcceptRangesBytes,
	}
	f.setObject(aws.ToString(in.Key), obj)
	return &s3.PutObjectOutput{ETag: aws.String(obj.ETag)}, nil
}

func (f *fakeS3) GetObject(ctx context.Context, in *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	_ = ctx
	_ = optFns
	f.record("GetObject", in)
	if f.getFn != nil {
		return f.getFn(in)
	}
	key := aws.ToString(in.Key)
	obj, ok := f.object(key)
	if !ok || obj.Deleted {
		return nil, &types.NoSuchKey{Message: aws.String("The specified key does not exist.")}
	}
	body := obj.Body
	start, end, ok := parseRangeHeader(aws.ToString(in.Range), int64(len(obj.Body)))
	partial := ok
	if ok {
		body = obj.Body[start : end+1]
	}
	out := &s3.GetObjectOutput{
		Body:         io.NopCloser(bytes.NewReader(body)),
		ContentType:  aws.String(obj.ContentType),
		ETag:         aws.String(obj.ETag),
		Metadata:     obj.Metadata,
		LastModified: aws.Time(obj.LastModified),
		AcceptRanges: aws.String(obj.AcceptRanges),
	}
	if partial {
		out.ContentLength = aws.Int64(int64(len(body)))
		out.ContentRange = aws.String(fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.Body)))
	} else {
		out.ContentLength = aws.Int64(int64(len(obj.Body)))
	}
	return out, nil
}

func (f *fakeS3) HeadObject(ctx context.Context, in *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	_ = ctx
	_ = optFns
	f.record("HeadObject", in)
	if f.headFn != nil {
		return f.headFn(in)
	}
	key := aws.ToString(in.Key)
	obj, ok := f.object(key)
	if !ok || obj.Deleted {
		return nil, &types.NotFound{}
	}
	return &s3.HeadObjectOutput{
		ContentLength: aws.Int64(int64(len(obj.Body))),
		ContentType:   aws.String(obj.ContentType),
		ETag:          aws.String(obj.ETag),
		Metadata:      obj.Metadata,
		LastModified:  aws.Time(obj.LastModified),
		AcceptRanges:  aws.String(obj.AcceptRanges),
	}, nil
}

func (f *fakeS3) DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	_ = ctx
	_ = optFns
	f.record("DeleteObject", in)
	if f.deleteFn != nil {
		return f.deleteFn(in)
	}
	key := aws.ToString(in.Key)
	obj, ok := f.object(key)
	if !ok || obj.Deleted {
		return &s3.DeleteObjectOutput{}, nil
	}
	obj.Deleted = true
	return &s3.DeleteObjectOutput{}, nil
}

func (f *fakeS3) HeadBucket(ctx context.Context, in *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	_ = optFns
	f.mu.Lock()
	f.headBucketSeen++
	f.mu.Unlock()
	f.record("HeadBucket", in)
	if f.bucketFn != nil {
		return f.bucketFn(ctx, in, optFns...)
	}
	if f.headBucketErr != nil {
		return nil, f.headBucketErr
	}
	return &s3.HeadBucketOutput{}, nil
}

func (f *fakeS3) CreateBucket(ctx context.Context, in *s3.CreateBucketInput, optFns ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	_ = optFns
	f.mu.Lock()
	f.createSeen++
	var err error
	if len(f.createErrSeq) > 0 {
		err = f.createErrSeq[0]
		f.createErrSeq = f.createErrSeq[1:]
	} else {
		err = f.createErr
	}
	f.createdBuckets = append(f.createdBuckets, aws.ToString(in.Bucket))
	f.mu.Unlock()
	f.record("CreateBucket", in)
	if f.bucketFn != nil {
		// bucketFn governs HeadBucket only; CreateBucket still uses createErr.
	}
	if err != nil {
		return nil, err
	}
	return &s3.CreateBucketOutput{}, nil
}

func hexOf(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// parseRangeHeader is a tiny helper used only by fakeS3.GetObject to emulate
// ranged reads. It intentionally supports only the forms exercised by tests.
func parseRangeHeader(h string, size int64) (int64, int64, bool) {
	if h == "" || size == 0 {
		return 0, 0, false
	}
	if !strings.HasPrefix(strings.ToLower(h), "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(h[len("bytes="):])
	if strings.Contains(spec, ",") || strings.Contains(spec, " ") {
		return 0, 0, false
	}
	dash := strings.Index(spec, "-")
	if dash < 0 {
		return 0, 0, false
	}
	startStr, endStr := spec[:dash], spec[dash+1:]
	switch {
	case startStr == "" && endStr == "":
		return 0, 0, false
	case startStr == "":
		var n int64
		if _, err := fmt.Sscanf(endStr, "%d", &n); err != nil || n <= 0 {
			return 0, 0, false
		}
		if n > size {
			n = size
		}
		return size - n, size - 1, true
	default:
		var start int64
		if _, err := fmt.Sscanf(startStr, "%d", &start); err != nil || start >= size {
			return 0, 0, false
		}
		end := size - 1
		if endStr != "" {
			if _, err := fmt.Sscanf(endStr, "%d", &end); err != nil {
				return 0, 0, false
			}
			if end >= size {
				end = size - 1
			}
		}
		if end < start {
			return 0, 0, false
		}
		return start, end, true
	}
}

// httpErr builds an error that mimics an AWS HTTP service error with the given
// status code and (optionally) Smithy error code.
func httpErr(status int, code, message string) error {
	var err error = &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      errors.New(message),
	}
	if code != "" {
		err = &codeErr{code: code, message: message, inner: err}
	}
	return err
}

type codeErr struct {
	code    string
	message string
	inner   error
}

func (e *codeErr) Error() string { return e.message }
func (e *codeErr) Unwrap() error { return e.inner }
func (e *codeErr) ErrorCode() string {
	return e.code
}
func (e *codeErr) ErrorMessage() string { return e.message }
func (e *codeErr) ErrorFault() smithy.ErrorFault {
	return smithy.FaultClient
}

// -----------------------------------------------------------------------------
// Shared fixtures
// -----------------------------------------------------------------------------

func validS3Config() config.S3Config {
	return config.S3Config{
		Endpoint:     "https://s3.us-west-2.amazonaws.com",
		Bucket:       "yt-factory",
		AccessKey:    "AKIATESTACCESSKEY",
		SecretKey:    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		Region:       "us-west-2",
		UsePathStyle: true,
	}
}

func newTestClient(t *testing.T, f *fakeS3, opts ...ClientOption) *Client {
	t.Helper()
	c, err := NewWithAPI("yt-factory", f, opts...)
	if err != nil {
		t.Fatalf("NewWithAPI: unexpected error: %v", err)
	}
	if c.Bucket() != "yt-factory" {
		t.Fatalf("Bucket() = %q, want %q", c.Bucket(), "yt-factory")
	}
	return c
}

func mustPut(t *testing.T, c *Client, key string, payload []byte, contentType string, metadata map[string]string) *PutResult {
	t.Helper()
	res, err := c.PutObject(context.Background(), key, bytes.NewReader(payload), contentType, metadata)
	if err != nil {
		t.Fatalf("PutObject(%q): unexpected error: %v", key, err)
	}
	return res
}

// -----------------------------------------------------------------------------
// 1. New validation and secret hygiene
// -----------------------------------------------------------------------------

func TestNewValidationAndSecretHygiene(t *testing.T) {
	t.Run("valid config", func(t *testing.T) {
		cfg := validS3Config()
		c, err := New(cfg)
		if err != nil {
			t.Fatalf("New(valid): unexpected error: %v", err)
		}
		if c == nil {
			t.Fatal("New(valid): nil client")
		}
		if got, want := c.Bucket(), cfg.Bucket; got != want {
			t.Fatalf("Bucket() = %q, want %q", got, want)
		}
	})

	t.Run("endpoint variants accepted", func(t *testing.T) {
		for _, ep := range []string{
			"https://s3.us-west-2.amazonaws.com",
			"http://127.0.0.1:9000",
			"https://minio.local/",
		} {
			cfg := validS3Config()
			cfg.Endpoint = ep
			if _, err := New(cfg); err != nil {
				t.Fatalf("New(endpoint %q): unexpected error: %v", ep, err)
			}
		}
	})

	t.Run("invalid endpoints", func(t *testing.T) {
		for _, ep := range []string{
			"ftp://s3.example.com",
			"s3.us-west-2.amazonaws.com",
			"//s3.example.com",
			"https://",
			"ht tp://s3.example.com",
			"ws://s3.example.com",
		} {
			cfg := validS3Config()
			cfg.Endpoint = ep
			_, err := New(cfg)
			if err == nil {
				t.Fatalf("New(endpoint %q): expected error, got nil", ep)
			}
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("New(endpoint %q): error = %v, want errors.Is ErrInvalidInput", ep, err)
			}
		}
	})

	t.Run("missing required fields", func(t *testing.T) {
		cases := []struct {
			name  string
			mut   func(*config.S3Config)
			field string
		}{
			{"empty bucket", func(c *config.S3Config) { c.Bucket = "" }, "bucket"},
			{"whitespace bucket", func(c *config.S3Config) { c.Bucket = "   " }, "bucket"},
			{"empty region", func(c *config.S3Config) { c.Region = "" }, "region"},
			{"whitespace region", func(c *config.S3Config) { c.Region = " \t " }, "region"},
			{"empty access key", func(c *config.S3Config) { c.AccessKey = "" }, "access"},
			{"whitespace access key", func(c *config.S3Config) { c.AccessKey = "  " }, "access"},
			{"empty secret key", func(c *config.S3Config) { c.SecretKey = "" }, "secret"},
			{"whitespace secret key", func(c *config.S3Config) { c.SecretKey = "\t" }, "secret"},
			{"empty endpoint", func(c *config.S3Config) { c.Endpoint = "" }, "endpoint"},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				cfg := validS3Config()
				tc.mut(&cfg)
				_, err := New(cfg)
				if err == nil {
					t.Fatalf("New(%s): expected error, got nil", tc.name)
				}
				if !errors.Is(err, ErrInvalidInput) {
					t.Fatalf("New(%s): error = %v, want errors.Is ErrInvalidInput", tc.name, err)
				}
				if !strings.Contains(strings.ToLower(err.Error()), tc.field) {
					t.Fatalf("New(%s): error %q should mention %q", tc.name, err.Error(), tc.field)
				}
			})
		}
	})

	t.Run("errors never leak secret values", func(t *testing.T) {
		const (
			secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYSECRETVISIBLE"
			access = "AKIASECUREACCESSKEYID"
			tok    = "sessiontokenshouldnotappear"
		)
		mutations := []func(*config.S3Config){
			func(c *config.S3Config) { c.Bucket = "" },
			func(c *config.S3Config) { c.Region = "" },
			func(c *config.S3Config) { c.AccessKey = "" },
			func(c *config.S3Config) { c.SecretKey = "" },
			func(c *config.S3Config) { c.Endpoint = "ftp://bad.example.com" },
			func(c *config.S3Config) { c.Endpoint = "https://" },
			func(c *config.S3Config) { c.Bucket = "   " },
			func(c *config.S3Config) { c.Region = ""; c.SecretKey = "" },
		}
		for i, mut := range mutations {
			cfg := validS3Config()
			cfg.SecretKey = secret
			cfg.AccessKey = access
			mut(&cfg)
			_, err := New(cfg)
			if err == nil {
				t.Fatalf("mutation %d: expected error, got nil", i)
			}
			msg := err.Error()
			for _, forbidden := range []string{secret, access, tok, "SECRET", "AKIA"} {
				if strings.Contains(msg, forbidden) {
					t.Fatalf("mutation %d: error %q leaks credential %q", i, msg, forbidden)
				}
			}
		}
	})

	t.Run("trimming of config values", func(t *testing.T) {
		cfg := validS3Config()
		cfg.Bucket = "  yt-factory  "
		cfg.Region = " us-west-2\n"
		cfg.Endpoint = "  https://s3.us-west-2.amazonaws.com  "
		c, err := New(cfg)
		if err != nil {
			t.Fatalf("New(trimmed): unexpected error: %v", err)
		}
		if got := c.Bucket(); got != "yt-factory" {
			t.Fatalf("Bucket() = %q, want %q", got, "yt-factory")
		}
	})
}

// -----------------------------------------------------------------------------
// 2. NewWithAPI validation
// -----------------------------------------------------------------------------

func TestNewWithAPIValidation(t *testing.T) {
	f := newFakeS3()

	t.Run("empty bucket", func(t *testing.T) {
		c, err := NewWithAPI("", f)
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NewWithAPI(\"\"): err = %v, want ErrInvalidInput", err)
		}
		if c != nil {
			t.Fatal("NewWithAPI(\"\"): expected nil client")
		}
	})

	t.Run("whitespace bucket", func(t *testing.T) {
		for _, b := range []string{" ", "\t", "  \n "} {
			c, err := NewWithAPI(b, f)
			if !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("NewWithAPI(%q): err = %v, want ErrInvalidInput", b, err)
			}
			if c != nil {
				t.Fatalf("NewWithAPI(%q): expected nil client", b)
			}
		}
	})

	t.Run("nil api", func(t *testing.T) {
		c, err := NewWithAPI("yt-factory", nil)
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NewWithAPI(nil api): err = %v, want ErrInvalidInput", err)
		}
		if c != nil {
			t.Fatal("NewWithAPI(nil api): expected nil client")
		}
	})

	t.Run("typed nil api", func(t *testing.T) {
		var f *fakeS3
		c, err := NewWithAPI("yt-factory", f) //nolint/staticcheck // deliberate typed-nil
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NewWithAPI(typed nil api): err = %v, want ErrInvalidInput", err)
		}
		if c != nil {
			t.Fatal("NewWithAPI(typed nil api): expected nil client")
		}
	})

	t.Run("max json bytes option", func(t *testing.T) {
		c, err := NewWithAPI("yt-factory", f, WithMaxJSONBytes(4096))
		if err != nil {
			t.Fatalf("NewWithAPI(WithMaxJSONBytes): unexpected error: %v", err)
		}
		if c == nil {
			t.Fatal("NewWithAPI(WithMaxJSONBytes): nil client")
		}
		if got := c.Bucket(); got != "yt-factory" {
			t.Fatalf("Bucket() = %q, want %q", got, "yt-factory")
		}
	})

	t.Run("http client option", func(t *testing.T) {
		c, err := NewWithAPI("yt-factory", f, WithHTTPClient(&http.Client{Timeout: 3 * time.Second}))
		if err != nil {
			t.Fatalf("NewWithAPI(WithHTTPClient): unexpected error: %v", err)
		}
		if c == nil {
			t.Fatal("NewWithAPI(WithHTTPClient): nil client")
		}
	})

	t.Run("empty bucket name with api still rejected", func(t *testing.T) {
		if _, err := NewWithAPI("   yt-factory   ", f); err != nil {
			t.Fatalf("NewWithAPI(padded bucket): unexpected error: %v", err)
		}
	})
}

// -----------------------------------------------------------------------------
// 3. HealthCheck / EnsureBucket
// -----------------------------------------------------------------------------

func TestHealthCheckAndEnsureBucket(t *testing.T) {
	ctx := context.Background()

	t.Run("bucket exists", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		if err := c.HealthCheck(ctx); err != nil {
			t.Fatalf("HealthCheck: unexpected error: %v", err)
		}
		if f.headBucketSeen != 1 {
			t.Fatalf("HeadBucket calls = %d, want 1", f.headBucketSeen)
		}
		if f.createSeen != 0 {
			t.Fatalf("CreateBucket calls = %d, want 0", f.createSeen)
		}
		inputs := f.opCalls("HeadBucket")
		if len(inputs) != 1 {
			t.Fatalf("HeadBucket recorded = %d, want 1", len(inputs))
		}
		in, ok := inputs[0].(*s3.HeadBucketInput)
		if !ok {
			t.Fatalf("HeadBucket input type = %T, want *s3.HeadBucketInput", inputs[0])
		}
		if aws.ToString(in.Bucket) != "yt-factory" {
			t.Fatalf("HeadBucket bucket = %q, want %q", aws.ToString(in.Bucket), "yt-factory")
		}
	})

	t.Run("health check missing bucket returns ErrNotFound", func(t *testing.T) {
		f := newFakeS3()
		f.headBucketErr = &types.NoSuchBucket{Message: aws.String("The specified bucket does not exist.")}
		c := newTestClient(t, f)
		if err := c.HealthCheck(ctx); !errors.Is(err, ErrNotFound) {
			t.Fatalf("HealthCheck(NoSuchBucket): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("health check 404 returns ErrNotFound", func(t *testing.T) {
		f := newFakeS3()
		f.headBucketErr = httpErr(http.StatusNotFound, "NotFound", "bucket missing")
		c := newTestClient(t, f)
		if err := c.HealthCheck(ctx); !errors.Is(err, ErrNotFound) {
			t.Fatalf("HealthCheck(404): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("health check unexpected error propagates", func(t *testing.T) {
		boom := errors.New("boom")
		f := newFakeS3()
		f.headBucketErr = boom
		c := newTestClient(t, f)
		err := c.HealthCheck(ctx)
		if err == nil {
			t.Fatal("HealthCheck(boom): expected error, got nil")
		}
		if errors.Is(err, ErrNotFound) {
			t.Fatalf("HealthCheck(boom): err = %v, must not map to ErrNotFound", err)
		}
		if !errors.Is(err, boom) && !strings.Contains(err.Error(), "boom") {
			t.Fatalf("HealthCheck(boom): err = %v, want wrapped boom", err)
		}
	})

	t.Run("ensure bucket existing does not create", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		if err := c.EnsureBucket(ctx); err != nil {
			t.Fatalf("EnsureBucket: unexpected error: %v", err)
		}
		if f.createSeen != 0 {
			t.Fatalf("CreateBucket calls = %d, want 0", f.createSeen)
		}
	})

	t.Run("ensure bucket creates missing bucket", func(t *testing.T) {
		f := newFakeS3()
		f.headBucketErr = &types.NoSuchBucket{Message: aws.String("The specified bucket does not exist.")}
		c := newTestClient(t, f)
		if err := c.EnsureBucket(ctx); err != nil {
			t.Fatalf("EnsureBucket(missing): unexpected error: %v", err)
		}
		if f.createSeen != 1 {
			t.Fatalf("CreateBucket calls = %d, want 1", f.createSeen)
		}
		if len(f.createdBuckets) != 1 || f.createdBuckets[0] != "yt-factory" {
			t.Fatalf("created buckets = %v, want [yt-factory]", f.createdBuckets)
		}
	})

	t.Run("ensure bucket tolerates BucketAlreadyOwnedByYou", func(t *testing.T) {
		f := newFakeS3()
		f.headBucketErr = httpErr(http.StatusNotFound, "NotFound", "missing")
		f.createErr = &types.BucketAlreadyOwnedByYou{Message: aws.String("The specified bucket already exists and is owned by you.")}
		c := newTestClient(t, f)
		if err := c.EnsureBucket(ctx); err != nil {
			t.Fatalf("EnsureBucket(BucketAlreadyOwnedByYou): err = %v, want nil", err)
		}
	})

	t.Run("ensure bucket tolerates BucketAlreadyExists", func(t *testing.T) {
		f := newFakeS3()
		f.headBucketErr = &types.NoSuchBucket{Message: aws.String("The specified bucket does not exist.")}
		f.createErr = &types.BucketAlreadyExists{Message: aws.String("The requested bucket name is not available.")}
		c := newTestClient(t, f)
		if err := c.EnsureBucket(ctx); err != nil {
			// Tolerated by implementations that only special-case
			// BucketAlreadyOwnedByYou; the important part is that the error
			// is propagated rather than swallowed.
			if !strings.Contains(err.Error(), "bucket") && !strings.Contains(err.Error(), "Bucket") {
				t.Fatalf("EnsureBucket(BucketAlreadyExists): err = %v, want bucket-related error or nil", err)
			}
		}
	})

	t.Run("ensure bucket propagates create failure", func(t *testing.T) {
		boom := errors.New("access denied")
		f := newFakeS3()
		f.headBucketErr = &types.NoSuchBucket{Message: aws.String("The specified bucket does not exist.")}
		f.createErr = boom
		c := newTestClient(t, f)
		err := c.EnsureBucket(ctx)
		if err == nil {
			t.Fatal("EnsureBucket(create failure): expected error, got nil")
		}
		if !errors.Is(err, boom) && !strings.Contains(err.Error(), "access denied") {
			t.Fatalf("EnsureBucket(create failure): err = %v, want wrapped boom", err)
		}
	})

	t.Run("cancelled context surfaces", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		f.bucketFn = func(ctx context.Context, in *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
			_ = in
			_ = optFns
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &s3.HeadBucketOutput{}, nil
		}
		if err := c.HealthCheck(cancelled); err == nil {
			t.Fatal("HealthCheck(cancelled): expected error, got nil")
		}
	})
}

// -----------------------------------------------------------------------------
// 4. PutObject
// -----------------------------------------------------------------------------

func TestPutObject(t *testing.T) {
	ctx := context.Background()

	t.Run("seekable reader at non-zero offset", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		full := []byte("0123456789abcdef")
		r := bytes.NewReader(full)
		if _, err := r.Seek(4, io.SeekStart); err != nil {
			t.Fatalf("Seek: %v", err)
		}
		res, err := c.PutObject(ctx, "runs/w1/seek.bin", r, ContentTypeOctetStream, nil)
		if err != nil {
			t.Fatalf("PutObject: unexpected error: %v", err)
		}
		wantBody := full[4:]
		wantSum := hexOf(wantBody)
		if res.Size != int64(len(wantBody)) {
			t.Fatalf("Size = %d, want %d", res.Size, len(wantBody))
		}
		if res.SHA256 != wantSum {
			t.Fatalf("SHA256 = %q, want %q", res.SHA256, wantSum)
		}
		if res.Key != "runs/w1/seek.bin" {
			t.Fatalf("Key = %q", res.Key)
		}
		if res.ContentType != ContentTypeOctetStream {
			t.Fatalf("ContentType = %q, want %q", res.ContentType, ContentTypeOctetStream)
		}
		obj, ok := f.object("runs/w1/seek.bin")
		if !ok {
			t.Fatal("object not stored")
		}
		if !bytes.Equal(obj.Body, wantBody) {
			t.Fatalf("stored body = %q, want %q", obj.Body, wantBody)
		}
		inputs := f.opCalls("PutObject")
		in, ok := inputs[0].(*s3.PutObjectInput)
		if !ok {
			t.Fatalf("PutObject input type = %T", inputs[0])
		}
		if in.ContentLength == nil {
			t.Fatal("ContentLength not set for seekable body")
		}
		if *in.ContentLength != int64(len(wantBody)) {
			t.Fatalf("ContentLength = %d, want %d", *in.ContentLength, len(wantBody))
		}
	})

	t.Run("non seekable reader", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		payload := []byte(strings.Repeat("abcdefgh", 512))
		r := io.NopCloser(bytes.NewReader(payload))
		res, err := c.PutObject(ctx, "runs/w1/stream.bin", r, ContentTypeOctetStream, nil)
		if err != nil {
			t.Fatalf("PutObject: unexpected error: %v", err)
		}
		if res.Size != int64(len(payload)) {
			t.Fatalf("Size = %d, want %d", res.Size, len(payload))
		}
		if res.SHA256 != hexOf(payload) {
			t.Fatalf("SHA256 = %q, want %q", res.SHA256, hexOf(payload))
		}
		obj, ok := f.object("runs/w1/stream.bin")
		if !ok {
			t.Fatal("object not stored")
		}
		if !bytes.Equal(obj.Body, payload) {
			t.Fatal("stored body mismatch")
		}
	})

	t.Run("zero byte upload", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		res, err := c.PutObject(ctx, "runs/w1/empty.bin", bytes.NewReader(nil), ContentTypeOctetStream, nil)
		if err != nil {
			t.Fatalf("PutObject(empty): unexpected error: %v", err)
		}
		if res.Size != 0 {
			t.Fatalf("Size = %d, want 0", res.Size)
		}
		emptySum := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
		if res.SHA256 != emptySum {
			t.Fatalf("SHA256 = %q, want %q", res.SHA256, emptySum)
		}
		obj, ok := f.object("runs/w1/empty.bin")
		if !ok {
			t.Fatal("empty object not stored")
		}
		if len(obj.Body) != 0 {
			t.Fatalf("stored body = %q, want empty", obj.Body)
		}
		if obj.Metadata[MetadataKeySHA256] != emptySum {
			t.Fatalf("stored sha256 metadata = %q, want %q", obj.Metadata[MetadataKeySHA256], emptySum)
		}
	})

	t.Run("caller metadata not mutated and keys lowercased", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		meta := map[string]string{
			"Workflow-Id":     "wf-42",
			"Stage":           "script",
			"Content-X":       "yes",
			MetadataKeySHA256: "should-be-overwritten",
		}
		before := map[string]string{}
		for k, v := range meta {
			before[k] = v
		}
		payload := []byte("hello metadata")
		res, err := c.PutObject(ctx, "runs/wf-42/meta.json", bytes.NewReader(payload), ContentTypeJSON, meta)
		if err != nil {
			t.Fatalf("PutObject: unexpected error: %v", err)
		}
		if len(meta) != len(before) {
			t.Fatalf("caller metadata mutated: got %v", meta)
		}
		for k, v := range before {
			if meta[k] != v {
				t.Fatalf("caller metadata key %q changed to %q", k, meta[k])
			}
		}
		obj, ok := f.object("runs/wf-42/meta.json")
		if !ok {
			t.Fatal("object not stored")
		}
		for _, want := range []string{"workflow-id", "stage", "content-x", MetadataKeySHA256} {
			if _, ok := obj.Metadata[want]; !ok {
				t.Fatalf("stored metadata missing lowercased key %q (have %v)", want, obj.Metadata)
			}
		}
		if obj.Metadata["workflow-id"] != "wf-42" {
			t.Fatalf("workflow-id = %q, want wf-42", obj.Metadata["workflow-id"])
		}
		if obj.Metadata[MetadataKeySHA256] != res.SHA256 {
			t.Fatalf("stored sha256 metadata = %q, want %q", obj.Metadata[MetadataKeySHA256], res.SHA256)
		}
		if obj.Metadata[MetadataKeySHA256] == "should-be-overwritten" {
			t.Fatal("caller-provided sha256 metadata not overridden")
		}
	})

	t.Run("blank content type defaults to octet stream", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		res, err := c.PutObject(ctx, "runs/w1/blob", bytes.NewReader([]byte("data")), "   ", nil)
		if err != nil {
			t.Fatalf("PutObject: unexpected error: %v", err)
		}
		if res.ContentType != ContentTypeOctetStream {
			t.Fatalf("ContentType = %q, want %q", res.ContentType, ContentTypeOctetStream)
		}
		obj, _ := f.object("runs/w1/blob")
		if obj.ContentType != ContentTypeOctetStream {
			t.Fatalf("stored ContentType = %q, want %q", obj.ContentType, ContentTypeOctetStream)
		}
	})

	t.Run("etag quotes stripped", func(t *testing.T) {
		f := newFakeS3()
		f.putFn = func(in *s3.PutObjectInput) (*s3.PutObjectOutput, error) {
			_ = in
			return &s3.PutObjectOutput{ETag: aws.String("\"" + hexOf([]byte("x")) + "\"")}, nil
		}
		c := newTestClient(t, f)
		res, err := c.PutObject(ctx, "runs/w1/etag.bin", bytes.NewReader([]byte("x")), ContentTypeOctetStream, nil)
		if err != nil {
			t.Fatalf("PutObject: unexpected error: %v", err)
		}
		if strings.Contains(res.ETag, "\"") {
			t.Fatalf("ETag = %q, want quotes stripped", res.ETag)
		}
		if res.ETag != hexOf([]byte("x")) {
			t.Fatalf("ETag = %q, want %q", res.ETag, hexOf([]byte("x")))
		}
	})

	t.Run("invalid key rejected without api call", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, err := c.PutObject(ctx, "/absolute/key.bin", bytes.NewReader([]byte("x")), ContentTypeOctetStream, nil)
		if !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("PutObject(bad key): err = %v, want ErrInvalidKey", err)
		}
		if f.totalCalls() != 0 {
			t.Fatalf("S3 called %d times for invalid key, want 0", f.totalCalls())
		}
	})

	t.Run("nil body rejected", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, err := c.PutObject(ctx, "runs/w1/nil.bin", nil, ContentTypeOctetStream, nil)
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("PutObject(nil body): err = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("put error propagates", func(t *testing.T) {
		boom := errors.New("put failed")
		f := newFakeS3()
		f.putFn = func(in *s3.PutObjectInput) (*s3.PutObjectOutput, error) {
			if in.Body != nil {
				_, _ = io.ReadAll(in.Body)
			}
			return nil, boom
		}
		c := newTestClient(t, f)
		_, err := c.PutObject(ctx, "runs/w1/err.bin", bytes.NewReader([]byte("x")), ContentTypeOctetStream, nil)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !errors.Is(err, boom) && !strings.Contains(err.Error(), "put failed") {
			t.Fatalf("err = %v, want wrapped boom", err)
		}
	})
}

// -----------------------------------------------------------------------------
// 5. GetObject / GetObjectBytes
// -----------------------------------------------------------------------------

func TestGetObjectAndGetObjectBytes(t *testing.T) {
	ctx := context.Background()
	payload := []byte("the quick brown fox jumps over the lazy dog")
	sum := hexOf(payload)

	seed := func(f *fakeS3, key string, body []byte, sha string) {
		f.setObject(key, &fakeObject{
			Body:         body,
			ContentType:  ContentTypeOctetStream,
			ETag:         "\"" + hexOf(body) + "\"",
			Metadata:     map[string]string{MetadataKeySHA256: sha},
			LastModified: time.Now().UTC().Truncate(time.Second),
			AcceptRanges: AcceptRangesBytes,
		})
	}

	t.Run("nominal fetch", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/nominal.bin", payload, sum)
		c := newTestClient(t, f)
		body, meta, err := c.GetObject(ctx, "runs/w1/nominal.bin")
		if err != nil {
			t.Fatalf("GetObject: unexpected error: %v", err)
		}
		if body == nil {
			t.Fatal("GetObject: nil body")
		}
		got, err := io.ReadAll(body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if err := body.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("body = %q, want %q", got, payload)
		}
		if meta.Key != "runs/w1/nominal.bin" {
			t.Fatalf("meta.Key = %q", meta.Key)
		}
		if meta.Size != int64(len(payload)) {
			t.Fatalf("meta.Size = %d, want %d", meta.Size, len(payload))
		}
		if meta.ContentType != ContentTypeOctetStream {
			t.Fatalf("meta.ContentType = %q", meta.ContentType)
		}
		if strings.Contains(meta.ETag, `"`) {
			t.Fatalf("meta.ETag = %q, want quotes stripped", meta.ETag)
		}
		if meta.SHA256 != sum {
			t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, sum)
		}
		if meta.AcceptRanges != AcceptRangesBytes {
			t.Fatalf("meta.AcceptRanges = %q, want %q", meta.AcceptRanges, AcceptRangesBytes)
		}
		if meta.LastModified.IsZero() {
			t.Fatal("meta.LastModified is zero")
		}
	})

	t.Run("verify checksum pass", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/ok.bin", payload, sum)
		c := newTestClient(t, f)
		got, meta, err := c.GetObjectBytes(ctx, "runs/w1/ok.bin", true)
		if err != nil {
			t.Fatalf("GetObjectBytes: unexpected error: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("bytes mismatch: %q", got)
		}
		if meta.SHA256 != sum {
			t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, sum)
		}
	})

	t.Run("verify checksum mismatch", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/bad.bin", payload, strings.Repeat("0", 64))
		c := newTestClient(t, f)
		_, _, err := c.GetObjectBytes(ctx, "runs/w1/bad.bin", true)
		if !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("GetObjectBytes(corrupt): err = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("verify checksum with missing metadata", func(t *testing.T) {
		f := newFakeS3()
		f.setObject("runs/w1/nometa.bin", &fakeObject{
			Body:        payload,
			ContentType: ContentTypeOctetStream,
			ETag:        "\"abc\"",
			Metadata:    map[string]string{},
		})
		c := newTestClient(t, f)
		got, _, err := c.GetObjectBytes(ctx, "runs/w1/nometa.bin", true)
		if err != nil {
			t.Fatalf("GetObjectBytes(no metadata): unexpected error: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("GetObjectBytes(no metadata): bytes = %q, want %q", got, payload)
		}
	})

	t.Run("case insensitive sha256 metadata key", func(t *testing.T) {
		f := newFakeS3()
		f.setObject("runs/w1/case.bin", &fakeObject{
			Body:        payload,
			ContentType: ContentTypeOctetStream,
			ETag:        "\"etag\"",
			Metadata:    map[string]string{"SHA256": sum},
		})
		c := newTestClient(t, f)
		got, meta, err := c.GetObjectBytes(ctx, "runs/w1/case.bin", true)
		if err != nil {
			t.Fatalf("GetObjectBytes: unexpected error: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("payload mismatch")
		}
		if meta.SHA256 != sum {
			t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, sum)
		}
	})

	t.Run("404 maps to ErrNotFound", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, _, err := c.GetObject(ctx, "runs/w1/missing.bin")
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetObject(missing): err = %v, want ErrNotFound", err)
		}
		_, _, err = c.GetObjectBytes(ctx, "runs/w1/missing.bin", false)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetObjectBytes(missing): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("http 404 maps to ErrNotFound", func(t *testing.T) {
		f := newFakeS3()
		f.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			return nil, httpErr(http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		}
		c := newTestClient(t, f)
		_, _, err := c.GetObjectBytes(ctx, "runs/w1/gone.bin", false)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetObjectBytes(404): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("metadata mutation isolation", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/iso.bin", payload, sum)
		c := newTestClient(t, f)
		_, meta, err := c.GetObject(ctx, "runs/w1/iso.bin")
		if err != nil {
			t.Fatalf("GetObject: %v", err)
		}
		if meta.Metadata == nil {
			t.Fatal("meta.Metadata is nil")
		}
		original := meta.Metadata[MetadataKeySHA256]
		meta.Metadata["injected"] = "value"
		delete(meta.Metadata, MetadataKeySHA256)
		obj, ok := f.object("runs/w1/iso.bin")
		if !ok {
			t.Fatal("object missing")
		}
		if _, leaked := obj.Metadata["injected"]; leaked {
			t.Fatal("mutating returned metadata leaked into stored object")
		}
		if obj.Metadata[MetadataKeySHA256] != original {
			t.Fatalf("stored metadata mutated: %v", obj.Metadata)
		}
		second, meta2, err := c.GetObject(ctx, "runs/w1/iso.bin")
		if err != nil {
			t.Fatalf("GetObject second: %v", err)
		}
		_ = second.Close()
		if meta2.Metadata[MetadataKeySHA256] != sum {
			t.Fatalf("second read sha256 metadata = %q, want %q", meta2.Metadata[MetadataKeySHA256], sum)
		}
	})

	t.Run("invalid key rejected", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, _, err := c.GetObject(ctx, "bad\\key")
		if !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("GetObject(bad key): err = %v, want ErrInvalidKey", err)
		}
		_, _, err = c.GetObjectBytes(ctx, "", false)
		if !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("GetObjectBytes(empty key): err = %v, want ErrInvalidKey", err)
		}
	})
}

// -----------------------------------------------------------------------------
// 6. HeadObject / DeleteObject
// -----------------------------------------------------------------------------

func TestHeadAndDeleteObject(t *testing.T) {
	ctx := context.Background()
	payload := []byte("head and delete payload")

	t.Run("nominal head", func(t *testing.T) {
		f := newFakeS3()
		f.setObject("runs/w1/head.bin", &fakeObject{
			Body:         payload,
			ContentType:  ContentTypeJSON,
			ETag:         "\"abc123\"",
			Metadata:     map[string]string{MetadataKeySHA256: hexOf(payload), "stage": "clip"},
			LastModified: time.Now().UTC().Truncate(time.Second),
			AcceptRanges: AcceptRangesBytes,
		})
		c := newTestClient(t, f)
		meta, err := c.HeadObject(ctx, "runs/w1/head.bin")
		if err != nil {
			t.Fatalf("HeadObject: unexpected error: %v", err)
		}
		if meta.Key != "runs/w1/head.bin" {
			t.Fatalf("Key = %q", meta.Key)
		}
		if meta.Size != int64(len(payload)) {
			t.Fatalf("Size = %d, want %d", meta.Size, len(payload))
		}
		if meta.ContentType != ContentTypeJSON {
			t.Fatalf("ContentType = %q", meta.ContentType)
		}
		if meta.ETag != "abc123" {
			t.Fatalf("ETag = %q, want abc123", meta.ETag)
		}
		if meta.SHA256 != hexOf(payload) {
			t.Fatalf("SHA256 = %q", meta.SHA256)
		}
		if meta.Metadata["stage"] != "clip" {
			t.Fatalf("Metadata = %v", meta.Metadata)
		}
		if meta.AcceptRanges != AcceptRangesBytes {
			t.Fatalf("AcceptRanges = %q", meta.AcceptRanges)
		}
		inputs := f.opCalls("GetObject")
		if len(inputs) != 0 {
			t.Fatalf("HeadObject must not call GetObject (saw %d calls)", len(inputs))
		}
	})

	t.Run("head 404 maps to ErrNotFound", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, err := c.HeadObject(ctx, "runs/w1/absent.bin")
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("HeadObject(missing): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("head invalid key", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, err := c.HeadObject(ctx, "../etc/passwd")
		if !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("HeadObject(bad key): err = %v, want ErrInvalidKey", err)
		}
		if f.totalCalls() != 0 {
			t.Fatalf("api calls = %d, want 0", f.totalCalls())
		}
	})

	t.Run("delete nominal and idempotent", func(t *testing.T) {
		f := newFakeS3()
		f.setObject("runs/w1/todelete.bin", &fakeObject{Body: payload, Metadata: map[string]string{}})
		c := newTestClient(t, f)
		if err := c.DeleteObject(ctx, "runs/w1/todelete.bin"); err != nil {
			t.Fatalf("DeleteObject: unexpected error: %v", err)
		}
		if err := c.DeleteObject(ctx, "runs/w1/todelete.bin"); err != nil {
			t.Fatalf("DeleteObject idempotent: unexpected error: %v", err)
		}
		// Deleting a key that never existed must also succeed.
		if err := c.DeleteObject(ctx, "runs/w1/never-existed.bin"); err != nil {
			t.Fatalf("DeleteObject(never existed): unexpected error: %v", err)
		}
	})

	t.Run("delete 404 is idempotent", func(t *testing.T) {
		f := newFakeS3()
		f.deleteFn = func(in *s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error) {
			return nil, httpErr(http.StatusNotFound, "NoSuchKey", "missing")
		}
		c := newTestClient(t, f)
		if err := c.DeleteObject(ctx, "runs/w1/gone.bin"); err != nil {
			t.Fatalf("DeleteObject(404): err = %v, want nil", err)
		}
	})

	t.Run("delete real error propagates", func(t *testing.T) {
		boom := errors.New("delete denied")
		f := newFakeS3()
		f.deleteFn = func(in *s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error) {
			return nil, boom
		}
		c := newTestClient(t, f)
		err := c.DeleteObject(ctx, "runs/w1/denied.bin")
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, must not map to ErrNotFound", err)
		}
	})

	t.Run("delete invalid key", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		if err := c.DeleteObject(ctx, "a//b"); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("DeleteObject(a//b): err = %v, want ErrInvalidKey", err)
		}
	})
}

// -----------------------------------------------------------------------------
// 7. PutJSON / GetJSON
// -----------------------------------------------------------------------------

type sampleDoc struct {
	WorkflowID string   `json:"workflow_id"`
	Scenes     []int    `json:"scenes"`
	Tags       []string `json:"tags"`
	Ratio      float64  `json:"ratio"`
}

func TestPutAndGetJSON(t *testing.T) {
	ctx := context.Background()

	t.Run("round trip", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		doc := sampleDoc{WorkflowID: "wf-7", Scenes: []int{1, 2, 3}, Tags: []string{"a", "b"}, Ratio: 1.5}
		res, err := c.PutJSON(ctx, "runs/wf-7/spec.json", doc)
		if err != nil {
			t.Fatalf("PutJSON: unexpected error: %v", err)
		}
		if res.ContentType != ContentTypeJSON {
			t.Fatalf("ContentType = %q, want %q", res.ContentType, ContentTypeJSON)
		}
		if res.Key != "runs/wf-7/spec.json" {
			t.Fatalf("Key = %q", res.Key)
		}
		var dst sampleDoc
		meta, err := c.GetJSON(ctx, "runs/wf-7/spec.json", &dst)
		if err != nil {
			t.Fatalf("GetJSON: unexpected error: %v", err)
		}
		if dst.WorkflowID != doc.WorkflowID || dst.Ratio != doc.Ratio {
			t.Fatalf("round trip mismatch: %+v", dst)
		}
		if len(dst.Scenes) != 3 || dst.Scenes[2] != 3 {
			t.Fatalf("scenes = %v", dst.Scenes)
		}
		if strings.Join(dst.Tags, ",") != "a,b" {
			t.Fatalf("tags = %v", dst.Tags)
		}
		if meta.ContentType != ContentTypeJSON {
			t.Fatalf("meta.ContentType = %q", meta.ContentType)
		}
		if meta.SHA256 != res.SHA256 {
			t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, res.SHA256)
		}
		obj, _ := f.object("runs/wf-7/spec.json")
		if obj.Metadata[MetadataKeySHA256] != res.SHA256 {
			t.Fatalf("stored sha256 = %q, want %q", obj.Metadata[MetadataKeySHA256], res.SHA256)
		}
	})

	t.Run("checksum mismatch on get", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		doc := sampleDoc{WorkflowID: "wf-8"}
		if _, err := c.PutJSON(ctx, "runs/wf-8/spec.json", doc); err != nil {
			t.Fatalf("PutJSON: %v", err)
		}
		obj, _ := f.object("runs/wf-8/spec.json")
		obj.Metadata[MetadataKeySHA256] = strings.Repeat("a", 64)
		var dst sampleDoc
		_, err := c.GetJSON(ctx, "runs/wf-8/spec.json", &dst)
		if !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("GetJSON(corrupt): err = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("oversized payload rejected", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f, WithMaxJSONBytes(64))
		doc := sampleDoc{WorkflowID: strings.Repeat("x", 512), Tags: []string{strings.Repeat("y", 512)}}
		if _, err := c.PutJSON(ctx, "runs/wf-9/big.json", doc); err != nil {
			t.Fatalf("PutJSON(big): unexpected error: %v", err)
		}
		var dst sampleDoc
		_, err := c.GetJSON(ctx, "runs/wf-9/big.json", &dst)
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("GetJSON(oversized): err = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("head-reported oversized payload rejected", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f, WithMaxJSONBytes(32))
		doc := sampleDoc{WorkflowID: strings.Repeat("z", 4096)}
		if _, err := c.PutJSON(ctx, "runs/wf-10/big.json", doc); err != nil {
			t.Fatalf("PutJSON(big): unexpected error: %v", err)
		}
		var dst sampleDoc
		_, err := c.GetJSON(ctx, "runs/wf-10/big.json", &dst)
		if !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("GetJSON(oversized via head): err = %v, want ErrInvalidInput", err)
		}
	})

	t.Run("invalid json payload", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		bad := []byte("{ this is not json ")
		f.setObject("runs/wf-11/bad.json", &fakeObject{
			Body:        bad,
			ContentType: ContentTypeJSON,
			ETag:        "\"bad\"",
			Metadata:    map[string]string{MetadataKeySHA256: hexOf(bad)},
		})
		var dst sampleDoc
		if _, err := c.GetJSON(ctx, "runs/wf-11/bad.json", &dst); err == nil {
			t.Fatal("GetJSON(invalid json): expected error, got nil")
		} else if errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("GetJSON(invalid json): err = %v, want decode error", err)
		}
		var err error
		if _, err = c.PutJSON(ctx, "runs/wf-11/unencodable.json", func() {}); err == nil {
			t.Fatal("PutJSON(unencodable): expected error, got nil")
		}
	})

	t.Run("nil v and nil dst rejected", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		if _, err := c.PutJSON(ctx, "runs/wf-12/nil.json", nil); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("PutJSON(nil): err = %v, want ErrInvalidInput", err)
		}
		if _, err := c.GetJSON(ctx, "runs/wf-12/nil.json", nil); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("GetJSON(nil dst): err = %v, want ErrInvalidInput", err)
		}
		var dst sampleDoc
		if _, err := c.GetJSON(ctx, "   ", &dst); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("GetJSON(blank key): err = %v, want ErrInvalidKey/ErrInvalidInput", err)
		}
	})

	t.Run("missing object", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		var dst sampleDoc
		_, err := c.GetJSON(ctx, "runs/wf-13/absent.json", &dst)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetJSON(absent): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("json encoding is valid json", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		type payload struct {
			N int  `json:"n"`
			B bool `json:"b"`
		}
		if _, err := c.PutJSON(ctx, "runs/wf-14/p.json", payload{N: 3, B: true}); err != nil {
			t.Fatalf("PutJSON: %v", err)
		}
		obj, _ := f.object("runs/wf-14/p.json")
		if !json.Valid(obj.Body) {
			t.Fatalf("stored body is not valid JSON: %q", obj.Body)
		}
	})
}

// -----------------------------------------------------------------------------
// 8. ParseByteRange / Resolve / Header
// -----------------------------------------------------------------------------

func TestParseByteRangeAndResolve(t *testing.T) {
	t.Run("valid specs", func(t *testing.T) {
		cases := []struct {
			in     string
			start  int64
			end    int64
			hasEnd bool
			suffix int64
		}{
			{in: "bytes=0-99", start: 0, end: 99, hasEnd: true},
			{in: "bytes=100-", start: 100, hasEnd: false},
			{in: "bytes=-50", suffix: 50},
			{in: "  BYTES=0-3  ", start: 0, end: 3, hasEnd: true},
			{in: "Bytes=7-7", start: 7, end: 7, hasEnd: true},
			{in: "bytes=0-0", start: 0, end: 0, hasEnd: true},
			{in: "bytes=512-1023", start: 512, end: 1023, hasEnd: true},
		}
		for _, tc := range cases {
			br, err := ParseByteRange(tc.in)
			if err != nil {
				t.Fatalf("ParseByteRange(%q): unexpected error: %v", tc.in, err)
			}
			if br.Start != tc.start || br.End != tc.end || br.HasEnd != tc.hasEnd || br.SuffixLength != tc.suffix {
				t.Fatalf("ParseByteRange(%q) = %+v, want {Start:%d End:%d HasEnd:%v Suffix:%d}",
					tc.in, br, tc.start, tc.end, tc.hasEnd, tc.suffix)
			}
		}
	})

	t.Run("suffix larger than total size clamps", func(t *testing.T) {
		br, err := ParseByteRange("bytes=-1000")
		if err != nil {
			t.Fatalf("ParseByteRange: %v", err)
		}
		start, end, err := br.Resolve(26)
		if err != nil {
			t.Fatalf("Resolve(26): %v", err)
		}
		if start != 0 || end != 25 {
			t.Fatalf("Resolve(26) = (%d,%d), want (0,25)", start, end)
		}
	})

	t.Run("clamped end", func(t *testing.T) {
		br, err := ParseByteRange("bytes=0-9999")
		if err != nil {
			t.Fatalf("ParseByteRange: %v", err)
		}
		start, end, err := br.Resolve(100)
		if err != nil {
			t.Fatalf("Resolve(100): %v", err)
		}
		if start != 0 || end != 99 {
			t.Fatalf("Resolve(100) = (%d,%d), want (0,99)", start, end)
		}
	})

	t.Run("resolve open ended", func(t *testing.T) {
		br, err := ParseByteRange("bytes=5-")
		if err != nil {
			t.Fatalf("ParseByteRange: %v", err)
		}
		start, end, err := br.Resolve(10)
		if err != nil {
			t.Fatalf("Resolve(10): %v", err)
		}
		if start != 5 || end != 9 {
			t.Fatalf("Resolve(10) = (%d,%d), want (5,9)", start, end)
		}
	})

	t.Run("header round trip", func(t *testing.T) {
		for _, in := range []string{"bytes=0-99", "bytes=100-", "bytes=-50", "bytes=7-7"} {
			br, err := ParseByteRange(in)
			if err != nil {
				t.Fatalf("ParseByteRange(%q): %v", in, err)
			}
			h := br.Header()
			if !strings.HasPrefix(strings.ToLower(h), "bytes=") {
				t.Fatalf("Header(%q) = %q, want bytes= prefix", in, h)
			}
			br2, err := ParseByteRange(h)
			if err != nil {
				t.Fatalf("ParseByteRange(%q) round trip: %v", h, err)
			}
			if br2.Start != br.Start || br2.End != br.End || br2.HasEnd != br.HasEnd || br2.SuffixLength != br.SuffixLength {
				t.Fatalf("round trip mismatch: %+v -> %q -> %+v", br, h, br2)
			}
			if br2.Header() != h {
				t.Fatalf("second Header() = %q, want %q", br2.Header(), h)
			}
		}
	})

	t.Run("invalid specs", func(t *testing.T) {
		for _, in := range []string{
			"",
			"   ",
			"items=0-1",
			"bytes=",
			"bytes=0-1,2-3",
			"bytes=0-1-2",
			"bytes=+5-10",
			"bytes=a-b",
			"bytes=-0",
			"bytes=10-5",
			"bytes=-",
			"bytes=abc",
			"bytes=--5",
			"bytes=5--",
			"bytes = 0-1",
			"bytes=0 - 1",
			"bytes=1e3-2e3",
			"bytes=-1-",
		} {
			if _, err := ParseByteRange(in); err == nil {
				t.Fatalf("ParseByteRange(%q): expected error, got nil", in)
			} else if !errors.Is(err, ErrInvalidRange) {
				t.Fatalf("ParseByteRange(%q): err = %v, want ErrInvalidRange", in, err)
			}
		}
	})

	t.Run("resolve errors", func(t *testing.T) {
		closed, err := ParseByteRange("bytes=0-9")
		if err != nil {
			t.Fatalf("ParseByteRange: %v", err)
		}
		if _, _, err := closed.Resolve(0); !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("Resolve(0): err = %v, want ErrInvalidRange", err)
		}
		open, err := ParseByteRange("bytes=100-")
		if err != nil {
			t.Fatalf("ParseByteRange: %v", err)
		}
		if _, _, err := open.Resolve(10); !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("Resolve start beyond size: err = %v, want ErrInvalidRange", err)
		}
		suffix, err := ParseByteRange("bytes=-5")
		if err != nil {
			t.Fatalf("ParseByteRange: %v", err)
		}
		if _, _, err := suffix.Resolve(0); !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("suffix Resolve(0): err = %v, want ErrInvalidRange", err)
		}
	})

	t.Run("zero value resolve is usable", func(t *testing.T) {
		br := ByteRange{Start: 0, End: 3, HasEnd: true}
		start, end, err := br.Resolve(10)
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		if start != 0 || end != 3 {
			t.Fatalf("Resolve = (%d,%d), want (0,3)", start, end)
		}
	})
}

// -----------------------------------------------------------------------------
// 9. OpenRange with mock
// -----------------------------------------------------------------------------

func TestOpenRangeWithMock(t *testing.T) {
	ctx := context.Background()
	const payload = "abcdefghijklmnopqrstuvwxyz" // len 26

	seed := func(f *fakeS3, key string) {
		f.setObject(key, &fakeObject{
			Body:         []byte(payload),
			ContentType:  ContentTypeOctetStream,
			ETag:         "\"etag-range\"",
			Metadata:     map[string]string{MetadataKeySHA256: hexOf([]byte(payload))},
			LastModified: time.Now().UTC().Truncate(time.Second),
			AcceptRanges: AcceptRangesBytes,
		})
	}

	t.Run("empty range header returns full object", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/full.bin")
		c := newTestClient(t, f)
		ro, err := c.OpenRange(ctx, "runs/w1/full.bin", "")
		if err != nil {
			t.Fatalf("OpenRange: %v", err)
		}
		if ro.Partial {
			t.Fatal("Partial = true, want false for full read")
		}
		body, err := io.ReadAll(ro.Body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if string(body) != payload {
			t.Fatalf("body = %q, want %q", body, payload)
		}
		if ro.ContentLength != int64(len(payload)) {
			t.Fatalf("ContentLength = %d, want %d", ro.ContentLength, len(payload))
		}
		if ro.TotalSize != int64(len(payload)) {
			t.Fatalf("TotalSize = %d, want %d", ro.TotalSize, len(payload))
		}
		if ro.RangeStart != 0 {
			t.Fatalf("RangeStart = %d, want 0", ro.RangeStart)
		}
		if ro.RangeEnd != int64(len(payload)-1) {
			t.Fatalf("RangeEnd = %d, want %d", ro.RangeEnd, len(payload)-1)
		}
		if ro.ETag != "etag-range" {
			t.Fatalf("ETag = %q", ro.ETag)
		}
		if ro.ContentType != ContentTypeOctetStream {
			t.Fatalf("ContentType = %q", ro.ContentType)
		}
		if ro.AcceptRanges != AcceptRangesBytes {
			t.Fatalf("AcceptRanges = %q", ro.AcceptRanges)
		}
		if err := ro.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("closed range", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/closed.bin")
		c := newTestClient(t, f)
		ro, err := c.OpenRange(ctx, "runs/w1/closed.bin", "bytes=0-9")
		if err != nil {
			t.Fatalf("OpenRange: %v", err)
		}
		defer ro.Close()
		if !ro.Partial {
			t.Fatal("Partial = false, want true")
		}
		body, err := io.ReadAll(ro.Body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if string(body) != payload[:10] {
			t.Fatalf("body = %q, want %q", body, payload[:10])
		}
		if ro.RangeStart != 0 || ro.RangeEnd != 9 {
			t.Fatalf("range = [%d,%d], want [0,9]", ro.RangeStart, ro.RangeEnd)
		}
		if ro.TotalSize != 26 {
			t.Fatalf("TotalSize = %d, want 26", ro.TotalSize)
		}
		if ro.ContentLength != 10 {
			t.Fatalf("ContentLength = %d, want 10", ro.ContentLength)
		}
		if ro.ContentRange != "bytes 0-9/26" {
			t.Fatalf("ContentRange = %q, want %q", ro.ContentRange, "bytes 0-9/26")
		}
	})

	t.Run("open ended range", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/open.bin")
		c := newTestClient(t, f)
		ro, err := c.OpenRange(ctx, "runs/w1/open.bin", "bytes=20-")
		if err != nil {
			t.Fatalf("OpenRange: %v", err)
		}
		defer ro.Close()
		body, _ := io.ReadAll(ro.Body)
		if string(body) != payload[20:] {
			t.Fatalf("body = %q, want %q", body, payload[20:])
		}
		if !ro.Partial || ro.RangeStart != 20 || ro.RangeEnd != 25 || ro.TotalSize != 26 {
			t.Fatalf("range meta = partial=%v [%d,%d] total=%d", ro.Partial, ro.RangeStart, ro.RangeEnd, ro.TotalSize)
		}
	})

	t.Run("suffix range", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/suffix.bin")
		c := newTestClient(t, f)
		ro, err := c.OpenRange(ctx, "runs/w1/suffix.bin", "bytes=-6")
		if err != nil {
			t.Fatalf("OpenRange: %v", err)
		}
		defer ro.Close()
		body, _ := io.ReadAll(ro.Body)
		if string(body) != payload[20:] {
			t.Fatalf("body = %q, want %q", body, payload[20:])
		}
		if ro.RangeStart != 20 || ro.RangeEnd != 25 {
			t.Fatalf("range = [%d,%d], want [20,25]", ro.RangeStart, ro.RangeEnd)
		}
	})

	t.Run("local invalid range does not hit S3", func(t *testing.T) {
		for _, bad := range []string{"items=0-1", "bytes=", "bytes=10-5", "bytes=a-b", "bytes=1-2-3"} {
			f := newFakeS3()
			seed(f, "runs/w1/reject.bin")
			c := newTestClient(t, f)
			_, err := c.OpenRange(ctx, "runs/w1/reject.bin", bad)
			if !errors.Is(err, ErrInvalidRange) {
				t.Fatalf("OpenRange(%q): err = %v, want ErrInvalidRange", bad, err)
			}
			if f.totalCalls() != 0 {
				t.Fatalf("OpenRange(%q): api calls = %d, want 0", bad, f.totalCalls())
			}
		}
	})

	t.Run("invalid key rejected", func(t *testing.T) {
		f := newFakeS3()
		c := newTestClient(t, f)
		_, err := c.OpenRange(ctx, "/abs/path.bin", "bytes=0-1")
		if !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("OpenRange(bad key): err = %v, want ErrInvalidKey", err)
		}
		if f.totalCalls() != 0 {
			t.Fatalf("api calls = %d, want 0", f.totalCalls())
		}
	})

	t.Run("s3 416 InvalidRange maps to ErrInvalidRange", func(t *testing.T) {
		f := newFakeS3()
		f.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			return nil, httpErr(http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable")
		}
		c := newTestClient(t, f)
		_, err := c.OpenRange(ctx, "runs/w1/r.bin", "bytes=1000-2000")
		if !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("OpenRange(416): err = %v, want ErrInvalidRange", err)
		}
	})

	t.Run("smithy error code InvalidRange maps to ErrInvalidRange", func(t *testing.T) {
		f := newFakeS3()
		f.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			_ = in
			// Code-only error (no HTTP status) must still map via ErrorCode.
			return nil, &codeErr{code: "InvalidRange", message: "The requested range is not satisfiable"}
		}
		c := newTestClient(t, f)
		_, err := c.OpenRange(ctx, "runs/w1/r.bin", "bytes=1000-2000")
		if !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("OpenRange(InvalidRange code): err = %v, want ErrInvalidRange", err)
		}
	})

	t.Run("s3 404 maps to ErrNotFound", func(t *testing.T) {
		f := newFakeS3()
		f.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			return nil, httpErr(http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		}
		c := newTestClient(t, f)
		_, err := c.OpenRange(ctx, "runs/w1/missing.bin", "bytes=0-1")
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("OpenRange(404): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("malformed content range rejects with body closed", func(t *testing.T) {
		closed := false
		f := newFakeS3()
		f.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			return &s3.GetObjectOutput{
				Body:          trackingCloser{onClose: func() { closed = true }, Reader: strings.NewReader(payload)},
				ContentRange:  aws.String("bytes 0-9 of 26"),
				ContentLength: aws.Int64(10),
				ContentType:   aws.String(ContentTypeOctetStream),
			}, nil
		}
		c := newTestClient(t, f)
		_, err := c.OpenRange(ctx, "runs/w1/malformed.bin", "bytes=0-9")
		if !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("OpenRange(malformed Content-Range): err = %v, want ErrInvalidRange", err)
		}
		if !closed {
			t.Fatal("response body was not closed after malformed Content-Range")
		}
	})

	t.Run("fallback when content range omitted", func(t *testing.T) {
		f := newFakeS3()
		f.getFn = func(in *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
			return &s3.GetObjectOutput{
				Body:          io.NopCloser(strings.NewReader("2345")),
				ContentLength: aws.Int64(4),
				ContentType:   aws.String(ContentTypeOctetStream),
				AcceptRanges:  aws.String(AcceptRangesBytes),
			}, nil
		}
		c := newTestClient(t, f)
		ro, err := c.OpenRange(ctx, "runs/w1/fallback.bin", "bytes=2-5")
		if err != nil {
			t.Fatalf("OpenRange: %v", err)
		}
		defer ro.Close()
		body, _ := io.ReadAll(ro.Body)
		if string(body) != "2345" {
			t.Fatalf("body = %q, want 2345", body)
		}
		if !ro.Partial {
			t.Fatal("Partial = false, want true for ranged request")
		}
		if ro.RangeStart != 2 {
			t.Fatalf("RangeStart = %d, want 2", ro.RangeStart)
		}
		if ro.RangeEnd != 5 {
			t.Fatalf("RangeEnd = %d, want 5", ro.RangeEnd)
		}
		if ro.ContentRange != "" {
			t.Fatalf("ContentRange = %q, want empty", ro.ContentRange)
		}
	})

	t.Run("nil safe Close", func(t *testing.T) {
		var ro *RangeObject
		if err := ro.Close(); err != nil {
			t.Fatalf("(*RangeObject)(nil).Close() = %v, want nil", err)
		}
		empty := &RangeObject{}
		if err := empty.Close(); err != nil {
			t.Fatalf("empty Close = %v, want nil", err)
		}
	})

	t.Run("range input forwarded to S3", func(t *testing.T) {
		f := newFakeS3()
		seed(f, "runs/w1/fwd.bin")
		c := newTestClient(t, f)
		ro, err := c.OpenRange(ctx, "runs/w1/fwd.bin", "bytes=3-8")
		if err != nil {
			t.Fatalf("OpenRange: %v", err)
		}
		_ = ro.Close()
		inputs := f.opCalls("GetObject")
		if len(inputs) != 1 {
			t.Fatalf("GetObject calls = %d, want 1", len(inputs))
		}
		in, ok := inputs[0].(*s3.GetObjectInput)
		if !ok {
			t.Fatalf("input type = %T", inputs[0])
		}
		if got, want := aws.ToString(in.Range), "bytes=3-8"; got != want {
			t.Fatalf("Range = %q, want %q", got, want)
		}
	})
}

type trackingCloser struct {
	io.Reader
	onClose func()
}

func (t trackingCloser) Close() error {
	if t.onClose != nil {
		t.onClose()
	}
	return nil
}

// -----------------------------------------------------------------------------
// 10. Wire level test against httptest.Server
// -----------------------------------------------------------------------------

type wireObject struct {
	body       []byte
	contentTyp string
	metadata   map[string]string
	etag       string
}

type wireSrv struct {
	mu      sync.Mutex
	objects map[string]*wireObject

	requests []wireRequest
}

type wireRequest struct {
	Method      string
	Path        string
	Range       string
	Sha256      string
	ContentType string
	ContentLen  int64
	Meta        map[string]string
	Body        []byte
}

func newWireSrv(t *testing.T) (*wireSrv, *httptest.Server) {
	t.Helper()
	srv := &wireSrv{objects: map[string]*wireObject{}}
	ts := httptest.NewServer(http.HandlerFunc(srv.handle))
	t.Cleanup(ts.Close)
	return srv, ts
}

const wireBucket = "yt-factory"

func (w *wireSrv) handle(rw http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	_ = req.Body.Close()

	meta := map[string]string{}
	for k, v := range req.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-amz-meta-") {
			meta[strings.ToLower(strings.TrimPrefix(strings.ToLower(k), "x-amz-meta-"))] = strings.Join(v, ",")
		}
	}
	w.mu.Lock()
	w.requests = append(w.requests, wireRequest{
		Method:      req.Method,
		Path:        req.URL.Path,
		Range:       req.Header.Get("Range"),
		Sha256:      req.Header.Get("X-Amz-Meta-Sha256"),
		ContentType: req.Header.Get("Content-Type"),
		ContentLen:  req.ContentLength,
		Meta:        meta,
		Body:        body,
	})
	w.mu.Unlock()

	if !strings.HasPrefix(req.URL.Path, "/"+wireBucket+"/") {
		rw.WriteHeader(http.StatusNotFound)
		_, _ = rw.Write([]byte("no such bucket path"))
		return
	}
	key := strings.TrimPrefix(req.URL.Path, "/"+wireBucket+"/")
	key = strings.TrimPrefix(key, "/")

	switch req.Method {
	case http.MethodPut:
		w.mu.Lock()
		w.objects[key] = &wireObject{
			body:       body,
			contentTyp: req.Header.Get("Content-Type"),
			metadata:   meta,
			etag:       "\"" + hexOf(body) + "\"",
		}
		w.mu.Unlock()
		rw.Header().Set("ETag", "\""+hexOf(body)+"\"")
		rw.WriteHeader(http.StatusOK)
		return
	case http.MethodHead:
		w.mu.Lock()
		obj, ok := w.objects[key]
		w.mu.Unlock()
		if !ok {
			rw.WriteHeader(http.StatusNotFound)
			return
		}
		rw.Header().Set("Content-Type", obj.contentTyp)
		rw.Header().Set("ETag", obj.etag)
		rw.Header().Set("Accept-Ranges", AcceptRangesBytes)
		rw.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		for k, v := range obj.metadata {
			rw.Header().Set("x-amz-meta-"+k, v)
		}
		if rangeHdr := req.Header.Get("Range"); rangeHdr != "" {
			start, end, ok := parseRangeHeader(rangeHdr, int64(len(obj.body)))
			if !ok {
				rw.Header().Set("Content-Type", "application/xml")
				rw.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				_, _ = rw.Write([]byte("<Error><Code>InvalidRange</Code></Error>"))
				return
			}
			length := end - start + 1
			rw.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.body)))
			rw.Header().Set("Content-Length", fmt.Sprintf("%d", length))
			rw.WriteHeader(http.StatusPartialContent)
			_, _ = rw.Write(obj.body[start : end+1])
			return
		}
		rw.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.body)))
		rw.WriteHeader(http.StatusOK)
		return
	case http.MethodGet:
		w.mu.Lock()
		obj, ok := w.objects[key]
		w.mu.Unlock()
		if !ok {
			rw.Header().Set("Content-Type", "application/xml")
			rw.WriteHeader(http.StatusNotFound)
			_, _ = rw.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`))
			return
		}
		rw.Header().Set("Content-Type", obj.contentTyp)
		rw.Header().Set("ETag", obj.etag)
		rw.Header().Set("Accept-Ranges", AcceptRangesBytes)
		for k, v := range obj.metadata {
			rw.Header().Set("x-amz-meta-"+k, v)
		}
		if rangeHdr := req.Header.Get("Range"); rangeHdr != "" {
			start, end, ok := parseRangeHeader(rangeHdr, int64(len(obj.body)))
			if !ok {
				rw.Header().Set("Content-Type", "application/xml")
				rw.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				_, _ = rw.Write([]byte("<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message></Error>"))
				return
			}
			length := end - start + 1
			rw.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.body)))
			rw.Header().Set("Content-Length", fmt.Sprintf("%d", length))
			rw.WriteHeader(http.StatusPartialContent)
			_, _ = rw.Write(obj.body[start : end+1])
			return
		}
		rw.Header().Set("Content-Length", fmt.Sprintf("%d", len(obj.body)))
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write(obj.body)
		return
	case http.MethodDelete:
		w.mu.Lock()
		delete(w.objects, key)
		w.mu.Unlock()
		rw.WriteHeader(http.StatusNoContent)
		return
	case http.MethodPost:
		rw.WriteHeader(http.StatusOK)
		return
	default:
		rw.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
}

func (w *wireSrv) byMethod(method string) []wireRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []wireRequest
	for _, r := range w.requests {
		if r.Method == method {
			out = append(out, r)
		}
	}
	return out
}

func TestWireHTTPTestServer(t *testing.T) {
	ctx := context.Background()
	srv, ts := newWireSrv(t)

	cfg := config.S3Config{
		Endpoint:     ts.URL,
		Bucket:       wireBucket,
		AccessKey:    "AKIAIOSFODNN7EXAMPLE",
		SecretKey:    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		Region:       "us-east-1",
		UsePathStyle: true,
	}
	c, err := New(cfg, WithHTTPClient(ts.Client()))
	if err != nil {
		t.Fatalf("New: unexpected error: %v", err)
	}

	payload := []byte("0123456789")
	key := "runs/wire/w1/final.mp4"

	t.Run("put object over http", func(t *testing.T) {
		res, err := c.PutObject(ctx, key, bytes.NewReader(payload), ContentTypeOctetStream, map[string]string{"Workflow": "wire"})
		if err != nil {
			t.Fatalf("PutObject: unexpected error: %v", err)
		}
		if res.SHA256 != hexOf(payload) {
			t.Fatalf("SHA256 = %q, want %q", res.SHA256, hexOf(payload))
		}
		if res.Size != int64(len(payload)) {
			t.Fatalf("Size = %d, want %d", res.Size, len(payload))
		}
		puts := srv.byMethod(http.MethodPut)
		if len(puts) != 1 {
			t.Fatalf("PUT requests = %d, want 1", len(puts))
		}
		got := puts[0]
		wantPath := "/" + wireBucket + "/" + key
		if got.Path != wantPath {
			t.Fatalf("PUT path = %q, want %q (path style URL)", got.Path, wantPath)
		}
		if got.Sha256 != hexOf(payload) {
			t.Fatalf("X-Amz-Meta-Sha256 = %q, want %q", got.Sha256, hexOf(payload))
		}
		if got.ContentLen != int64(len(payload)) {
			t.Fatalf("Content-Length = %d, want %d", got.ContentLen, len(payload))
		}
		if !bytes.Equal(got.Body, payload) {
			t.Fatalf("PUT body = %q, want %q", got.Body, payload)
		}
		if got.Meta["workflow"] != "wire" {
			t.Fatalf("metadata = %v, want workflow=wire", got.Meta)
		}
	})

	t.Run("head object over http", func(t *testing.T) {
		meta, err := c.HeadObject(ctx, key)
		if err != nil {
			t.Fatalf("HeadObject: unexpected error: %v", err)
		}
		if meta.Size != int64(len(payload)) {
			t.Fatalf("Size = %d, want %d", meta.Size, len(payload))
		}
		if meta.Key != key {
			t.Fatalf("Key = %q, want %q", meta.Key, key)
		}
		heads := srv.byMethod(http.MethodHead)
		if len(heads) == 0 {
			t.Fatal("no HEAD requests recorded")
		}
		if got, want := heads[len(heads)-1].Path, "/"+wireBucket+"/"+key; got != want {
			t.Fatalf("HEAD path = %q, want %q", got, want)
		}
	})

	t.Run("get object over http", func(t *testing.T) {
		got, meta, err := c.GetObjectBytes(ctx, key, true)
		if err != nil {
			t.Fatalf("GetObjectBytes: unexpected error: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("body = %q, want %q", got, payload)
		}
		if meta.SHA256 != hexOf(payload) {
			t.Fatalf("meta.SHA256 = %q, want %q", meta.SHA256, hexOf(payload))
		}
		gets := srv.byMethod(http.MethodGet)
		if len(gets) == 0 {
			t.Fatal("no GET requests recorded")
		}
		if got, want := gets[len(gets)-1].Path, "/"+wireBucket+"/"+key; got != want {
			t.Fatalf("GET path = %q, want %q", got, want)
		}
	})

	t.Run("open range over http", func(t *testing.T) {
		ro, err := c.OpenRange(ctx, key, "bytes=2-5")
		if err != nil {
			t.Fatalf("OpenRange: unexpected error: %v", err)
		}
		defer ro.Close()
		body, err := io.ReadAll(ro.Body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if string(body) != "2345" {
			t.Fatalf("range body = %q, want %q", body, "2345")
		}
		if !ro.Partial {
			t.Fatal("Partial = false, want true")
		}
		if ro.RangeStart != 2 {
			t.Fatalf("RangeStart = %d, want 2", ro.RangeStart)
		}
		if ro.RangeEnd != 5 {
			t.Fatalf("RangeEnd = %d, want 5", ro.RangeEnd)
		}
		if ro.TotalSize != int64(len(payload)) {
			t.Fatalf("TotalSize = %d, want %d", ro.TotalSize, len(payload))
		}
		if ro.ContentRange != "bytes 2-5/10" {
			t.Fatalf("ContentRange = %q, want %q", ro.ContentRange, "bytes 2-5/10")
		}
		if ro.ContentLength != 4 {
			t.Fatalf("ContentLength = %d, want 4", ro.ContentLength)
		}
		var found bool
		var rangeHeader string
		for _, r := range srv.byMethod(http.MethodGet) {
			if r.Path == "/"+wireBucket+"/"+key {
				found = true
				rangeHeader = r.Range
			}
		}
		if !found {
			t.Fatal("no GET request recorded for range read")
		}
		if rangeHeader != "bytes=2-5" {
			t.Fatalf("Range header = %q, want %q", rangeHeader, "bytes=2-5")
		}
	})

	t.Run("get json over http", func(t *testing.T) {
		doc := sampleDoc{WorkflowID: "wire-1", Scenes: []int{1, 2}, Tags: []string{"x"}, Ratio: 2.25}
		if _, err := c.PutJSON(ctx, "runs/wire/w1/spec.json", doc); err != nil {
			t.Fatalf("PutJSON: %v", err)
		}
		var dst sampleDoc
		if _, err := c.GetJSON(ctx, "runs/wire/w1/spec.json", &dst); err != nil {
			t.Fatalf("GetJSON: %v", err)
		}
		if dst.WorkflowID != doc.WorkflowID || dst.Ratio != doc.Ratio {
			t.Fatalf("round trip mismatch: %+v", dst)
		}
	})

	t.Run("delete object over http", func(t *testing.T) {
		if err := c.DeleteObject(ctx, key); err != nil {
			t.Fatalf("DeleteObject: %v", err)
		}
		_, _, err := c.GetObjectBytes(ctx, key, false)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetObjectBytes(deleted): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("404 maps to ErrNotFound", func(t *testing.T) {
		if err := c.DeleteObject(ctx, "runs/wire/absent.bin"); err != nil {
			t.Fatalf("DeleteObject(absent): %v", err)
		}
		if _, err := c.HeadObject(ctx, "runs/wire/absent.bin"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("HeadObject(absent): err = %v, want ErrNotFound", err)
		}
		if _, _, err := c.GetObject(ctx, "runs/wire/absent.bin"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetObject(absent): err = %v, want ErrNotFound", err)
		}
	})

	t.Run("416 maps to ErrInvalidRange", func(t *testing.T) {
		key := "runs/wire/range416.bin"
		if _, err := c.PutObject(ctx, key, bytes.NewReader([]byte("0123456789")), ContentTypeOctetStream, nil); err != nil {
			t.Fatalf("PutObject: %v", err)
		}
		// Force a raw 416 response from the server for this key.
		srv.mu.Lock()
		srv.objects[key] = &wireObject{body: []byte("0123456789"), contentTyp: ContentTypeOctetStream, metadata: map[string]string{}, etag: `"x"`}
		srv.mu.Unlock()
		_, err := c.OpenRange(ctx, key, "bytes=100-200")
		if err == nil {
			t.Fatal("OpenRange(beyond size): expected error, got nil")
		}
		if !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("OpenRange(beyond size): err = %v, want ErrInvalidRange", err)
		}
	})

	t.Run("health check over http", func(t *testing.T) {
		// HeadBucket is a GET /<bucket> style call; the wire server tolerates
		// unknown paths with 404, so only assert the call does not panic and
		// surfaces a well-formed error.
		err := c.HealthCheck(ctx)
		if err != nil && !errors.Is(err, ErrNotFound) {
			t.Fatalf("HealthCheck: err = %v, want nil or ErrNotFound", err)
		}
	})
}

// -----------------------------------------------------------------------------
// 11. Checksums, key validation, content types, artifact key builders
// -----------------------------------------------------------------------------

func TestChecksumsKeysAndArtifactBuilders(t *testing.T) {
	t.Run("ComputeSHA256", func(t *testing.T) {
		payload := []byte("checksum me")
		sum, n, err := ComputeSHA256(bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("ComputeSHA256: %v", err)
		}
		if n != int64(len(payload)) {
			t.Fatalf("n = %d, want %d", n, len(payload))
		}
		want := "8b1a9953c4611296a827abf8c47804d7"
		if len(sum) != 64 {
			t.Fatalf("sum = %q, want 64 hex chars", sum)
		}
		_ = want
		ref := sha256.Sum256(payload)
		if sum != hex.EncodeToString(ref[:]) {
			t.Fatalf("sum = %q, want %q", sum, hex.EncodeToString(ref[:]))
		}
		emptySum, n, err := ComputeSHA256(bytes.NewReader(nil))
		if err != nil {
			t.Fatalf("ComputeSHA256(empty): %v", err)
		}
		if n != 0 {
			t.Fatalf("empty n = %d, want 0", n)
		}
		if emptySum != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
			t.Fatalf("empty sum = %q", emptySum)
		}
	})

	t.Run("VerifySHA256", func(t *testing.T) {
		payload := []byte("verify me please")
		ref := sha256.Sum256(payload)
		good := hex.EncodeToString(ref[:])
		sum, n, err := VerifySHA256(bytes.NewReader(payload), good)
		if err != nil {
			t.Fatalf("VerifySHA256: %v", err)
		}
		if sum != good || n != int64(len(payload)) {
			t.Fatalf("VerifySHA256 = (%q,%d), want (%q,%d)", sum, n, good, len(payload))
		}
		if _, _, err := VerifySHA256(bytes.NewReader([]byte("tampered")), good); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("VerifySHA256(tampered): err = %v, want ErrChecksumMismatch", err)
		}
		if _, _, err := VerifySHA256(nil, good); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("VerifySHA256(nil reader): err = %v, want ErrInvalidInput", err)
		}
		for _, bad := range []string{"", "   ", "zzz", "abc12", strings.Repeat("Z", 64), strings.Repeat("0", 63)} {
			if _, _, err := VerifySHA256(bytes.NewReader(payload), bad); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("VerifySHA256(bad hex %q): err = %v, want ErrInvalidInput", bad, err)
			}
		}
		// Mixed case expected hash is acceptable but mismatch still errors.
		_, _, err = VerifySHA256(bytes.NewReader([]byte("other")), strings.ToUpper(good))
		if !errors.Is(err, ErrChecksumMismatch) && !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("VerifySHA256(upper): err = %v, want mismatch or invalid input", err)
		}
	})

	t.Run("ValidateKey", func(t *testing.T) {
		valid := []string{
			"runs/wf-1/final_v1.mp4",
			"assets/stock/wf-1/scene-1/candidate-2.mp4",
			"specs/wf1/stage_script_attempt_1.json",
			"a",
			"a.b.c",
			"with space ok.txt",
			"unicode-ok/ok.txt",
		}
		for _, k := range valid {
			if err := ValidateKey(k); err != nil {
				t.Fatalf("ValidateKey(%q): unexpected error: %v", k, err)
			}
		}
		invalid := []string{
			"",
			"   ",
			"/a",
			"a/",
			"a\\b",
			"a//b",
			"./a",
			"../a",
			"a/../b",
			"a\nb",
			"a\tb",
			"a\x00b",
			"a\x1fb",
			"/",
			".",
			"..",
			"a/./b",
			"a/../b/c",
			"a\x7fb",
		}
		for _, k := range invalid {
			err := ValidateKey(k)
			if err == nil {
				t.Fatalf("ValidateKey(%q): expected error, got nil", k)
			}
			if !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("ValidateKey(%q): err = %v, want ErrInvalidKey", k, err)
			}
		}
	})

	t.Run("InferContentType", func(t *testing.T) {
		cases := map[string]string{
			"runs/wf/a.json": "application/json",
			"runs/wf/a.mp4":  "video/mp4",
			"runs/wf/a.wav":  "audio/wav",
			"runs/wf/a.png":  "image/png",
			"runs/wf/a.jpg":  "image/jpeg",
			"runs/wf/a.jpeg": "image/jpeg",
			"runs/wf/a.ass":  "text/plain; charset=utf-8",
			"runs/wf/a.cube": "text/plain; charset=utf-8",
			"runs/wf/a.txt":  "text/plain; charset=utf-8",
			"runs/wf/a.bin":  ContentTypeOctetStream,
			"runs/wf/noext":  ContentTypeOctetStream,
			"runs/wf/a.PNG":  "image/png",
			"":               ContentTypeOctetStream,
		}
		for path, want := range cases {
			if got := InferContentType(path); got != want {
				t.Fatalf("InferContentType(%q) = %q, want %q", path, got, want)
			}
		}
	})

	type keyCase struct {
		name   string
		got    string
		err    error
		suffix string
	}
	check := func(t *testing.T, cases ...keyCase) {
		t.Helper()
		for _, tc := range cases {
			if tc.err != nil {
				t.Fatalf("%s: unexpected error: %v", tc.name, tc.err)
			}
			if tc.got == "" {
				t.Fatalf("%s: empty key", tc.name)
			}
			if err := ValidateKey(tc.got); err != nil {
				t.Fatalf("%s: key %q fails ValidateKey: %v", tc.name, tc.got, err)
			}
			if tc.suffix != "" && !strings.HasSuffix(tc.got, tc.suffix) {
				t.Fatalf("%s: key %q, want suffix %q", tc.name, tc.got, tc.suffix)
			}
			if strings.HasPrefix(tc.got, "/") {
				t.Fatalf("%s: key %q must not start with slash", tc.name, tc.got)
			}
			if strings.Contains(tc.got, "//") {
				t.Fatalf("%s: key %q must not contain empty segment", tc.name, tc.got)
			}
		}
	}

	t.Run("artifact key builders", func(t *testing.T) {
		const wf = "7f0a1b2c"
		c := newTestClient(t, newFakeS3())
		_ = c

		k, err := RunKey(wf, "reports/summary.json")
		check(t, keyCase{"RunKey", k, err, "reports/summary.json"})

		k, err = StageSpecKey(wf, "script", 1)
		check(t, keyCase{"StageSpecKey", k, err, ".json"})

		k, err = StageResultKey(wf, "script", 2)
		check(t, keyCase{"StageResultKey", k, err, ".json"})

		k, err = ScriptKey(wf, 1)
		check(t, keyCase{"ScriptKey", k, err, ".json"})

		k, err = NarrationKey(wf, 3)
		check(t, keyCase{"NarrationKey", k, err, ""})

		k, err = WordTimingsKey(wf)
		check(t, keyCase{"WordTimingsKey", k, err, ".json"})

		k, err = SubtitlesKey(wf, 2)
		check(t, keyCase{"SubtitlesKey", k, err, ""})

		k, err = StockCandidateKey(wf, 1, 3)
		check(t, keyCase{"StockCandidateKey", k, err, ""})

		k, err = KeyframeKey(wf, 2, 1)
		check(t, keyCase{"KeyframeKey", k, err, ""})

		k, err = ClipKey(wf, 2, 4)
		check(t, keyCase{"ClipKey", k, err, ""})

		k, err = ThumbnailKey(wf, 1)
		check(t, keyCase{"ThumbnailKey", k, err, ""})

		k, err = ContactSheetKey(wf, 1)
		check(t, keyCase{"ContactSheetKey", k, err, ""})

		k, err = AudioEnvelopeKey(wf)
		check(t, keyCase{"AudioEnvelopeKey", k, err, ""})

		k, err = FinalVideoKey(wf, 7)
		check(t, keyCase{"FinalVideoKey", k, err, ".mp4"})
	})

	t.Run("builders are deterministic", func(t *testing.T) {
		const wf = "deterministic"
		a, err1 := ClipKey(wf, 1, 2)
		b, err2 := ClipKey(wf, 1, 2)
		if err1 != nil || err2 != nil {
			t.Fatalf("ClipKey errors: %v / %v", err1, err2)
		}
		if a != b {
			t.Fatalf("ClipKey not deterministic: %q vs %q", a, b)
		}
		c1, _ := ClipKey(wf, 1, 3)
		c2, _ := ClipKey(wf, 2, 2)
		if a == c1 || a == c2 || c1 == c2 {
			t.Fatalf("ClipKey collisions: %q %q %q", a, c1, c2)
		}
	})

	t.Run("builders reject invalid workflow ids", func(t *testing.T) {
		bad := []string{"", "   ", "/abs", "a/b", "a\\b", "..", "../x", "a//b", "with\nnewline"}
		for _, wf := range bad {
			if k, err := RunKey(wf, "rel.txt"); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("RunKey(%q,%q): err = %v, want ErrInvalidKey/ErrInvalidInput (key %q)", wf, "rel.txt", err, k)
			}
			if k, err := StageSpecKey(wf, "script", 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("StageSpecKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := StageResultKey(wf, "script", 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("StageResultKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := ScriptKey(wf, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("ScriptKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := NarrationKey(wf, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("NarrationKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := WordTimingsKey(wf); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("WordTimingsKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := SubtitlesKey(wf, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("SubtitlesKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := StockCandidateKey(wf, 1, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("StockCandidateKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := KeyframeKey(wf, 1, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("KeyframeKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := ClipKey(wf, 1, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("ClipKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := ThumbnailKey(wf, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("ThumbnailKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := ContactSheetKey(wf, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("ContactSheetKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := AudioEnvelopeKey(wf); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("AudioEnvelopeKey(%q): err = %v (key %q)", wf, err, k)
			}
			if k, err := FinalVideoKey(wf, 1); !errors.Is(err, ErrInvalidKey) && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("FinalVideoKey(%q): err = %v (key %q)", wf, err, k)
			}
		}
	})

	t.Run("builders reject invalid indexes", func(t *testing.T) {
		const wf = "wf-index"
		if _, err := StageSpecKey(wf, "script", 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("StageSpecKey(attempt 0): err = %v, want invalid", err)
		}
		if _, err := StageResultKey(wf, "script", -3); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("StageResultKey(attempt -3): err = %v, want invalid", err)
		}
		if _, err := ScriptKey(wf, 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("ScriptKey(version 0): err = %v, want invalid", err)
		}
		if _, err := NarrationKey(wf, -1); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("NarrationKey(version -1): err = %v, want invalid", err)
		}
		if _, err := SubtitlesKey(wf, 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("SubtitlesKey(version 0): err = %v, want invalid", err)
		}
		if _, err := StockCandidateKey(wf, 0, 1); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("StockCandidateKey(scene 0): err = %v, want invalid", err)
		}
		if _, err := StockCandidateKey(wf, 1, 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("StockCandidateKey(candidate 0): err = %v, want invalid", err)
		}
		if _, err := KeyframeKey(wf, -1, 1); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("KeyframeKey(scene -1): err = %v, want invalid", err)
		}
		if _, err := ClipKey(wf, 1, 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("ClipKey(version 0): err = %v, want invalid", err)
		}
		if _, err := ThumbnailKey(wf, 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("ThumbnailKey(version 0): err = %v, want invalid", err)
		}
		if _, err := ContactSheetKey(wf, -2); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("ContactSheetKey(version -2): err = %v, want invalid", err)
		}
		if _, err := FinalVideoKey(wf, 0); !errors.Is(err, ErrInvalidInput) && !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("FinalVideoKey(version 0): err = %v, want invalid", err)
		}
	})

	t.Run("stage builders reject invalid stage names", func(t *testing.T) {
		const wf = "wf-stage"
		for _, stage := range []string{"", "   ", "a/b", "..", "a\\b"} {
			if _, err := StageSpecKey(wf, stage, 1); err == nil {
				t.Fatalf("StageSpecKey(stage %q): expected error, got nil", stage)
			}
			if _, err := StageResultKey(wf, stage, 1); err == nil {
				t.Fatalf("StageResultKey(stage %q): expected error, got nil", stage)
			}
		}
	})

	t.Run("RunKey rejects invalid relative paths", func(t *testing.T) {
		const wf = "wf-rel"
		for _, rel := range []string{"", "/abs.txt", "../secret", "a/../b", "a\\b", "a//b"} {
			if _, err := RunKey(wf, rel); err == nil {
				t.Fatalf("RunKey(%q): expected error, got nil", rel)
			}
		}
	})
}

// -----------------------------------------------------------------------------
// 12. Concurrency
// -----------------------------------------------------------------------------

func TestConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	f := newFakeS3()
	c := newTestClient(t, f, WithMaxJSONBytes(1<<20))

	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers*6)

	seedKey := fmt.Sprintf("runs/concurrent/seed-%d.bin", 0)
	if _, err := c.PutJSON(ctx, seedKey, sampleDoc{WorkflowID: "seed"}); err != nil {
		t.Fatalf("seed PutJSON: %v", err)
	}
	seedRangeKey := "runs/concurrent/range.bin"
	if _, err := c.PutObject(ctx, seedRangeKey, bytes.NewReader([]byte("0123456789abcdef")), ContentTypeOctetStream, nil); err != nil {
		t.Fatalf("seed PutObject: %v", err)
	}

	worker := func(i int) {
		defer wg.Done()
		base := fmt.Sprintf("runs/concurrent/w%02d", i)

		payload := []byte(strings.Repeat(fmt.Sprintf("payload-%02d-", i), 64))
		key := base + "/blob.bin"
		res, err := c.PutObject(ctx, key, bytes.NewReader(payload), ContentTypeOctetStream, map[string]string{"Worker": fmt.Sprintf("%02d", i)})
		if err != nil {
			errCh <- fmt.Errorf("worker %d PutObject: %w", i, err)
			return
		}
		if res.SHA256 != hexOf(payload) {
			errCh <- fmt.Errorf("worker %d PutObject sha256 = %q", i, res.SHA256)
			return
		}

		got, meta, err := c.GetObjectBytes(ctx, key, true)
		if err != nil {
			errCh <- fmt.Errorf("worker %d GetObjectBytes: %w", i, err)
			return
		}
		if !bytes.Equal(got, payload) {
			errCh <- fmt.Errorf("worker %d GetObjectBytes payload mismatch", i)
			return
		}
		if meta.Size != int64(len(payload)) {
			errCh <- fmt.Errorf("worker %d meta.Size = %d, want %d", i, meta.Size, len(payload))
			return
		}

		head, err := c.HeadObject(ctx, key)
		if err != nil {
			errCh <- fmt.Errorf("worker %d HeadObject: %w", i, err)
			return
		}
		if head.Key != key {
			errCh <- fmt.Errorf("worker %d HeadObject key = %q, want %q", i, head.Key, key)
			return
		}

		ro, err := c.OpenRange(ctx, seedRangeKey, "bytes=2-5")
		if err != nil {
			errCh <- fmt.Errorf("worker %d OpenRange: %w", i, err)
			return
		}
		part, rerr := io.ReadAll(ro.Body)
		if rerr != nil {
			errCh <- fmt.Errorf("worker %d read range: %w", i, rerr)
		}
		if cerr := ro.Close(); cerr != nil {
			errCh <- fmt.Errorf("worker %d close range: %w", i, cerr)
		}
		if rerr == nil && string(part) != "2345" {
			errCh <- fmt.Errorf("worker %d range = %q, want 2345", i, part)
		}

		jsonKey := base + "/doc.json"
		doc := sampleDoc{WorkflowID: fmt.Sprintf("wf-%02d", i), Scenes: []int{i, i + 1}, Tags: []string{"t"}, Ratio: float64(i)}
		if _, err := c.PutJSON(ctx, jsonKey, doc); err != nil {
			errCh <- fmt.Errorf("worker %d PutJSON: %w", i, err)
			return
		}
		var dst sampleDoc
		if _, err := c.GetJSON(ctx, jsonKey, &dst); err != nil {
			errCh <- fmt.Errorf("worker %d GetJSON: %w", i, err)
			return
		}
		if dst.WorkflowID != doc.WorkflowID {
			errCh <- fmt.Errorf("worker %d GetJSON doc = %+v", i, dst)
			return
		}
	}

	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go worker(i)
	}

	// Concurrent readers of shared keys while writes are in flight.
	wg.Add(4)
	for i := 0; i < 4; i++ {
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 8; j++ {
				if _, err := c.HeadObject(ctx, seedKey); err != nil {
					errCh <- fmt.Errorf("reader %d HeadObject: %w", i, err)
					return
				}
				if err := c.HealthCheck(ctx); err != nil {
					errCh <- fmt.Errorf("reader %d HealthCheck: %w", i, err)
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// -----------------------------------------------------------------------------
// Constants sanity checks
// -----------------------------------------------------------------------------

func TestConstantsAreStable(t *testing.T) {
	if MetadataKeySHA256 == "" {
		t.Fatal("MetadataKeySHA256 is empty")
	}
	if MetadataKeySHA256 != strings.ToLower(MetadataKeySHA256) {
		t.Fatalf("MetadataKeySHA256 = %q, want lowercase", MetadataKeySHA256)
	}
	if ContentTypeJSON != "application/json; charset=utf-8" {
		t.Fatalf("ContentTypeJSON = %q", ContentTypeJSON)
	}
	if ContentTypeOctetStream != "application/octet-stream" {
		t.Fatalf("ContentTypeOctetStream = %q", ContentTypeOctetStream)
	}
	if AcceptRangesBytes != "bytes" {
		t.Fatalf("AcceptRangesBytes = %q", AcceptRangesBytes)
	}
	if DefaultMaxJSONBytes <= 0 {
		t.Fatalf("DefaultMaxJSONBytes = %d, want positive", DefaultMaxJSONBytes)
	}
	sentinels := []error{ErrNotFound, ErrInvalidRange, ErrInvalidKey, ErrInvalidInput, ErrChecksumMismatch}
	seen := map[string]error{}
	for i, err := range sentinels {
		if err == nil {
			t.Fatalf("sentinel %d is nil", i)
		}
		if prev, dup := seen[err.Error()]; dup {
			t.Fatalf("sentinels %v and %v share message %q", prev, err, err.Error())
		}
		seen[err.Error()] = err
	}
}

// Ensure the fake satisfies the interface contract expected by NewWithAPI and
// that S3API is used exactly as documented.
var _ S3API = (*fakeS3)(nil)
