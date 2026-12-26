// Command retention-clean purges SeaweedFS S3 artifact prefixes belonging to
// terminal non-published workflow runs older than the configured retention TTL.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/retention"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

const (
	// shutdownGrace bounds a single retention cleanup pass on shutdown or timeout.
	shutdownGrace = 10 * time.Minute

	// Environment variable names consumed by retention-clean.
	envRetentionTTLDays       = "RETENTION_TTL_DAYS"
	envRetentionDryRun        = "RETENTION_DRY_RUN"
	envRetentionLimitPerState = "RETENTION_LIMIT_PER_STATE"
	envDatabaseURL            = "DATABASE_URL"
	envS3Endpoint             = "S3_ENDPOINT"
	envS3Bucket               = "S3_BUCKET"
	envS3AccessKey            = "S3_ACCESS_KEY"
	envS3SecretKey            = "S3_SECRET_KEY"
	envS3Region               = "S3_REGION"
	envS3UsePathStyle         = "S3_USE_PATH_STYLE"

	// Default configuration values matching internal/config conventions.
	defaultRetentionTTLDays       = 14
	defaultRetentionDryRun        = false
	defaultRetentionLimitPerState = 500
	defaultS3Endpoint             = "http://seaweedfs-s3.seaweedfs.svc.cluster.local:8333"
	defaultS3Bucket               = "youtube-factory"
	defaultS3Region               = "us-east-1"
	defaultS3UsePathStyle         = true

	// Transport timeouts matching internal/s3store defaults.
	dialTimeout           = 10 * time.Second
	tlsHandshakeTimeout   = 10 * time.Second
	responseHeaderTimeout = 30 * time.Second
	idleConnTimeout       = 90 * time.Second
)

// eligibleRunStates is the deterministic terminal non-published state set
// queried by dbRunLister. Published and active states are never queried.
//
// Pre-conditions: read-only package slice.
// Post-conditions: every entry matches retention.IsEligibleState.
var eligibleRunStates = []db.RunState{
	retention.RunStateExpired,
	db.RunStateExpiredUnreviewed,
	db.RunStateRejected,
	db.RunStateFailed,
}

// cliConfig holds the validated runtime settings required by retention-clean
// without requiring unrelated LLM, Temporal, Telegram, or channel secrets.
//
// Pre-conditions: construct via loadConfig so all invariants are enforced.
// Post-conditions: TTLDays >= 1, LimitPerState >= 1, Database.DSN is a valid
// postgres(ql) URL, and S3 carries a valid endpoint, bucket, region, and
// non-empty credentials. Credentials carry json:"-" tags.
type cliConfig struct {
	Database      config.DatabaseConfig
	S3            config.S3Config
	TTLDays       int
	DryRun        bool
	LimitPerState int
}

// RetentionTTL converts TTLDays into a time.Duration.
//
// Pre-conditions: c.TTLDays >= 1.
// Post-conditions: returns c.TTLDays * 24h.
func (c cliConfig) RetentionTTL() time.Duration {
	return time.Duration(c.TTLDays) * 24 * time.Hour
}

// runStateLister is the consumer-defined database surface used to enumerate
// terminal workflow runs by state.
//
// Pre-conditions: implementations must honor ctx cancellation and return rows
// deterministically.
// Post-conditions: returns an error rather than panicking on storage failures.
type runStateLister interface {
	ListRunsByState(ctx context.Context, state db.RunState, limit int) ([]db.Run, error)
}

// s3ObjectLister is the consumer-defined slice of the AWS S3 client used to
// enumerate objects beneath a run prefix.
//
// Pre-conditions: implemented natively by *s3.Client.
// Post-conditions: implementations honor ctx cancellation and never mutate
// object storage.
type s3ObjectLister interface {
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

// s3ObjectDeleter is the consumer-defined surface for deleting individual
// objects from storage.
//
// Pre-conditions: implemented natively by *s3store.Client.
// Post-conditions: deleting an already-absent object returns nil.
type s3ObjectDeleter interface {
	DeleteObject(ctx context.Context, key string) error
}

var (
	_ runStateLister          = (*db.Store)(nil)
	_ s3ObjectLister          = (*s3.Client)(nil)
	_ s3ObjectDeleter         = (*s3store.Client)(nil)
	_ retention.RunLister     = (*dbRunLister)(nil)
	_ retention.PrefixDeleter = (*s3PrefixDeleter)(nil)
)

// dbRunLister adapts db.Store.ListRunsByState to retention.RunLister across
// the four terminal non-published run states.
//
// Pre-conditions: store must be non-nil and limitPerState must be >= 1.
// Post-conditions: ListRuns returns deduplicated RunRecord entries converted
// via retention.RunRecordFromDB.
type dbRunLister struct {
	store         runStateLister
	limitPerState int
}

// ListRuns queries EXPIRED, EXPIRED_UNREVIEWED, REJECTED, and FAILED runs in
// deterministic order and converts them to retention.RunRecord values.
//
// Pre-conditions: ctx must be non-nil; l.store must be non-nil and
// l.limitPerState >= 1.
// Post-conditions: returns a deduplicated slice of RunRecord values, or a
// wrapped error if any state query fails or ctx is canceled.
func (l *dbRunLister) ListRuns(ctx context.Context) ([]retention.RunRecord, error) {
	if ctx == nil {
		return nil, errors.New("retention-clean: nil context")
	}
	if l == nil || l.store == nil {
		return nil, errors.New("retention-clean: nil database store")
	}
	if l.limitPerState < 1 {
		return nil, fmt.Errorf("retention-clean: limit per state must be >= 1, got %d", l.limitPerState)
	}

	seen := make(map[string]struct{})
	out := make([]retention.RunRecord, 0)

	for _, state := range eligibleRunStates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows, err := l.store.ListRunsByState(ctx, state, l.limitPerState)
		if err != nil {
			return nil, fmt.Errorf("retention-clean: list runs for state %q: %w", state, err)
		}
		for _, row := range rows {
			if row.WorkflowID != "" {
				if _, dup := seen[row.WorkflowID]; dup {
					continue
				}
				seen[row.WorkflowID] = struct{}{}
			}
			out = append(out, retention.RunRecordFromDB(row))
		}
	}

	return out, nil
}

// listedObject pairs an S3 key with its non-negative byte size.
//
// Pre-conditions: produced exclusively by s3PrefixDeleter.listPrefixObjects.
// Post-conditions: key is non-empty and guaranteed to start with the validated
// run prefix; size >= 0.
type listedObject struct {
	key  string
	size int64
}

// s3PrefixDeleter adapts S3 ListObjectsV2 pagination and s3store.Client
// DeleteObject to retention.PrefixDeleter.
//
// Pre-conditions: bucket must be non-empty; lister and deleter must be non-nil.
// Post-conditions: refuses any prefix outside "runs/<workflow_id>/"; StatPrefix
// never invokes DeleteObject; DeletePrefix deletes every key under prefix and
// reports exact deleted counts even on partial failure.
type s3PrefixDeleter struct {
	bucket  string
	lister  s3ObjectLister
	deleter s3ObjectDeleter
}

// StatPrefix counts objects and total bytes beneath prefix without mutating
// object storage.
//
// Pre-conditions: ctx must be non-nil; prefix must be a safe "runs/<id>/"
// prefix.
// Post-conditions: returns total (Objects, Bytes) beneath prefix; never calls
// DeleteObject.
func (d *s3PrefixDeleter) StatPrefix(ctx context.Context, prefix string) (retention.PrefixStats, error) {
	objects, err := d.listPrefixObjects(ctx, prefix)
	var stats retention.PrefixStats
	for _, obj := range objects {
		stats.Objects++
		stats.Bytes += obj.size
	}
	return stats, err
}

// DeletePrefix lists and deletes every object beneath prefix, returning the
// exact count and byte volume successfully deleted.
//
// Pre-conditions: ctx must be non-nil; prefix must be a safe "runs/<id>/"
// prefix.
// Post-conditions: attempts deletion of each listed key under prefix; on
// per-object delete errors, continues remaining keys, accumulates only
// succeeded deletions in PrefixStats, and returns a joined error.
func (d *s3PrefixDeleter) DeletePrefix(ctx context.Context, prefix string) (retention.PrefixStats, error) {
	objects, err := d.listPrefixObjects(ctx, prefix)
	if err != nil {
		return retention.PrefixStats{}, err
	}

	var (
		stats retention.PrefixStats
		errs  []error
	)
	for _, obj := range objects {
		if ctxErr := ctx.Err(); ctxErr != nil {
			errs = append(errs, ctxErr)
			return stats, errors.Join(errs...)
		}
		if delErr := d.deleter.DeleteObject(ctx, obj.key); delErr != nil {
			errs = append(errs, fmt.Errorf("delete key %q: %w", obj.key, delErr))
			continue
		}
		stats.Objects++
		stats.Bytes += obj.size
	}

	if len(errs) > 0 {
		return stats, errors.Join(errs...)
	}
	return stats, nil
}

// listPrefixObjects paginates ListObjectsV2 under a validated run prefix.
//
// Pre-conditions: d.bucket != "", d.lister != nil, ctx != nil, and prefix
// satisfies validateRunPrefix.
// Post-conditions: returns all objects matching prefix across pages; refuses
// any out-of-prefix key returned by a misbehaving gateway and guards against
// non-advancing continuation tokens.
func (d *s3PrefixDeleter) listPrefixObjects(ctx context.Context, prefix string) ([]listedObject, error) {
	if ctx == nil {
		return nil, errors.New("retention-clean: nil context")
	}
	if d == nil || d.lister == nil || d.deleter == nil || strings.TrimSpace(d.bucket) == "" {
		return nil, errors.New("retention-clean: uninitialized s3 prefix deleter")
	}
	if err := validateRunPrefix(prefix); err != nil {
		return nil, err
	}

	var (
		objects   []listedObject
		token     *string
		seenToken = make(map[string]struct{})
	)
	for {
		if err := ctx.Err(); err != nil {
			return objects, err
		}

		out, err := d.lister.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(d.bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: token,
		})
		if err != nil {
			return objects, fmt.Errorf("list objects for prefix %q: %w", prefix, err)
		}
		if out == nil {
			break
		}

		for _, item := range out.Contents {
			key := aws.ToString(item.Key)
			if key == "" {
				continue
			}
			if !strings.HasPrefix(key, prefix) {
				return objects, fmt.Errorf("%w: gateway returned out-of-prefix key %q for %q", retention.ErrInvalidPrefix, key, prefix)
			}
			size := aws.ToInt64(item.Size)
			if size < 0 {
				size = 0
			}
			objects = append(objects, listedObject{key: key, size: size})
		}

		if !aws.ToBool(out.IsTruncated) {
			break
		}
		next := strings.TrimSpace(aws.ToString(out.NextContinuationToken))
		if next == "" {
			return objects, fmt.Errorf("list objects for prefix %q: truncated response missing continuation token", prefix)
		}
		if _, repeated := seenToken[next]; repeated {
			return objects, fmt.Errorf("list objects for prefix %q: non-advancing continuation token", prefix)
		}
		seenToken[next] = struct{}{}
		token = aws.String(next)
	}

	return objects, nil
}

// validateRunPrefix enforces defense-in-depth prefix scoping beneath
// "runs/<workflow_id>/" before any S3 list or delete call is issued.
//
// Pre-conditions: prefix is the candidate S3 key prefix.
// Post-conditions: returns nil only when prefix is slash-terminated, begins
// with "runs/", contains at least two non-empty segments, and contains no
// control characters, backslashes, or dot traversal segments; otherwise returns
// an error wrapping retention.ErrInvalidPrefix.
func validateRunPrefix(prefix string) error {
	if prefix == "" || !strings.HasPrefix(prefix, "runs/") || !strings.HasSuffix(prefix, "/") {
		return fmt.Errorf("%w: prefix %q must match runs/<workflow_id>/", retention.ErrInvalidPrefix, prefix)
	}
	if strings.ContainsRune(prefix, '\\') {
		return fmt.Errorf("%w: prefix %q contains backslash", retention.ErrInvalidPrefix, prefix)
	}
	for _, r := range prefix {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: prefix %q contains control character", retention.ErrInvalidPrefix, prefix)
		}
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) < 2 {
		return fmt.Errorf("%w: prefix %q missing workflow id segment", retention.ErrInvalidPrefix, prefix)
	}
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: prefix %q contains invalid segment", retention.ErrInvalidPrefix, prefix)
		}
	}
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runCtx, cancel := context.WithTimeout(ctx, shutdownGrace)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(runCtx, logger); err != nil {
		logger.Error("retention-clean failed", slog.String("error", sanitizeError(err)))
		os.Exit(1)
	}
}

// loadConfig reads and validates retention, database, and S3 settings from
// lookup without requiring unrelated service secrets.
//
// Pre-conditions: lookup must not be nil.
// Post-conditions: returns a validated cliConfig on success, or an aggregated
// error naming offending environment variables without ever echoing secrets.
func loadConfig(lookup func(string) (string, bool)) (cliConfig, error) {
	if lookup == nil {
		return cliConfig{}, errors.New("retention-clean: nil env lookup")
	}

	var errs []error

	ttlDays, err := lookupInt(lookup, envRetentionTTLDays, defaultRetentionTTLDays)
	if err != nil {
		errs = append(errs, err)
	} else if ttlDays < 1 {
		errs = append(errs, fmt.Errorf("retention-clean: %s must be >= 1, got %d", envRetentionTTLDays, ttlDays))
	}

	dryRun, err := lookupBool(lookup, envRetentionDryRun, defaultRetentionDryRun)
	if err != nil {
		errs = append(errs, err)
	}

	limitPerState, err := lookupInt(lookup, envRetentionLimitPerState, defaultRetentionLimitPerState)
	if err != nil {
		errs = append(errs, err)
	} else if limitPerState < 1 {
		errs = append(errs, fmt.Errorf("retention-clean: %s must be >= 1, got %d", envRetentionLimitPerState, limitPerState))
	}

	usePathStyle, err := lookupBool(lookup, envS3UsePathStyle, defaultS3UsePathStyle)
	if err != nil {
		errs = append(errs, err)
	}

	dsn := lookupString(lookup, envDatabaseURL, "")
	if err := validateDatabaseDSN(dsn); err != nil {
		errs = append(errs, err)
	}

	s3Cfg := config.S3Config{
		Endpoint:     strings.TrimSpace(lookupString(lookup, envS3Endpoint, defaultS3Endpoint)),
		Bucket:       strings.TrimSpace(lookupString(lookup, envS3Bucket, defaultS3Bucket)),
		AccessKey:    lookupString(lookup, envS3AccessKey, ""),
		SecretKey:    lookupString(lookup, envS3SecretKey, ""),
		Region:       strings.TrimSpace(lookupString(lookup, envS3Region, defaultS3Region)),
		UsePathStyle: usePathStyle,
	}
	if err := validateS3Config(s3Cfg); err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return cliConfig{}, errors.Join(errs...)
	}

	return cliConfig{
		Database:      config.DatabaseConfig{DSN: dsn},
		S3:            s3Cfg,
		TTLDays:       ttlDays,
		DryRun:        dryRun,
		LimitPerState: limitPerState,
	}, nil
}

// run wires the real database and SeaweedFS S3 dependencies and executes one
// retention pass.
//
// Pre-conditions: ctx and logger must be non-nil.
// Post-conditions: closes the database pool before returning; emits a
// structured JSON summary whenever Clean runs; returns nil only when the pass
// completes with zero errors.
func run(ctx context.Context, logger *slog.Logger) error {
	if ctx == nil {
		return errors.New("retention-clean: nil context")
	}
	if logger == nil {
		return errors.New("retention-clean: nil logger")
	}

	cfg, err := loadConfig(os.LookupEnv)
	if err != nil {
		return err
	}

	store, err := openDBStore(ctx, cfg.Database.DSN)
	if err != nil {
		return err
	}
	defer store.Close()

	rawS3, s3Client, err := newS3Clients(cfg.S3)
	if err != nil {
		return err
	}

	lister := &dbRunLister{
		store:         store,
		limitPerState: cfg.LimitPerState,
	}
	deleter := &s3PrefixDeleter{
		bucket:  s3Client.Bucket(),
		lister:  rawS3,
		deleter: s3Client,
	}

	_, err = executeClean(ctx, cfg, lister, deleter, time.Now, logger)
	return err
}

// executeClean constructs retention.Cleaner, executes a single retention pass,
// and emits the structured JSON summary.
//
// Pre-conditions: ctx, lister, deleter, and logger must be non-nil;
// cfg.TTLDays >= 1.
// Post-conditions: logs runs_inspected, runs_eligible, objects_eligible,
// bytes_eligible, objects_deleted, bytes_reclaimed, dry_run, and error_count
// even on partial errors, then returns the summary and any error from Clean.
func executeClean(
	ctx context.Context,
	cfg cliConfig,
	lister retention.RunLister,
	deleter retention.PrefixDeleter,
	clock func() time.Time,
	logger *slog.Logger,
) (retention.CleanSummary, error) {
	if ctx == nil {
		return retention.CleanSummary{}, errors.New("retention-clean: nil context")
	}
	if logger == nil {
		return retention.CleanSummary{}, errors.New("retention-clean: nil logger")
	}

	cleaner, err := retention.NewCleaner(retention.Config{
		Lister:       lister,
		Deleter:      deleter,
		RetentionTTL: cfg.RetentionTTL(),
		DryRun:       cfg.DryRun,
		Clock:        clock,
	})
	if err != nil {
		return retention.CleanSummary{}, fmt.Errorf("retention-clean: build cleaner: %w", err)
	}

	summary, cleanErr := cleaner.Clean(ctx)

	logger.InfoContext(ctx, "retention-clean summary",
		slog.Int("runs_inspected", summary.RunsInspected),
		slog.Int("runs_eligible", summary.RunsEligible),
		slog.Int64("objects_eligible", summary.ObjectsEligible),
		slog.Int64("bytes_eligible", summary.BytesEligible),
		slog.Int64("objects_deleted", summary.ObjectsDeleted),
		slog.Int64("bytes_reclaimed", summary.BytesReclaimed),
		slog.Bool("dry_run", summary.DryRun),
		slog.Int("error_count", len(summary.Errors)),
	)

	if cleanErr != nil {
		return summary, fmt.Errorf("retention-clean: clean pass: %w", cleanErr)
	}
	return summary, nil
}

// openDBStore opens a PostgreSQL pool from dsn and wraps it in a *db.Store
// without requiring OAUTH_TOKEN_ENCRYPTION_KEY because retention-clean only
// reads workflow run metadata.
//
// Pre-conditions: ctx must be non-nil and dsn must be a valid PostgreSQL URL.
// Post-conditions: returns a pinged *db.Store whose Close releases the pool,
// or an error that never echoes DSN credentials.
func openDBStore(ctx context.Context, dsn string) (*db.Store, error) {
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("retention-clean: invalid %s", envDatabaseURL)
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("retention-clean: connect database: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("retention-clean: ping database: %w", err)
	}

	// TokenCipher is required by db.NewWithPool but never invoked by ListRunsByState.
	cipher, err := db.NewTokenCipher(make([]byte, db.AES256KeyLength))
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("retention-clean: initialize store cipher: %w", err)
	}
	store, err := db.NewWithPool(pool, cipher)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("retention-clean: initialize db store: %w", err)
	}
	return store, nil
}

// newS3Clients builds the SeaweedFS-compatible raw *s3.Client (for
// ListObjectsV2 pagination) and the wrapped *s3store.Client (for validated,
// idempotent DeleteObject calls).
//
// Pre-conditions: cfg has passed validateS3Config.
// Post-conditions: returns non-nil clients sharing static credentials and
// SeaweedFS-compatible checksum settings without touching ~/.aws or IMDS.
func newS3Clients(cfg config.S3Config) (*s3.Client, *s3store.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext
	transport.TLSHandshakeTimeout = tlsHandshakeTimeout
	transport.ResponseHeaderTimeout = responseHeaderTimeout
	transport.IdleConnTimeout = idleConnTimeout

	awsCfg := aws.Config{
		Region:      cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
		HTTPClient:  &http.Client{Transport: transport},
	}
	raw := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = cfg.UsePathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})

	storeClient, err := s3store.NewWithAPI(cfg.Bucket, raw)
	if err != nil {
		return nil, nil, fmt.Errorf("retention-clean: build s3 store client: %w", err)
	}
	return raw, storeClient, nil
}

// validateDatabaseDSN validates DATABASE_URL shape without echoing its value.
//
// Pre-conditions: none.
// Post-conditions: returns nil only for postgres/postgresql URLs with a
// non-empty host.
func validateDatabaseDSN(dsn string) error {
	if strings.TrimSpace(dsn) == "" {
		return fmt.Errorf("retention-clean: %s is required", envDatabaseURL)
	}
	parsed, err := url.Parse(dsn)
	if err != nil {
		return fmt.Errorf("retention-clean: %s is not a valid URL", envDatabaseURL)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "postgres" && scheme != "postgresql" {
		return fmt.Errorf("retention-clean: %s must use postgres or postgresql scheme", envDatabaseURL)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return fmt.Errorf("retention-clean: %s must include a non-empty host", envDatabaseURL)
	}
	return nil
}

// validateS3Config validates S3 connectivity fields without echoing secrets.
//
// Pre-conditions: none.
// Post-conditions: returns nil only when Endpoint is an http/https URL with
// host, and Bucket, Region, AccessKey, and SecretKey are non-empty.
func validateS3Config(cfg config.S3Config) error {
	var errs []error

	if cfg.Endpoint == "" {
		errs = append(errs, fmt.Errorf("retention-clean: %s is required", envS3Endpoint))
	} else {
		parsed, err := url.Parse(cfg.Endpoint)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || strings.TrimSpace(parsed.Host) == "" {
			errs = append(errs, fmt.Errorf("retention-clean: %s must be an http or https URL with host", envS3Endpoint))
		}
	}
	if cfg.Bucket == "" {
		errs = append(errs, fmt.Errorf("retention-clean: %s is required", envS3Bucket))
	}
	if cfg.Region == "" {
		errs = append(errs, fmt.Errorf("retention-clean: %s is required", envS3Region))
	}
	if strings.TrimSpace(cfg.AccessKey) == "" {
		errs = append(errs, fmt.Errorf("retention-clean: %s is required", envS3AccessKey))
	}
	if strings.TrimSpace(cfg.SecretKey) == "" {
		errs = append(errs, fmt.Errorf("retention-clean: %s is required", envS3SecretKey))
	}

	return errors.Join(errs...)
}

func lookupString(lookup func(string) (string, bool), key, def string) string {
	if v, ok := lookup(key); ok {
		return v
	}
	return def
}

func lookupInt(lookup func(string) (string, bool), key string, def int) (int, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def, nil
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return def, fmt.Errorf("retention-clean: %s must be an integer, got %q", key, strings.TrimSpace(raw))
	}
	return v, nil
}

func lookupBool(lookup func(string) (string, bool), key string, def bool) (bool, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return def, fmt.Errorf("retention-clean: %s must be a boolean, got %q", key, strings.TrimSpace(raw))
	}
	return v, nil
}

// sanitizeError returns a non-empty error string suitable for structured logs.
//
// Pre-conditions: err may be nil.
// Post-conditions: always returns a non-empty string.
func sanitizeError(err error) string {
	if err == nil {
		return "unknown error"
	}
	return err.Error()
}
