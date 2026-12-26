package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/retention"
)

type fakeRunStateLister struct {
	runsByState map[db.RunState][]db.Run
	errByState  map[db.RunState]error
	calls       []db.RunState
	limits      []int
}

func (f *fakeRunStateLister) ListRunsByState(_ context.Context, state db.RunState, limit int) ([]db.Run, error) {
	f.calls = append(f.calls, state)
	f.limits = append(f.limits, limit)
	if err := f.errByState[state]; err != nil {
		return nil, err
	}
	return slices.Clone(f.runsByState[state]), nil
}

type fakeS3Page struct {
	objects   []types.Object
	truncated bool
	nextToken string
	err       error
}

type fakeS3ObjectLister struct {
	pagesByPrefix map[string][]fakeS3Page
	pageCalls     map[string]int
}

func (f *fakeS3ObjectLister) ListObjectsV2(_ context.Context, params *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	if f.pageCalls == nil {
		f.pageCalls = make(map[string]int)
	}
	prefix := aws.ToString(params.Prefix)
	idx := f.pageCalls[prefix]
	f.pageCalls[prefix] = idx + 1

	pages := f.pagesByPrefix[prefix]
	if idx >= len(pages) {
		return &s3.ListObjectsV2Output{}, nil
	}
	page := pages[idx]
	if page.err != nil {
		return nil, page.err
	}
	out := &s3.ListObjectsV2Output{
		Contents:    page.objects,
		IsTruncated: aws.Bool(page.truncated),
	}
	if page.nextToken != "" {
		out.NextContinuationToken = aws.String(page.nextToken)
	}
	return out, nil
}

type fakeS3ObjectDeleter struct {
	deleted []string
	errByK  map[string]error
}

func (f *fakeS3ObjectDeleter) DeleteObject(_ context.Context, key string) error {
	f.deleted = append(f.deleted, key)
	if err := f.errByK[key]; err != nil {
		return err
	}
	return nil
}

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func baseValidEnv() map[string]string {
	return map[string]string{
		envDatabaseURL: "postgres://user:pass@cnpg-rw.default.svc:5432/ytfactory",
		envS3AccessKey: "test-access-key",
		envS3SecretKey: "test-secret-key",
	}
}

func timePtr(t time.Time) *time.Time { return &t }

// TestLoadConfigDefaultsAndOverrides verifies that retention-clean loads only
// DB, S3, and retention env vars with expected defaults and overrides.
//
// Pre-conditions: none.
// Post-conditions: minimal DB/S3 env succeeds without Temporal, vLLM, or OAuth
// secrets; explicit retention overrides take effect.
func TestLoadConfigDefaultsAndOverrides(t *testing.T) {
	t.Parallel()

	cfg, err := loadConfig(mapLookup(baseValidEnv()))
	if err != nil {
		t.Fatalf("loadConfig(defaults) err = %v, want nil", err)
	}
	if cfg.TTLDays != 14 || cfg.RetentionTTL() != 14*24*time.Hour {
		t.Fatalf("TTLDays = %d (%v), want 14 (336h)", cfg.TTLDays, cfg.RetentionTTL())
	}
	if cfg.DryRun {
		t.Fatalf("DryRun = true, want false")
	}
	if cfg.LimitPerState != 500 {
		t.Fatalf("LimitPerState = %d, want 500", cfg.LimitPerState)
	}
	if cfg.S3.Endpoint != defaultS3Endpoint || cfg.S3.Bucket != defaultS3Bucket || cfg.S3.Region != defaultS3Region || !cfg.S3.UsePathStyle {
		t.Fatalf("unexpected S3 defaults: %+v", cfg.S3)
	}

	env := baseValidEnv()
	env[envRetentionTTLDays] = "7"
	env[envRetentionDryRun] = "true"
	env[envRetentionLimitPerState] = "250"
	env[envS3Endpoint] = "https://s3.example.com"
	env[envS3Bucket] = "custom-bucket"
	env[envS3Region] = "us-west-2"
	env[envS3UsePathStyle] = "false"

	cfg, err = loadConfig(mapLookup(env))
	if err != nil {
		t.Fatalf("loadConfig(overrides) err = %v, want nil", err)
	}
	if cfg.TTLDays != 7 || !cfg.DryRun || cfg.LimitPerState != 250 {
		t.Fatalf("unexpected retention overrides: %+v", cfg)
	}
	if cfg.S3.Endpoint != "https://s3.example.com" || cfg.S3.Bucket != "custom-bucket" || cfg.S3.Region != "us-west-2" || cfg.S3.UsePathStyle {
		t.Fatalf("unexpected S3 overrides: %+v", cfg.S3)
	}
}

// TestLoadConfigValidationErrors verifies invalid retention bounds, missing
// credentials, and malformed URLs fail cleanly without echoing secret values.
//
// Pre-conditions: none.
// Post-conditions: every invalid configuration returns a non-nil error that
// never contains raw DSN passwords or S3 secrets.
func TestLoadConfigValidationErrors(t *testing.T) {
	t.Parallel()

	if _, err := loadConfig(nil); err == nil {
		t.Fatalf("loadConfig(nil) err = nil, want error")
	}

	cases := []struct {
		name      string
		mutate    func(map[string]string)
		wantMatch string
		forbid    string
	}{
		{
			name:      "ttl_days_zero",
			mutate:    func(m map[string]string) { m[envRetentionTTLDays] = "0" },
			wantMatch: envRetentionTTLDays,
		},
		{
			name:      "ttl_days_negative",
			mutate:    func(m map[string]string) { m[envRetentionTTLDays] = "-3" },
			wantMatch: envRetentionTTLDays,
		},
		{
			name:      "ttl_days_non_int",
			mutate:    func(m map[string]string) { m[envRetentionTTLDays] = "two" },
			wantMatch: envRetentionTTLDays,
		},
		{
			name:      "limit_per_state_zero",
			mutate:    func(m map[string]string) { m[envRetentionLimitPerState] = "0" },
			wantMatch: envRetentionLimitPerState,
		},
		{
			name:      "dry_run_invalid",
			mutate:    func(m map[string]string) { m[envRetentionDryRun] = "sometimes" },
			wantMatch: envRetentionDryRun,
		},
		{
			name:      "missing_database_url",
			mutate:    func(m map[string]string) { delete(m, envDatabaseURL) },
			wantMatch: envDatabaseURL,
		},
		{
			name:      "bad_database_scheme_redacts_secret",
			mutate:    func(m map[string]string) { m[envDatabaseURL] = "mysql://user:SUPER_SECRET_PW@db:3306/app" },
			wantMatch: envDatabaseURL,
			forbid:    "SUPER_SECRET_PW",
		},
		{
			name:      "missing_s3_access_key",
			mutate:    func(m map[string]string) { delete(m, envS3AccessKey) },
			wantMatch: envS3AccessKey,
		},
		{
			name:      "missing_s3_secret_key",
			mutate:    func(m map[string]string) { delete(m, envS3SecretKey) },
			wantMatch: envS3SecretKey,
		},
		{
			name:      "invalid_s3_endpoint",
			mutate:    func(m map[string]string) { m[envS3Endpoint] = "ftp://seaweedfs:8333" },
			wantMatch: envS3Endpoint,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := baseValidEnv()
			tc.mutate(env)
			_, err := loadConfig(mapLookup(env))
			if err == nil {
				t.Fatalf("loadConfig(%s) err = nil, want error mentioning %q", tc.name, tc.wantMatch)
			}
			if !strings.Contains(err.Error(), tc.wantMatch) {
				t.Fatalf("loadConfig(%s) err = %q, want substring %q", tc.name, err.Error(), tc.wantMatch)
			}
			if tc.forbid != "" && strings.Contains(err.Error(), tc.forbid) {
				t.Fatalf("loadConfig(%s) leaked secret %q in error %q", tc.name, tc.forbid, err.Error())
			}
		})
	}
}

// TestDBRunListerQueriesAllEligibleStatesAndDeduplicates verifies dbRunLister
// queries EXPIRED, EXPIRED_UNREVIEWED, REJECTED, and FAILED with the configured
// per-state limit, deduplicates WorkflowIDs, and propagates DB failures.
//
// Pre-conditions: none.
// Post-conditions: all four eligible states are queried in order and converted
// via retention.RunRecordFromDB.
func TestDBRunListerQueriesAllEligibleStatesAndDeduplicates(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	store := &fakeRunStateLister{
		runsByState: map[db.RunState][]db.Run{
			retention.RunStateExpired:    {{WorkflowID: "wf-1", State: retention.RunStateExpired, CompletedAt: timePtr(ts)}},
			db.RunStateExpiredUnreviewed: {{WorkflowID: "wf-2", State: db.RunStateExpiredUnreviewed, CompletedAt: timePtr(ts)}},
			db.RunStateRejected: {
				{WorkflowID: "wf-3", State: db.RunStateRejected, CompletedAt: timePtr(ts)},
				{WorkflowID: "wf-2", State: db.RunStateRejected, CompletedAt: timePtr(ts)}, // duplicate
			},
			db.RunStateFailed: {{WorkflowID: "wf-4", State: db.RunStateFailed, StartedAt: ts}},
		},
	}

	lister := &dbRunLister{store: store, limitPerState: 123}
	records, err := lister.ListRuns(context.Background())
	if err != nil {
		t.Fatalf("ListRuns err = %v, want nil", err)
	}

	wantStates := []db.RunState{
		retention.RunStateExpired,
		db.RunStateExpiredUnreviewed,
		db.RunStateRejected,
		db.RunStateFailed,
	}
	if !slices.Equal(store.calls, wantStates) {
		t.Fatalf("queried states = %v, want %v", store.calls, wantStates)
	}
	if !slices.Equal(store.limits, []int{123, 123, 123, 123}) {
		t.Fatalf("queried limits = %v, want [123 123 123 123]", store.limits)
	}
	if len(records) != 4 {
		t.Fatalf("len(records) = %d, want 4: %+v", len(records), records)
	}
	wantIDs := []string{"wf-1", "wf-2", "wf-3", "wf-4"}
	gotIDs := []string{records[0].WorkflowID, records[1].WorkflowID, records[2].WorkflowID, records[3].WorkflowID}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("record IDs = %v, want %v", gotIDs, wantIDs)
	}

	errBoom := errors.New("connection refused")
	failing := &dbRunLister{
		store: &fakeRunStateLister{
			errByState: map[db.RunState]error{db.RunStateRejected: errBoom},
		},
		limitPerState: 10,
	}
	if _, err := failing.ListRuns(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("failing ListRuns err = %v, want %v", err, errBoom)
	}
}

// TestS3PrefixDeleterPaginationStatAndDelete verifies multi-page ListObjectsV2
// pagination for both read-only StatPrefix and live DeletePrefix.
//
// Pre-conditions: none.
// Post-conditions: StatPrefix sums all pages without calling DeleteObject;
// DeletePrefix deletes every key across pages and returns exact totals.
func TestS3PrefixDeleterPaginationStatAndDelete(t *testing.T) {
	t.Parallel()

	prefix := "runs/wf-paged/"
	makeLister := func() *fakeS3ObjectLister {
		return &fakeS3ObjectLister{
			pagesByPrefix: map[string][]fakeS3Page{
				prefix: {
					{
						objects: []types.Object{
							{Key: aws.String("runs/wf-paged/script_v1.json"), Size: aws.Int64(100)},
							{Key: aws.String("runs/wf-paged/narration_v1.wav"), Size: aws.Int64(250)},
						},
						truncated: true,
						nextToken: "page-2",
					},
					{
						objects: []types.Object{
							{Key: aws.String("runs/wf-paged/final_v1.mp4"), Size: aws.Int64(650)},
						},
						truncated: false,
					},
				},
			},
		}
	}

	objDeleter := &fakeS3ObjectDeleter{}
	pd := &s3PrefixDeleter{
		bucket:  "youtube-factory",
		lister:  makeLister(),
		deleter: objDeleter,
	}

	stats, err := pd.StatPrefix(context.Background(), prefix)
	if err != nil {
		t.Fatalf("StatPrefix err = %v, want nil", err)
	}
	if stats.Objects != 3 || stats.Bytes != 1000 {
		t.Fatalf("StatPrefix stats = %+v, want {Objects:3 Bytes:1000}", stats)
	}
	if len(objDeleter.deleted) != 0 {
		t.Fatalf("StatPrefix deleted keys unexpectedly: %v", objDeleter.deleted)
	}

	pd.lister = makeLister()
	stats, err = pd.DeletePrefix(context.Background(), prefix)
	if err != nil {
		t.Fatalf("DeletePrefix err = %v, want nil", err)
	}
	if stats.Objects != 3 || stats.Bytes != 1000 {
		t.Fatalf("DeletePrefix stats = %+v, want {Objects:3 Bytes:1000}", stats)
	}
	wantDeleted := []string{
		"runs/wf-paged/script_v1.json",
		"runs/wf-paged/narration_v1.wav",
		"runs/wf-paged/final_v1.mp4",
	}
	if !slices.Equal(objDeleter.deleted, wantDeleted) {
		t.Fatalf("deleted keys = %v, want %v", objDeleter.deleted, wantDeleted)
	}
}

// TestS3PrefixDeleterPartialFailureAndSafetyGuards verifies partial delete
// accounting, unsafe prefix rejection, and out-of-prefix gateway key defense.
//
// Pre-conditions: none.
// Post-conditions: failed key is excluded from reclaimed stats while remaining
// keys still delete; unsafe prefixes and out-of-prefix keys return
// retention.ErrInvalidPrefix without deleting.
func TestS3PrefixDeleterPartialFailureAndSafetyGuards(t *testing.T) {
	t.Parallel()

	errDelete := errors.New("s3 503 slow down")
	prefix := "runs/wf-partial/"
	objDeleter := &fakeS3ObjectDeleter{
		errByK: map[string]error{
			"runs/wf-partial/b.mp4": errDelete,
		},
	}
	pd := &s3PrefixDeleter{
		bucket: "youtube-factory",
		lister: &fakeS3ObjectLister{
			pagesByPrefix: map[string][]fakeS3Page{
				prefix: {
					{
						objects: []types.Object{
							{Key: aws.String("runs/wf-partial/a.json"), Size: aws.Int64(100)},
							{Key: aws.String("runs/wf-partial/b.mp4"), Size: aws.Int64(500)},
							{Key: aws.String("runs/wf-partial/c.png"), Size: aws.Int64(200)},
						},
					},
				},
			},
		},
		deleter: objDeleter,
	}

	stats, err := pd.DeletePrefix(context.Background(), prefix)
	if !errors.Is(err, errDelete) {
		t.Fatalf("DeletePrefix err = %v, want %v", err, errDelete)
	}
	if stats.Objects != 2 || stats.Bytes != 300 {
		t.Fatalf("partial DeletePrefix stats = %+v, want {Objects:2 Bytes:300}", stats)
	}

	for _, bad := range []string{"", "/", "runs/", "runs/..", "runs/../other/", "other/wf-1/", "runs/wf-1"} {
		if _, err := pd.DeletePrefix(context.Background(), bad); !errors.Is(err, retention.ErrInvalidPrefix) {
			t.Fatalf("DeletePrefix(%q) err = %v, want ErrInvalidPrefix", bad, err)
		}
	}

	rogueDeleter := &fakeS3ObjectDeleter{}
	roguePD := &s3PrefixDeleter{
		bucket: "youtube-factory",
		lister: &fakeS3ObjectLister{
			pagesByPrefix: map[string][]fakeS3Page{
				"runs/wf-safe/": {
					{
						objects: []types.Object{
							{Key: aws.String("runs/wf-published/final_v1.mp4"), Size: aws.Int64(999)},
						},
					},
				},
			},
		},
		deleter: rogueDeleter,
	}
	if _, err := roguePD.DeletePrefix(context.Background(), "runs/wf-safe/"); !errors.Is(err, retention.ErrInvalidPrefix) {
		t.Fatalf("rogue gateway key err = %v, want ErrInvalidPrefix", err)
	}
	if len(rogueDeleter.deleted) != 0 {
		t.Fatalf("rogue gateway key triggered DeleteObject: %v", rogueDeleter.deleted)
	}
}

// TestExecuteCleanLogsStructuredJSONSummary verifies executeClean runs
// retention.Cleaner end-to-end with mocked DB/S3 interfaces and emits the
// expected structured JSON summary fields in both dry-run and live modes.
//
// Pre-conditions: none.
// Post-conditions: JSON log output contains exact runs_inspected,
// runs_eligible, objects_deleted, bytes_reclaimed, dry_run, and error_count.
func TestExecuteCleanLogsStructuredJSONSummary(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	oldTS := now.Add(-20 * 24 * time.Hour)
	freshTS := now.Add(-2 * 24 * time.Hour)

	buildDeps := func() (*dbRunLister, *s3PrefixDeleter, *fakeS3ObjectDeleter) {
		store := &fakeRunStateLister{
			runsByState: map[db.RunState][]db.Run{
				retention.RunStateExpired:    {{WorkflowID: "wf-old-exp", State: retention.RunStateExpired, CompletedAt: timePtr(oldTS)}},
				db.RunStateExpiredUnreviewed: {},
				db.RunStateRejected:          {{WorkflowID: "wf-fresh-rej", State: db.RunStateRejected, CompletedAt: timePtr(freshTS)}},
				db.RunStateFailed:            {{WorkflowID: "wf-old-fail", State: db.RunStateFailed, CompletedAt: timePtr(oldTS)}},
			},
		}
		objDeleter := &fakeS3ObjectDeleter{}
		lister := &fakeS3ObjectLister{
			pagesByPrefix: map[string][]fakeS3Page{
				"runs/wf-old-exp/": {
					{objects: []types.Object{
						{Key: aws.String("runs/wf-old-exp/script_v1.json"), Size: aws.Int64(120)},
						{Key: aws.String("runs/wf-old-exp/final_v1.mp4"), Size: aws.Int64(880)},
					}},
				},
				"runs/wf-old-fail/": {
					{objects: []types.Object{
						{Key: aws.String("runs/wf-old-fail/script_v1.json"), Size: aws.Int64(250)},
					}},
				},
			},
		}
		return &dbRunLister{store: store, limitPerState: 500},
			&s3PrefixDeleter{bucket: "youtube-factory", lister: lister, deleter: objDeleter},
			objDeleter
	}

	t.Run("dry_run", func(t *testing.T) {
		t.Parallel()
		lister, deleter, objDeleter := buildDeps()
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		summary, err := executeClean(
			context.Background(),
			cliConfig{TTLDays: 14, DryRun: true, LimitPerState: 500},
			lister,
			deleter,
			func() time.Time { return now },
			logger,
		)
		if err != nil {
			t.Fatalf("executeClean(dry_run) err = %v, want nil", err)
		}
		if len(objDeleter.deleted) != 0 {
			t.Fatalf("dry_run deleted keys: %v", objDeleter.deleted)
		}
		if summary.RunsInspected != 3 || summary.RunsEligible != 2 || summary.ObjectsEligible != 3 || summary.BytesEligible != 1250 || summary.ObjectsDeleted != 0 || summary.BytesReclaimed != 0 {
			t.Fatalf("unexpected dry_run summary: %+v", summary)
		}

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("unmarshal log JSON %q: %v", buf.String(), err)
		}
		if entry["runs_inspected"] != float64(3) ||
			entry["runs_eligible"] != float64(2) ||
			entry["objects_deleted"] != float64(0) ||
			entry["bytes_reclaimed"] != float64(0) ||
			entry["dry_run"] != true ||
			entry["error_count"] != float64(0) {
			t.Fatalf("unexpected dry_run log entry: %+v", entry)
		}
	})

	t.Run("live", func(t *testing.T) {
		t.Parallel()
		lister, deleter, objDeleter := buildDeps()
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, nil))

		summary, err := executeClean(
			context.Background(),
			cliConfig{TTLDays: 14, DryRun: false, LimitPerState: 500},
			lister,
			deleter,
			func() time.Time { return now },
			logger,
		)
		if err != nil {
			t.Fatalf("executeClean(live) err = %v, want nil", err)
		}
		if len(objDeleter.deleted) != 3 {
			t.Fatalf("live deleted keys = %v, want 3 keys", objDeleter.deleted)
		}
		if summary.RunsInspected != 3 || summary.RunsEligible != 2 || summary.ObjectsDeleted != 3 || summary.BytesReclaimed != 1250 {
			t.Fatalf("unexpected live summary: %+v", summary)
		}

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("unmarshal log JSON %q: %v", buf.String(), err)
		}
		if entry["runs_inspected"] != float64(3) ||
			entry["runs_eligible"] != float64(2) ||
			entry["objects_deleted"] != float64(3) ||
			entry["bytes_reclaimed"] != float64(1250) ||
			entry["dry_run"] != false ||
			entry["error_count"] != float64(0) {
			t.Fatalf("unexpected live log entry: %+v", entry)
		}
	})
}
