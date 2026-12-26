package gpuexec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

const (
	testS3AccessKey = "test-s3-access-secret"
	testS3SecretKey = "test-s3-secret-key-value"
)

// recordedCall is one observed CommandExecutor invocation.
//
// Pre-conditions: produced only by fakeCommandExecutor.
// Post-conditions: Args is a caller-owned copy of the argv passed to the method.
type recordedCall struct {
	Method string
	Name   string
	Args   []string
}

// fakeCommandExecutor records every command and optionally delegates.
//
// Pre-conditions: runFn and streamFn may be nil, which yields a zero CmdResult.
// Post-conditions: Calls returns the invocations in order; safe for concurrent use.
type fakeCommandExecutor struct {
	mu       sync.Mutex
	calls    []recordedCall
	runFn    func(context.Context, string, ...string) (CmdResult, error)
	streamFn func(context.Context, string, []string, func(string)) (CmdResult, error)
}

func (f *fakeCommandExecutor) record(method, name string, args []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recordedCall{Method: method, Name: name, Args: append([]string(nil), args...)})
}

// Calls returns a snapshot of the recorded invocations.
func (f *fakeCommandExecutor) Calls() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedCall(nil), f.calls...)
}

func (f *fakeCommandExecutor) Run(ctx context.Context, name string, args ...string) (CmdResult, error) {
	f.record("Run", name, args)
	if f.runFn != nil {
		return f.runFn(ctx, name, args...)
	}
	return CmdResult{}, nil
}

func (f *fakeCommandExecutor) Stream(ctx context.Context, name string, args []string, onStdoutLine func(string)) (CmdResult, error) {
	f.record("Stream", name, args)
	if f.streamFn != nil {
		return f.streamFn(ctx, name, args, onStdoutLine)
	}
	return CmdResult{}, nil
}

// fakeResultStore serves canned JSON payloads from memory.
//
// Pre-conditions: payloads maps object keys to JSON documents; err, when set,
// shadows every lookup.
// Post-conditions: GetJSON unmarshals payloads[key] into dst, or reports an
// error wrapping s3store.ErrNotFound for unknown keys.
type fakeResultStore struct {
	mu       sync.Mutex
	payloads map[string][]byte
	err      error
}

func (f *fakeResultStore) GetJSON(_ context.Context, key string, dst any) (s3store.ObjectMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return s3store.ObjectMeta{}, f.err
	}
	payload, ok := f.payloads[key]
	if !ok {
		return s3store.ObjectMeta{}, fmt.Errorf("%w: %s", s3store.ErrNotFound, key)
	}
	if err := json.Unmarshal(payload, dst); err != nil {
		return s3store.ObjectMeta{}, err
	}
	return s3store.ObjectMeta{Key: key, Size: int64(len(payload))}, nil
}

// writeTestMemInfo writes a meminfo-formatted file reporting memAvailKB.
//
// Pre-conditions: dir must be a writable directory owned by the test.
// Post-conditions: returns the path of the created file, or fails the test.
func writeTestMemInfo(t *testing.T, dir string, memAvailKB int64) string {
	t.Helper()
	path := filepath.Join(dir, "meminfo")
	content := fmt.Sprintf("MemTotal: 132132132 kB\nMemAvailable: %d kB\n", memAvailKB)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write meminfo: %v", err)
	}
	return path
}

// newTestDockerRunner builds a runner wired to fakes with fast timeouts.
//
// Pre-conditions: exec and store carry the collaborators the test needs; opts
// may add further overrides and is applied last.
// Post-conditions: returns a constructed runner or fails the test.
func newTestDockerRunner(t *testing.T, vllmURL, memInfoPath string, exec CommandExecutor, store ResultStore, opts ...DockerRunnerOption) *DockerRunner {
	t.Helper()
	cfg := DockerRunnerConfig{
		VLLMBaseURL: vllmURL, MemInfoPath: memInfoPath,
		AIModelsHostDir: t.TempDir(), RuntimeDir: t.TempDir(),
		S3Endpoint: "http://127.0.0.1:8333", S3Bucket: "youtube-factory",
		S3AccessKey: testS3AccessKey, S3SecretKey: testS3SecretKey,
		PollInterval: time.Millisecond, StopWaitTimeout: 50 * time.Millisecond,
		RestoreTimeout: 50 * time.Millisecond, ProbeTimeout: 500 * time.Millisecond,
		HeartbeatInterval: 30 * time.Second, ResultStore: store,
	}
	opts = append([]DockerRunnerOption{WithCommandExecutor(exec), WithHTTPClient(http.DefaultClient)}, opts...)
	runner, err := NewDockerRunner(cfg, opts...)
	if err != nil {
		t.Fatalf("NewDockerRunner: %v", err)
	}
	return runner
}

func TestDockerRunnerCompileTimeInterfaces(t *testing.T) {
	t.Parallel()
	var _ Runner = (*DockerRunner)(nil)
	var _ ResultStore = (*s3store.Client)(nil)
	var _ ResultStore = (*fakeResultStore)(nil)
	var _ CommandExecutor = (*fakeCommandExecutor)(nil)

	exec := &fakeCommandExecutor{}
	if _, err := exec.Run(context.Background(), "docker", "ps"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	calls := exec.Calls()
	if len(calls) != 1 || calls[0].Method != "Run" || calls[0].Name != "docker" || strings.Join(calls[0].Args, ",") != "ps" {
		t.Errorf("Calls() = %+v, want one Run(docker ps)", calls)
	}
}

func TestDockerRunnerExitClassificationAndHelpers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code int
		oom  bool
		want ExitClass
	}{
		{0, false, ExitClassSuccess}, {0, true, ExitClassOOMDowngrade},
		{2, false, ExitClassNonRetryable}, {65, false, ExitClassNonRetryable},
		{69, false, ExitClassRetryable}, {75, false, ExitClassOOMDowngrade},
		{137, true, ExitClassOOMDowngrade}, {137, false, ExitClassUnknown},
	} {
		if got := ClassifyExitCode(tc.code, tc.oom); got != tc.want {
			t.Errorf("ClassifyExitCode(%d,%v) = %q, want %q", tc.code, tc.oom, got, tc.want)
		}
	}

	if err := ErrorForExit(StageTTS, ExitCodeSuccess, false, "ok"); err != nil {
		t.Errorf("ErrorForExit success = %v, want nil", err)
	}
	for _, tc := range []struct {
		code int
		oom  bool
		want error
	}{
		{ExitCodeTempFailOOM, false, ErrStageOOM}, {ExitCodeInvalidArgs, false, ErrStageNonRetryable},
		{ExitCodeUnavailable, false, ErrStageRetryable}, {1, false, ErrStageFailed},
	} {
		err := ErrorForExit(StageVideo, tc.code, tc.oom, "  boom\n")
		if !errors.Is(err, tc.want) {
			t.Errorf("ErrorForExit(%d,%v) = %v, want %v", tc.code, tc.oom, err, tc.want)
			continue
		}
		var stageErr *StageError
		if !errors.As(err, &stageErr) || stageErr.ExitCode != tc.code {
			t.Errorf("ErrorForExit(%d) did not expose exit code %d", tc.code, tc.code)
		}
	}
	longErr := ErrorForExit(StageImage, 1, false, strings.Repeat("x", 600))
	var truncated *StageError
	if !errors.As(longErr, &truncated) || len(truncated.StderrTail) > maxStderrTailBytes {
		t.Errorf("StderrTail len = %d, want <= %d", len(truncated.StderrTail), maxStderrTailBytes)
	}

	valid := StageSpec{RunID: "run-1", Stage: StageTTS, SceneNumber: 1, Image: "gpu/tts:1",
		SpecS3Key: "specs/run-1.json", ResultS3Key: "results/run-1.json", ShmSizeGiB: MinShmSizeGiB, TimeoutSeconds: 60}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	for name, mutate := range map[string]func(*StageSpec){
		"empty_run_id": func(s *StageSpec) { s.RunID = "" },
		"bad_stage":    func(s *StageSpec) { s.Stage = StageKind("nope") },
		"neg_scene":    func(s *StageSpec) { s.SceneNumber = -1 },
		"dash_image":   func(s *StageSpec) { s.Image = "-bad" },
		"bad_s3_key":   func(s *StageSpec) { s.SpecS3Key = "/escape/key" },
		"equal_keys":   func(s *StageSpec) { s.ResultS3Key = s.SpecS3Key },
		"small_shm":    func(s *StageSpec) { s.ShmSizeGiB = MinShmSizeGiB - 1 },
		"no_timeout":   func(s *StageSpec) { s.TimeoutSeconds = 0 },
	} {
		spec := valid
		mutate(&spec)
		if err := spec.Validate(); !errors.Is(err, ErrInvalidSpec) {
			t.Errorf("%s: Validate() = %v, want ErrInvalidSpec", name, err)
		}
	}

	event, ok := ParseProgressLine(` {"type":"progress","stage":"tts","scene":3,"step":2,"total_steps":4,"mem_gib":1.5,"elapsed_sec":2.5,"message":"synth"}`)
	if !ok || event.Type != progressEventType || event.Scene != 3 || event.Step != 2 || event.TotalSteps != 4 {
		t.Errorf("ParseProgressLine accepted = (%+v,%v)", event, ok)
	}
	for _, line := range []string{"plain text", `{"type":"log"}`, "{oops", ""} {
		if _, ok := ParseProgressLine(line); ok {
			t.Errorf("ParseProgressLine(%q) = true, want false", line)
		}
	}

	gib, err := ParseMemAvailableGiB(strings.NewReader("MemTotal: 132132132 kB\nMemAvailable: 8388608 kB\n"))
	if err != nil || gib != 8.0 {
		t.Errorf("ParseMemAvailableGiB = (%v,%v), want 8", gib, err)
	}
	for _, body := range []string{"MemTotal: 1 kB\n", "MemAvailable: nope kB\n", "MemAvailable: -5 kB\n"} {
		if _, err := ParseMemAvailableGiB(strings.NewReader(body)); err == nil {
			t.Errorf("ParseMemAvailableGiB(%q) = nil error, want failure", body)
		}
	}

	name := BuildWorkloadName(StageVideo, strings.Repeat("run", 80), 7)
	if len(name) > maxWorkloadNameLen || !strings.HasPrefix(name, workloadNamePrefix+"-") {
		t.Errorf("BuildWorkloadName = %q, want prefix %q and <= %d chars", name, workloadNamePrefix, maxWorkloadNameLen)
	}
	if BuildWorkloadName(StageVideo, "run-1", 1) == BuildWorkloadName(StageVideo, "run-1", 2) {
		t.Error("distinct scene numbers produced a colliding workload name")
	}
}

func TestDockerRunnerConfigValidationAndSecretHygiene(t *testing.T) {
	t.Parallel()
	store := &fakeResultStore{payloads: map[string][]byte{
		"results/run-1.json": []byte(`{"exit_code":0,"model_used":"qwen"}`),
	}}
	var manifest StageResultManifest
	if _, err := store.GetJSON(context.Background(), "results/run-1.json", &manifest); err != nil || manifest.ExitCode != 0 {
		t.Fatalf("GetJSON = (%+v,%v)", manifest, err)
	}
	if _, err := store.GetJSON(context.Background(), "results/missing.json", &manifest); !errors.Is(err, s3store.ErrNotFound) {
		t.Errorf("missing key err = %v, want ErrNotFound", err)
	}

	app := config.Config{
		GPUWindow: config.GPUWindowConfig{VLLMBaseURL: "http://127.0.0.1:8000", VLLMServiceName: "vllm-qwen38.service", AIModelsHostDir: "/var/lib/ai-models"},
		S3:        config.S3Config{Endpoint: "http://127.0.0.1:8333", Bucket: "youtube-factory", AccessKey: testS3AccessKey, SecretKey: testS3SecretKey},
	}
	got := DockerRunnerConfigFromApp(app, store)
	if got.VLLMBaseURL != app.GPUWindow.VLLMBaseURL || got.VLLMServiceName != app.GPUWindow.VLLMServiceName ||
		got.AIModelsHostDir != app.GPUWindow.AIModelsHostDir || got.S3Endpoint != app.S3.Endpoint ||
		got.S3Bucket != app.S3.Bucket || got.S3AccessKey != app.S3.AccessKey || got.S3SecretKey != app.S3.SecretKey ||
		got.ResultStore != ResultStore(store) {
		t.Errorf("DockerRunnerConfigFromApp = %+v, want app overrides and store", got)
	}

	base := func() DockerRunnerConfig {
		return DockerRunnerConfig{
			VLLMBaseURL: "http://127.0.0.1:8000", VLLMServiceName: "vllm-qwen38.service",
			AIModelsHostDir: "/var/lib/ai-models", RuntimeDir: "/run/youtube-factory",
			MemInfoPath: "/proc/meminfo", S3Endpoint: "http://127.0.0.1:8333", S3Bucket: "youtube-factory",
			S3AccessKey: testS3AccessKey, S3SecretKey: testS3SecretKey, ResultStore: store,
		}
	}
	for name, mutate := range map[string]func(*DockerRunnerConfig){
		"bad_vllm_url":    func(c *DockerRunnerConfig) { c.VLLMBaseURL = "no-scheme-url" },
		"bad_s3_endpoint": func(c *DockerRunnerConfig) { c.S3Endpoint = "s3://bucket" },
		"relative_path":   func(c *DockerRunnerConfig) { c.RuntimeDir = "relative/dir" },
		"newline_secret":  func(c *DockerRunnerConfig) { c.S3SecretKey = "line1\nline2" },
		"nil_store":       func(c *DockerRunnerConfig) { c.ResultStore = nil },
		"typed_nil_store": func(c *DockerRunnerConfig) { c.ResultStore = (*s3store.Client)(nil) },
	} {
		cfg := base()
		mutate(&cfg)
		runner, err := NewDockerRunner(cfg)
		if runner != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: NewDockerRunner = (%v,%v), want (nil, ErrInvalidConfig)", name, runner, err)
			continue
		}
		if strings.Contains(err.Error(), testS3SecretKey) {
			t.Errorf("%s: error leaks secret: %v", name, err)
		}
	}

	runner := newTestDockerRunner(t, "http://127.0.0.1:8000", writeTestMemInfo(t, t.TempDir(), 8388608), &fakeCommandExecutor{}, store, WithNowFunc(func() time.Time { return time.Unix(1700000000, 0) }))
	encoded, err := json.Marshal(runner.cfg)
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	for _, secret := range []string{testS3AccessKey, testS3SecretKey} {
		if strings.Contains(string(encoded), secret) {
			t.Errorf("config JSON leaks secret %q", secret)
		}
	}
	if !strings.Contains(string(encoded), `"vllm_base_url":"http://127.0.0.1:8000"`) {
		t.Errorf("config JSON = %s, want non-secret fields encoded", encoded)
	}
}

// assertLockFilePerm checks the lock file under dir carries the given mode.
//
// Pre-conditions: dir holds a lock file written by writeLockFile.
// Post-conditions: fails the test unless the file exists with wantPerm.
func assertLockFilePerm(t *testing.T, dir string, wantPerm os.FileMode) {
	t.Helper()
	info, err := os.Stat(lockFilePath(dir))
	if err != nil {
		t.Fatalf("stat lock file: %v", err)
	}
	if got := info.Mode().Perm(); got != wantPerm {
		t.Errorf("lock file perm = %o, want %o", got, wantPerm)
	}
}

// TestDockerRunnerPauseLLMSleepL2 covers the native sleep endpoint path.
//
// Pre-conditions: the fake service answers POST /sleep?level=2 with 200 and reports
// is_sleeping true; 90 GiB is available.
// Post-conditions: PauseLLM returns PauseModeSleepL2 with no error and leaves a 0600
// lock file recording that mode.
func TestDockerRunnerPauseLLMSleepL2(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/sleep" && r.URL.Query().Get("level") == "2":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/is_sleeping":
			_, _ = w.Write([]byte(`{"is_sleeping":true}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	memPath := writeTestMemInfo(t, t.TempDir(), 90*1024*1024)
	runner := newTestDockerRunner(t, srv.URL, memPath, &fakeCommandExecutor{}, &fakeResultStore{})

	mode, err := runner.PauseLLM(context.Background())
	if err != nil || mode != PauseModeSleepL2 {
		t.Fatalf("PauseLLM = (%q,%v), want (%q,nil)", mode, err, PauseModeSleepL2)
	}
	assertLockFilePerm(t, runner.cfg.RuntimeDir, 0o600)
	state, err := readLockFile(runner.cfg.RuntimeDir)
	if err != nil || state.PauseMode != PauseModeSleepL2 {
		t.Errorf("readLockFile = (%+v,%v), want pause mode %q", state, err, PauseModeSleepL2)
	}
}

// TestDockerRunnerPauseLLMSystemdFallback covers the systemctl stop fallback.
//
// Pre-conditions: the sleep endpoint replies 404, systemctl reports active then
// inactive, and 96 GiB is available after the stop.
// Post-conditions: PauseLLM returns PauseModeSystemdStop, records a stop command and
// writes a 0600 lock file holding that mode.
func TestDockerRunnerPauseLLMSystemdFallback(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	activeCalls := 0
	exec := &fakeCommandExecutor{runFn: func(_ context.Context, _ string, args ...string) (CmdResult, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "stop"):
			return CmdResult{}, nil
		case strings.Contains(joined, "is-active"):
			activeCalls++
			if activeCalls == 1 {
				return CmdResult{Stdout: "active\n"}, nil
			}
			return CmdResult{Stdout: "inactive\n", ExitCode: 3}, nil
		}
		return CmdResult{}, nil
	}}

	memPath := writeTestMemInfo(t, t.TempDir(), 96*1024*1024)
	runner := newTestDockerRunner(t, srv.URL, memPath, exec, &fakeResultStore{})

	mode, err := runner.PauseLLM(context.Background())
	if err != nil || mode != PauseModeSystemdStop {
		t.Fatalf("PauseLLM = (%q,%v), want (%q,nil)", mode, err, PauseModeSystemdStop)
	}
	assertLockFilePerm(t, runner.cfg.RuntimeDir, 0o600)
	state, err := readLockFile(runner.cfg.RuntimeDir)
	if err != nil || state.PauseMode != PauseModeSystemdStop {
		t.Errorf("readLockFile = (%+v,%v), want pause mode %q", state, err, PauseModeSystemdStop)
	}
	if !recordsCommand(exec.Calls(), "stop") {
		t.Errorf("recorded commands = %+v, want a systemctl stop", exec.Calls())
	}
}

// TestDockerRunnerPauseLLMInsufficientMemory covers the memory gate after a stop.
//
// Pre-conditions: the sleep endpoint replies 404, the unit is inactive and only
// 40 GiB is available.
// Post-conditions: PauseLLM fails wrapping ErrInsufficientMemory and writes no lock.
func TestDockerRunnerPauseLLMInsufficientMemory(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	exec := &fakeCommandExecutor{runFn: func(_ context.Context, _ string, args ...string) (CmdResult, error) {
		if strings.Contains(strings.Join(args, " "), "is-active") {
			return CmdResult{Stdout: "inactive\n", ExitCode: 3}, nil
		}
		return CmdResult{}, nil
	}}

	memPath := writeTestMemInfo(t, t.TempDir(), 40*1024*1024)
	runner := newTestDockerRunner(t, srv.URL, memPath, exec, &fakeResultStore{})

	mode, err := runner.PauseLLM(context.Background())
	if !errors.Is(err, ErrInsufficientMemory) || mode != PauseMode("") {
		t.Fatalf("PauseLLM = (%q,%v), want (\"\", ErrInsufficientMemory)", mode, err)
	}
	if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("lock file exists after insufficient memory: %v", statErr)
	}
}

// TestDockerRunnerPauseLLMAlreadyPaused covers the unreachable-endpoint shortcut.
//
// Pre-conditions: the service port is closed, systemctl reports inactive and 92 GiB
// is available.
// Post-conditions: PauseLLM returns PauseModeAlreadyPaused with no error and leaves no
// lock file behind.
func TestDockerRunnerPauseLLMAlreadyPaused(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.Close()

	exec := &fakeCommandExecutor{runFn: func(_ context.Context, _ string, args ...string) (CmdResult, error) {
		if strings.Contains(strings.Join(args, " "), "is-active") {
			return CmdResult{Stdout: "inactive\n", ExitCode: 3}, nil
		}
		return CmdResult{}, nil
	}}

	memPath := writeTestMemInfo(t, t.TempDir(), 92*1024*1024)
	runner := newTestDockerRunner(t, srv.URL, memPath, exec, &fakeResultStore{})

	mode, err := runner.PauseLLM(context.Background())
	if err != nil || mode != PauseModeAlreadyPaused {
		t.Fatalf("PauseLLM = (%q,%v), want (%q,nil)", mode, err, PauseModeAlreadyPaused)
	}
	if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("lock file exists after already-paused: %v", statErr)
	}
}

// recordsCommand reports whether any recorded invocation carried needle in its argv.
//
// Pre-conditions: calls is a snapshot from fakeCommandExecutor.Calls.
// Post-conditions: returns true when one Run call contains needle as an argument.
func recordsCommand(calls []recordedCall, needle string) bool {
	for _, c := range calls {
		if c.Method != "Run" {
			continue
		}
		for _, arg := range c.Args {
			if arg == needle {
				return true
			}
		}
	}
	return false
}

// TestDockerRunnerReconcileOrphans covers the crash-recovery sweep.
//
// Pre-conditions: each subtest wires its own fake vLLM service, command executor and
// runtime directory contents.
// Post-conditions: labelled containers are force-removed, the stale S3 env file is gone, a
// recorded pause is restored and the GPU lock is cleared; a clean sweep stays a no-op.
func TestDockerRunnerReconcileOrphans(t *testing.T) {
	t.Parallel()

	t.Run("systemd_stop_and_orphans", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		exec := &fakeCommandExecutor{runFn: func(_ context.Context, _ string, args ...string) (CmdResult, error) {
			if strings.Contains(strings.Join(args, " "), "ps") {
				return CmdResult{Stdout: "cid-1\ncid-2\n"}, nil
			}
			return CmdResult{}, nil
		}}
		runner := newTestDockerRunner(t, srv.URL, writeTestMemInfo(t, t.TempDir(), 96*1024*1024), exec, &fakeResultStore{})
		if err := os.WriteFile(envFilePath(runner.cfg.RuntimeDir), []byte("S3_ACCESS_KEY=stale\n"), 0o600); err != nil {
			t.Fatalf("write stale env file: %v", err)
		}
		if err := writeLockFile(runner.cfg.RuntimeDir, GPULockState{PauseMode: PauseModeSystemdStop, PID: os.Getpid()}); err != nil {
			t.Fatalf("write lock: %v", err)
		}

		if err := runner.ReconcileOrphans(context.Background()); err != nil {
			t.Fatalf("ReconcileOrphans = %v, want nil", err)
		}
		calls := exec.Calls()
		for _, needle := range []string{"cid-1", "cid-2", "start"} {
			if !recordsCommand(calls, needle) {
				t.Errorf("commands = %+v, want one carrying %q", calls, needle)
			}
		}
		for _, path := range []string{envFilePath(runner.cfg.RuntimeDir), lockFilePath(runner.cfg.RuntimeDir)} {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s still present (stat err %v), want deleted", filepath.Base(path), err)
			}
		}
	})

	t.Run("sleep_l2", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/wake_up", "/v1/models":
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		runner := newTestDockerRunner(t, srv.URL, writeTestMemInfo(t, t.TempDir(), 90*1024*1024), &fakeCommandExecutor{}, &fakeResultStore{})
		if err := writeLockFile(runner.cfg.RuntimeDir, GPULockState{PauseMode: PauseModeSleepL2, PID: os.Getpid()}); err != nil {
			t.Fatalf("write lock: %v", err)
		}
		if err := runner.ReconcileOrphans(context.Background()); err != nil {
			t.Fatalf("ReconcileOrphans = %v, want nil", err)
		}
		if _, err := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("gpu-lock.json still present (stat err %v), want deleted", err)
		}
	})

	t.Run("clean", func(t *testing.T) {
		runner := newTestDockerRunner(t, "http://127.0.0.1:8000", writeTestMemInfo(t, t.TempDir(), 90*1024*1024), &fakeCommandExecutor{}, &fakeResultStore{})
		if err := runner.ReconcileOrphans(context.Background()); err != nil {
			t.Fatalf("ReconcileOrphans = %v, want nil", err)
		}
	})
}

// TestDockerRunnerRunStageSuccessAndHeartbeats covers a successful container run.
//
// Pre-conditions: the fake executor asserts the full docker argv, verifies the 0600 env
// file carries both S3 credentials while the argv carries neither, and replays three
// progress lines (t=0, t+10s, t+31s on a mutex-guarded fake clock) plus a plain log line.
// Post-conditions: RunStage returns the manifest result with a nil error after exactly two
// heartbeats, and the env file is deleted before it returns.
func TestDockerRunnerRunStageSuccessAndHeartbeats(t *testing.T) {
	t.Parallel()

	var clockMu sync.Mutex
	now := time.Unix(1700000000, 0)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		now = now.Add(d)
	}

	manifest := StageResultManifest{ExitCode: 0, DurationSeconds: 12.5, PeakMemoryGiB: 54.8,
		ModelUsed: "Wan2.2-A14B",
		Outputs: map[string]StageOutputMeta{"clip": {
			Key: "runs/wf-1/clips/scene_01_v1.mp4", SHA256: "abc", SizeBytes: 1024}}}
	payload, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	store := &fakeResultStore{payloads: map[string][]byte{"runs/wf-1/stages/video_1_result.json": payload}}
	spec := StageSpec{RunID: "wf-1", Stage: StageVideo, SceneNumber: 1, Image: "wan22:latest",
		SpecS3Key: "runs/wf-1/specs/video_1.json", ResultS3Key: "runs/wf-1/stages/video_1_result.json",
		ShmSizeGiB: MinShmSizeGiB, TimeoutSeconds: 300}

	exec := &fakeCommandExecutor{}
	runner := newTestDockerRunner(t, "http://127.0.0.1:8000", writeTestMemInfo(t, t.TempDir(), 96*1024*1024), exec, store, WithNowFunc(clock))

	exec.streamFn = func(_ context.Context, name string, args []string, onLine func(string)) (CmdResult, error) {
		if name != "docker" {
			t.Fatalf("stream name = %q, want \"docker\"", name)
		}
		has := func(needle string) bool {
			for _, arg := range args {
				if arg == needle {
					return true
				}
			}
			return false
		}
		for _, want := range []string{"--rm", "--gpus", "all", "--user", DefaultContainerUser, "--shm-size=16g",
			"--label", LabelAppKey + "=" + LabelAppValue, "-e", "HF_HOME=" + DefaultContainerModelsDir,
			"-e", "HF_HUB_OFFLINE=1", "--tmpfs", "/tmp:rw,size=8g", "-v",
			runner.cfg.AIModelsHostDir + ":" + DefaultContainerModelsDir + ":ro", "wan22:latest"} {
			if !has(want) {
				t.Errorf("docker argv %v missing %q", args, want)
			}
		}
		joined := strings.Join(args, "\x00")
		if strings.Contains(joined, testS3AccessKey) || strings.Contains(joined, testS3SecretKey) {
			t.Errorf("docker argv leaks S3 credentials: %v", args)
		}
		envPath := envFilePath(runner.cfg.RuntimeDir)
		info, statErr := os.Stat(envPath)
		if statErr != nil {
			t.Fatalf("stat env file: %v", statErr)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("env file perm = %o, want 600", got)
		}
		raw, readErr := os.ReadFile(envPath)
		if readErr != nil {
			t.Fatalf("read env file: %v", readErr)
		}
		if !strings.Contains(string(raw), testS3AccessKey) || !strings.Contains(string(raw), testS3SecretKey) {
			t.Errorf("env file missing credentials: %s", raw)
		}

		progress := func(step int) {
			onLine(fmt.Sprintf(`{"type":"progress","stage":"video","scene":1,"step":%d,`+
				`"total_steps":3,"mem_gib":41.5,"elapsed_sec":%g,"message":"denoise"}`, step, float64(step)*10))
		}
		progress(1)
		advance(10 * time.Second)
		progress(2)
		advance(21 * time.Second)
		progress(3)
		onLine("plain log")
		return CmdResult{Stdout: "done"}, nil
	}

	var hbMu sync.Mutex
	var hbs []string
	hb := func(detail string) {
		hbMu.Lock()
		defer hbMu.Unlock()
		hbs = append(hbs, detail)
	}

	res, err := runner.RunStage(context.Background(), spec, hb)
	if err != nil {
		t.Fatalf("RunStage = (%+v,%v), want nil error", res, err)
	}
	hbMu.Lock()
	hbCount := len(hbs)
	hbMu.Unlock()
	if hbCount != 2 {
		t.Errorf("heartbeats = %d, want 2", hbCount)
	}
	if res.ExitCode != 0 || res.DurationSeconds != 12.5 || res.ModelUsed != "Wan2.2-A14B" {
		t.Errorf("result = %+v, want exit 0, duration 12.5, model Wan2.2-A14B", res)
	}
	if got := res.OutputKeys["clip"]; got != "runs/wf-1/clips/scene_01_v1.mp4" {
		t.Errorf("OutputKeys[clip] = %q, want %q", got, "runs/wf-1/clips/scene_01_v1.mp4")
	}
	if _, statErr := os.Stat(envFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("env file still present after RunStage (stat err %v), want deleted", statErr)
	}
}

// TestDockerRunnerRunStageExitCodesAndOOM covers RunStage's exit-code classification.
//
// Pre-conditions: each subtest wires its own fake executor and result store; the inspect
// fakes answer `docker inspect --format {{.State.OOMKilled}}` with inspectStdout and
// inspectExit, and the store is left empty so exit 0 cannot find a manifest.
// Post-conditions: every contract code maps to the documented sentinel error, OOMKilled
// mirrors the contract code or the inspect verdict (a failed or non-zero inspect counts
// as OOM because --rm already reaped the container), and the env file is deleted.
func TestDockerRunnerRunStageExitCodesAndOOM(t *testing.T) {
	t.Parallel()

	spec := StageSpec{RunID: "wf-oom", Stage: StageVideo, SceneNumber: 1, Image: "wan22:latest",
		SpecS3Key: "runs/wf-oom/stages/video_1_spec.json", ResultS3Key: "runs/wf-oom/stages/video_1_result.json",
		ShmSizeGiB: 16, TimeoutSeconds: 60}

	tests := []struct {
		name          string
		streamExit    int
		inspectStdout string
		inspectExit   int
		wantErr       error
		wantOOM       bool
	}{
		{name: "exit_2", streamExit: 2, wantErr: ErrStageNonRetryable, wantOOM: false},
		{name: "exit_65", streamExit: 65, wantErr: ErrStageNonRetryable, wantOOM: false},
		{name: "exit_69", streamExit: 69, wantErr: ErrStageRetryable, wantOOM: false},
		{name: "exit_75", streamExit: 75, wantErr: ErrStageOOM, wantOOM: true},
		{name: "exit_137_inspect_true", streamExit: 137, inspectStdout: "true\n", inspectExit: 0,
			wantErr: ErrStageOOM, wantOOM: true},
		{name: "exit_137_inspect_false", streamExit: 137, inspectStdout: "false\n", inspectExit: 0,
			wantErr: ErrStageFailed, wantOOM: false},
		{name: "exit_137_inspect_removed", streamExit: 137, inspectExit: 1,
			wantErr: ErrStageOOM, wantOOM: true},
		{name: "exit_0_missing_manifest", streamExit: 0, wantErr: ErrStageResultMissing, wantOOM: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exec := &fakeCommandExecutor{
				streamFn: func(_ context.Context, _ string, _ []string, _ func(string)) (CmdResult, error) {
					return CmdResult{ExitCode: tc.streamExit}, nil
				},
				runFn: func(_ context.Context, _ string, args ...string) (CmdResult, error) {
					if len(args) > 0 && args[0] == "inspect" {
						return CmdResult{Stdout: tc.inspectStdout, ExitCode: tc.inspectExit}, nil
					}
					return CmdResult{}, nil
				},
			}
			runner := newTestDockerRunner(t, "http://127.0.0.1:8000",
				writeTestMemInfo(t, t.TempDir(), 96*1024*1024), exec, &fakeResultStore{})

			res, err := runner.RunStage(context.Background(), spec, nil)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RunStage error = %v, want error wrapping %v", err, tc.wantErr)
			}
			if res.OOMKilled != tc.wantOOM {
				t.Errorf("res.OOMKilled = %v, want %v", res.OOMKilled, tc.wantOOM)
			}
			if res.ExitCode != tc.streamExit {
				t.Errorf("res.ExitCode = %d, want %d", res.ExitCode, tc.streamExit)
			}
			if _, statErr := os.Stat(envFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("env file still present after RunStage (stat err %v), want deleted", statErr)
			}
		})
	}
}

// TestDockerRunnerRunStageContextCancel proves cancellation cleanup is not starved.
//
// Pre-conditions: the stream fake cancels the caller context, waits for the stage context
// to be done, then reports a SIGKILL exit; the run fake only answers force-remove calls.
// Post-conditions: RunStage returns an error wrapping context.Canceled, the forced
// `docker rm -f <workload>` ran on a context that was not canceled (rmCtxErr nil), and the
// env file is deleted before RunStage returns.
func TestDockerRunnerRunStageContextCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var rmMu sync.Mutex
	var rmCtxErr error

	spec := StageSpec{RunID: "wf-cancel", Stage: StageVideo, SceneNumber: 1, Image: "wan22:latest",
		SpecS3Key:   "runs/wf-cancel/stages/video_1_spec.json",
		ResultS3Key: "runs/wf-cancel/stages/video_1_result.json",
		ShmSizeGiB:  16, TimeoutSeconds: 60}
	containerName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)

	exec := &fakeCommandExecutor{
		streamFn: func(streamCtx context.Context, _ string, _ []string, _ func(string)) (CmdResult, error) {
			cancel()
			<-streamCtx.Done()
			return CmdResult{ExitCode: 137}, streamCtx.Err()
		},
		runFn: func(runCtx context.Context, _ string, args ...string) (CmdResult, error) {
			hasRM, hasForce := false, false
			for _, arg := range args {
				switch arg {
				case "rm":
					hasRM = true
				case "-f":
					hasForce = true
				}
			}
			if hasRM && hasForce {
				rmMu.Lock()
				rmCtxErr = runCtx.Err()
				rmMu.Unlock()
			}
			return CmdResult{ExitCode: 0}, nil
		},
	}

	runner := newTestDockerRunner(t, "http://127.0.0.1:8000",
		writeTestMemInfo(t, t.TempDir(), 96*1024*1024), exec, &fakeResultStore{})

	_, err := runner.RunStage(ctx, spec, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunStage error = %v, want error wrapping context.Canceled", err)
	}

	rmMu.Lock()
	gotRmCtxErr := rmCtxErr
	rmMu.Unlock()
	if gotRmCtxErr != nil {
		t.Errorf("cleanup context error = %v, want nil (force-remove must use a fresh context)", gotRmCtxErr)
	}

	calls := exec.Calls()
	for _, needle := range []string{"rm", "-f", containerName} {
		if !recordsCommand(calls, needle) {
			t.Errorf("no recorded Run call carried %q; force-remove argv missing from %v", needle, calls)
		}
	}
	if _, statErr := os.Stat(envFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("env file still present after RunStage (stat err %v), want deleted", statErr)
	}
}

// TestDockerRunnerRestoreLLM covers every RestoreLLM branch and its lock hygiene.
//
// Pre-conditions: each subtest builds its own runner over a private runtime directory with
// millisecond probe, stop and restore timeouts, and seeds the GPU lock with writeLockFile
// when the branch is expected to consume it. The fake vLLM service answers per subtest:
// POST /wake_up with 200 and GET /v1/models with a scripted status sequence; the systemd
// subtest drives a fake executor that records its argv.
// Post-conditions: sleep_l2 wakes the service and deletes the lock; systemd_stop runs
// `systemctl start vllm-qwen38.service` once, waits for readiness and deletes the lock; a
// readiness timeout returns an ErrLLMRestoreFailed error and keeps gpu-lock.json on disk
// for a later retry; already_paused clears only the lock and never probes the service; and
// an unsupported mode returns ErrLLMRestoreFailed with no service or command activity.
func TestDockerRunnerRestoreLLM(t *testing.T) {
	t.Parallel()

	t.Run("sleep_l2", func(t *testing.T) {
		var mu sync.Mutex
		wakeUps, models := 0, 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/wake_up":
				wakeUps++
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
				models++
				if models == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		runner := newTestDockerRunner(t, srv.URL,
			writeTestMemInfo(t, t.TempDir(), 90*1024*1024), &fakeCommandExecutor{}, &fakeResultStore{})
		if err := writeLockFile(runner.cfg.RuntimeDir,
			GPULockState{PauseMode: PauseModeSleepL2, PID: os.Getpid(), AcquiredAt: time.Unix(1700000000, 0).UTC()}); err != nil {
			t.Fatalf("writeLockFile: %v", err)
		}

		if err := runner.RestoreLLM(context.Background(), PauseModeSleepL2); err != nil {
			t.Fatalf("RestoreLLM(%q) = %v, want nil", PauseModeSleepL2, err)
		}

		mu.Lock()
		gotWakeUps, gotModels := wakeUps, models
		mu.Unlock()
		if gotWakeUps != 1 {
			t.Errorf("wake_up calls = %d, want 1", gotWakeUps)
		}
		if gotModels < 2 {
			t.Errorf("v1/models calls = %d, want at least 2 (503 then 200)", gotModels)
		}
		if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("gpu-lock.json still present after restore (stat err %v), want deleted", statErr)
		}
	})

	t.Run("systemd_stop", func(t *testing.T) {
		var srvMu sync.Mutex
		var modelCalls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
				srvMu.Lock()
				modelCalls++
				srvMu.Unlock()
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		var cmdMu sync.Mutex
		var startArgv []string
		exec := &fakeCommandExecutor{runFn: func(_ context.Context, name string, args ...string) (CmdResult, error) {
			joined := strings.Join(append([]string{name}, args...), " ")
			if !strings.Contains(joined, "systemctl") || !strings.Contains(joined, "start") ||
				!strings.Contains(joined, "vllm-qwen38.service") {
				t.Errorf("unexpected command %q, want `systemctl start vllm-qwen38.service`", joined)
			}
			cmdMu.Lock()
			startArgv = append([]string(nil), args...)
			cmdMu.Unlock()
			return CmdResult{ExitCode: 0}, nil
		}}

		runner := newTestDockerRunner(t, srv.URL,
			writeTestMemInfo(t, t.TempDir(), 90*1024*1024), exec, &fakeResultStore{})
		if err := writeLockFile(runner.cfg.RuntimeDir,
			GPULockState{PauseMode: PauseModeSystemdStop, PID: os.Getpid(), ServiceName: "vllm-qwen38.service"}); err != nil {
			t.Fatalf("writeLockFile: %v", err)
		}

		if err := runner.RestoreLLM(context.Background(), PauseModeSystemdStop); err != nil {
			t.Fatalf("RestoreLLM(%q) = %v, want nil", PauseModeSystemdStop, err)
		}

		cmdMu.Lock()
		gotArgv := append([]string(nil), startArgv...)
		cmdMu.Unlock()
		if !recordsCommand(exec.Calls(), "start") {
			t.Errorf("no recorded Run call carried \"start\"; systemctl start argv missing from %v", exec.Calls())
		}
		if !recordsCommand(exec.Calls(), "vllm-qwen38.service") {
			t.Errorf("recorded start argv = %v, want the unit name vllm-qwen38.service", gotArgv)
		}
		srvMu.Lock()
		gotModelCalls := modelCalls
		srvMu.Unlock()
		if gotModelCalls == 0 {
			t.Errorf("v1/models calls = 0, want the readiness probe to have run")
		}
		if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("gpu-lock.json still present after restore (stat err %v), want deleted", statErr)
		}
	})

	t.Run("timeout_preserves_lock", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		runner := newTestDockerRunner(t, srv.URL,
			writeTestMemInfo(t, t.TempDir(), 90*1024*1024), &fakeCommandExecutor{}, &fakeResultStore{})
		if err := writeLockFile(runner.cfg.RuntimeDir,
			GPULockState{PauseMode: PauseModeSystemdStop, PID: os.Getpid(), ServiceName: "vllm-qwen38.service"}); err != nil {
			t.Fatalf("writeLockFile: %v", err)
		}

		err := runner.RestoreLLM(context.Background(), PauseModeSystemdStop)
		if !errors.Is(err, ErrLLMRestoreFailed) {
			t.Fatalf("RestoreLLM(%q) error = %v, want error wrapping ErrLLMRestoreFailed", PauseModeSystemdStop, err)
		}
		if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); statErr != nil {
			t.Errorf("gpu-lock.json removed after a restore timeout (stat err %v), want preserved for a retry", statErr)
		}
		if state, readErr := readLockFile(runner.cfg.RuntimeDir); readErr != nil || state.PauseMode != PauseModeSystemdStop {
			t.Errorf("readLockFile = (%+v,%v), want pause mode %q preserved", state, readErr, PauseModeSystemdStop)
		}
	})

	t.Run("already_paused", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		srv.Close()

		exec := &fakeCommandExecutor{}
		runner := newTestDockerRunner(t, srv.URL,
			writeTestMemInfo(t, t.TempDir(), 90*1024*1024), exec, &fakeResultStore{})
		if err := writeLockFile(runner.cfg.RuntimeDir,
			GPULockState{PauseMode: PauseModeAlreadyPaused, PID: os.Getpid()}); err != nil {
			t.Fatalf("writeLockFile: %v", err)
		}

		if err := runner.RestoreLLM(context.Background(), PauseModeAlreadyPaused); err != nil {
			t.Fatalf("RestoreLLM(%q) = %v, want nil", PauseModeAlreadyPaused, err)
		}
		if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("gpu-lock.json still present after restore (stat err %v), want deleted", statErr)
		}
		if len(exec.Calls()) != 0 {
			t.Errorf("recorded commands = %+v, want none for an already-paused restore", exec.Calls())
		}
	})

	t.Run("unsupported_mode", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		srv.Close()

		exec := &fakeCommandExecutor{}
		runner := newTestDockerRunner(t, srv.URL,
			writeTestMemInfo(t, t.TempDir(), 90*1024*1024), exec, &fakeResultStore{})

		err := runner.RestoreLLM(context.Background(), PauseModeK8sScaleZero)
		if !errors.Is(err, ErrLLMRestoreFailed) {
			t.Fatalf("RestoreLLM(%q) error = %v, want error wrapping ErrLLMRestoreFailed", PauseModeK8sScaleZero, err)
		}
		if len(exec.Calls()) != 0 {
			t.Errorf("recorded commands = %+v, want none for an unsupported mode", exec.Calls())
		}
		if _, statErr := os.Stat(lockFilePath(runner.cfg.RuntimeDir)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("gpu-lock.json created by an unsupported restore (stat err %v), want absent", statErr)
		}
	})
}

// TestDockerRunnerConcurrencyRace hammers the runner from many goroutines at once.
//
// Pre-conditions: the fake service accepts /sleep, /is_sleeping, /wake_up and /v1/models;
// 90 GiB is available; the store serves a success manifest for every per-run result key;
// the fake executor streams one valid progress line and exits 0. Eight goroutines each run
// PauseLLM, then RunStage under a distinct run id (wf-c-0 .. wf-c-7), then RestoreLLM.
// Post-conditions: every worker completes without error, each stage reports exit 0 with
// its manifest output key, exactly eight Stream calls are recorded, every heartbeat lands,
// and the run is clean under `go test -race` (no data race on the shared executor, store,
// heartbeat sink or the lifecycle-protected runtime directory).
func TestDockerRunnerConcurrencyRace(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/sleep":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/is_sleeping":
			_, _ = w.Write([]byte(`{"is_sleeping":true}`))
		case r.Method == http.MethodPost && r.URL.Path == "/wake_up":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	memPath := writeTestMemInfo(t, t.TempDir(), 90*1024*1024)

	const workers = 8
	const wantOutputKey = "runs/wf-c/out.wav"

	manifest := StageResultManifest{
		ExitCode:        0,
		DurationSeconds: 1.0,
		PeakMemoryGiB:   10,
		ModelUsed:       "m",
		Outputs:         map[string]StageOutputMeta{"out": {Key: wantOutputKey}},
	}
	payload, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	payloads := make(map[string][]byte, workers)
	specs := make([]StageSpec, workers)
	for i := 0; i < workers; i++ {
		runID := fmt.Sprintf("wf-c-%d", i)
		resultKey := fmt.Sprintf("runs/%s/stages/tts_1_result.json", runID)
		payloads[resultKey] = payload
		specs[i] = StageSpec{RunID: runID, Stage: StageTTS, SceneNumber: 1, Image: "kokoro:latest",
			SpecS3Key: fmt.Sprintf("runs/%s/stages/tts_1_spec.json", runID), ResultS3Key: resultKey,
			ShmSizeGiB: MinShmSizeGiB, TimeoutSeconds: 30}
	}
	store := &fakeResultStore{payloads: payloads}

	progressLine := `{"type":"progress","stage":"tts","scene":1,"step":1,"total_steps":1,` +
		`"mem_gib":2.5,"elapsed_sec":0.5,"message":"synthesize"}`
	exec := &fakeCommandExecutor{streamFn: func(_ context.Context, _ string, _ []string, onLine func(string)) (CmdResult, error) {
		onLine(progressLine)
		return CmdResult{Stdout: "done"}, nil
	}}

	runner := newTestDockerRunner(t, srv.URL, memPath, exec, store)

	var hbMu sync.Mutex
	hbCount := 0
	heartbeat := func(_ string) {
		hbMu.Lock()
		defer hbMu.Unlock()
		hbCount++
	}

	var errMu sync.Mutex
	var failures []string
	record := func(op string, err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		defer errMu.Unlock()
		failures = append(failures, fmt.Sprintf("%s: %v", op, err))
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx := context.Background()

			mode, pauseErr := runner.PauseLLM(ctx)
			if pauseErr != nil {
				record("PauseLLM", pauseErr)
				return
			}
			if !mode.Valid() {
				record("PauseLLM", fmt.Errorf("returned invalid pause mode %q", mode))
				return
			}

			res, runErr := runner.RunStage(ctx, specs[idx], heartbeat)
			if runErr != nil {
				record("RunStage", runErr)
				return
			}
			if res.ExitCode != 0 {
				record("RunStage", fmt.Errorf("exit code = %d, want 0", res.ExitCode))
			}
			if res.ModelUsed != "m" {
				record("RunStage", fmt.Errorf("model = %q, want \"m\"", res.ModelUsed))
			}
			if got := res.OutputKeys["out"]; got != wantOutputKey {
				record("RunStage", fmt.Errorf("OutputKeys[out] = %q, want %q", got, wantOutputKey))
			}

			record("RestoreLLM", runner.RestoreLLM(ctx, mode))
		}(i)
	}
	wg.Wait()

	errMu.Lock()
	gotFailures := append([]string(nil), failures...)
	errMu.Unlock()
	for _, f := range gotFailures {
		t.Errorf("concurrent worker failure: %s", f)
	}

	streamCalls := 0
	for _, call := range exec.Calls() {
		if call.Method == "Stream" {
			streamCalls++
		}
	}
	if streamCalls != workers {
		t.Errorf("Stream calls = %d, want %d", streamCalls, workers)
	}

	hbMu.Lock()
	gotHeartbeats := hbCount
	hbMu.Unlock()
	if gotHeartbeats == 0 {
		t.Errorf("heartbeats = 0, want at least one progress heartbeat per worker")
	}
}

// TestDefaultHeartbeatIntervalAndKeepaliveTick verifies that the default heartbeat
// cadence is 15s and that the background keepalive loop ticks at half-interval so
// a silent gap after an early stdout event emits within 1.5x HeartbeatInterval.
//
// Pre-conditions: HeartbeatInterval=20ms and a Stream stub pausing 35ms after t=0 progress.
// Post-conditions: DefaultHeartbeatInterval == 15s and at least 2 heartbeats fire before exit.
func TestDefaultHeartbeatIntervalAndKeepaliveTick(t *testing.T) {
	t.Parallel()

	if DefaultHeartbeatInterval != 15*time.Second {
		t.Fatalf("DefaultHeartbeatInterval = %v, want 15s", DefaultHeartbeatInterval)
	}
	if got := keepaliveTickInterval(DefaultHeartbeatInterval); got != 7500*time.Millisecond {
		t.Fatalf("keepaliveTickInterval(15s) = %v, want 7.5s", got)
	}
	if got := keepaliveTickInterval(time.Millisecond); got != time.Millisecond {
		t.Fatalf("keepaliveTickInterval(1ms) = %v, want 1ms", got)
	}

	spec := StageSpec{
		RunID:          "run-ka-1",
		Stage:          StageTTS,
		SceneNumber:    1,
		Image:          "ghcr.io/paulojauregui/youtube-factory-ml-tts:latest",
		SpecS3Key:      "runs/run-ka-1/tts_spec.json",
		ResultS3Key:    "runs/run-ka-1/tts_result.json",
		ShmSizeGiB:     MinShmSizeGiB,
		TimeoutSeconds: 60,
	}
	manifest := StageResultManifest{
		ExitCode:        0,
		DurationSeconds: 0.1,
		PeakMemoryGiB:   6.2,
		ModelUsed:       "orpheus",
		Outputs:         map[string]StageOutputMeta{"narration": {Key: "runs/run-ka-1/narration.wav", SHA256: "abc", SizeBytes: 128}},
	}
	payload, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	store := &fakeResultStore{payloads: map[string][]byte{spec.ResultS3Key: payload}}
	exec := &fakeCommandExecutor{
		streamFn: func(_ context.Context, _ string, _ []string, onLine func(string)) (CmdResult, error) {
			onLine(`{"type":"progress","stage":"tts","scene":1,"step":1,"total_steps":7,"mem_gib":6.2,"elapsed_sec":0.1}`)
			time.Sleep(35 * time.Millisecond)
			return CmdResult{ExitCode: 0}, nil
		},
	}
	runner := newTestDockerRunner(
		t,
		"http://127.0.0.1:8000",
		writeTestMemInfo(t, t.TempDir(), 90*1024*1024),
		exec,
		store,
		WithNowFunc(time.Now),
	)
	runner.cfg.HeartbeatInterval = 20 * time.Millisecond

	var mu sync.Mutex
	hbCount := 0
	if _, err := runner.RunStage(context.Background(), spec, func(string) {
		mu.Lock()
		hbCount++
		mu.Unlock()
	}); err != nil {
		t.Fatalf("RunStage = %v, want nil", err)
	}

	mu.Lock()
	got := hbCount
	mu.Unlock()
	if got < 2 {
		t.Fatalf("heartbeat count = %d, want >= 2 within 1.5x interval", got)
	}
}

// TestDockerRunnerLLMPauseModeNone verifies that LLM_PAUSE_MODE=none makes
// PauseLLM and RestoreLLM no-ops returning PauseModeNone without issuing HTTP
// probes, systemctl commands or lock file writes, and rejects unknown modes.
func TestDockerRunnerLLMPauseModeNone(t *testing.T) {
	t.Parallel()

	if !PauseModeNone.Valid() {
		t.Fatal("PauseModeNone.Valid() = false, want true")
	}

	httpCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls++
		http.Error(w, "unexpected http call", http.StatusInternalServerError)
	}))
	defer srv.Close()

	exec := &fakeCommandExecutor{}
	runtimeDir := t.TempDir()
	cfg := DockerRunnerConfig{
		VLLMBaseURL:     srv.URL,
		LLMPauseMode:    config.LLMPauseModeNone,
		AIModelsHostDir: t.TempDir(),
		RuntimeDir:      runtimeDir,
		MemInfoPath:     writeTestMemInfo(t, t.TempDir(), 10*1024*1024),
		S3Endpoint:      "http://127.0.0.1:8333",
		S3Bucket:        "youtube-factory",
		S3AccessKey:     testS3AccessKey,
		S3SecretKey:     testS3SecretKey,
		ResultStore:     &fakeResultStore{},
	}
	runner, err := NewDockerRunner(cfg, WithCommandExecutor(exec), WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatalf("NewDockerRunner(none): %v", err)
	}

	mode, err := runner.PauseLLM(context.Background())
	if err != nil {
		t.Fatalf("PauseLLM(none) err = %v, want nil", err)
	}
	if mode != PauseModeNone {
		t.Fatalf("PauseLLM(none) mode = %q, want %q", mode, PauseModeNone)
	}
	if err := runner.RestoreLLM(context.Background(), mode); err != nil {
		t.Fatalf("RestoreLLM(none) err = %v, want nil", err)
	}
	if httpCalls != 0 {
		t.Fatalf("httpCalls = %d, want 0", httpCalls)
	}
	if calls := exec.Calls(); len(calls) != 0 {
		t.Fatalf("exec calls = %+v, want none", calls)
	}
	if _, err := readLockFile(runtimeDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lock file err = %v, want os.ErrNotExist", err)
	}

	badCfg := cfg
	badCfg.LLMPauseMode = "bogus"
	if _, err := NewDockerRunner(badCfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewDockerRunner(bogus) err = %v, want ErrInvalidConfig", err)
	}
}
