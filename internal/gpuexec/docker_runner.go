package gpuexec

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// Defaults used by DockerRunner when DockerRunnerConfig leaves a field zero.
//
// Pre-conditions: none; these are compile-time constants.
// Post-conditions: each value is a safe fallback, and LockFileName/EnvFileName name the
// artefacts written under RuntimeDir.
const (
	DefaultVLLMBaseURL     = "http://127.0.0.1:8000"
	DefaultVLLMServiceName = "vllm-qwen38.service"
	DefaultAIModelsHostDir = "/var/lib/ai-models"
	DefaultRuntimeDir      = "/run/youtube-factory"
	DefaultMemInfoPath     = "/proc/meminfo"
	DefaultDockerBinary    = "docker"
	DefaultSudoBinary      = "sudo"
	DefaultSystemctlBinary = "/usr/bin/systemctl"
	DefaultTmpfsSize       = "8g"
	DefaultProbeTimeout    = 2 * time.Second
	DefaultStopWaitTimeout = 60 * time.Second
	DefaultRestoreTimeout  = 6 * time.Minute
	DefaultPollInterval    = 1 * time.Second
	LockFileName           = "gpu-lock.json"
	EnvFileName            = "s3.env"
)

const (
	streamLineBufBytes = 1 << 20
	maxStderrBytes     = 64 << 10
)

// CmdResult captures a completed command invocation.
//
// Pre-conditions: populated only by CommandExecutor implementations.
// Post-conditions: Stdout/Stderr hold captured output and ExitCode is the process status
// (0 on success, -1 when no status was obtainable).
type CmdResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// CommandExecutor abstracts process execution so runners can be unit tested.
//
// Pre-conditions: callers pass a non-nil context, a resolvable program name and argv.
// Post-conditions: Run returns once the process exits; Stream emits each complete stdout
// line to onStdoutLine as it is produced.
type CommandExecutor interface {
	Run(ctx context.Context, name string, args ...string) (CmdResult, error)
	Stream(ctx context.Context, name string, args []string, onStdoutLine func(line string)) (CmdResult, error)
}

// execCommandExecutor is the default CommandExecutor backed by os/exec.
type execCommandExecutor struct{}

// Run executes name with args and returns the collected output.
//
// Pre-conditions: ctx is non-nil; name resolves to an executable.
// Post-conditions: a non-nil error is returned for spawn failures or non-zero exit, while
// CmdResult still carries whatever output was captured.
func (execCommandExecutor) Run(ctx context.Context, name string, args ...string) (CmdResult, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	res := CmdResult{Stdout: stdout.String(), Stderr: truncateBytes(stderr.String(), maxStderrBytes)}
	if err != nil {
		res.ExitCode = exitCodeOf(err)
		return res, err
	}
	return res, nil
}

// Stream executes name with args, forwarding stdout lines while the process runs.
//
// Pre-conditions: ctx is non-nil; name resolves to an executable; onStdoutLine may be nil.
// Post-conditions: stdout is fully drained before Wait so the child cannot block on a full
// pipe and no line is lost; stderr is capped at 64 KiB.
func (execCommandExecutor) Stream(ctx context.Context, name string, args []string, onStdoutLine func(line string)) (CmdResult, error) {
	cmd := exec.CommandContext(ctx, name, args...)

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return CmdResult{ExitCode: -1}, fmt.Errorf("gpuexec: stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return CmdResult{ExitCode: -1}, fmt.Errorf("gpuexec: start %s: %w", name, err)
	}

	scanner := bufio.NewScanner(stdoutPipe)
	scanner.Buffer(make([]byte, 0, streamLineBufBytes), streamLineBufBytes)
	var lines []string
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		if onStdoutLine != nil {
			onStdoutLine(line)
		}
	}
	scanErr := scanner.Err()
	// Drain any trailing bytes so the child is never blocked on the pipe before Wait.
	_, _ = io.Copy(io.Discard, stdoutPipe)

	waitErr := cmd.Wait()

	res := CmdResult{Stdout: strings.Join(lines, "\n"), Stderr: truncateBytes(stderr.String(), maxStderrBytes)}
	if waitErr != nil {
		res.ExitCode = exitCodeOf(waitErr)
		return res, waitErr
	}
	if scanErr != nil {
		res.ExitCode = -1
		return res, fmt.Errorf("gpuexec: read stdout: %w", scanErr)
	}
	return res, nil
}

// exitCodeOf maps an exec error to a process exit code.
//
// Pre-conditions: err is non-nil.
// Post-conditions: returns the child status when err is an *exec.ExitError, else -1.
func exitCodeOf(err error) int {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

// DockerRunnerConfig holds the resolved settings for DockerRunner.
//
// Pre-conditions: accepted only after NewDockerRunner validation.
// Post-conditions: paths are absolute, URLs parseable, identifiers non-empty, and secrets
// are excluded from JSON encoding.
type DockerRunnerConfig struct {
	VLLMBaseURL        string        `json:"vllm_base_url"`
	VLLMServiceName    string        `json:"vllm_service_name"`
	LLMPauseMode       string        `json:"llm_pause_mode,omitempty"`
	AIModelsHostDir    string        `json:"ai_models_host_dir"`
	RuntimeDir         string        `json:"runtime_dir"`
	MemInfoPath        string        `json:"meminfo_path"`
	DockerBinary       string        `json:"docker_binary"`
	SudoBinary         string        `json:"sudo_binary"`
	SystemctlBinary    string        `json:"systemctl_binary"`
	MinMemAvailableGiB float64       `json:"min_mem_available_gib"`
	ProbeTimeout       time.Duration `json:"probe_timeout"`
	StopWaitTimeout    time.Duration `json:"stop_wait_timeout"`
	RestoreTimeout     time.Duration `json:"restore_timeout"`
	PollInterval       time.Duration `json:"poll_interval"`
	HeartbeatInterval  time.Duration `json:"heartbeat_interval"`
	TmpfsSize          string        `json:"tmpfs_size"`
	ContainerUser      string        `json:"container_user"`
	S3Endpoint         string        `json:"s3_endpoint"`
	S3Bucket           string        `json:"s3_bucket"`
	S3AccessKey        string        `json:"-"`
	S3SecretKey        string        `json:"-"`
	ResultStore        ResultStore   `json:"-"`
}

// DockerRunnerConfigFromApp projects application config onto the runner config.
//
// Pre-conditions: cfg may be zero-valued; store may be nil (rejected by NewDockerRunner).
// Post-conditions: app-provided overrides are copied verbatim and every other field is
// left zero so NewDockerRunner applies its own defaults.
func DockerRunnerConfigFromApp(cfg config.Config, store ResultStore) DockerRunnerConfig {
	return DockerRunnerConfig{
		VLLMBaseURL:     cfg.GPUWindow.VLLMBaseURL,
		VLLMServiceName: cfg.GPUWindow.VLLMServiceName,
		LLMPauseMode:    cfg.GPUWindow.LLMPauseMode,
		AIModelsHostDir: cfg.GPUWindow.AIModelsHostDir,
		S3Endpoint:      cfg.S3.Endpoint,
		S3Bucket:        cfg.S3.Bucket,
		S3AccessKey:     cfg.S3.AccessKey,
		S3SecretKey:     cfg.S3.SecretKey,
		ResultStore:     store,
	}
}

// DockerRunnerOption customises a DockerRunner at construction time.
//
// Pre-conditions: options are applied in order by NewDockerRunner.
// Post-conditions: nil and typed-nil arguments are ignored, keeping the default.
type DockerRunnerOption func(*DockerRunner)

// WithCommandExecutor overrides the process executor.
//
// Pre-conditions: executor may be nil or a typed nil, in which case it is ignored.
// Post-conditions: the runner uses executor for all subsequent command invocations.
func WithCommandExecutor(executor CommandExecutor) DockerRunnerOption {
	return func(r *DockerRunner) {
		if executor == nil || isTypedNil(executor) {
			return
		}
		r.exec = executor
	}
}

// WithHTTPClient overrides the client used for LLM probes.
//
// Pre-conditions: client may be nil, in which case it is ignored.
// Post-conditions: the runner uses client for all LLM health requests.
func WithHTTPClient(client *http.Client) DockerRunnerOption {
	return func(r *DockerRunner) {
		if client == nil {
			return
		}
		r.httpClient = client
	}
}

// WithNowFunc overrides the clock used for lock timestamps.
//
// Pre-conditions: now may be nil, in which case it is ignored.
// Post-conditions: the runner calls now whenever it needs the current time.
func WithNowFunc(now func() time.Time) DockerRunnerOption {
	return func(r *DockerRunner) {
		if now == nil {
			return
		}
		r.now = now
	}
}

// WithSleepFunc overrides the interruptible sleep used while polling.
//
// Pre-conditions: sleep may be nil, in which case it is ignored.
// Post-conditions: the runner calls sleep to wait between polls, honouring ctx.
func WithSleepFunc(sleep func(context.Context, time.Duration) error) DockerRunnerOption {
	return func(r *DockerRunner) {
		if sleep == nil {
			return
		}
		r.sleep = sleep
	}
}

// DockerRunner executes GPU stages inside containers and owns the LLM lifecycle.
//
// Pre-conditions: constructed via NewDockerRunner with a validated config.
// Post-conditions: all fields are immutable after construction except lifecycleMu, which
// serialises pause/restore transitions.
type DockerRunner struct {
	cfg         DockerRunnerConfig
	s3AccessKey string
	s3SecretKey string
	exec        CommandExecutor
	httpClient  *http.Client
	now         func() time.Time
	sleep       func(context.Context, time.Duration) error
	lifecycleMu sync.Mutex
}

var _ Runner = (*DockerRunner)(nil)

// NewDockerRunner validates cfg and returns a ready runner.
//
// Pre-conditions: cfg carries a non-nil ResultStore, absolute AIModelsHostDir and
// RuntimeDir, parseable VLLMBaseURL and S3Endpoint, a sane VLLMServiceName, and non-empty
// S3 credentials free of CR/LF/NUL. Zero values fall back to defaults; negative numbers or
// durations are rejected.
// Post-conditions: on success every cfg field is populated and secrets live only in
// unexported runner fields; on failure the runner is nil and the error wraps ErrInvalidConfig.
func NewDockerRunner(cfg DockerRunnerConfig, opts ...DockerRunnerOption) (*DockerRunner, error) {
	if err := normalizeConfig(&cfg); err != nil {
		return nil, err
	}

	r := &DockerRunner{
		cfg:         cfg,
		s3AccessKey: cfg.S3AccessKey,
		s3SecretKey: cfg.S3SecretKey,
		exec:        execCommandExecutor{},
		httpClient:  &http.Client{Timeout: cfg.ProbeTimeout},
		now:         time.Now,
		sleep:       defaultSleep,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(r)
	}
	return r, nil
}

// normalizeConfig fills defaults into cfg and validates the result in place.
//
// Pre-conditions: cfg is non-nil.
// Post-conditions: returns nil only when cfg is fully populated and valid; every failure
// wraps ErrInvalidConfig and never echoes secret values.
func normalizeConfig(cfg *DockerRunnerConfig) error {
	applyConfigDefaults(cfg)

	if cfg.MinMemAvailableGiB < 0 {
		return fmt.Errorf("%w: min_mem_available_gib must be >= 0", ErrInvalidConfig)
	}
	durations := []struct {
		name string
		dur  time.Duration
	}{
		{"probe_timeout", cfg.ProbeTimeout},
		{"stop_wait_timeout", cfg.StopWaitTimeout},
		{"restore_timeout", cfg.RestoreTimeout},
		{"poll_interval", cfg.PollInterval},
		{"heartbeat_interval", cfg.HeartbeatInterval},
	}
	for _, d := range durations {
		if d.dur < 0 {
			return fmt.Errorf("%w: %s must be >= 0", ErrInvalidConfig, d.name)
		}
	}

	if _, err := parseHTTPURL(cfg.VLLMBaseURL, "vllm_base_url"); err != nil {
		return err
	}
	cfg.VLLMBaseURL = strings.TrimRight(cfg.VLLMBaseURL, "/")

	if cfg.S3Endpoint == "" {
		return fmt.Errorf("%w: s3_endpoint is required", ErrInvalidConfig)
	}
	if _, err := parseHTTPURL(cfg.S3Endpoint, "s3_endpoint"); err != nil {
		return err
	}

	if err := validateAbsPath(cfg.AIModelsHostDir, "ai_models_host_dir"); err != nil {
		return err
	}
	if err := validateAbsPath(cfg.RuntimeDir, "runtime_dir"); err != nil {
		return err
	}
	if err := validateUnitName(cfg.VLLMServiceName); err != nil {
		return err
	}
	switch cfg.LLMPauseMode {
	case config.LLMPauseModeAuto, config.LLMPauseModeNone:
	default:
		return fmt.Errorf("%w: llm_pause_mode must be %q or %q, got %q",
			ErrInvalidConfig, config.LLMPauseModeAuto, config.LLMPauseModeNone, cfg.LLMPauseMode)
	}

	if strings.TrimSpace(cfg.S3Bucket) == "" {
		return fmt.Errorf("%w: s3_bucket is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.S3AccessKey) == "" {
		return fmt.Errorf("%w: s3_access_key is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.S3SecretKey) == "" {
		return fmt.Errorf("%w: s3_secret_key is required", ErrInvalidConfig)
	}
	if hasUnsafeByte(cfg.S3AccessKey) {
		return fmt.Errorf("%w: s3_access_key contains CR, LF or NUL", ErrInvalidConfig)
	}
	if hasUnsafeByte(cfg.S3SecretKey) {
		return fmt.Errorf("%w: s3_secret_key contains CR, LF or NUL", ErrInvalidConfig)
	}

	if cfg.ResultStore == nil || isTypedNil(cfg.ResultStore) {
		return fmt.Errorf("%w: ResultStore is required", ErrInvalidConfig)
	}
	return nil
}

// applyConfigDefaults replaces zero values in cfg with package defaults.
//
// Pre-conditions: cfg is non-nil.
// Post-conditions: no string, duration or float field of cfg is zero; negative values are
// left untouched so the caller can reject them.
func applyConfigDefaults(cfg *DockerRunnerConfig) {
	strDefaults := []struct {
		dst        *string
		defaultVal string
	}{
		{&cfg.VLLMBaseURL, DefaultVLLMBaseURL},
		{&cfg.VLLMServiceName, DefaultVLLMServiceName},
		{&cfg.LLMPauseMode, config.LLMPauseModeAuto},
		{&cfg.AIModelsHostDir, DefaultAIModelsHostDir},
		{&cfg.RuntimeDir, DefaultRuntimeDir},
		{&cfg.MemInfoPath, DefaultMemInfoPath},
		{&cfg.DockerBinary, DefaultDockerBinary},
		{&cfg.SudoBinary, DefaultSudoBinary},
		{&cfg.SystemctlBinary, DefaultSystemctlBinary},
		{&cfg.TmpfsSize, DefaultTmpfsSize},
		{&cfg.ContainerUser, DefaultContainerUser},
	}
	for _, s := range strDefaults {
		if *s.dst == "" {
			*s.dst = s.defaultVal
		}
	}

	if cfg.MinMemAvailableGiB == 0 {
		cfg.MinMemAvailableGiB = DefaultMinMemAvailableGiB
	}
	if cfg.ProbeTimeout == 0 {
		cfg.ProbeTimeout = DefaultProbeTimeout
	}
	if cfg.StopWaitTimeout == 0 {
		cfg.StopWaitTimeout = DefaultStopWaitTimeout
	}
	if cfg.RestoreTimeout == 0 {
		cfg.RestoreTimeout = DefaultRestoreTimeout
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = DefaultHeartbeatInterval
	}
}

// parseHTTPURL validates that raw is an http/https URL carrying a host.
//
// Pre-conditions: field names the config key used for error reporting.
// Post-conditions: returns raw unchanged on success, otherwise an ErrInvalidConfig error.
func parseHTTPURL(raw, field string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %v", ErrInvalidConfig, field, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("%w: %s scheme must be http or https", ErrInvalidConfig, field)
	}
	if u.Host == "" {
		return "", fmt.Errorf("%w: %s host is empty", ErrInvalidConfig, field)
	}
	return raw, nil
}

// validateAbsPath checks that path is absolute and free of control characters.
//
// Pre-conditions: field names the config key used for error reporting.
// Post-conditions: returns nil only for an absolute, control-char-free path.
func validateAbsPath(path, field string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("%w: %s must be an absolute path", ErrInvalidConfig, field)
	}
	if strings.IndexFunc(path, isControlRune) >= 0 {
		return fmt.Errorf("%w: %s contains control characters", ErrInvalidConfig, field)
	}
	return nil
}

// validateUnitName checks that name is safe to pass to systemctl as argv.
//
// Pre-conditions: none.
// Post-conditions: returns nil only for a non-empty name without whitespace, control
// characters or a leading dash.
func validateUnitName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: vllm_service_name is required", ErrInvalidConfig)
	}
	if strings.HasPrefix(name, "-") {
		return fmt.Errorf("%w: vllm_service_name must not start with '-'", ErrInvalidConfig)
	}
	if strings.ContainsAny(name, " \t\n\v\f\r") || strings.IndexFunc(name, isControlRune) >= 0 {
		return fmt.Errorf("%w: vllm_service_name contains whitespace or control characters", ErrInvalidConfig)
	}
	return nil
}

// isControlRune reports whether r is a C0 control character or DEL.
//
// Pre-conditions: none.
// Post-conditions: returns true for r < 0x20 or r == 0x7f.
func isControlRune(r rune) bool {
	return r < 0x20 || r == 0x7f
}

// hasUnsafeByte reports whether s contains CR, LF or NUL.
//
// Pre-conditions: none.
// Post-conditions: used to reject credential injection without exposing the value.
func hasUnsafeByte(s string) bool {
	return strings.ContainsRune(s, '\r') || strings.ContainsRune(s, '\n') || strings.ContainsRune(s, 0)
}

// GPULockState is the on-disk record of an acquired GPU window.
//
// Pre-conditions: written atomically by writeLockFile.
// Post-conditions: readers can reconstruct the pause mode, owning PID, acquisition time
// and stopped service.
type GPULockState struct {
	PauseMode   PauseMode `json:"pause_mode"`
	PID         int       `json:"pid"`
	AcquiredAt  time.Time `json:"acquired_at"`
	ServiceName string    `json:"service_name"`
}

// ParseMemAvailableGiB reads MemAvailable from a meminfo-formatted reader.
//
// Pre-conditions: r yields lines, at most one of which starts with "MemAvailable:" followed
// by an integer kB value.
// Post-conditions: returns that value converted to GiB, or an error when the field is
// absent or malformed.
func ParseMemAvailableGiB(r io.Reader) (float64, error) {
	if r == nil {
		return 0, errors.New("gpuexec: nil meminfo reader")
	}
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "MemAvailable:") {
			continue
		}
		fields := strings.Fields(strings.TrimSpace(strings.TrimPrefix(line, "MemAvailable:")))
		if len(fields) == 0 {
			return 0, errors.New("gpuexec: meminfo: empty MemAvailable value")
		}
		kb, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return 0, fmt.Errorf("gpuexec: meminfo: parse MemAvailable: %w", err)
		}
		if kb < 0 {
			return 0, fmt.Errorf("gpuexec: meminfo: negative MemAvailable %v", kb)
		}
		return kb / (1024 * 1024), nil
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("gpuexec: read meminfo: %w", err)
	}
	return 0, errors.New("gpuexec: meminfo: MemAvailable field not found")
}

// lockFilePath returns the lock file path under dir.
//
// Pre-conditions: dir is a directory path.
// Post-conditions: result is dir joined with LockFileName.
func lockFilePath(dir string) string {
	return filepath.Join(dir, LockFileName)
}

// envFilePath returns the S3 env file path under dir.
//
// Pre-conditions: dir is a directory path.
// Post-conditions: result is dir joined with EnvFileName.
func envFilePath(dir string) string {
	return filepath.Join(dir, EnvFileName)
}

// writeLockFile atomically persists state to dir/LockFileName.
//
// Pre-conditions: dir is an absolute path usable by the current user.
// Post-conditions: dir exists with mode 0700, the lock file exists with mode 0600 holding
// the JSON encoding of state, and a crash mid-write leaves any previous file intact.
func writeLockFile(dir string, state GPULockState) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("gpuexec: mkdir lock dir: %w", err)
	}
	payload, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("gpuexec: encode lock: %w", err)
	}
	payload = append(payload, '\n')

	tmp, err := os.CreateTemp(dir, ".gpu-lock-*.tmp")
	if err != nil {
		return fmt.Errorf("gpuexec: create temp lock: %w", err)
	}
	tmpName := tmp.Name()
	abort := func(cause error) error {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return cause
	}

	if _, err := tmp.Write(payload); err != nil {
		return abort(fmt.Errorf("gpuexec: write lock: %w", err))
	}
	if err := tmp.Sync(); err != nil {
		return abort(fmt.Errorf("gpuexec: sync lock: %w", err))
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("gpuexec: close lock: %w", err)
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("gpuexec: chmod lock: %w", err)
	}
	if err := os.Rename(tmpName, lockFilePath(dir)); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("gpuexec: rename lock: %w", err)
	}
	return nil
}

// readLockFile loads the lock state stored under dir.
//
// Pre-conditions: dir may or may not contain a lock file.
// Post-conditions: returns the decoded state, or an error matching os.ErrNotExist when no
// lock is present.
func readLockFile(dir string) (GPULockState, error) {
	var state GPULockState
	data, err := os.ReadFile(lockFilePath(dir))
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return state, fmt.Errorf("gpuexec: decode lock: %w", err)
	}
	return state, nil
}

// removeLockFile deletes the lock file under dir.
//
// Pre-conditions: dir may or may not contain a lock file.
// Post-conditions: no lock file remains; a missing file is not treated as an error.
func removeLockFile(dir string) error {
	if err := os.Remove(lockFilePath(dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("gpuexec: remove lock: %w", err)
	}
	return nil
}

// readMemAvailableGiB reads the host MemAvailable value from path.
//
// Pre-conditions: path points to a readable meminfo-formatted file.
// Post-conditions: returns the GiB value, or an error from opening or parsing.
func readMemAvailableGiB(path string) (float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("gpuexec: open meminfo: %w", err)
	}
	defer func() { _ = f.Close() }()
	return ParseMemAvailableGiB(f)
}

// defaultSleep waits for d, aborting early when ctx is done.
//
// Pre-conditions: ctx is non-nil; d >= 0.
// Post-conditions: returns nil after d elapsed, or ctx.Err() if ctx was cancelled first.
func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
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

// isTypedNil reports whether iface is nil or wraps a nil pointer/map/slice/chan/func.
//
// Pre-conditions: none.
// Post-conditions: distinguishes an untyped nil interface from one holding a nil value.
func isTypedNil(iface any) bool {
	if iface == nil {
		return true
	}
	v := reflect.ValueOf(iface)
	switch v.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func, reflect.Interface:
		return v.IsNil()
	default:
		return false
	}
}

// ReconcileOrphans reclaims containers and locks left behind by an earlier crash.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: every container labelled with LabelAppKey is force-removed, the stale
// S3 env file is gone, and a lock left by a dead owner is restored or dropped; failures
// are aggregated into an ErrOrphanReconcile error.
func (r *DockerRunner) ReconcileOrphans(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrOrphanReconcile)
	}

	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()

	var errs []error

	res, err := r.exec.Run(ctx, r.cfg.DockerBinary, "ps", "-a", "-q",
		"--filter", fmt.Sprintf("label=%s=%s", LabelAppKey, LabelAppValue))
	if err != nil || res.ExitCode != 0 {
		errs = append(errs, fmt.Errorf("list orphan containers: %w", firstErr(err, exitErrOf(res, "docker ps"))))
	} else {
		for _, id := range strings.Fields(res.Stdout) {
			if rmRes, rmErr := r.exec.Run(ctx, r.cfg.DockerBinary, "rm", "-f", id); rmErr != nil || rmRes.ExitCode != 0 {
				errs = append(errs, fmt.Errorf("remove container %s: %w", id,
					firstErr(rmErr, exitErrOf(rmRes, "docker rm"))))
			}
		}
	}

	if err := os.Remove(envFilePath(r.cfg.RuntimeDir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, fmt.Errorf("remove s3 env file: %w", err))
	}

	state, err := readLockFile(r.cfg.RuntimeDir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		// Nothing to restore; the sweep results decide the outcome.
	case err != nil:
		errs = append(errs, fmt.Errorf("read gpu lock: %w", err))
		return fmt.Errorf("%w: %w", ErrOrphanReconcile, errors.Join(errs...))
	case state.PauseMode == PauseModeSleepL2, state.PauseMode == PauseModeSystemdStop:
		if restoreErr := r.restoreLocked(ctx, state.PauseMode); restoreErr != nil {
			errs = append(errs, restoreErr)
		}
	case state.PauseMode == PauseModeAlreadyPaused, state.PauseMode == PauseModeNone:
		if removeErr := removeLockFile(r.cfg.RuntimeDir); removeErr != nil {
			errs = append(errs, removeErr)
		}
	default:
		errs = append(errs, fmt.Errorf("unknown lock pause mode %q", state.PauseMode))
	}

	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrOrphanReconcile, errors.Join(errs...))
	}
	return nil
}

// PauseLLM suspends the always-on LLM service and reports the mode used.
//
// Pre-conditions: ctx is non-nil.
// Post-conditions: when LLMPauseMode is "none", returns (PauseModeNone, nil)
// as a no-op without calling HTTP sleep or systemctl. Otherwise on success the
// service is asleep or stopped, memory is released, and a GPU lock is written;
// already_paused leaves system state and the lock untouched; failures return
// an empty mode wrapping ErrInvalidConfig, ErrInsufficientMemory or stop errors.
func (r *DockerRunner) PauseLLM(ctx context.Context) (PauseMode, error) {
	if ctx == nil {
		return "", fmt.Errorf("%w: nil context", ErrInvalidConfig)
	}

	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()

	if r.cfg.LLMPauseMode == config.LLMPauseModeNone {
		return PauseModeNone, nil
	}

	status, err := r.postEmpty(ctx, r.cfg.VLLMBaseURL+"/sleep?level=2", r.cfg.ProbeTimeout)
	if err == nil && status == http.StatusOK {
		sleeping, sleepErr := r.checkIsSleeping(ctx)
		if sleepErr == nil && sleeping {
			if memErr := r.waitForMemAvailable(ctx, r.cfg.StopWaitTimeout); memErr != nil {
				return "", memErr
			}
			state := GPULockState{
				PauseMode:   PauseModeSleepL2,
				PID:         os.Getpid(),
				AcquiredAt:  r.now().UTC(),
				ServiceName: r.cfg.VLLMServiceName,
			}
			if writeErr := writeLockFile(r.cfg.RuntimeDir, state); writeErr != nil {
				return "", writeErr
			}
			return PauseModeSleepL2, nil
		}
	}

	if err != nil {
		// Endpoint unreachable: the unit may already be stopped by an earlier run.
		active, activeErr := r.systemctlIsActive(ctx)
		if activeErr == nil && !active {
			memGiB, memErr := readMemAvailableGiB(r.cfg.MemInfoPath)
			if memErr != nil {
				return "", memErr
			}
			if memGiB < r.cfg.MinMemAvailableGiB {
				return "", fmt.Errorf("%w: %.2f GiB available < %.2f GiB required",
					ErrInsufficientMemory, memGiB, r.cfg.MinMemAvailableGiB)
			}
			return PauseModeAlreadyPaused, nil
		}
	}

	res, stopErr := r.exec.Run(ctx, r.cfg.SudoBinary, "-n", r.cfg.SystemctlBinary, "stop", r.cfg.VLLMServiceName)
	if stopErr != nil || res.ExitCode != 0 {
		return "", fmt.Errorf("gpuexec: systemctl stop failed: %w",
			firstErr(stopErr, exitErrOf(res, "systemctl stop")))
	}

	deadline := r.now().Add(r.cfg.StopWaitTimeout)
	for {
		active, activeErr := r.systemctlIsActive(ctx)
		memGiB, memErr := readMemAvailableGiB(r.cfg.MemInfoPath)
		if activeErr == nil && !active && memErr == nil && memGiB >= r.cfg.MinMemAvailableGiB {
			break
		}
		if !r.now().Before(deadline) {
			if activeErr == nil && !active && memErr == nil && memGiB < r.cfg.MinMemAvailableGiB {
				return "", fmt.Errorf("%w: %.2f GiB available < %.2f GiB required",
					ErrInsufficientMemory, memGiB, r.cfg.MinMemAvailableGiB)
			}
			return "", firstErr(activeErr, memErr,
				errors.New("gpuexec: timed out waiting for vllm stop and memory release"))
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return "", sleepErr
		}
	}

	state := GPULockState{
		PauseMode:   PauseModeSystemdStop,
		PID:         os.Getpid(),
		AcquiredAt:  r.now().UTC(),
		ServiceName: r.cfg.VLLMServiceName,
	}
	if writeErr := writeLockFile(r.cfg.RuntimeDir, state); writeErr != nil {
		return "", writeErr
	}
	return PauseModeSystemdStop, nil
}

// checkIsSleeping reports whether GET /is_sleeping confirms the service is asleep.
func (r *DockerRunner) checkIsSleeping(ctx context.Context) (bool, error) {
	client := r.httpClient
	if client == nil {
		client = &http.Client{Timeout: DefaultProbeTimeout}
	}
	if r.cfg.ProbeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.cfg.ProbeTimeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.cfg.VLLMBaseURL+"/is_sleeping", nil)
	if err != nil {
		return false, fmt.Errorf("gpuexec: build is_sleeping request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("gpuexec: is_sleeping request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxStderrBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("is_sleeping status %d", resp.StatusCode)
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return false, fmt.Errorf("gpuexec: read is_sleeping body: %w", err)
	}

	var flag bool
	if json.Unmarshal(payload, &flag) == nil {
		return flag, nil
	}
	var envelope struct {
		IsSleeping bool `json:"is_sleeping"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return false, fmt.Errorf("gpuexec: decode is_sleeping: %w", err)
	}
	return envelope.IsSleeping, nil
}

// systemctlIsActive reports whether the systemd unit backing the LLM service is active.
func (r *DockerRunner) systemctlIsActive(ctx context.Context) (bool, error) {
	res, err := r.exec.Run(ctx, r.cfg.SudoBinary, "-n", r.cfg.SystemctlBinary, "is-active", r.cfg.VLLMServiceName)
	status := strings.TrimSpace(res.Stdout)
	switch {
	case status == "active":
		return true, nil
	case status != "":
		// systemctl is-active exits non-zero for inactive units but still prints the state.
		return false, nil
	case err != nil:
		return false, err
	default:
		return false, nil
	}
}

// waitForMemAvailable polls MemAvailable until it reaches the configured minimum.
func (r *DockerRunner) waitForMemAvailable(ctx context.Context, timeout time.Duration) error {
	deadline := r.now().Add(timeout)
	for {
		memGiB, err := readMemAvailableGiB(r.cfg.MemInfoPath)
		if err == nil && memGiB >= r.cfg.MinMemAvailableGiB {
			return nil
		}
		if !r.now().Before(deadline) {
			if err != nil {
				return fmt.Errorf("%w: %w", ErrInsufficientMemory, err)
			}
			return fmt.Errorf("%w: %.2f GiB available < %.2f GiB required",
				ErrInsufficientMemory, memGiB, r.cfg.MinMemAvailableGiB)
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return sleepErr
		}
	}
}

// RunStage executes spec once in a GPU container, invoking heartbeat with progress
// details while the workload is alive.
//
// Pre-conditions: ctx is non-nil; spec.Validate() must pass; heartbeat may be nil; r.cfg
// carries a usable RuntimeDir, DockerBinary, S3 configuration and ResultStore.
// Post-conditions: the env file is deleted and the container is gone before returning
// (--rm plus a forced `docker rm -f` on cancellation or timeout). A nil ctx returns an
// ErrInvalidSpec-wrapped error with no side effects; a spec validation failure returns
// that error untouched. Success returns the manifest result with a nil error, a missing
// manifest wraps ErrStageResultMissing, and any non-zero exit returns an ErrorForExit
// classified error alongside a StageResult carrying the exit code and elapsed seconds.
func (r *DockerRunner) RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error) {
	if ctx == nil {
		return StageResult{}, fmt.Errorf("%w: nil context", ErrInvalidSpec)
	}
	if err := spec.Validate(); err != nil {
		return StageResult{}, err
	}

	stageCtx, cancel := context.WithTimeout(ctx, time.Duration(spec.TimeoutSeconds)*time.Second)
	defer cancel()

	start := r.now()

	envPath, err := writeEnvFile(r.cfg.RuntimeDir, r.s3AccessKey, r.s3SecretKey)
	if err != nil {
		return StageResult{}, err
	}
	defer func() { _ = os.Remove(envPath) }()

	containerName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)
	args := r.buildDockerRunArgs(spec, containerName, envPath)

	execDone := make(chan struct{})
	cleanupDone := make(chan struct{})
	var rmOnce sync.Once
	forceRemove := func() {
		rmOnce.Do(func() {
			rmCtx, rmCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer rmCancel()
			_, _ = r.exec.Run(rmCtx, r.cfg.DockerBinary, "rm", "-f", containerName)
		})
	}
	go func() {
		select {
		case <-stageCtx.Done():
			forceRemove()
		case <-execDone:
		}
		close(cleanupDone)
	}()

	var hbMu sync.Mutex
	var lastHB time.Time
	lastDetail := fmt.Sprintf(`{"type":"keepalive","stage":%q}`, string(spec.Stage))

	emit := func(detail string, now time.Time) {
		if heartbeat == nil {
			return
		}
		hbMu.Lock()
		defer hbMu.Unlock()
		heartbeat(detail)
		lastHB = now
	}

	onLine := func(line string) {
		if heartbeat == nil {
			return
		}
		ev, ok := ParseProgressLine(line)
		if !ok {
			return
		}
		detail := ev.HeartbeatDetail()
		hbMu.Lock()
		lastDetail = detail
		due := lastHB.IsZero() || r.now().Sub(lastHB) >= r.cfg.HeartbeatInterval
		hbMu.Unlock()
		if due {
			emit(detail, r.now())
		}
	}

	var keepaliveStop chan struct{}
	var keepaliveDone chan struct{}
	if heartbeat != nil && r.cfg.HeartbeatInterval > 0 {
		keepaliveStop = make(chan struct{})
		keepaliveDone = make(chan struct{})
		go func() {
			defer close(keepaliveDone)
			ticker := time.NewTicker(keepaliveTickInterval(r.cfg.HeartbeatInterval))
			defer ticker.Stop()
			for {
				select {
				case <-keepaliveStop:
					return
				case <-ticker.C:
					hbMu.Lock()
					detail := lastDetail
					due := lastHB.IsZero() || r.now().Sub(lastHB) >= r.cfg.HeartbeatInterval
					hbMu.Unlock()
					if due {
						emit(detail, r.now())
					}
				}
			}
		}()
	}

	res, execErr := r.exec.Stream(stageCtx, r.cfg.DockerBinary, args, onLine)

	close(execDone)
	<-cleanupDone
	if keepaliveStop != nil {
		close(keepaliveStop)
		<-keepaliveDone
	}

	elapsed := r.now().Sub(start).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}

	if stageCtx.Err() != nil {
		forceRemove()
		return StageResult{ExitCode: res.ExitCode, DurationSeconds: elapsed}, stageCtx.Err()
	}

	if execErr != nil && res.ExitCode == 0 {
		return StageResult{ExitCode: -1, DurationSeconds: elapsed},
			ErrorForExit(spec.Stage, -1, false, firstNonEmpty(res.Stderr, execErr.Error()))
	}

	if res.ExitCode == 0 {
		var manifest StageResultManifest
		if _, err := r.cfg.ResultStore.GetJSON(stageCtx, strings.TrimSpace(spec.ResultS3Key), &manifest); err != nil {
			return StageResult{ExitCode: 0, DurationSeconds: elapsed},
				fmt.Errorf("%w: %v", ErrStageResultMissing, err)
		}
		if manifest.ExitCode != 0 {
			out := manifest.ToStageResult()
			oom := manifest.ExitCode == ExitCodeTempFailOOM
			out.OOMKilled = oom
			if out.DurationSeconds <= 0 {
				out.DurationSeconds = elapsed
			}
			return out, ErrorForExit(spec.Stage, manifest.ExitCode, oom, res.Stderr)
		}
		out := manifest.ToStageResult()
		if out.DurationSeconds <= 0 {
			out.DurationSeconds = elapsed
		}
		return out, nil
	}

	oomKilled := res.ExitCode == ExitCodeTempFailOOM
	if res.ExitCode == ExitCodeSIGKILL {
		oomKilled = r.inspectOOMKilled(containerName)
	}
	return StageResult{ExitCode: res.ExitCode, OOMKilled: oomKilled, DurationSeconds: elapsed},
		ErrorForExit(spec.Stage, res.ExitCode, oomKilled, firstNonEmpty(res.Stderr, errorText(execErr)))
}

// writeEnvFile atomically writes the S3 credential env file under dir and returns its path.
//
// Pre-conditions: dir is a usable directory path; accessKey and secretKey are raw values.
// Post-conditions: dir exists with mode 0700 and dir/EnvFileName holds the two assignments
// with mode 0600; any failure removes the temp file and never echoes a credential back.
func writeEnvFile(dir, accessKey, secretKey string) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("gpuexec: mkdir env dir: %w", err)
	}
	payload := fmt.Sprintf("S3_ACCESS_KEY=%s\nS3_SECRET_KEY=%s\n", accessKey, secretKey)

	tmp, err := os.CreateTemp(dir, ".s3.env.*.tmp")
	if err != nil {
		return "", fmt.Errorf("gpuexec: create temp env: %w", err)
	}
	tmpName := tmp.Name()
	abort := func(cause error) (string, error) {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", cause
	}

	if _, err := tmp.Write([]byte(payload)); err != nil {
		return abort(fmt.Errorf("gpuexec: write env: %w", err))
	}
	if err := tmp.Sync(); err != nil {
		return abort(fmt.Errorf("gpuexec: sync env: %w", err))
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("gpuexec: close env: %w", err)
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("gpuexec: chmod env: %w", err)
	}
	if err := os.Rename(tmpName, envFilePath(dir)); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("gpuexec: rename env: %w", err)
	}
	return envFilePath(dir), nil
}

// buildDockerRunArgs assembles the argv for a single stage container invocation.
//
// Pre-conditions: spec.Validate() has passed; containerName is a valid Docker name and
// envPath is an readable env file holding the S3 credentials.
// Post-conditions: returns the `docker run` argv only: GPU access, the configured user,
// shm/ulimit bounds, app/run/stage labels, the env file plus non-secret S3 and HF
// variables, the read-only models mount, a bounded /tmp tmpfs, and the image last.
func (r *DockerRunner) buildDockerRunArgs(spec StageSpec, containerName, envPath string) []string {
	return []string{
		"run", "--rm", "--gpus", "all",
		"--user", r.cfg.ContainerUser,
		fmt.Sprintf("--shm-size=%dg", spec.ShmSizeGiB),
		"--ulimit", "memlock=-1",
		"--ulimit", "stack=67108864",
		"--label", fmt.Sprintf("%s=%s", LabelAppKey, LabelAppValue),
		"--label", fmt.Sprintf("%s=%s", LabelRunIDKey, strings.TrimSpace(spec.RunID)),
		"--label", fmt.Sprintf("%s=%s", LabelStageKey, string(spec.Stage)),
		"--name", containerName,
		"--env-file", envPath,
		"-e", "STAGE_SPEC_S3_KEY=" + strings.TrimSpace(spec.SpecS3Key),
		"-e", "STAGE_RESULT_S3_KEY=" + strings.TrimSpace(spec.ResultS3Key),
		"-e", "S3_ENDPOINT=" + r.cfg.S3Endpoint,
		"-e", "S3_BUCKET=" + r.cfg.S3Bucket,
		"-e", "HF_HOME=" + DefaultContainerModelsDir,
		"-e", "HF_HUB_OFFLINE=1",
		"-v", fmt.Sprintf("%s:%s:ro", r.cfg.AIModelsHostDir, DefaultContainerModelsDir),
		"--tmpfs", fmt.Sprintf("/tmp:rw,size=%s", r.cfg.TmpfsSize),
		strings.TrimSpace(spec.Image),
	}
}

// inspectOOMKilled reports whether containerName was killed by the OOM killer.
//
// Pre-conditions: containerName names a workload that has already exited.
// Post-conditions: returns true when the inspect call fails or reports a non-zero exit,
// since `--rm` has already reaped a SIGKILLed container, and otherwise whether
// .State.OOMKilled printed as true.
func (r *DockerRunner) inspectOOMKilled(containerName string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, err := r.exec.Run(ctx, r.cfg.DockerBinary, "inspect", "--format", "{{.State.OOMKilled}}", containerName)
	if err != nil || res.ExitCode != 0 {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(res.Stdout), "true")
}

// firstNonEmpty returns the first argument that is not the empty string, else "".
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// errorText returns err.Error(), or "" when err is nil.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// RestoreLLM brings the LLM service back using the mode returned by PauseLLM.
//
// Pre-conditions: ctx is non-nil; mode is the value previously returned by PauseLLM.
// Post-conditions: the service is reachable again and the GPU lock is removed, or a
// wrapped ErrLLMRestoreFailed error is returned and the lock is kept for a later retry.
func (r *DockerRunner) RestoreLLM(ctx context.Context, mode PauseMode) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrLLMRestoreFailed)
	}

	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()

	return r.restoreLocked(ctx, mode)
}

// restoreLocked undoes a pause of the given mode and clears the GPU lock on success.
//
// Pre-conditions: r.lifecycleMu is held by the caller; ctx is non-nil; mode is one of the
// supported PauseMode values.
// Post-conditions: when LLMPauseMode is "none" or mode is PauseModeNone, returns nil as a
// no-op without invoking HTTP wake_up or systemctl. Otherwise on success the service is
// serving again and no lock file remains; on failure an ErrLLMRestoreFailed error is
// returned and the lock file is preserved.
func (r *DockerRunner) restoreLocked(ctx context.Context, mode PauseMode) error {
	if r.cfg.LLMPauseMode == config.LLMPauseModeNone || mode == PauseModeNone {
		return nil
	}
	switch mode {
	case PauseModeAlreadyPaused:
		if err := removeLockFile(r.cfg.RuntimeDir); err != nil {
			return fmt.Errorf("%w: %w", ErrLLMRestoreFailed, err)
		}
		return nil
	case PauseModeSleepL2:
		wakeTimeout := r.cfg.ProbeTimeout
		if r.cfg.RestoreTimeout > 0 && r.cfg.RestoreTimeout < wakeTimeout {
			wakeTimeout = r.cfg.RestoreTimeout
		}
		status, err := r.postEmpty(ctx, r.cfg.VLLMBaseURL+"/wake_up", wakeTimeout)
		if err != nil {
			return fmt.Errorf("%w: wake_up request failed: %w", ErrLLMRestoreFailed, err)
		}
		if status != http.StatusOK {
			return fmt.Errorf("%w: wake_up failed: unexpected status %d", ErrLLMRestoreFailed, status)
		}
	case PauseModeSystemdStop:
		res, err := r.exec.Run(ctx, r.cfg.SudoBinary, "-n", r.cfg.SystemctlBinary, "start", r.cfg.VLLMServiceName)
		if err != nil || res.ExitCode != 0 {
			return fmt.Errorf("%w: systemctl start failed: %w", ErrLLMRestoreFailed,
				firstErr(err, exitErrOf(res, "systemctl start")))
		}
	default:
		return fmt.Errorf("%w: unsupported pause mode %q", ErrLLMRestoreFailed, mode)
	}

	if err := r.waitForVLLMReady(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrLLMRestoreFailed, err)
	}
	if err := removeLockFile(r.cfg.RuntimeDir); err != nil {
		return fmt.Errorf("%w: %w", ErrLLMRestoreFailed, err)
	}
	return nil
}

// waitForVLLMReady polls the model listing until the service answers 200 OK.
//
// Pre-conditions: ctx is non-nil; r.cfg.RestoreTimeout, ProbeTimeout and PollInterval are
// the resolved configuration values.
// Post-conditions: returns nil once GET /v1/models reports http.StatusOK, or a timeout
// error when r.cfg.RestoreTimeout elapses first.
func (r *DockerRunner) waitForVLLMReady(ctx context.Context) error {
	deadline := r.now().Add(r.cfg.RestoreTimeout)
	for {
		status, err := r.getHTTPStatus(ctx, r.cfg.VLLMBaseURL+"/v1/models", r.cfg.ProbeTimeout)
		if err == nil && status == http.StatusOK {
			return nil
		}
		if !r.now().Before(deadline) {
			if err != nil {
				return fmt.Errorf("gpuexec: vllm not ready: %w", err)
			}
			return fmt.Errorf("gpuexec: vllm not ready: last status %d", status)
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return fmt.Errorf("gpuexec: wait for vllm: %w", sleepErr)
		}
	}
}

// postEmpty issues an empty-body POST using the default probe client.
//
// Pre-conditions: ctx is non-nil; endpoint is an absolute URL; timeout <= 0 means no
// per-request deadline is added.
// Post-conditions: the response body is drained and closed, and only the status code or a
// transport error is returned.
func postEmpty(ctx context.Context, endpoint string, timeout time.Duration) (int, error) {
	return doHTTPStatus(ctx, nil, http.MethodPost, endpoint, timeout, http.NoBody)
}

// getHTTPStatus issues a GET using the default probe client.
//
// Pre-conditions: ctx is non-nil; endpoint is an absolute URL; timeout <= 0 means no
// per-request deadline is added.
// Post-conditions: the response body is drained and closed, and only the status code or a
// transport error is returned.
func getHTTPStatus(ctx context.Context, endpoint string, timeout time.Duration) (int, error) {
	return doHTTPStatus(ctx, nil, http.MethodGet, endpoint, timeout, nil)
}

// postEmpty issues an empty-body POST with the runner's probe client.
//
// Pre-conditions: ctx is non-nil; endpoint is an absolute URL; timeout <= 0 means no
// per-request deadline is added.
// Post-conditions: equivalent to the package-level postEmpty, but honours a client
// supplied via WithHTTPClient.
func (r *DockerRunner) postEmpty(ctx context.Context, endpoint string, timeout time.Duration) (int, error) {
	if r.httpClient == nil {
		return postEmpty(ctx, endpoint, timeout)
	}
	return doHTTPStatus(ctx, r.httpClient, http.MethodPost, endpoint, timeout, http.NoBody)
}

// getHTTPStatus issues a GET with the runner's probe client.
//
// Pre-conditions: ctx is non-nil; endpoint is an absolute URL; timeout <= 0 means no
// per-request deadline is added.
// Post-conditions: equivalent to the package-level getHTTPStatus, but honours a client
// supplied via WithHTTPClient.
func (r *DockerRunner) getHTTPStatus(ctx context.Context, endpoint string, timeout time.Duration) (int, error) {
	if r.httpClient == nil {
		return getHTTPStatus(ctx, endpoint, timeout)
	}
	return doHTTPStatus(ctx, r.httpClient, http.MethodGet, endpoint, timeout, nil)
}

// doHTTPStatus performs method against endpoint and reports the status code.
//
// Pre-conditions: ctx is non-nil; method is an HTTP verb; endpoint is an absolute URL;
// body is nil or a reusable body; timeout <= 0 skips the per-request deadline.
// Post-conditions: exactly one request is attempted, its body is drained and closed, and
// the status code or the transport error is returned.
func doHTTPStatus(ctx context.Context, client *http.Client, method, endpoint string, timeout time.Duration, body io.Reader) (int, error) {
	if client == nil {
		client = &http.Client{Timeout: DefaultProbeTimeout}
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return 0, fmt.Errorf("gpuexec: build %s %s: %w", method, endpoint, err)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("gpuexec: %s %s: %w", method, endpoint, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxStderrBytes))
		_ = resp.Body.Close()
	}()
	return resp.StatusCode, nil
}

// firstErr returns the first non-nil error in order.
//
// Pre-conditions: none.
// Post-conditions: returns nil when every argument is nil.
func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// exitErrOf turns a non-zero CmdResult into an error carrying cmd's stderr tail.
//
// Pre-conditions: res is the result of a completed command; cmd names it for reporting.
// Post-conditions: returns nil for ExitCode 0, otherwise an error quoting the exit code
// and a truncated stderr tail.
func exitErrOf(res CmdResult, cmd string) error {
	if res.ExitCode == 0 {
		return nil
	}
	tail := strings.TrimSpace(truncateBytes(strings.TrimSpace(res.Stderr), maxStderrBytes))
	if tail == "" {
		return fmt.Errorf("%s exited with code %d", cmd, res.ExitCode)
	}
	return fmt.Errorf("%s exited with code %d: %s", cmd, res.ExitCode, tail)
}
