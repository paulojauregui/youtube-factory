# Milestone M12 Specification: `gpuexec.Runner` & Option 1 `DockerRunner`

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M12`
**Branch:** `agy-wt/M12`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/gpuexec/runner.go`
- `internal/gpuexec/docker_runner.go`
- `internal/gpuexec/docker_runner_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/gpuexec && go vet ./internal/gpuexec/... && go test -v -race -run TestDockerRunner ./internal/gpuexec/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package gpuexec` under `internal/gpuexec/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`. Use Go standard library packages only (`bufio`, `bytes`, `context`, `crypto/sha256`, `encoding/hex`, `encoding/json`, `errors`, `fmt`, `io`, `net/http`, `net/url`, `os`, `os/exec`, `path/filepath`, `reflect`, `strconv`, `strings`, `sync`, `time`) plus `github.com/paulojauregui/youtube-factory/internal/config` and `github.com/paulojauregui/youtube-factory/internal/s3store`.
3. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and in-package fakes.
4. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
5. **Zero Emojis:** Prohibited in all source code, comments, error messages, tests, and specifications.
6. **Secret Hygiene:**
   - `S3AccessKey` and `S3SecretKey` carry `json:"-"` tags on `DockerRunnerConfig`, are stored only in unexported fields on `DockerRunner`, and MUST NEVER appear in CLI arguments (`docker run ...`), error messages, `String()` output, or `/run/youtube-factory/gpu-lock.json`.
   - `S3_ACCESS_KEY` and `S3_SECRET_KEY` are written exclusively to `<RuntimeDir>/s3.env` with explicit `0600` permissions (`os.Chmod(tmp, 0600)` before atomic rename) and removed via `defer os.Remove(...)` when `RunStage` returns.
7. **Concurrency Safety:** `*DockerRunner` must be safe for concurrent use across goroutines (verified under `go test -race`).

---

## 2. `internal/gpuexec/runner.go` Specification

### 2.1 Enums, Constants & Exit Codes
```go
// StageKind identifies the isolated ML container workload to execute on GB10.
type StageKind string

const (
	StageTTS     StageKind = "tts"
	StageImage   StageKind = "image"
	StageVideo   StageKind = "video"
	StageAligner StageKind = "aligner"
)

// PauseMode records how vLLM was quiesced so RestoreLLM reverses the exact transition.
type PauseMode string

const (
	PauseModeSleepL2       PauseMode = "sleep_l2"
	PauseModeSystemdStop   PauseMode = "systemd_stop"
	PauseModeK8sScaleZero  PauseMode = "k8s_scale_zero"
	PauseModeAlreadyPaused PauseMode = "already_paused"
)

const (
	LabelAppKey   = "app"
	LabelAppValue = "youtube-factory-ml"
	LabelRunIDKey = "run_id"
	LabelStageKey = "stage"

	DefaultContainerUser      = "10001:10001"
	DefaultContainerModelsDir = "/models"

	MinShmSizeGiB            = 16
	DefaultShmSizeGiB        = 16
	DefaultMinMemAvailableGiB = 80.0
	DefaultHeartbeatInterval = 30 * time.Second
)

const (
	ExitCodeSuccess     = 0
	ExitCodeInvalidArgs = 2
	ExitCodeDataErr     = 65
	ExitCodeUnavailable = 69
	ExitCodeTempFailOOM = 75
	ExitCodeSIGKILL     = 137
)

type ExitClass string

const (
	ExitClassSuccess      ExitClass = "success"
	ExitClassNonRetryable ExitClass = "non_retryable"
	ExitClassOOMDowngrade ExitClass = "oom_downgrade"
	ExitClassRetryable    ExitClass = "retryable"
	ExitClassUnknown      ExitClass = "unknown"
)
```
Methods on enums:
- `(s StageKind) Valid() bool`: true iff `s` is one of `StageTTS`, `StageImage`, `StageVideo`, `StageAligner`.
- `(m PauseMode) Valid() bool`: true iff `m` is one of `PauseModeSleepL2`, `PauseModeSystemdStop`, `PauseModeK8sScaleZero`, `PauseModeAlreadyPaused`.

### 2.2 Sentinel Errors
Callers MUST classify failures using `errors.Is`:
```go
var (
	ErrInvalidSpec        = errors.New("gpuexec: invalid stage spec")
	ErrInvalidConfig      = errors.New("gpuexec: invalid runner configuration")
	ErrStageNonRetryable  = errors.New("gpuexec: stage failed with non-retryable input or schema error")
	ErrStageOOM           = errors.New("gpuexec: stage exhausted gpu or system memory")
	ErrStageRetryable     = errors.New("gpuexec: stage failed with transient error")
	ErrStageFailed        = errors.New("gpuexec: stage failed with unexpected exit code")
	ErrStageResultMissing = errors.New("gpuexec: stage result manifest missing or invalid")
	ErrInsufficientMemory = errors.New("gpuexec: available memory below minimum threshold")
	ErrLLMRestoreFailed   = errors.New("gpuexec: failed to restore vllm service")
	ErrOrphanReconcile    = errors.New("gpuexec: failed to reconcile orphan workloads")
)
```

### 2.3 Consumer-Defined ResultStore Interface
Natively satisfied by `*s3store.Client`:
```go
type ResultStore interface {
	GetJSON(ctx context.Context, key string, dst any) (s3store.ObjectMeta, error)
}
```

### 2.4 Core Data Types & `Runner` Interface
Exact signatures from `IMPLEMENTATION_PLAN_V2.md` Section 1.4:
```go
type StageSpec struct {
	RunID          string
	Stage          StageKind
	SceneNumber    int
	Image          string
	SpecS3Key      string
	ResultS3Key    string
	ShmSizeGiB     int
	TimeoutSeconds int
}

type StageResult struct {
	ExitCode        int
	OOMKilled       bool
	DurationSeconds float64
	PeakMemoryGiB   float64
	ModelUsed       string
	OutputKeys      map[string]string
}

type Runner interface {
	ReconcileOrphans(ctx context.Context) error
	PauseLLM(ctx context.Context) (PauseMode, error)
	RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)
	RestoreLLM(ctx context.Context, mode PauseMode) error
}
```

### 2.5 Validation, Exit Classification, Progress & Manifest Helpers
- `(s StageSpec) Validate() error`:
  - `RunID`: trimmed non-empty, no whitespace (`unicode.IsSpace` or spaces/tabs) and no ASCII control chars (`< 0x20` or `0x7f`).
  - `Stage`: `s.Stage.Valid()` must be true.
  - `SceneNumber`: `>= 0`.
  - `Image`: trimmed non-empty, no whitespace or control chars, must not start with `-`.
  - `SpecS3Key` and `ResultS3Key`: valid via `s3store.ValidateKey(...)` and `strings.TrimSpace(SpecS3Key) != strings.TrimSpace(ResultS3Key)`.
  - `ShmSizeGiB`: `>= MinShmSizeGiB` (`16`).
  - `TimeoutSeconds`: `> 0`.
  - All validation failures wrap `ErrInvalidSpec`.
- `StageError`:
  ```go
  type StageError struct {
  	Stage      StageKind
  	ExitCode   int
  	OOMKilled  bool
  	Class      ExitClass
  	StderrTail string
  	Cause      error
  }
  ```
  - `(e *StageError) Error() string`: formats concise message containing stage, exit code, oom flag, class, and bounded stderr tail (never secrets).
  - `(e *StageError) Unwrap() error`: returns `e.Cause`.
- `ClassifyExitCode(exitCode int, runtimeOOMKilled bool) ExitClass`:
  - `exitCode == ExitCodeSuccess && !runtimeOOMKilled` -> `ExitClassSuccess`
  - `exitCode == ExitCodeTempFailOOM || runtimeOOMKilled` -> `ExitClassOOMDowngrade`
  - `exitCode == ExitCodeInvalidArgs || exitCode == ExitCodeDataErr` -> `ExitClassNonRetryable`
  - `exitCode == ExitCodeUnavailable` -> `ExitClassRetryable`
  - otherwise -> `ExitClassUnknown`
- `ErrorForExit(stage StageKind, exitCode int, runtimeOOMKilled bool, stderrTail string) error`:
  - Returns `nil` when `ClassifyExitCode(exitCode, runtimeOOMKilled) == ExitClassSuccess`.
  - Maps `ExitClassOOMDowngrade -> ErrStageOOM`, `ExitClassNonRetryable -> ErrStageNonRetryable`, `ExitClassRetryable -> ErrStageRetryable`, `ExitClassUnknown -> ErrStageFailed`.
  - Truncates `stderrTail` (trimmed) to at most 512 bytes (preserving a clean prefix if longer).
  - Returns `&StageError{...}` with `OOMKilled: runtimeOOMKilled || exitCode == ExitCodeTempFailOOM`.
- `ProgressEvent`:
  ```go
  type ProgressEvent struct {
  	Type       string  `json:"type"`
  	Stage      string  `json:"stage,omitempty"`
  	Scene      int     `json:"scene,omitempty"`
  	Step       int     `json:"step,omitempty"`
  	TotalSteps int     `json:"total_steps,omitempty"`
  	MemGiB     float64 `json:"mem_gib,omitempty"`
  	ElapsedSec float64 `json:"elapsed_sec,omitempty"`
  	Message    string  `json:"message,omitempty"`
  }
  ```
  - `ParseProgressLine(line string) (ProgressEvent, bool)`: trims line; if it starts with `{` and decodes as JSON with `Type == "progress"`, returns `(ev, true)`, otherwise `(ProgressEvent{}, false)`.
  - `(e ProgressEvent) HeartbeatDetail() string`: marshals `e` to compact JSON (`json.Marshal(e)`).
- `StageOutputMeta` and `StageResultManifest`:
  ```go
  type StageOutputMeta struct {
  	Key       string `json:"key"`
  	SHA256    string `json:"sha256"`
  	SizeBytes int64  `json:"size_bytes"`
  }

  type StageResultManifest struct {
  	ExitCode        int                        `json:"exit_code"`
  	DurationSeconds float64                    `json:"duration_seconds"`
  	PeakMemoryGiB   float64                    `json:"peak_memory_gib"`
  	ModelUsed       string                     `json:"model_used"`
  	Outputs         map[string]StageOutputMeta `json:"outputs"`
  }
  ```
  - `(m StageResultManifest) ToStageResult() StageResult`: copies scalar fields and builds a fresh `OutputKeys map[string]string` mapping each output name to `out.Key`.
- `BuildWorkloadName(stage StageKind, runID string, sceneNumber int) string`:
  - Produces deterministic Docker/DNS-safe `yt-<stage>-<short_id>` with total length `<= 63` characters, strictly lowercase `[a-z0-9-]`.
  - Sanitize `runID` into `[a-z0-9-]` (collapsing invalid runs to `-`, trimming edges), incorporate scene number if `> 0` (e.g. `s03`), and append an 8-hex-char SHA-256 suffix computed from `<stage>:<runID>:<sceneNumber>` so distinct inputs with long shared prefixes never collide.

---

## 3. `internal/gpuexec/docker_runner.go` Specification

### 3.1 Default Constants
```go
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
	DefaultRestoreTimeout  = 120 * time.Second
	DefaultPollInterval    = 1 * time.Second

	LockFileName = "gpu-lock.json"
	EnvFileName  = "s3.env"
)
```

### 3.2 Command Execution Seam
```go
type CmdResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

type CommandExecutor interface {
	Run(ctx context.Context, name string, args ...string) (CmdResult, error)
	Stream(ctx context.Context, name string, args []string, onStdoutLine func(line string)) (CmdResult, error)
}
```
Default `execCommandExecutor`:
- `Run`: runs `exec.CommandContext(ctx, name, args...)` capturing stdout & stderr (bounded), extracting exit code from `*exec.ExitError` (`-1` if non-ExitError).
- `Stream`: attaches `cmd.StdoutPipe()` and bounded stderr buffer, starts command, scans stdout line-by-line via `bufio.Scanner` with `1 MiB` max token buffer (`buf := make([]byte, 64*1024); scanner.Buffer(buf, 1024*1024)`), invokes `onStdoutLine(line)` on every line, finishes scanning to EOF BEFORE calling `cmd.Wait()`.

### 3.3 Config, Options & Constructor
```go
type DockerRunnerConfig struct {
	VLLMBaseURL        string        `json:"vllm_base_url"`
	VLLMServiceName    string        `json:"vllm_service_name"`
	AIModelsHostDir    string        `json:"ai_models_host_dir"`
	RuntimeDir         string        `json:"runtime_dir"`
	MemInfoPath        string        `json:"mem_info_path"`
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
```
Constructor & options:
- `DockerRunnerConfigFromApp(cfg config.Config, store ResultStore) DockerRunnerConfig`: populates `VLLMBaseURL`, `VLLMServiceName`, `AIModelsHostDir` from `cfg.GPUWindow`, and `S3Endpoint`, `S3Bucket`, `S3AccessKey`, `S3SecretKey` from `cfg.S3`, plus `ResultStore: store`.
- `type DockerRunnerOption func(*dockerRunnerOptions)`
  - `WithCommandExecutor(exec CommandExecutor) DockerRunnerOption` (ignores nil / typed nil)
  - `WithHTTPClient(hc *http.Client) DockerRunnerOption` (ignores nil)
  - `WithNowFunc(fn func() time.Time) DockerRunnerOption` (ignores nil)
  - `WithSleepFunc(fn func(context.Context, time.Duration) error) DockerRunnerOption` (ignores nil)
- `NewDockerRunner(cfg DockerRunnerConfig, opts ...DockerRunnerOption) (*DockerRunner, error)`:
  - Applies defaults for empty string / zero numeric fields:
    - `VLLMBaseURL -> DefaultVLLMBaseURL`, `VLLMServiceName -> DefaultVLLMServiceName`, `AIModelsHostDir -> DefaultAIModelsHostDir`, `RuntimeDir -> DefaultRuntimeDir`, `MemInfoPath -> DefaultMemInfoPath`, `DockerBinary -> DefaultDockerBinary`, `SudoBinary -> DefaultSudoBinary`, `SystemctlBinary -> DefaultSystemctlBinary`, `TmpfsSize -> DefaultTmpfsSize`, `ContainerUser -> DefaultContainerUser`.
    - `MinMemAvailableGiB <= 0 -> DefaultMinMemAvailableGiB` (reject negative values as `ErrInvalidConfig`, default `0`). Actually: if `< 0` return `ErrInvalidConfig`, if `== 0` default to `DefaultMinMemAvailableGiB`.
    - `ProbeTimeout`, `StopWaitTimeout`, `RestoreTimeout`, `PollInterval`, `HeartbeatInterval`: if `< 0` return `ErrInvalidConfig`, if `== 0` apply `Default*`.
  - Validates:
    - `VLLMBaseURL` and `S3Endpoint` are valid `http`/`https` URLs with non-empty host.
    - `AIModelsHostDir` and `RuntimeDir` are absolute paths (`filepath.IsAbs`) without control chars.
    - `VLLMServiceName` is trimmed non-empty, no whitespace/control chars, does not start with `-`.
    - `S3Bucket`, `S3AccessKey`, `S3SecretKey` are non-empty; `S3AccessKey` and `S3SecretKey` must not contain `\r`, `\n`, or NUL (`\x00`). Never echo `S3AccessKey` or `S3SecretKey` in error messages.
    - `ResultStore` must be non-nil and non-typed-nil (`reflect.ValueOf` nil check for Ptr/Interface/Func/Map/Slice/Chan).
    - All validation errors wrap `ErrInvalidConfig`.

### 3.4 Lockfile & `/proc/meminfo` Helpers
```go
type GPULockState struct {
	PauseMode   PauseMode `json:"pause_mode"`
	PID         int       `json:"pid"`
	AcquiredAt  time.Time `json:"acquired_at"`
	ServiceName string    `json:"service_name"`
}
```
- `ParseMemAvailableGiB(r io.Reader) (float64, error)`:
  - Scans lines for `MemAvailable:` prefix, parses kB integer field, returns `float64(kb) / (1024.0 * 1024.0)`. Returns error if missing or malformed.
- Atomic lockfile write:
  - Ensures `RuntimeDir` exists (`os.MkdirAll(r.cfg.RuntimeDir, 0700)`).
  - Writes JSON to temp file in `RuntimeDir`, `os.Chmod(tmpPath, 0600)`, closes, and renames to `filepath.Join(r.cfg.RuntimeDir, LockFileName)`.

### 3.5 `Runner` Methods on `*DockerRunner`
Compile-time guarantee: `var _ Runner = (*DockerRunner)(nil)`.
Serialize lifecycle transitions (`ReconcileOrphans`, `PauseLLM`, `RestoreLLM`) with an internal `sync.Mutex` (`lifecycleMu`).

1. **`ReconcileOrphans(ctx context.Context) error`**:
   - Validates `ctx != nil`.
   - Lists orphan containers: `docker ps -a -q --filter label=app=youtube-factory-ml`.
   - Splits stdout by whitespace/newlines and runs `docker rm -f <containerID>` for each ID (aggregating errors).
   - Removes stale `<RuntimeDir>/s3.env` if it exists (`os.Remove`, ignoring `os.ErrNotExist`).
   - Checks `<RuntimeDir>/gpu-lock.json`:
     - If `os.IsNotExist`: return aggregated container-removal error (wrapped with `ErrOrphanReconcile` if non-nil), or `nil`.
     - If present: decode `GPULockState`. If corrupt JSON, return `fmt.Errorf("%w: decode %s: %v", ErrOrphanReconcile, LockFileName, err)`.
     - If `state.PauseMode == PauseModeSleepL2` or `state.PauseMode == PauseModeSystemdStop`: call internal restore helper `r.restoreLocked(ctx, state.PauseMode)` (which restores vLLM, verifies `/v1/models` 200, and removes `gpu-lock.json`).
     - If `state.PauseMode == PauseModeAlreadyPaused`: remove `gpu-lock.json`.
     - If any unknown mode: return error wrapping `ErrOrphanReconcile`.

2. **`PauseLLM(ctx context.Context) (PauseMode, error)`**:
   - Validates `ctx != nil`.
   - Step A: Probe `POST <VLLMBaseURL>/sleep?level=2` using a child context bounded by `r.cfg.ProbeTimeout` (`2s`).
   - Step B (HTTP 200): Query `GET <VLLMBaseURL>/is_sleeping` (bounded by `r.cfg.ProbeTimeout`). Decode either `{"is_sleeping": bool}` or bare JSON `bool`. If `true`, wait until `/proc/meminfo` `MemAvailable >= r.cfg.MinMemAvailableGiB` (up to `r.cfg.StopWaitTimeout`, polling `r.cfg.PollInterval` via `r.sleep`). Write `gpu-lock.json` with `PauseModeSleepL2`, return `(PauseModeSleepL2, nil)`. (If `/is_sleeping` returns false or unexpected payload, fall through to systemd stop check.)
   - Step C (Transport/connect error on `/sleep`): Probe `sudo -n /usr/bin/systemctl is-active <VLLMServiceName>`.
     - If trimmed stdout != `"active"` (e.g., `"inactive"`, `"failed"`, `"unknown"`): check `MemAvailable >= r.cfg.MinMemAvailableGiB` (return `ErrInsufficientMemory` if below). Do NOT overwrite an existing `gpu-lock.json` and return `(PauseModeAlreadyPaused, nil)`.
     - If `"active"`: proceed to Step D.
   - Step D (`404`/`405`/`501` or active fallback): Run `sudo -n /usr/bin/systemctl stop <VLLMServiceName>`.
     - Poll until (`sudo -n /usr/bin/systemctl is-active <VLLMServiceName>` trimmed stdout != `"active"`) AND (`MemAvailable >= r.cfg.MinMemAvailableGiB`) up to `r.cfg.StopWaitTimeout` (sleeping `r.cfg.PollInterval` between checks).
     - On context cancellation: return `ctx.Err()`.
     - On timeout: if service is no longer active but `MemAvailable < MinMemAvailableGiB`, return `fmt.Errorf("%w: %.2f GiB available < %.2f GiB required", ErrInsufficientMemory, memGiB, r.cfg.MinMemAvailableGiB)`; otherwise return timeout error.
     - Persist `gpu-lock.json` with `PauseModeSystemdStop` and return `(PauseModeSystemdStop, nil)`.

3. **`RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)`**:
   - Validates `ctx != nil` (`ErrInvalidSpec` if nil) and `spec.Validate()`.
   - Creates `stageCtx, cancel := context.WithTimeout(ctx, time.Duration(spec.TimeoutSeconds)*time.Second)` + `defer cancel()`.
   - Ensures `r.cfg.RuntimeDir` exists (`0700`) and atomically writes `<RuntimeDir>/s3.env` (`0600`) containing ONLY:
     ```text
     S3_ACCESS_KEY=<access_key>
     S3_SECRET_KEY=<secret_key>
     ```
     Uses `defer func() { _ = os.Remove(envPath) }()` so credentials are always scrubbed on return.
   - Computes `containerName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)`.
   - Builds `docker run` arguments in exact contract order:
     ```text
     run --rm --gpus all --user <ContainerUser> --shm-size=<ShmSizeGiB>g
     --ulimit memlock=-1 --ulimit stack=67108864
     --label app=youtube-factory-ml --label run_id=<RunID> --label stage=<Stage>
     --name <containerName> --env-file <envPath>
     -e STAGE_SPEC_S3_KEY=<SpecS3Key> -e STAGE_RESULT_S3_KEY=<ResultS3Key>
     -e S3_ENDPOINT=<S3Endpoint> -e S3_BUCKET=<S3Bucket>
     -e HF_HOME=/models -e HF_HUB_OFFLINE=1
     -v <AIModelsHostDir>:/models:ro --tmpfs /tmp:rw,size=<TmpfsSize>
     <Image>
     ```
   - Starts cancellation watcher goroutine (`cleanupOnce sync.Once`, `cleanupDone chan struct{}`): when `<-stageCtx.Done()` fires before `Stream` exits, executes `docker rm -f <containerName>` with `context.WithTimeout(context.Background(), 10*time.Second)`. Always close `execDone` after `Stream` returns and wait `<-cleanupDone` before `RunStage` returns so there are zero leaked goroutines.
   - Heartbeat forwarding (`hbMu sync.Mutex`):
     - When `heartbeat != nil`:
       - On each stdout line: parse via `ParseProgressLine(line)`. If valid, emit `heartbeat(ev.HeartbeatDetail())` immediately on the first progress event, or whenever `r.now().Sub(lastHB) >= r.cfg.HeartbeatInterval`. Update `lastDetail` and `lastHB`.
       - Also run a keepalive goroutine using `time.NewTicker(r.cfg.HeartbeatInterval)` (when `HeartbeatInterval > 0`) that emits `lastDetail` (or `{"type":"keepalive","stage":"<stage>"}`) if no heartbeat occurred within `HeartbeatInterval`; stop ticker and join goroutine before `RunStage` returns.
   - After `Stream` returns:
     - If `stageCtx.Err() != nil`: ensure `docker rm -f <containerName>` ran via `cleanupOnce` and return `(StageResult{ExitCode: res.ExitCode, DurationSeconds: elapsed}, stageCtx.Err())`.
     - If `res.ExitCode == 0`:
       - Fetch `StageResultManifest` via `r.cfg.ResultStore.GetJSON(stageCtx, spec.ResultS3Key, &manifest)`.
       - If error: return `(StageResult{ExitCode: 0, DurationSeconds: elapsed}, fmt.Errorf("%w: %v", ErrStageResultMissing, err))`.
       - If `manifest.ExitCode != 0`: return `(manifest.ToStageResult(), ErrorForExit(spec.Stage, manifest.ExitCode, manifest.ExitCode == ExitCodeTempFailOOM, res.Stderr))`.
       - Convert `out := manifest.ToStageResult()`; if `out.DurationSeconds <= 0`, set `out.DurationSeconds = elapsed`. Return `(out, nil)`.
     - If `res.ExitCode != 0`:
       - Determine `oomKilled`:
         - `res.ExitCode == ExitCodeTempFailOOM` (75) -> `true`.
         - `res.ExitCode == ExitCodeSIGKILL` (137) -> inspect `docker inspect --format {{.State.OOMKilled}} <containerName>` with 5s background context:
           - `"true"` -> `true`
           - `"false"` -> `false`
           - inspect command error (e.g. `--rm` already removed container) -> `true`
         - otherwise -> `false`.
       - Return `(StageResult{ExitCode: res.ExitCode, OOMKilled: oomKilled, DurationSeconds: elapsed}, ErrorForExit(spec.Stage, res.ExitCode, oomKilled, res.Stderr))`.

4. **`RestoreLLM(ctx context.Context, mode PauseMode) error`**:
   - Validates `ctx != nil`.
   - `PauseModeAlreadyPaused`: removes `<RuntimeDir>/gpu-lock.json` (ignoring `os.ErrNotExist`) and returns `nil`.
   - `PauseModeSleepL2`: sends `POST <VLLMBaseURL>/wake_up` (bounded by `ProbeTimeout` or 15s); must receive HTTP 200; then polls `GET <VLLMBaseURL>/v1/models` until HTTP 200 (up to `RestoreTimeout`, interval `PollInterval`). On HTTP 200, removes `gpu-lock.json` and returns `nil`. On failure/timeout, preserves `gpu-lock.json` and returns error wrapping `ErrLLMRestoreFailed`.
   - `PauseModeSystemdStop`: executes `sudo -n /usr/bin/systemctl start <VLLMServiceName>`, then polls `GET <VLLMBaseURL>/v1/models` until HTTP 200 (up to `RestoreTimeout`, interval `PollInterval`). On HTTP 200, removes `gpu-lock.json` and returns `nil`. On failure/timeout, preserves `gpu-lock.json` and returns error wrapping `ErrLLMRestoreFailed`.
   - Any other mode (`PauseModeK8sScaleZero`, `""`, unknown): returns error wrapping `ErrLLMRestoreFailed`.

---

## 4. Unit & Integration Tests (`internal/gpuexec/docker_runner_test.go`)

**CRITICAL:** Every top-level test function MUST be named `TestDockerRunner...` so `go test -v -race -run TestDockerRunner ./internal/gpuexec/...` runs 100% of the test suite.

Cover all of the following using pure Go `testing`, `net/http/httptest`, `t.TempDir()`, and in-package fakes (`fakeCommandExecutor`, `fakeResultStore`):
1. `TestDockerRunnerCompileTimeInterfaces`: `var _ Runner = (*DockerRunner)(nil)` and `var _ ResultStore = (*s3store.Client)(nil)`.
2. `TestDockerRunnerExitClassificationAndHelpers`: `ClassifyExitCode` (`0`, `2`, `65`, `69`, `75`, `137` + `runtimeOOMKilled`), `ErrorForExit` sentinel mapping and 512-byte stderr truncation, `StageSpec.Validate`, `ParseProgressLine`, `ParseMemAvailableGiB`, `BuildWorkloadName` (`<= 63` chars, deterministic, collision-resistant).
3. `TestDockerRunnerConfigValidationAndSecretHygiene`: `NewDockerRunner` invalid URLs/paths/missing creds/newline creds/typed-nil `ResultStore`, `DockerRunnerConfigFromApp`, and secret non-leakage in error messages and `encoding/json` marshaling.
4. `TestDockerRunnerPauseLLMSleepL2`: `httptest.Server` serving `POST /sleep?level=2` (200) and `GET /is_sleeping` (`{"is_sleeping":true}` and `true`), `/proc/meminfo` fixture (`96 GiB`), verifies `PauseModeSleepL2` and `gpu-lock.json` mode `0600`.
5. `TestDockerRunnerPauseLLMSystemdFallback`: `httptest.Server` returning `404` / `405` / `501` on `/sleep`, verifies `sudo -n /usr/bin/systemctl stop vllm-qwen38.service`, polling `is-active` (`active` -> `inactive`), `/proc/meminfo` check (`>= 80 GiB`), and `gpu-lock.json` persistence with `PauseModeSystemdStop`.
6. `TestDockerRunnerPauseLLMInsufficientMemory`: `/proc/meminfo` with `40 GiB` returns `errors.Is(err, ErrInsufficientMemory)` and writes no lockfile.
7. `TestDockerRunnerPauseLLMAlreadyPaused`: unreachable vLLM + systemd `inactive` + `>= 80 GiB` returns `PauseModeAlreadyPaused` without writing lockfile.
8. `TestDockerRunnerReconcileOrphans`: sweeps container IDs from `docker ps -a -q --filter label=app=youtube-factory-ml` via `docker rm -f`, removes stale `s3.env`, recovers `systemd_stop` and `sleep_l2` lockfiles (verifying `/v1/models` 200 and lockfile removal), and handles clean/missing-lock state.
9. `TestDockerRunnerRunStageSuccessAndHeartbeats`: captures exact `docker run` arguments (`--rm`, `--gpus`, `all`, `--user`, `10001:10001`, `--shm-size=16g`, `--ulimit`, `memlock=-1`, `--ulimit`, `stack=67108864`, labels, `--name`, `--env-file`, `-e STAGE_SPEC_S3_KEY=...`, `-e STAGE_RESULT_S3_KEY=...`, `-e S3_ENDPOINT=...`, `-e S3_BUCKET=...`, `-e HF_HOME=/models`, `-e HF_HUB_OFFLINE=1`, `-v /var/lib/ai-models:/models:ro`, `--tmpfs /tmp:rw,size=8g`, image), asserts `S3AccessKey`/`S3SecretKey` NEVER appear in CLI args, verifies `s3.env` exists with `0600` permissions during execution and is deleted afterwards, verifies 30s heartbeat throttling via fake clock, and checks `StageResult` loaded from `ResultStore`.
10. `TestDockerRunnerRunStageExitCodesAndOOM`: verifies exit `2`, `65` -> `ErrStageNonRetryable`; `69` -> `ErrStageRetryable`; `75` -> `ErrStageOOM` + `OOMKilled: true`; `137` with `docker inspect` `"true"`, `"false"`, and removed-container error; exit `0` with missing manifest -> `ErrStageResultMissing`.
11. `TestDockerRunnerRunStageContextCancel`: cancels `ctx` while `Stream` blocks, verifies `docker rm -f <containerName>` is invoked with a non-canceled cleanup context, `s3.env` is removed, and `errors.Is(err, context.Canceled)`.
12. `TestDockerRunnerRestoreLLM`: covers `PauseModeSleepL2` (`/wake_up` + `/v1/models`), `PauseModeSystemdStop` (`systemctl start` + `/v1/models`), restore timeout preserving `gpu-lock.json` and returning `ErrLLMRestoreFailed`, `PauseModeAlreadyPaused`, and invalid/`PauseModeK8sScaleZero` mode.
13. `TestDockerRunnerConcurrencyRace`: runs concurrent `RunStage` / `PauseLLM` / `RestoreLLM` calls under `-race` with zero data races.
