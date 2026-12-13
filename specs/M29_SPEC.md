# Milestone M29 Specification: Worker Entrypoints, Multi-Stage Dockerfiles & Deploy Base

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M29`
**Branch:** `agy-wt/M29`
**Primary Owner:** `@spark-coder`
**Target Files:**
- Slice 1 (`cmd/cpu-worker`): `cmd/cpu-worker/main.go`, `cmd/cpu-worker/main_test.go`
- Slice 2 (`cmd/gpu-worker`): `cmd/gpu-worker/main.go`, `cmd/gpu-worker/main_test.go`
- Slice 3 (Multi-Stage Dockerfiles): `Dockerfile.cpu-worker`, `Dockerfile.gpu-worker`, `Dockerfile.dashboard`, `ml/base/Dockerfile.arm64`
- Slice 4 (Kustomize Base Mirror): `deploy/base/{kustomization.yaml,00-namespace.yaml,01-external-secret.yaml,02-postgres-cluster.yaml,03-configmap.yaml,04-s3-bucket-init-job.yaml,05-cpu-worker.yaml,06-dashboard.yaml,07-service.yaml,08-schedule-sync-job.yaml,09-httproute.yaml}`

**Exit-Criteria Verification Command:**
```bash
gofmt -l cmd && go vet ./... && go build ./... && kubectl kustomize deploy/base >/dev/null
```

---

## 1. Module & General Engineering Invariants

1. **Module & Dependencies:** `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`.
2. **Strictly Untouched Files:** Do NOT modify `go.mod`, `go.sum`, `config/channels.yaml`, `.github/workflows/*`, `internal/*`, `cmd/dashboard/*`, `cmd/schedule-sync/*`, or `ml/{tts,image,video,aligner}/*`.
3. **Responsibility-Based Modularity (LOC Budgets):**
   - Source files (`cmd/cpu-worker/main.go`, `cmd/gpu-worker/main.go`): `220-360` LOC target, `450` LOC hard ceiling each.
   - Test files (`cmd/cpu-worker/main_test.go`, `cmd/gpu-worker/main_test.go`): `<= 400` LOC each.
4. **Design by Contract (DbC):**
   - Every exported and unexported Go type, const/var block, function, and method MUST carry a structured Go doc comment defining `Pre-conditions:` and `Post-conditions:`.
   - Every Dockerfile MUST carry a concise top-level `#` header comment defining `Pre-conditions:` and `Post-conditions:`.
5. **Zero Emojis & Secret Hygiene:**
   - Zero emojis anywhere in Go source, comments, tests, Dockerfiles, or YAML.
   - Credential fields (`S3.AccessKey`, `S3.SecretKey`, DSN, tokens) MUST carry `json:"-"` tags and MUST NEVER appear in logs or validation error messages.

---

## 2. Verified Upstream Go Signatures

```go
// internal/config
func Load() (*Config, error)
type LookupFunc func(key string) (string, bool)
const (
    GPUExecutorDocker GPUExecutorMode = "docker"
    GPUExecutorK8s    GPUExecutorMode = "k8s"
)

// internal/db
func New(ctx context.Context, dsn string, oauthKeyBase64 string) (*Store, error)
func (s *Store) Close()
func (s *Store) Ping(ctx context.Context) error

// internal/s3store
func New(cfg config.S3Config, opts ...ClientOption) (*Client, error)
func (c *Client) HealthCheck(ctx context.Context) error

// internal/discovery
func NewFetcher(cfg FetcherConfig, opts ...FetcherOption) (*Fetcher, error)
func NewService(fetcher FeedFetcher, store TopicStore, opts ...ServiceOption) (*Service, error)

// internal/script
func NewGenerator(cfg config.VLLMConfig, opts ...Option) (*Generator, error)

// internal/broll
func NewClient(cfg config.BRollConfig, opts ...ClientOption) (*Client, error)
func NewMusicSelector(tracks []MusicTrack, opts ...MusicOption) (*MusicSelector, error)
func LoadMusicPoolFromDir(rootDir string, opts ...MusicOption) (*MusicSelector, error)

// internal/composite
func NewCompositor(opts ...Option) (*Compositor, error)

// internal/notify
func NewClientFromConfig(tg config.TelegramConfig, dash config.DashboardConfig, httpClient *http.Client) (*Client, error)

// internal/youtube
func QuotaGuardConfigFromConfig(cfg config.YouTubeConfig) QuotaGuardConfig
func NewQuotaGuard(store QuotaLedgerStore, cfg QuotaGuardConfig) (*QuotaGuard, error)
func ParseOAuthClientConfig(raw []byte) (*OAuthClientConfig, error)
func NewUploader(cfg UploaderConfig) (*Uploader, error) // UploaderConfig{OAuthClient, TokenStore, QuotaGuard}

// internal/web
func NewProbeHandler(cfg ProbeHandlerConfig) (*ProbeHandler, error) // ProbeHandlerConfig{CheckDB, CheckTemporal, CheckS3}
func (h *ProbeHandler) RegisterRoutes(mux *http.ServeMux)

// internal/gpuexec
const (
    DefaultVLLMBaseURL     = "http://127.0.0.1:8000"
    DefaultVLLMServiceName = "vllm-qwen38.service"
    DefaultAIModelsHostDir = "/var/lib/ai-models"
    DefaultK8sVLLMBaseURL  = "http://vllm-dgx.ai-infra.svc.cluster.local:8000"
)
func DockerRunnerConfigFromApp(cfg config.Config, store ResultStore) DockerRunnerConfig
func NewDockerRunner(cfg DockerRunnerConfig, opts ...DockerRunnerOption) (*DockerRunner, error)
func NewInClusterK8sClient() (*HTTPK8sClient, error)
func K8sJobRunnerConfigFromApp(cfg config.Config, client K8sClient, store ResultStore) K8sJobRunnerConfig
func NewK8sJobRunner(cfg K8sJobRunnerConfig, opts ...K8sJobRunnerOption) (*K8sJobRunner, error)

// internal/workflows
const (
    TaskQueueCPU = "yt-cpu-queue"
    TaskQueueGPU = "yt-gpu-queue"
)
func NewCPUActivities(cfg CPUActivitiesConfig) (*CPUActivities, error)
func NewBatchCPUActivities(store BatchRunStore) (*BatchCPUActivities, error)
func NewDispatcherActivities(store QuotaDispatchStore, quota QuotaChecker) (*DispatcherActivities, error)
func NewGPUActivities(cfg GPUActivitiesConfig) (*GPUActivities, error)
func NewBatchGPUActivities(runner gpuexec.Runner) (*BatchGPUActivities, error)
func ProduceShortWorkflow(ctx workflow.Context, in ProduceShortInput) (ProduceShortOutput, error)
func GPUWindowBatchWorkflow(ctx workflow.Context, in GPUWindowBatchInput) (GPUWindowBatchOutput, error)
func UploadDispatcherWorkflow(ctx workflow.Context, in UploadDispatcherInput) (UploadDispatcherOutput, error)
```

---

## 3. Slice 1: `cmd/cpu-worker/main.go` & `cmd/cpu-worker/main_test.go`

### 3.1 Constants, Sentinel Errors & Interfaces (`package main`)
```go
const (
	DefaultLUTDir        = "/app/assets/luts"
	DefaultFontsDir      = "/app/assets/fonts"
	EnvLUTDir            = "LUT_DIR"
	EnvFontsDir          = "FONTS_DIR"
	EnvMusicPoolDir      = "MUSIC_POOL_DIR"
	defaultReadHeaderTime = 10 * time.Second
	defaultReadTime       = 15 * time.Second
	defaultIdleTime       = 60 * time.Second
	defaultShutdownGrace  = 15 * time.Second
)

var ErrCPUWorkerInvalidConfig = errors.New("cpu-worker: invalid config")

type WorkerRegistrar interface {
	RegisterWorkflow(w interface{})
	RegisterActivity(a interface{})
}

type ManagedWorker interface {
	WorkerRegistrar
	Start() error
	Stop()
}

type CPUWorkerDeps struct {
	CPUActivities        *workflows.CPUActivities
	BatchCPUActivities   *workflows.BatchCPUActivities
	DispatcherActivities *workflows.DispatcherActivities
	Probe                *web.ProbeHandler
}
```

### 3.2 Behavioral Contracts
1. `RegisterCPUWorker(w WorkerRegistrar, deps CPUWorkerDeps) error`:
   - Rejects nil `w` or any nil activity field (`CPUActivities`, `BatchCPUActivities`, `DispatcherActivities`) with wrapped `ErrCPUWorkerInvalidConfig`.
   - Registers all 3 workflows (`workflows.ProduceShortWorkflow`, `workflows.GPUWindowBatchWorkflow`, `workflows.UploadDispatcherWorkflow`) and all 3 activity structs (`deps.CPUActivities`, `deps.BatchCPUActivities`, `deps.DispatcherActivities`).
2. `NewHealthServer(addr string, probe *web.ProbeHandler) (*http.Server, error)`:
   - Rejects blank `addr` or nil `probe` with wrapped `ErrCPUWorkerInvalidConfig`.
   - Registers `probe.RegisterRoutes(mux)` (`/healthz`, `/ready`) on a fresh `*http.ServeMux` and returns `*http.Server` with `ReadHeaderTimeout`, `ReadTimeout`, `IdleTimeout`, `MaxHeaderBytes: 1 << 20`.
3. `ServeWorker(ctx context.Context, w ManagedWorker, healthSrv *http.Server, ln net.Listener, logger *slog.Logger) error`:
   - Validates non-nil `ctx`, `w`, `healthSrv`, `ln` (returns wrapped `ErrCPUWorkerInvalidConfig` on invalid args).
   - Calls `w.Start()` first; if `Start()` fails, closes `ln` and returns the error without leaving goroutines behind.
   - Starts `healthSrv.Serve(ln)` in a goroutine.
   - Blocks until `ctx.Done()` or `healthSrv.Serve` fails, then calls `w.Stop()` and `healthSrv.Shutdown(shutCtx)` bounded by `defaultShutdownGrace`, returning `errors.Join(...)` if non-nil.
4. `run(ctx context.Context, logger *slog.Logger) error`:
   - Loads `config.Load()`, connects `db.New`, `s3store.New`, `client.Dial`.
   - Wires `discovery.NewFetcher(discovery.FetcherConfig{})` + `discovery.NewService`, `script.NewGenerator(cfg.VLLM)`, `broll.NewClient(cfg.BRoll)`, `broll.LoadMusicPoolFromDir` (when `MUSIC_POOL_DIR` is non-empty) or `broll.NewMusicSelector(nil)`, `composite.NewCompositor()`, `notify.NewClientFromConfig(cfg.Telegram, cfg.Dashboard, nil)`, `youtube.NewQuotaGuard`, and optional `youtube.NewUploader` when `strings.TrimSpace(cfg.YouTube.OAuthClientJSON) != ""`.
   - Resolves `LUTDir` (`LUT_DIR`, fallback `DefaultLUTDir`) and `FontsDir` (`FONTS_DIR`, fallback `DefaultFontsDir`).
   - Builds `CPUActivities`, `BatchCPUActivities`, `DispatcherActivities`, `web.NewProbeHandler` (`store.Ping`, `tc.CheckHealth`, `s3Client.HealthCheck`), `worker.New(tc, cfg.Temporal.CPUQueue, worker.Options{})`.
   - Calls `RegisterCPUWorker`, `NewHealthServer`, `net.Listen("tcp", fmt.Sprintf(":%d", cfg.Dashboard.HealthPort))`, and `ServeWorker`.
5. `main()`: `signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)`, JSON `slog` logger to `os.Stdout`, exits `1` on error.

---

## 4. Slice 2: `cmd/gpu-worker/main.go` & `cmd/gpu-worker/main_test.go`

### 4.1 Rationale & Dedicated Config Loader
On `happy` (`Option 1` systemd unit), `gpu-worker.env` provides ONLY Temporal, S3, `GPU_EXECUTOR`, `AI_MODELS_HOST_DIR`, `VLLM_BASE_URL`, `VLLM_SERVICE_NAME`, `MAX_CONCURRENT_ACTIVITIES`, and optional ML image/health-port settings (NOT `DATABASE_URL`, `TELEGRAM_BOT_TOKEN`, `PEXELS_API_KEY`, `OAUTH_TOKEN_ENCRYPTION_KEY`, or `config/channels.yaml`). `cmd/gpu-worker` MUST use `LoadGPUWorkerConfig(lookup config.LookupFunc)` rather than `config.Load()`.

### 4.2 Constants, Sentinel Errors & Types (`package main`)
```go
var ErrGPUWorkerInvalidConfig = errors.New("gpu-worker: invalid config")

type GPUWorkerConfig struct {
	TemporalHost            string
	TemporalNamespace       string
	TaskQueue               string
	S3                      config.S3Config
	Executor                config.GPUExecutorMode
	AIModelsHostDir         string
	RuntimeDir              string
	VLLMBaseURL             string
	VLLMServiceName         string
	MaxConcurrentActivities int
	K8sJobNamespace         string
	K8sVLLMNamespace        string
	K8sVLLMDeployment       string
	K8sNodeHostname         string
	K8sS3SecretName         string
	TTSImage                string
	AlignerImage            string
	ImageImage              string
	VideoImage              string
	HealthPort              int
}

type WorkerRegistrar interface {
	RegisterActivity(a interface{})
}

type ManagedWorker interface {
	WorkerRegistrar
	Start() error
	Stop()
}

type K8sClientFactory func() (gpuexec.K8sClient, error)
```

### 4.3 Behavioral Contracts
1. `LoadGPUWorkerConfig(lookup config.LookupFunc) (GPUWorkerConfig, error)`:
   - Defaults: `TEMPORAL_HOST` (`"temporal-frontend.temporal-system.svc.cluster.local:7233"`), `TEMPORAL_NAMESPACE` (`"default"`), `TaskQueue` (`TEMPORAL_TASK_QUEUE_GPU`, else `TEMPORAL_TASK_QUEUE`, else `workflows.TaskQueueGPU`), `S3_ENDPOINT` (`"http://seaweedfs-s3.seaweedfs.svc.cluster.local:8333"`), `S3_BUCKET` (`"youtube-factory"`), `S3_REGION` (`"us-east-1"`), `S3_USE_PATH_STYLE` (`true`), `GPU_EXECUTOR` (`config.GPUExecutorDocker`), `AI_MODELS_HOST_DIR` (`gpuexec.DefaultAIModelsHostDir`), `GPU_RUNTIME_DIR` (`""`), `VLLM_BASE_URL` (falls back to `VLLM_URL`, default `gpuexec.DefaultVLLMBaseURL` for docker or `gpuexec.DefaultK8sVLLMBaseURL` for k8s), `VLLM_SERVICE_NAME` (`gpuexec.DefaultVLLMServiceName`), `MAX_CONCURRENT_ACTIVITIES` (`1`), `HEALTH_PORT` (`8081`).
   - Validation (returning wrapped `ErrGPUWorkerInvalidConfig` without ever echoing S3 credentials):
     - Non-nil `lookup`, valid `host:port` for `TemporalHost`, non-empty `TemporalNamespace` and `TaskQueue`.
     - Valid http(s) `S3.Endpoint`, non-empty `S3.Bucket`, `S3.Region`, non-empty `S3.AccessKey`, `S3.SecretKey` (without CR/LF/NUL).
     - `Executor` strictly `config.GPUExecutorDocker` or `config.GPUExecutorK8s`.
     - `AIModelsHostDir` absolute; `VLLMBaseURL` http(s) URL; `VLLMServiceName` non-empty; `MaxConcurrentActivities == 1` (single-concurrency GB10 invariant); `HealthPort` in `0..65535`.
2. `BuildRunner(cfg GPUWorkerConfig, store gpuexec.ResultStore, k8sFactory K8sClientFactory) (gpuexec.Runner, error)`:
   - Rejects nil `store` with wrapped `ErrGPUWorkerInvalidConfig`.
   - When `cfg.Executor == config.GPUExecutorDocker`: projects `appCfg` via `gpuexec.DockerRunnerConfigFromApp(appCfg, store)`, sets `RuntimeDir` if non-empty, returns `gpuexec.NewDockerRunner(rCfg)`.
   - When `cfg.Executor == config.GPUExecutorK8s`: uses `k8sFactory` (or `gpuexec.NewInClusterK8sClient` if nil), projects `appCfg` via `gpuexec.K8sJobRunnerConfigFromApp(appCfg, k8sClient, store)`, applies non-empty K8s overrides (`K8sJobNamespace`, `K8sVLLMNamespace`, `K8sVLLMDeployment`, `K8sNodeHostname`, `K8sS3SecretName`), returns `gpuexec.NewK8sJobRunner(rCfg)`.
   - Any other executor returns wrapped `ErrGPUWorkerInvalidConfig`.
3. `NewGPUWorkerOptions(cfg GPUWorkerConfig) (worker.Options, error)`:
   - Requires `cfg.MaxConcurrentActivities == 1` (else wrapped `ErrGPUWorkerInvalidConfig`).
   - Returns `worker.Options{MaxConcurrentActivityExecutionSize: 1, DisableWorkflowWorker: true}`.
4. `RegisterGPUWorker(w WorkerRegistrar, gpuActs *workflows.GPUActivities, batchActs *workflows.BatchGPUActivities) error`:
   - Rejects nil `w`, `gpuActs`, or `batchActs` with wrapped `ErrGPUWorkerInvalidConfig`; registers both activity sets.
5. `NewHealthServer(addr string, checkTemporal, checkS3 web.ProbeFunc) (*http.Server, error)`:
   - Rejects blank `addr`, nil `checkTemporal`, or nil `checkS3` with wrapped `ErrGPUWorkerInvalidConfig`.
   - Builds `web.NewProbeHandler` with `CheckDB: func(context.Context) error { return nil }`, `CheckTemporal: checkTemporal`, `CheckS3: checkS3` and registers routes on a fresh `*http.ServeMux`.
6. `ServeWorker(ctx context.Context, runner gpuexec.Runner, w ManagedWorker, healthSrv *http.Server, ln net.Listener, logger *slog.Logger) error`:
   - Validates non-nil `ctx`, `runner`, `w` (and non-nil `ln` when `healthSrv != nil`).
   - **MANDATORY ORDERING INVARIANT:** Calls `runner.ReconcileOrphans(ctx)` BEFORE `w.Start()`. If `ReconcileOrphans` fails, closes `ln` (if non-nil) and returns the wrapped error immediately without calling `w.Start()`.
   - Starts `w.Start()`; if `healthSrv != nil`, serves `ln` in a goroutine; on `ctx.Done()` or HTTP error, calls `w.Stop()` and shuts down `healthSrv` gracefully within `defaultShutdownGrace`.
7. `run(ctx context.Context, logger *slog.Logger) error` + `main()`: wires `LoadGPUWorkerConfig(os.LookupEnv)`, `s3store.New`, `BuildRunner`, `client.Dial`, `workflows.NewGPUActivities`, `workflows.NewBatchGPUActivities`, `NewGPUWorkerOptions`, `worker.New(tc, cfg.TaskQueue, opts)`, `RegisterGPUWorker`, optional health server (`cfg.HealthPort > 0`), and `ServeWorker`.

---

## 5. Slice 3: Multi-Stage Dockerfiles

1. **`Dockerfile.cpu-worker`** (`context: .`, `linux/amd64`):
   - Builder stage (`FROM --platform=$BUILDPLATFORM golang:1.27 AS builder`): copies `go.mod`, `go.sum`, runs `go mod download`, copies `cmd/`, `internal/`, `config/`, builds static `CGO_ENABLED=0` binaries `/out/cpu-worker` (`./cmd/cpu-worker`) and `/out/schedule-sync` (`./cmd/schedule-sync`, required by `deploy/base/08-schedule-sync-job.yaml`).
   - Runtime stage (`FROM ubuntu:24.04 AS runtime`): installs `ffmpeg`, `ca-certificates`, `tzdata`, `fontconfig`, `fonts-dejavu-core`, `fonts-liberation2`, `curl` (`--no-install-recommends`), cleans apt lists. Populates `/app/assets/fonts/` with all 7 OFL fonts in `config/channels.yaml` (`Cinzel-Bold.ttf`, `SpaceGrotesk-Bold.ttf`, `IBMPlexSans-Bold.ttf`, `Outfit-ExtraBold.ttf`, `LibreBaskerville-Bold.ttf`, `PlusJakartaSans-ExtraBold.ttf`, `Oswald-Bold.ttf`) fetched from Google Fonts OFL GitHub raw URLs with deterministic fallback to `/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf`, installs into `/usr/share/fonts/truetype/youtube-factory/`, runs `fc-cache -f`, purges `curl`. Generates all 7 `.cube` LUT files in `/app/assets/luts/` (`archival_amber_film.cube`, `silicon_cool_clean.cube`, `wsj_neutral_slate.cube`, `paparazzi_flash_pop.cube`, `broadcast_civics_matte.cube`, `cosmos_deep_teal.cube`, `noir_bleach_bypass.cube`). Copies `/out/cpu-worker` and `/out/schedule-sync` to `/usr/local/bin/` and `config/channels.yaml` to `/app/config/channels.yaml`. Creates user/group `10001:10001`, sets ownership/permissions, `ENV LUT_DIR=/app/assets/luts FONTS_DIR=/app/assets/fonts CHANNELS_CONFIG_PATH=/app/config/channels.yaml HEALTH_PORT=8081`, `USER 10001:10001`, `EXPOSE 8081`, `ENTRYPOINT ["/usr/local/bin/cpu-worker"]`.
2. **`Dockerfile.gpu-worker`** (`context: .`, `linux/arm64`):
   - Builder stage (`FROM --platform=$BUILDPLATFORM golang:1.27 AS builder`, `ARG TARGETOS=linux`, `ARG TARGETARCH=arm64`): static `CGO_ENABLED=0` build of `./cmd/gpu-worker` to `/out/gpu-worker`.
   - Runtime stage (`FROM gcr.io/distroless/static:nonroot`): copies `/out/gpu-worker` to `/usr/local/bin/gpu-worker`, `USER 10001:10001`, `EXPOSE 8081`, `ENTRYPOINT ["/usr/local/bin/gpu-worker"]`.
3. **`Dockerfile.dashboard`** (`context: .`, `linux/amd64`):
   - Builder stage (`FROM --platform=$BUILDPLATFORM golang:1.27 AS builder`, `ARG TARGETOS=linux`, `ARG TARGETARCH=amd64`): static `CGO_ENABLED=0` build of `./cmd/dashboard` to `/out/dashboard`.
   - Runtime stage (`FROM gcr.io/distroless/static:nonroot`): copies `/out/dashboard` to `/usr/local/bin/dashboard` and `config/channels.yaml` to `/app/config/channels.yaml`, sets `ENV CHANNELS_CONFIG_PATH=/app/config/channels.yaml DASHBOARD_PORT=8080`, `USER 10001:10001`, `EXPOSE 8080`, `ENTRYPOINT ["/usr/local/bin/dashboard"]`.
4. **`ml/base/Dockerfile.arm64`** (`context: ml/base`, `linux/arm64`):
   - `FROM nvcr.io/nvidia/cuda:13.0.0-runtime-ubuntu24.04`
   - Installs `python3.12`, `python3-pip`, `python3-venv`, `ca-certificates`, `curl`, `git`, `libsndfile1`, `ffmpeg` (`--no-install-recommends`), cleans apt lists, symlinks `/usr/local/bin/python3` -> `/usr/bin/python3.12` (if needed), removes `/usr/lib/python3.*/EXTERNALLY-MANAGED`.
   - Installs `torch`, `torchvision`, `torchaudio` from `https://download.pytorch.org/whl/cu130` plus `boto3>=1.36,<2.0`, `pydantic>=2.10,<3.0`, `numpy>=2.1,<3.0`.
   - Creates `10001:10001` user/group and `/models`, `/app` owned by `10001:10001`, sets `ENV HF_HOME=/models HF_HUB_OFFLINE=1 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_BREAK_SYSTEM_PACKAGES=1`, `WORKDIR /app`, `USER 10001:10001`.

---

## 6. Slice 4: Mirror Base K8s Manifests under `deploy/base/`

Mirror verbatim from `k8s-gitops/apps/base/youtube-factory/` (zero `*backup*.yaml` filenames):
- `deploy/base/kustomization.yaml`
- `deploy/base/00-namespace.yaml`
- `deploy/base/01-external-secret.yaml`
- `deploy/base/02-postgres-cluster.yaml`
- `deploy/base/03-configmap.yaml`
- `deploy/base/04-s3-bucket-init-job.yaml`
- `deploy/base/05-cpu-worker.yaml`
- `deploy/base/06-dashboard.yaml`
- `deploy/base/07-service.yaml`
- `deploy/base/08-schedule-sync-job.yaml`
- `deploy/base/09-httproute.yaml`
