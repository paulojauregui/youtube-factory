# Milestone M13 Specification: Option 2 `K8sJobRunner` (`vllm-qwen38` Scale-0)

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M13`
**Branch:** `agy-wt/M13`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/gpuexec/k8s_runner.go`
- `internal/gpuexec/k8s_runner_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/gpuexec && go vet ./internal/gpuexec/... && go test -v -race -run TestK8sJobRunner ./internal/gpuexec/...
```

---

## 1. Module & General Engineering Invariants

1. **Package:** `package gpuexec` under `internal/gpuexec/`.
2. **Module & Dependencies:** Module `github.com/paulojauregui/youtube-factory` (`go 1.27`). Zero new third-party dependencies in `go.mod` or `go.sum`. Use Go standard library packages only (`bufio`, `bytes`, `context`, `crypto/tls`, `crypto/x509`, `encoding/json`, `errors`, `fmt`, `io`, `net`, `net/http`, `net/url`, `os`, `strings`, `sync`, `time`) plus `github.com/paulojauregui/youtube-factory/internal/config`.
3. **Zero External Test/Mock Libraries:** Use pure Go `testing`, `net/http/httptest`, and in-package fakes.
4. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, interface, constructor, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
5. **Zero Emojis:** Prohibited in all source code, comments, error messages, tests, and specifications.
6. **Secret Hygiene:**
   - `K8sJobRunnerConfig.Client` and `K8sJobRunnerConfig.ResultStore` carry `json:"-"` tags.
   - `HTTPK8sClient` stores the Kubernetes bearer token in an unexported field (`bearerToken`) and MUST NEVER echo it in error messages or `String()` output.
   - S3 credentials (`S3_ACCESS_KEY`, `S3_SECRET_KEY`) MUST NEVER appear in Job container `Env` slices or Job metadata. They are injected exclusively via `EnvFrom` referencing `SecretRef` (`youtube-factory-secrets` by default).
7. **Concurrency Safety:** `*K8sJobRunner` and `*HTTPK8sClient` must be safe for concurrent use across goroutines (verified under `go test -race`).

---

## 2. Existing Package Symbols (Do NOT Redeclare)

The following symbols already exist in `package gpuexec` (`internal/gpuexec/runner.go` and `internal/gpuexec/docker_runner.go`) and MUST NOT be redeclared in `k8s_runner.go`:
- **From `runner.go`:**
  - `StageKind`, `StageTTS`, `StageImage`, `StageVideo`, `StageAligner`
  - `PauseMode`, `PauseModeSleepL2`, `PauseModeSystemdStop`, `PauseModeK8sScaleZero`, `PauseModeAlreadyPaused`
  - `LabelAppKey`, `LabelAppValue`, `LabelRunIDKey`, `LabelStageKey`
  - `DefaultContainerModelsDir`, `MinShmSizeGiB`, `DefaultHeartbeatInterval`
  - `ExitCodeSuccess`, `ExitCodeInvalidArgs`, `ExitCodeDataErr`, `ExitCodeUnavailable`, `ExitCodeTempFailOOM`, `ExitCodeSIGKILL`
  - `ErrInvalidSpec`, `ErrInvalidConfig`, `ErrStageNonRetryable`, `ErrStageOOM`, `ErrStageRetryable`, `ErrStageFailed`, `ErrStageResultMissing`, `ErrLLMRestoreFailed`, `ErrOrphanReconcile`
  - `ResultStore`, `StageSpec`, `StageResult`, `Runner`, `StageError`, `ClassifyExitCode`, `ErrorForExit`, `ProgressEvent`, `ParseProgressLine`, `StageResultManifest`, `BuildWorkloadName`
- **From `docker_runner.go`:**
  - Exported: `DefaultAIModelsHostDir`, `DefaultProbeTimeout`, `DefaultPollInterval`, `WithHTTPClient`, `WithNowFunc`, `WithSleepFunc` (Note: `WithHTTPClient`, `WithNowFunc`, `WithSleepFunc` are `DockerRunnerOption` functions; use `WithK8sHTTPClient`, `WithK8sNowFunc`, `WithK8sSleepFunc` for `K8sJobRunnerOption`).
  - Unexported helpers available directly in `package gpuexec`: `streamLineBufBytes` (`1<<20`), `maxStderrBytes` (`64<<10`), `parseHTTPURL`, `validateAbsPath`, `isControlRune`, `defaultSleep`, `isTypedNil`, `doHTTPStatus`, `firstNonEmpty`, `errorText`, `firstErr`, `truncateBytes`.

---

## 3. `internal/gpuexec/k8s_runner.go` Specification

### 3.1 Defaults & Sentinel Error
```go
const (
	DefaultK8sJobNamespace        = "youtube-factory"
	DefaultK8sVLLMNamespace       = "ai-infra"
	DefaultK8sVLLMDeployment      = "vllm-qwen38"
	DefaultK8sVLLMPodSelector     = "app.kubernetes.io/name=vllm-qwen38"
	DefaultK8sVLLMBaseURL         = "http://vllm-dgx.ai-infra.svc.cluster.local:8000"
	DefaultK8sNodeHostname        = "happy"
	DefaultK8sNodeSelectorKey     = "kubernetes.io/hostname"
	DefaultK8sGPUTaintKey         = "gpu"
	DefaultK8sGPUTaintValue       = "gb10"
	DefaultK8sGPUTaintEffect      = "NoSchedule"
	DefaultK8sGPUResourceName     = "nvidia.com/gpu"
	DefaultK8sGPUResourceQuantity = "1"
	DefaultK8sContainerUID  int64 = 10001
	DefaultK8sContainerGID  int64 = 10001
	DefaultK8sTTLSeconds    int32 = 600
	DefaultK8sBackoffLimit  int32 = 0
	DefaultK8sS3SecretName        = "youtube-factory-secrets"
	DefaultK8sStageContainer      = "stage"
	DefaultK8sShmMountPath        = "/dev/shm"
	DefaultK8sScaleDownTimeout    = 90 * time.Second
	DefaultK8sRestoreTimeout      = 150 * time.Second
	DefaultK8sPodStartTimeout     = 120 * time.Second
	DefaultK8sPropagationPolicy   = "Background"
	K8sReasonOOMKilled            = "OOMKilled"
)

var (
	// ErrK8sNotFound is returned when a Kubernetes resource does not exist (HTTP 404).
	ErrK8sNotFound = errors.New("gpuexec: kubernetes resource not found")
)
```

### 3.2 Kubernetes API Wire-Compatible Types
Define lightweight stdlib structs with exact Kubernetes JSON field tags (`omitempty` where optional) compatible with `apps/v1`, `autoscaling/v1`, `batch/v1`, and `core/v1`:

- `K8sObjectMeta`: `Name string` (`json:"name,omitempty"`), `Namespace string` (`json:"namespace,omitempty"`), `Labels map[string]string` (`json:"labels,omitempty"`), `DeletionTimestamp *time.Time` (`json:"deletionTimestamp,omitempty"`)
- `K8sScaleSpec`: `Replicas int32` (`json:"replicas"`)
- `K8sScaleStatus`: `Replicas int32` (`json:"replicas"`)
- `K8sScale`: `APIVersion string` (`json:"apiVersion,omitempty"`), `Kind string` (`json:"kind,omitempty"`), `Metadata K8sObjectMeta` (`json:"metadata,omitempty"`), `Spec K8sScaleSpec` (`json:"spec"`), `Status K8sScaleStatus` (`json:"status,omitempty"`)
- `K8sToleration`: `Key string` (`json:"key,omitempty"`), `Operator string` (`json:"operator,omitempty"`), `Value string` (`json:"value,omitempty"`), `Effect string` (`json:"effect,omitempty"`)
- `K8sPodSecurityContext`: `RunAsNonRoot *bool` (`json:"runAsNonRoot,omitempty"`), `RunAsUser *int64` (`json:"runAsUser,omitempty"`), `RunAsGroup *int64` (`json:"runAsGroup,omitempty"`), `FSGroup *int64` (`json:"fsGroup,omitempty"`)
- `K8sSecurityContext`: `RunAsNonRoot *bool` (`json:"runAsNonRoot,omitempty"`), `RunAsUser *int64` (`json:"runAsUser,omitempty"`), `RunAsGroup *int64` (`json:"runAsGroup,omitempty"`), `AllowPrivilegeEscalation *bool` (`json:"allowPrivilegeEscalation,omitempty"`)
- `K8sResourceRequirements`: `Limits map[string]string` (`json:"limits,omitempty"`), `Requests map[string]string` (`json:"requests,omitempty"`)
- `K8sEnvVar`: `Name string` (`json:"name"`), `Value string` (`json:"value,omitempty"`)
- `K8sSecretEnvSource`: `Name string` (`json:"name"`)
- `K8sEnvFromSource`: `SecretRef *K8sSecretEnvSource` (`json:"secretRef,omitempty"`)
- `K8sVolumeMount`: `Name string` (`json:"name"`), `MountPath string` (`json:"mountPath"`), `ReadOnly bool` (`json:"readOnly,omitempty"`)
- `K8sHostPathVolumeSource`: `Path string` (`json:"path"`), `Type string` (`json:"type,omitempty"`)
- `K8sEmptyDirVolumeSource`: `Medium string` (`json:"medium,omitempty"`), `SizeLimit string` (`json:"sizeLimit,omitempty"`)
- `K8sVolume`: `Name string` (`json:"name"`), `HostPath *K8sHostPathVolumeSource` (`json:"hostPath,omitempty"`), `EmptyDir *K8sEmptyDirVolumeSource` (`json:"emptyDir,omitempty"`)
- `K8sContainer`: `Name string` (`json:"name"`), `Image string` (`json:"image"`), `Env []K8sEnvVar` (`json:"env,omitempty"`), `EnvFrom []K8sEnvFromSource` (`json:"envFrom,omitempty"`), `Resources K8sResourceRequirements` (`json:"resources,omitempty"`), `SecurityContext *K8sSecurityContext` (`json:"securityContext,omitempty"`), `VolumeMounts []K8sVolumeMount` (`json:"volumeMounts,omitempty"`)
- `K8sPodSpec`: `RestartPolicy string` (`json:"restartPolicy,omitempty"`), `NodeSelector map[string]string` (`json:"nodeSelector,omitempty"`), `Tolerations []K8sToleration` (`json:"tolerations,omitempty"`), `SecurityContext *K8sPodSecurityContext` (`json:"securityContext,omitempty"`), `Containers []K8sContainer` (`json:"containers"`), `Volumes []K8sVolume` (`json:"volumes,omitempty"`)
- `K8sPodTemplateSpec`: `Metadata K8sObjectMeta` (`json:"metadata,omitempty"`), `Spec K8sPodSpec` (`json:"spec"`)
- `K8sJobSpec`: `BackoffLimit *int32` (`json:"backoffLimit,omitempty"`), `TTLSecondsAfterFinished *int32` (`json:"ttlSecondsAfterFinished,omitempty"`), `ActiveDeadlineSeconds *int64` (`json:"activeDeadlineSeconds,omitempty"`), `Template K8sPodTemplateSpec` (`json:"template"`)
- `K8sJobCondition`: `Type string` (`json:"type"`), `Status string` (`json:"status"`), `Reason string` (`json:"reason,omitempty"`), `Message string` (`json:"message,omitempty"`)
- `K8sJobStatus`: `Active int32` (`json:"active,omitempty"`), `Succeeded int32` (`json:"succeeded,omitempty"`), `Failed int32` (`json:"failed,omitempty"`), `Conditions []K8sJobCondition` (`json:"conditions,omitempty"`)
- `K8sJob`: `APIVersion string` (`json:"apiVersion,omitempty"`), `Kind string` (`json:"kind,omitempty"`), `Metadata K8sObjectMeta` (`json:"metadata"`), `Spec K8sJobSpec` (`json:"spec"`), `Status K8sJobStatus` (`json:"status,omitempty"`)
- `K8sJobList`: `Items []K8sJob` (`json:"items"`)
- `K8sContainerStateRunning`: `StartedAt *time.Time` (`json:"startedAt,omitempty"`)
- `K8sContainerStateWaiting`: `Reason string` (`json:"reason,omitempty"`), `Message string` (`json:"message,omitempty"`)
- `K8sContainerStateTerminated`: `ExitCode int32` (`json:"exitCode"`), `Reason string` (`json:"reason,omitempty"`), `Message string` (`json:"message,omitempty"`)
- `K8sContainerState`: `Running *K8sContainerStateRunning` (`json:"running,omitempty"`), `Waiting *K8sContainerStateWaiting` (`json:"waiting,omitempty"`), `Terminated *K8sContainerStateTerminated` (`json:"terminated,omitempty"`)
- `K8sContainerStatus`: `Name string` (`json:"name"`), `State K8sContainerState` (`json:"state"`)
- `K8sPodStatus`: `Phase string` (`json:"phase,omitempty"`), `Reason string` (`json:"reason,omitempty"`), `Message string` (`json:"message,omitempty"`), `ContainerStatuses []K8sContainerStatus` (`json:"containerStatuses,omitempty"`)
- `K8sPod`: `Metadata K8sObjectMeta` (`json:"metadata"`), `Spec K8sPodSpec` (`json:"spec,omitempty"`), `Status K8sPodStatus` (`json:"status,omitempty"`)
- `K8sPodList`: `Items []K8sPod` (`json:"items"`)

### 3.3 `K8sClient` Interface & `HTTPK8sClient`
```go
type K8sClient interface {
	GetDeploymentScale(ctx context.Context, namespace, name string) (int32, error)
	UpdateDeploymentScale(ctx context.Context, namespace, name string, replicas int32) error
	ListPods(ctx context.Context, namespace, labelSelector string) ([]K8sPod, error)
	StreamPodLogs(ctx context.Context, namespace, podName, containerName string, follow bool) (io.ReadCloser, error)
	CreateJob(ctx context.Context, namespace string, job *K8sJob) (*K8sJob, error)
	GetJob(ctx context.Context, namespace, name string) (*K8sJob, error)
	ListJobs(ctx context.Context, namespace, labelSelector string) ([]K8sJob, error)
	DeleteJob(ctx context.Context, namespace, name string, propagationPolicy string) error
}
```
- `HTTPK8sClient` implements `K8sClient` (`var _ K8sClient = (*HTTPK8sClient)(nil)`):
  - `NewHTTPK8sClient(apiServerURL, bearerToken string, httpClient *http.Client) (*HTTPK8sClient, error)`:
    - Validates `apiServerURL` with `parseHTTPURL(..., "k8s_api_server_url")`, trims trailing `/`.
    - Rejects `hasUnsafeByte(bearerToken)` without echoing the token.
    - Defaults `httpClient` to `&http.Client{Timeout: 30 * time.Second}` when nil.
  - `NewInClusterK8sClient() (*HTTPK8sClient, error)`:
    - Reads `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT` from environment (`os.Getenv`).
    - Reads `/var/run/secrets/kubernetes.io/serviceaccount/token` and `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`.
    - Appends CA PEM to an `x509.CertPool`, constructs an `&http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}, Timeout: 30 * time.Second}`, and calls `NewHTTPK8sClient("https://"+net.JoinHostPort(host, port), strings.TrimSpace(string(token)), client)`.
  - Wire paths (each non-empty bearer token sets `Authorization: Bearer <token>`):
    - `GetDeploymentScale`: `GET /apis/apps/v1/namespaces/{ns}/deployments/{name}/scale` -> returns `scale.Spec.Replicas` (HTTP 404 wraps `ErrK8sNotFound`).
    - `UpdateDeploymentScale`: `PUT /apis/apps/v1/namespaces/{ns}/deployments/{name}/scale` with JSON `K8sScale{APIVersion: "autoscaling/v1", Kind: "Scale", Metadata: K8sObjectMeta{Name: name, Namespace: namespace}, Spec: K8sScaleSpec{Replicas: replicas}}`.
    - `ListPods`: `GET /api/v1/namespaces/{ns}/pods` (with `?labelSelector=<escaped>` when non-empty) -> returns `list.Items`.
    - `StreamPodLogs`: `GET /api/v1/namespaces/{ns}/pods/{pod}/log` with query params `container` (when non-empty) and `follow=true|false`; uses a client with `Timeout: 0` (shallow copy of `httpClient` with `Timeout = 0` so streaming follows context cancellation instead of a 30s client timeout); returns `resp.Body` on HTTP 200 (HTTP 404 wraps `ErrK8sNotFound`; non-2xx drains/closes body and returns error).
    - `CreateJob`: `POST /apis/batch/v1/namespaces/{ns}/jobs` with JSON `*job` -> returns decoded `*K8sJob`.
    - `GetJob`: `GET /apis/batch/v1/namespaces/{ns}/jobs/{name}` -> returns decoded `*K8sJob` (HTTP 404 wraps `ErrK8sNotFound`).
    - `ListJobs`: `GET /api/v1/namespaces/{ns}/jobs` (with `?labelSelector=<escaped>` when non-empty) -> returns `list.Items`.
    - `DeleteJob`: `DELETE /apis/batch/v1/namespaces/{ns}/jobs/{name}` (with `?propagationPolicy=<escaped>` when non-empty); HTTP 404 returns `nil` (idempotent).

### 3.4 `K8sJobRunnerConfig`, Options & Constructor
```go
type K8sJobRunnerConfig struct {
	JobNamespace       string        `json:"job_namespace"`
	VLLMNamespace      string        `json:"vllm_namespace"`
	VLLMDeploymentName string        `json:"vllm_deployment_name"`
	VLLMPodSelector    string        `json:"vllm_pod_selector"`
	VLLMBaseURL        string        `json:"vllm_base_url"`
	NodeHostname       string        `json:"node_hostname"`
	AIModelsHostDir    string        `json:"ai_models_host_dir"`
	S3Endpoint         string        `json:"s3_endpoint"`
	S3Bucket           string        `json:"s3_bucket"`
	S3SecretName       string        `json:"s3_secret_name"`
	ContainerUID       int64         `json:"container_uid"`
	ContainerGID       int64         `json:"container_gid"`
	TTLSeconds         int32         `json:"ttl_seconds"`
	ProbeTimeout       time.Duration `json:"probe_timeout"`
	ScaleDownTimeout   time.Duration `json:"scale_down_timeout"`
	RestoreTimeout     time.Duration `json:"restore_timeout"`
	PodStartTimeout    time.Duration `json:"pod_start_timeout"`
	PollInterval       time.Duration `json:"poll_interval"`
	HeartbeatInterval  time.Duration `json:"heartbeat_interval"`
	Client             K8sClient     `json:"-"`
	ResultStore        ResultStore   `json:"-"`
}
```
- `K8sJobRunnerConfigFromApp(cfg config.Config, client K8sClient, store ResultStore) K8sJobRunnerConfig`:
  - Sets `VLLMBaseURL: firstNonEmpty(cfg.VLLM.URL, cfg.GPUWindow.VLLMBaseURL)`, `AIModelsHostDir: cfg.GPUWindow.AIModelsHostDir`, `S3Endpoint: cfg.S3.Endpoint`, `S3Bucket: cfg.S3.Bucket`, `Client: client`, `ResultStore: store`. Leaves all other fields zero so `NewK8sJobRunner` applies defaults.
- `type K8sJobRunnerOption func(*K8sJobRunner)`:
  - `WithK8sHTTPClient(client *http.Client) K8sJobRunnerOption` (ignores nil)
  - `WithK8sNowFunc(now func() time.Time) K8sJobRunnerOption` (ignores nil)
  - `WithK8sSleepFunc(sleep func(context.Context, time.Duration) error) K8sJobRunnerOption` (ignores nil)
- `NewK8sJobRunner(cfg K8sJobRunnerConfig, opts ...K8sJobRunnerOption) (*K8sJobRunner, error)`:
  - Applies defaults for zero string/int/duration fields (`ContainerUID == 0` -> `DefaultK8sContainerUID`, `ContainerGID == 0` -> `DefaultK8sContainerGID`, `TTLSeconds == 0` -> `DefaultK8sTTLSeconds`, etc.).
  - Rejects `< 0` for `ContainerUID`, `ContainerGID`, `TTLSeconds`, and any `time.Duration` field (`ProbeTimeout`, `ScaleDownTimeout`, `RestoreTimeout`, `PodStartTimeout`, `PollInterval`, `HeartbeatInterval`).
  - Validates `VLLMBaseURL` (via `parseHTTPURL`) and trims trailing `/`.
  - Requires non-empty `S3Endpoint` valid via `parseHTTPURL`, non-empty `S3Bucket` (`strings.TrimSpace`), absolute `AIModelsHostDir` via `validateAbsPath`.
  - Validates non-empty, control-char-free `JobNamespace`, `VLLMNamespace`, `VLLMDeploymentName`, `VLLMPodSelector`, `NodeHostname`, `S3SecretName`.
  - Rejects `cfg.Client == nil || isTypedNil(cfg.Client)` and `cfg.ResultStore == nil || isTypedNil(cfg.ResultStore)`.
  - All validation failures wrap `ErrInvalidConfig`.
  - Initializes `httpClient: &http.Client{Timeout: cfg.ProbeTimeout}`, `now: time.Now`, `sleep: defaultSleep`, applies non-nil `opts`.

### 3.5 `K8sJobRunner` Methods (Implements `Runner`)
`var _ Runner = (*K8sJobRunner)(nil)`

1. **`ReconcileOrphans(ctx context.Context) error`**:
   - If `ctx == nil`, return `fmt.Errorf("%w: nil context", ErrOrphanReconcile)`.
   - Lock `r.lifecycleMu`.
   - Call `r.cfg.Client.ListJobs(ctx, r.cfg.JobNamespace, fmt.Sprintf("%s=%s", LabelAppKey, LabelAppValue))`.
   - For each Job returned, call `DeleteJob(ctx, r.cfg.JobNamespace, job.Metadata.Name, DefaultK8sPropagationPolicy)`; ignore `ErrK8sNotFound`, collect other errors.
   - Call `GetDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName)`. If `err != nil`, append error; else if `replicas == 0`, call `r.restoreLocked(ctx, PauseModeK8sScaleZero)` and append any error.
   - If `len(errs) > 0`, return `fmt.Errorf("%w: %w", ErrOrphanReconcile, errors.Join(errs...))`.

2. **`PauseLLM(ctx context.Context) (PauseMode, error)`**:
   - If `ctx == nil`, return `"", fmt.Errorf("%w: nil context", ErrInvalidConfig)`.
   - Lock `r.lifecycleMu`.
   - CRITICAL INVARIANT: MUST NOT call HTTP `/sleep` or `/is_sleeping` or `/wake_up`. Kubernetes extended resource accounting (`nvidia.com/gpu: 1`) never frees the GPU while a Pod remains `Running`.
   - Call `GetDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName)`.
   - Record `mode := PauseModeAlreadyPaused`; if `replicas > 0`, set `mode = PauseModeK8sScaleZero` and call `UpdateDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName, 0)`.
   - Wait until zero vLLM Pods remain `Running` or `Terminating` (up to `r.cfg.ScaleDownTimeout`):
     - Poll `ListPods(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMPodSelector)`.
     - Count `running` and `terminating`:
       - If `pod.Metadata.DeletionTimestamp != nil`: `terminating++`
       - Else if `pod.Status.Phase == "Running"`: `running++`
     - When `running == 0 && terminating == 0`, return `mode, nil`.
     - If `!r.now().Before(deadline)`, return `"", fmt.Errorf("gpuexec: timed out waiting for vllm-qwen38 scale-down (running=%d, terminating=%d)", running, terminating)`.
     - Otherwise `r.sleep(ctx, r.cfg.PollInterval)`.

3. **`RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)`**:
   - If `ctx == nil`, return `StageResult{}, fmt.Errorf("%w: nil context", ErrInvalidSpec)`.
   - Call `spec.Validate()`; on error return `StageResult{}, err`.
   - Create `stageCtx, cancel := context.WithTimeout(ctx, time.Duration(spec.TimeoutSeconds)*time.Second)`; `defer cancel()`.
   - Record `start := r.now()`.
   - Build `jobName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)` and construct `*K8sJob`:
     - `APIVersion: "batch/v1"`, `Kind: "Job"`
     - `Metadata`: `Name: jobName`, `Namespace: r.cfg.JobNamespace`, `Labels: {LabelAppKey: LabelAppValue, LabelRunIDKey: strings.TrimSpace(spec.RunID), LabelStageKey: string(spec.Stage)}`
     - `Spec.BackoffLimit`: `&backoffLimit` (`0`)
     - `Spec.TTLSecondsAfterFinished`: `&ttl` (`r.cfg.TTLSeconds`, default `600`)
     - `Spec.ActiveDeadlineSeconds`: `&activeDeadline` (`int64(spec.TimeoutSeconds)`)
     - `Spec.Template.Metadata.Labels`: `{LabelAppKey: LabelAppValue, LabelRunIDKey: ..., LabelStageKey: ..., "job-name": jobName}`
     - `Spec.Template.Spec`:
       - `RestartPolicy: "Never"`
       - `NodeSelector: {DefaultK8sNodeSelectorKey: r.cfg.NodeHostname}`
       - `Tolerations: [{Key: DefaultK8sGPUTaintKey, Operator: "Equal", Value: DefaultK8sGPUTaintValue, Effect: DefaultK8sGPUTaintEffect}]`
       - `SecurityContext`: `RunAsNonRoot: true`, `RunAsUser: &uid`, `RunAsGroup: &gid`, `FSGroup: &gid`
       - `Containers`: 1 container (`Name: DefaultK8sStageContainer` = `"stage"`, `Image: strings.TrimSpace(spec.Image)`):
         - `SecurityContext`: `RunAsNonRoot: true`, `RunAsUser: &uid`, `RunAsGroup: &gid`, `AllowPrivilegeEscalation: false`
         - `Resources`: `Limits: {DefaultK8sGPUResourceName: DefaultK8sGPUResourceQuantity}`, `Requests: {DefaultK8sGPUResourceName: DefaultK8sGPUResourceQuantity}`
         - `Env` (NEVER contains `S3_ACCESS_KEY` or `S3_SECRET_KEY`):
           - `STAGE_SPEC_S3_KEY` = `strings.TrimSpace(spec.SpecS3Key)`
           - `STAGE_RESULT_S3_KEY` = `strings.TrimSpace(spec.ResultS3Key)`
           - `S3_ENDPOINT` = `r.cfg.S3Endpoint`
           - `S3_BUCKET` = `r.cfg.S3Bucket`
           - `HF_HOME` = `DefaultContainerModelsDir` (`"/models"`)
           - `HF_HUB_OFFLINE` = `"1"`
         - `EnvFrom`: `[{SecretRef: &K8sSecretEnvSource{Name: r.cfg.S3SecretName}}]`
         - `VolumeMounts`:
           - `{Name: "ai-models", MountPath: DefaultContainerModelsDir, ReadOnly: true}`
           - `{Name: "dshm", MountPath: DefaultK8sShmMountPath, ReadOnly: false}`
       - `Volumes`:
         - `{Name: "ai-models", HostPath: &K8sHostPathVolumeSource{Path: r.cfg.AIModelsHostDir, Type: "Directory"}}`
         - `{Name: "dshm", EmptyDir: &K8sEmptyDirVolumeSource{Medium: "Memory", SizeLimit: fmt.Sprintf("%dGi", spec.ShmSizeGiB)}}`
   - Call `r.cfg.Client.CreateJob(stageCtx, r.cfg.JobNamespace, job)`. If error, return `StageResult{}, fmt.Errorf("gpuexec: create k8s job %s: %w", jobName, err)`.
   - Register `defer` cleanup using `sync.Once` that invokes `r.cfg.Client.DeleteJob(delCtx, r.cfg.JobNamespace, jobName, DefaultK8sPropagationPolicy)` with a detached `context.WithTimeout(context.Background(), 15*time.Second)` so deletion always runs on normal completion, stage failure, or caller cancellation.
   - Start keepalive goroutine (when `heartbeat != nil && r.cfg.HeartbeatInterval > 0`) emitting `lastDetail` (initial `{"type":"keepalive","stage":<stage>}`) whenever `r.now().Sub(lastHB) >= r.cfg.HeartbeatInterval`. Ensure it is stopped and joined before `RunStage` returns.
   - Wait for a Job Pod (`labelSelector = "job-name=" + jobName`) to exist with `Phase != "Pending"` (or for the Job itself to become terminal, e.g. `Succeeded > 0 || Failed > 0`), up to `r.cfg.PodStartTimeout` (sleeping `r.cfg.PollInterval` between polls).
   - Once a Pod is ready/terminal and `pod.Metadata.Name != ""`:
     - Stream logs via `r.cfg.Client.StreamPodLogs(stageCtx, r.cfg.JobNamespace, pod.Metadata.Name, DefaultK8sStageContainer, true)`.
     - Spawn a closer goroutine waiting on `select { case <-stageCtx.Done(): closeStream() case <-streamDone: }` using `sync.Once` so a blocked pipe unblocks immediately on cancellation.
     - Read lines with `bufio.NewScanner` (buffer `make([]byte, 0, streamLineBufBytes)`, max `streamLineBufBytes`); for each line:
       - If `ParseProgressLine(line)` succeeds, update `lastDetail = ev.HeartbeatDetail()` and emit if `lastHB.IsZero() || r.now().Sub(lastHB) >= r.cfg.HeartbeatInterval`.
       - Otherwise append to a bounded tail buffer (`maxStderrTailBytes` / `maxStderrBytes`) for diagnostics when container termination message is empty.
     - Close stream and signal `streamDone`.
   - Poll `GetJob` and `ListPods` until either the `stage` container reports `State.Terminated != nil` or the Job reaches terminal status (`Succeeded > 0`, `Failed > 0`, or Condition `Complete`/`Failed` with `Status == "True"`), sleeping `r.cfg.PollInterval` between polls and honoring `stageCtx.Done()`.
   - Stop and join keepalive goroutine.
   - Compute `elapsed := max(0, r.now().Sub(start).Seconds())`.
   - If `stageCtx.Err() != nil`, return `StageResult{ExitCode: -1, DurationSeconds: elapsed}, stageCtx.Err()`.
   - Determine `(exitCode, oomKilled, diagTail)` from the stage container's `State.Terminated` (if present) and Pod status:
     - `oomKilled = (term != nil && term.Reason == K8sReasonOOMKilled) || pod.Status.Reason == K8sReasonOOMKilled || exitCode == ExitCodeTempFailOOM`
     - If `term == nil` and Job `Succeeded > 0`: `exitCode = 0`.
     - If `term == nil` and Job failed: `exitCode = -1` (or `ExitCodeSIGKILL` if `oomKilled`), `diagTail` from Job condition / Pod message / log tail.
   - If `exitCode == 0 && !oomKilled`:
     - Fetch `StageResultManifest` via `r.cfg.ResultStore.GetJSON(stageCtx, strings.TrimSpace(spec.ResultS3Key), &manifest)`.
     - If error, return `StageResult{ExitCode: 0, DurationSeconds: elapsed}, fmt.Errorf("%w: %v", ErrStageResultMissing, err)`.
     - If `manifest.ExitCode != 0`: project `out := manifest.ToStageResult()`, set `out.OOMKilled = manifest.ExitCode == ExitCodeTempFailOOM`, default `out.DurationSeconds = elapsed` if `<= 0`, return `out, ErrorForExit(spec.Stage, manifest.ExitCode, out.OOMKilled, diagTail)`.
     - Return `out` (with `out.DurationSeconds = elapsed` if `<= 0`), `nil`.
   - Otherwise return `StageResult{ExitCode: exitCode, OOMKilled: oomKilled, DurationSeconds: elapsed}, ErrorForExit(spec.Stage, exitCode, oomKilled, diagTail)`.

4. **`RestoreLLM(ctx context.Context, mode PauseMode) error`**:
   - If `ctx == nil`, return `fmt.Errorf("%w: nil context", ErrLLMRestoreFailed)`.
   - Lock `r.lifecycleMu` and call `r.restoreLocked(ctx, mode)`:
     - `PauseModeAlreadyPaused`: return `nil`.
     - `PauseModeK8sScaleZero`:
       - Call `r.cfg.Client.UpdateDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName, 1)`. Wrap any error with `ErrLLMRestoreFailed`.
       - Poll `GET <VLLMBaseURL>/v1/models` via `doHTTPStatus(ctx, r.httpClient, http.MethodGet, r.cfg.VLLMBaseURL+"/v1/models", r.cfg.ProbeTimeout, nil)` every `r.cfg.PollInterval` until HTTP `200 OK` or `r.cfg.RestoreTimeout` expires. Wrap any timeout/sleep/HTTP error with `ErrLLMRestoreFailed`.
     - Any other `PauseMode`: return `fmt.Errorf("%w: unsupported pause mode %q", ErrLLMRestoreFailed, mode)`.

---

## 4. `internal/gpuexec/k8s_runner_test.go` Specification

All tests MUST be named `TestK8sJobRunner*` so `-run TestK8sJobRunner` executes every test:
1. `TestK8sJobRunnerNewValidation`: defaults, `K8sJobRunnerConfigFromApp` (including `VLLM.URL` vs fallback `GPUWindow.VLLMBaseURL`), all invalid config paths (`ErrInvalidConfig` wrapping, typed-nil `K8sClient`, typed-nil `ResultStore`, negative durations/IDs, invalid URLs/paths, secret not echoed on `HTTPK8sClient`).
2. `TestK8sJobRunnerPauseLLMScaleZero`:
   - Scales `Deployment/vllm-qwen38` in `ai-infra` from 1 -> 0, polls pods until `Running == 0 && Terminating == 0` (testing `Phase: Running`, `DeletionTimestamp != nil`, and terminal `Succeeded` pods ignored).
   - Verifies zero HTTP requests hit `/sleep` or `/is_sleeping`.
   - `already_paused` when scale is already 0 (still ensures zero terminating pods).
   - Timeout waiting for pod termination and `nil` context error.
3. `TestK8sJobRunnerRunStageJobSpecAndSuccess`:
   - Verifies created `K8sJob` spec: `backoffLimit: 0`, `ttlSecondsAfterFinished: 600`, `activeDeadlineSeconds: int64(spec.TimeoutSeconds)`, `nodeSelector["kubernetes.io/hostname"] == "happy"`, toleration `gpu=gb10:NoSchedule` (`Operator: Equal`), Pod & Container `SecurityContext` (`runAsNonRoot: true`, `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`, `allowPrivilegeEscalation: false`), `nvidia.com/gpu: "1"` limits & requests, `hostPath` `/var/lib/ai-models` mounted `readOnly: true` at `/models`, `emptyDir` (`Medium: Memory`, `SizeLimit: "32Gi"` when `ShmSizeGiB: 32`) at `/dev/shm`, `envFrom` referencing `youtube-factory-secrets`, and ZERO S3 secret keys in `Env`.
   - Verifies stdout log streaming parses `ProgressEvent` lines into `heartbeat(detail)`, reads `StageResultManifest` from `ResultStore`, and deletes Job with `Background` propagation.
4. `TestK8sJobRunnerRunStageExitCodesAndOOM`:
   - Table-driven subtests: exit codes `2`, `65` (`ErrStageNonRetryable`), `69` (`ErrStageRetryable`), `75` (`ErrStageOOM`), `137` + `Reason: OOMKilled` (`ErrStageOOM`, `OOMKilled=true`), `137` + `Reason: Error` (`ErrStageFailed`, `OOMKilled=false`), exit `0` with missing manifest (`ErrStageResultMissing`), exit `0` with manifest `exit_code: 75` (`ErrStageOOM`), invalid `StageSpec`, nil `ctx`, and verifies `DeleteJob` is called even on failure.
5. `TestK8sJobRunnerRunStageCancellationDeletesJob`:
   - Uses a blocking `io.Pipe()` in `StreamPodLogs`; cancels `ctx` while streaming; verifies `RunStage` exits promptly with `context.Canceled` and invokes `DeleteJob` with a non-cancelled detached context and `Background` propagation.
6. `TestK8sJobRunnerRestoreLLM`:
   - `PauseModeK8sScaleZero`: scales `vllm-qwen38` in `ai-infra` back to `1`, polls `httptest.Server` `/v1/models` through `503 -> 503 -> 200`, returns `nil`.
   - `PauseModeAlreadyPaused`: returns `nil` without calling `UpdateDeploymentScale`.
   - Unsupported mode (`PauseModeSystemdStop`), timeout (`ErrLLMRestoreFailed`), scale error (`ErrLLMRestoreFailed`), nil `ctx`.
7. `TestK8sJobRunnerReconcileOrphans`:
   - Lists `app=youtube-factory-ml` Jobs and deletes them with `Background`; when `vllm-qwen38` scale is `0`, restores it to `1` and waits for `/v1/models` 200.
   - Clean cluster (0 Jobs, scale 1) is a no-op.
   - Error aggregation wraps `ErrOrphanReconcile`; nil `ctx` wraps `ErrOrphanReconcile`.
8. `TestK8sJobRunnerHTTPClientWireProtocol`:
   - Uses `httptest.NewServer` to verify exact REST URL paths, HTTP methods, query parameters (`labelSelector`, `container`, `follow`, `propagationPolicy`), `Authorization: Bearer ...` header, JSON payloads, 404 -> `ErrK8sNotFound` (and idempotent `DeleteJob`), and `StreamPodLogs` streaming body.
9. `TestK8sJobRunnerConcurrencyRace`:
   - Exercises concurrent `RunStage` and lifecycle calls under `-race` with thread-safe fake client/store.
