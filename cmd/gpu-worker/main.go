// Command gpu-worker runs the single-concurrency Temporal GPU task-queue worker and optional health probe server.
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
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

// HTTP server tuning constants for the GPU worker health probe endpoint and
// the budget granted to graceful shutdown.
//
// Pre-conditions: none.
// Post-conditions: every duration is strictly positive with
// defaultReadHeaderTime <= defaultReadTime <= defaultIdleTime, and
// defaultHealthPort is the unprivileged port probed by the orchestrator.
const (
	// defaultReadHeaderTime bounds the time spent reading request headers.
	defaultReadHeaderTime = 10 * time.Second
	// defaultReadTime bounds the time spent reading a full request body.
	defaultReadTime = 15 * time.Second
	// defaultIdleTime bounds how long an idle keep-alive connection is held.
	defaultIdleTime = 60 * time.Second
	// defaultShutdownGrace is the budget granted to graceful HTTP shutdown.
	defaultShutdownGrace = 15 * time.Second
	// defaultHealthPort is the HEALTH_PORT used when the variable is unset.
	defaultHealthPort = 8081
)

// ErrGPUWorkerInvalidConfig is the sentinel returned when the GPU worker
// configuration, dependency bundle or startup arguments are unusable.
//
// Pre-conditions: none.
// Post-conditions: non-nil, comparable via errors.Is, never mutated, and never
// carrying S3 credential material in its message.
var ErrGPUWorkerInvalidConfig = errors.New("gpu-worker: invalid config")

// GPUWorkerConfig is the self-contained configuration for the GPU worker,
// resolved from the environment without touching the CPU control-plane config.
//
// Pre-conditions: obtain it only from LoadGPUWorkerConfig, which applies the
// documented defaults before validating.
// Post-conditions: after LoadGPUWorkerConfig returns nil, TemporalHost is a
// host:port pair, TemporalNamespace and TaskQueue are non-empty, S3 is a usable
// http(s) endpoint with credentials free of CR, LF and NUL, Executor is
// docker or k8s, AIModelsHostDir is absolute, VLLMBaseURL is an http(s) URL,
// VLLMServiceName is non-empty, LLMPauseMode is "auto" or "none",
// MaxConcurrentActivities is 1 and HealthPort is within 0..65535. Credentials
// never appear in JSON output.
type GPUWorkerConfig struct {
	TemporalHost            string                 `json:"temporal_host"`
	TemporalNamespace       string                 `json:"temporal_namespace"`
	TaskQueue               string                 `json:"task_queue"`
	S3                      config.S3Config        `json:"s3"`
	Executor                config.GPUExecutorMode `json:"executor"`
	AIModelsHostDir         string                 `json:"ai_models_host_dir"`
	RuntimeDir              string                 `json:"runtime_dir"`
	VLLMBaseURL             string                 `json:"vllm_base_url"`
	VLLMServiceName         string                 `json:"vllm_service_name"`
	LLMPauseMode            string                 `json:"llm_pause_mode"`
	MaxConcurrentActivities int                    `json:"max_concurrent_activities"`
	K8sJobNamespace         string                 `json:"k8s_job_namespace"`
	K8sVLLMNamespace        string                 `json:"k8s_vllm_namespace"`
	K8sVLLMDeployment       string                 `json:"k8s_vllm_deployment"`
	K8sNodeHostname         string                 `json:"k8s_node_hostname"`
	K8sS3SecretName         string                 `json:"k8s_s3_secret_name"`
	TTSImage                string                 `json:"tts_image"`
	AlignerImage            string                 `json:"aligner_image"`
	ImageImage              string                 `json:"image_image"`
	VideoImage              string                 `json:"video_image"`
	HealthPort              int                    `json:"health_port"`
}

// WorkerRegistrar abstracts the narrow Temporal registration surface this
// command uses, so registration is exercisable without a live client.
//
// Pre-conditions: implementations are used sequentially from a single
// goroutine during startup, before Start.
// Post-conditions: each RegisterActivity call either records the definition or
// panics; no activity is dispatched before Start.
type WorkerRegistrar interface {
	// RegisterActivity records a non-nil activity definition before Start.
	RegisterActivity(a interface{})
}

// ManagedWorker extends WorkerRegistrar with the polling lifecycle this
// command drives: start, then stop.
//
// Pre-conditions: implementations own their Temporal client and task queue.
// Post-conditions: Start precedes any polling; Stop is idempotent.
type ManagedWorker interface {
	WorkerRegistrar
	// Start begins polling the GPU task queue once every definition is registered.
	Start() error
	// Stop halts polling and releases worker resources; repeated calls are no-ops.
	Stop()
}

// K8sClientFactory builds the Kubernetes client used by the k8s executor,
// deferring in-cluster credential discovery until BuildRunner needs it.
//
// Pre-conditions: implementations are called at most once per process and must
// not retain the returned client beyond the runner's life.
// Post-conditions: returns a usable gpuexec.K8sClient or a non-nil error and
// never returns both a nil client and a nil error.
type K8sClientFactory func() (gpuexec.K8sClient, error)

// worker.Worker is asserted against the lifecycle contract so a Temporal SDK
// signature change breaks the build instead of the runtime. worker.Worker is
// itself an interface, so the assertion value must not be pointer-indirected.
//
// Pre-conditions: none.
// Post-conditions: compile-time assertion only, no runtime effect.
var _ ManagedWorker = (worker.Worker)(nil)

// Env var defaults used when the orchestrator leaves a variable unset. They
// describe the in-cluster deployment (Temporal and SeaweedFS service DNS names)
// and are intentionally not read from the CPU control-plane config.
//
// Pre-conditions: none.
// Post-conditions: defaultTemporalHost is a host:port pair, defaultS3Endpoint
// is an http URL with a host, and every other default is non-empty.
const (
	defaultTemporalHost      = "temporal-frontend.temporal-system.svc.cluster.local:7233"
	defaultTemporalNamespace = "default"
	defaultS3Endpoint        = "http://seaweedfs-s3.seaweedfs.svc.cluster.local:8333"
	defaultS3Bucket          = "youtube-factory"
	defaultS3Region          = "us-east-1"
)

// LoadGPUWorkerConfig resolves and validates the GPU worker configuration from
// lookup, applying the in-cluster defaults for every unset variable.
//
// Pre-conditions: lookup is non-nil; an absent variable is signalled by a
// false ok rather than by an empty value.
// Post-conditions: returns a fully validated GPUWorkerConfig satisfying its
// documented invariants, or a zero config and an error wrapping
// ErrGPUWorkerInvalidConfig whose message never contains S3 credentials.
func LoadGPUWorkerConfig(lookup config.LookupFunc) (GPUWorkerConfig, error) {
	if lookup == nil {
		return GPUWorkerConfig{}, fmt.Errorf("%w: nil lookup", ErrGPUWorkerInvalidConfig)
	}

	var cfg GPUWorkerConfig

	cfg.TemporalHost = strings.TrimSpace(lookupOrDefault(lookup, "TEMPORAL_HOST", defaultTemporalHost))
	if host, port, err := net.SplitHostPort(cfg.TemporalHost); err != nil || host == "" || port == "" {
		return GPUWorkerConfig{}, fmt.Errorf("%w: TEMPORAL_HOST must be a host:port pair", ErrGPUWorkerInvalidConfig)
	}

	cfg.TemporalNamespace = strings.TrimSpace(lookupOrDefault(lookup, "TEMPORAL_NAMESPACE", defaultTemporalNamespace))
	if cfg.TemporalNamespace == "" {
		return GPUWorkerConfig{}, fmt.Errorf("%w: TEMPORAL_NAMESPACE must not be empty", ErrGPUWorkerInvalidConfig)
	}

	queue, ok := lookup("TEMPORAL_TASK_QUEUE_GPU")
	if !ok {
		queue, ok = lookup("TEMPORAL_TASK_QUEUE")
	}
	if !ok {
		queue = workflows.TaskQueueGPU
	}
	cfg.TaskQueue = strings.TrimSpace(queue)
	if cfg.TaskQueue == "" {
		return GPUWorkerConfig{}, fmt.Errorf("%w: TEMPORAL_TASK_QUEUE_GPU and TEMPORAL_TASK_QUEUE must not both be empty", ErrGPUWorkerInvalidConfig)
	}

	s3Endpoint := strings.TrimSpace(lookupOrDefault(lookup, "S3_ENDPOINT", defaultS3Endpoint))
	if _, err := parseHTTPURL(s3Endpoint); err != nil {
		return GPUWorkerConfig{}, fmt.Errorf("%w: S3_ENDPOINT %v", ErrGPUWorkerInvalidConfig, err)
	}
	cfg.S3.Endpoint = s3Endpoint

	cfg.S3.Bucket = strings.TrimSpace(lookupOrDefault(lookup, "S3_BUCKET", defaultS3Bucket))
	if cfg.S3.Bucket == "" {
		return GPUWorkerConfig{}, fmt.Errorf("%w: S3_BUCKET must not be empty", ErrGPUWorkerInvalidConfig)
	}

	// Credential values are never interpolated into an error message.
	cfg.S3.AccessKey = strings.TrimSpace(lookupOrDefault(lookup, "S3_ACCESS_KEY", ""))
	if cfg.S3.AccessKey == "" || hasUnsafeByte(cfg.S3.AccessKey) {
		return GPUWorkerConfig{}, fmt.Errorf("%w: S3_ACCESS_KEY is required and must not contain CR, LF or NUL", ErrGPUWorkerInvalidConfig)
	}
	cfg.S3.SecretKey = strings.TrimSpace(lookupOrDefault(lookup, "S3_SECRET_KEY", ""))
	if cfg.S3.SecretKey == "" || hasUnsafeByte(cfg.S3.SecretKey) {
		return GPUWorkerConfig{}, fmt.Errorf("%w: S3_SECRET_KEY is required and must not contain CR, LF or NUL", ErrGPUWorkerInvalidConfig)
	}

	cfg.S3.Region = strings.TrimSpace(lookupOrDefault(lookup, "S3_REGION", defaultS3Region))
	if cfg.S3.Region == "" {
		return GPUWorkerConfig{}, fmt.Errorf("%w: S3_REGION must not be empty", ErrGPUWorkerInvalidConfig)
	}

	usePathStyle, err := lookupBoolOrDefault(lookup, "S3_USE_PATH_STYLE", true)
	if err != nil {
		return GPUWorkerConfig{}, fmt.Errorf("%w: S3_USE_PATH_STYLE must be a boolean", ErrGPUWorkerInvalidConfig)
	}
	cfg.S3.UsePathStyle = usePathStyle

	cfg.Executor = config.GPUExecutorMode(strings.TrimSpace(lookupOrDefault(lookup, "GPU_EXECUTOR", string(config.GPUExecutorDocker))))
	if cfg.Executor != config.GPUExecutorDocker && cfg.Executor != config.GPUExecutorK8s {
		return GPUWorkerConfig{}, fmt.Errorf("%w: GPU_EXECUTOR must be %q or %q", ErrGPUWorkerInvalidConfig, config.GPUExecutorDocker, config.GPUExecutorK8s)
	}

	cfg.AIModelsHostDir = strings.TrimSpace(lookupOrDefault(lookup, "AI_MODELS_HOST_DIR", gpuexec.DefaultAIModelsHostDir))
	if cfg.AIModelsHostDir == "" || !filepath.IsAbs(cfg.AIModelsHostDir) {
		return GPUWorkerConfig{}, fmt.Errorf("%w: AI_MODELS_HOST_DIR must be a non-empty absolute path", ErrGPUWorkerInvalidConfig)
	}

	cfg.RuntimeDir = strings.TrimSpace(lookupOrDefault(lookup, "GPU_RUNTIME_DIR", ""))
	if cfg.RuntimeDir != "" && !filepath.IsAbs(cfg.RuntimeDir) {
		return GPUWorkerConfig{}, fmt.Errorf("%w: GPU_RUNTIME_DIR must be absolute when set", ErrGPUWorkerInvalidConfig)
	}

	vllmBaseURL := strings.TrimSpace(lookupOrDefault(lookup, "VLLM_BASE_URL", ""))
	if vllmBaseURL == "" {
		vllmBaseURL = strings.TrimSpace(lookupOrDefault(lookup, "VLLM_URL", ""))
	}
	if vllmBaseURL == "" {
		vllmBaseURL = gpuexec.DefaultVLLMBaseURL
		if cfg.Executor == config.GPUExecutorK8s {
			vllmBaseURL = gpuexec.DefaultK8sVLLMBaseURL
		}
	}
	if _, err := parseHTTPURL(vllmBaseURL); err != nil {
		return GPUWorkerConfig{}, fmt.Errorf("%w: VLLM_BASE_URL %v", ErrGPUWorkerInvalidConfig, err)
	}
	cfg.VLLMBaseURL = vllmBaseURL

	cfg.VLLMServiceName = strings.TrimSpace(lookupOrDefault(lookup, "VLLM_SERVICE_NAME", gpuexec.DefaultVLLMServiceName))
	if cfg.VLLMServiceName == "" {
		return GPUWorkerConfig{}, fmt.Errorf("%w: VLLM_SERVICE_NAME must not be empty", ErrGPUWorkerInvalidConfig)
	}

	llmPauseMode := lookupOrDefault(lookup, "LLM_PAUSE_MODE", config.LLMPauseModeAuto)
	if llmPauseMode == "" {
		llmPauseMode = config.LLMPauseModeAuto
	}
	if llmPauseMode != config.LLMPauseModeAuto && llmPauseMode != config.LLMPauseModeNone {
		return GPUWorkerConfig{}, fmt.Errorf("%w: LLM_PAUSE_MODE must be %q or %q",
			ErrGPUWorkerInvalidConfig, config.LLMPauseModeAuto, config.LLMPauseModeNone)
	}
	cfg.LLMPauseMode = llmPauseMode

	maxConcurrent, err := lookupIntOrDefault(lookup, "MAX_CONCURRENT_ACTIVITIES", 1)
	if err != nil {
		return GPUWorkerConfig{}, fmt.Errorf("%w: MAX_CONCURRENT_ACTIVITIES must be an integer", ErrGPUWorkerInvalidConfig)
	}
	if maxConcurrent != 1 {
		return GPUWorkerConfig{}, fmt.Errorf("%w: MAX_CONCURRENT_ACTIVITIES must be 1 to preserve the GB10 single-concurrency invariant", ErrGPUWorkerInvalidConfig)
	}
	cfg.MaxConcurrentActivities = maxConcurrent

	cfg.K8sJobNamespace = strings.TrimSpace(lookupOrDefault(lookup, "K8S_JOB_NAMESPACE", ""))
	cfg.K8sVLLMNamespace = strings.TrimSpace(lookupOrDefault(lookup, "K8S_VLLM_NAMESPACE", ""))
	cfg.K8sVLLMDeployment = strings.TrimSpace(lookupOrDefault(lookup, "K8S_VLLM_DEPLOYMENT", ""))
	cfg.K8sNodeHostname = strings.TrimSpace(lookupOrDefault(lookup, "K8S_NODE_HOSTNAME", ""))
	cfg.K8sS3SecretName = strings.TrimSpace(lookupOrDefault(lookup, "K8S_S3_SECRET_NAME", ""))
	cfg.TTSImage = strings.TrimSpace(lookupOrDefault(lookup, "ML_IMAGE_TTS", ""))
	cfg.AlignerImage = strings.TrimSpace(lookupOrDefault(lookup, "ML_IMAGE_ALIGNER", ""))
	cfg.ImageImage = strings.TrimSpace(lookupOrDefault(lookup, "ML_IMAGE_IMAGE", ""))
	cfg.VideoImage = strings.TrimSpace(lookupOrDefault(lookup, "ML_IMAGE_VIDEO", ""))

	healthPort, err := lookupIntOrDefault(lookup, "HEALTH_PORT", defaultHealthPort)
	if err != nil {
		return GPUWorkerConfig{}, fmt.Errorf("%w: HEALTH_PORT must be an integer", ErrGPUWorkerInvalidConfig)
	}
	if healthPort < 0 || healthPort > 65535 {
		return GPUWorkerConfig{}, fmt.Errorf("%w: HEALTH_PORT must be within 0..65535", ErrGPUWorkerInvalidConfig)
	}
	cfg.HealthPort = healthPort

	return cfg, nil
}

// hasUnsafeByte reports whether s contains a carriage return, line feed or NUL
// byte, which must never reach a config file, HTTP header or shell argument.
//
// Pre-conditions: s is already trimmed of surrounding whitespace.
// Post-conditions: true is returned if and only if s carries one of those
// bytes; s is not modified.
func hasUnsafeByte(s string) bool {
	return strings.ContainsAny(s, "\r\n\x00")
}

// parseHTTPURL parses raw as an absolute URL restricted to the http and https
// schemes with a non-empty authority.
//
// Pre-conditions: raw is a trimmed URL string supplied by the operator.
// Post-conditions: returns a non-nil *url.URL with Scheme http or https and a
// non-empty Host, or a nil URL and an error whose message describes the fault
// without echoing raw (so userinfo embedded in the URL cannot leak into logs).
func parseHTTPURL(raw string) (*url.URL, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("must be a valid URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, errors.New("must use the http or https scheme")
	}
	if parsed.Host == "" {
		return nil, errors.New("must include a host")
	}
	return parsed, nil
}

// lookupOrDefault returns the raw value bound to key, or def when the variable
// is absent. Presence, not emptiness, decides: a set-but-blank value is
// returned verbatim so callers can reject or default it explicitly.
//
// Pre-conditions: lookup is non-nil; key is a canonical environment name.
// Post-conditions: no trimming or parsing is applied to the returned value.
func lookupOrDefault(lookup config.LookupFunc, key, def string) string {
	if v, ok := lookup(key); ok {
		return v
	}
	return def
}

// lookupIntOrDefault parses key as a base-10 integer, applying def when the
// variable is absent or blank.
//
// Pre-conditions: lookup is non-nil; key is a canonical environment name.
// Post-conditions: returns (parsed value, nil) for a well-formed integer,
// (def, nil) when unset or blank, and (def, error) when the value is
// non-blank and unparseable. Surrounding whitespace is ignored.
func lookupIntOrDefault(lookup config.LookupFunc, key string, def int) (int, error) {
	raw := strings.TrimSpace(lookupOrDefault(lookup, key, ""))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def, fmt.Errorf("cannot parse %s", key)
	}
	return v, nil
}

// lookupBoolOrDefault parses key with strconv.ParseBool semantics, applying def
// when the variable is absent or blank.
//
// Pre-conditions: lookup is non-nil; key is a canonical environment name.
// Post-conditions: returns (parsed value, nil) for a ParseBool-acceptable
// value, (def, nil) when unset or blank, and (def, error) when the value is
// non-blank and unparseable. Surrounding whitespace is ignored.
func lookupBoolOrDefault(lookup config.LookupFunc, key string, def bool) (bool, error) {
	raw := strings.TrimSpace(lookupOrDefault(lookup, key, ""))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return def, fmt.Errorf("cannot parse %s", key)
	}
	return v, nil
}

// isNilValue reports whether v is an untyped nil or a nil-valued reference type.
//
// Pre-conditions: v may be any value, including an untyped nil interface.
// Post-conditions: true is returned for untyped nils and for nil Chan, Func,
// Interface, Map, Ptr and Slice values; every other kind reports false.
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// BuildRunner constructs the gpuexec.Runner matching cfg.Executor.
//
// Pre-conditions: cfg is validated by LoadGPUWorkerConfig; store is non-nil;
// k8sFactory may be nil, in which case the in-cluster client is used.
// Post-conditions: returns a Runner ready to execute single-concurrency CUDA
// stages, or a nil Runner and an error wrapping ErrGPUWorkerInvalidConfig when
// the mode is unknown, the store is nil or the underlying constructor fails.
func BuildRunner(cfg GPUWorkerConfig, store gpuexec.ResultStore, k8sFactory K8sClientFactory) (gpuexec.Runner, error) {
	if isNilValue(store) {
		return nil, fmt.Errorf("%w: nil ResultStore", ErrGPUWorkerInvalidConfig)
	}

	appCfg := config.Config{
		S3: cfg.S3,
		VLLM: config.VLLMConfig{
			URL: cfg.VLLMBaseURL,
		},
		GPUWindow: config.GPUWindowConfig{
			Executor:                cfg.Executor,
			AIModelsHostDir:         cfg.AIModelsHostDir,
			VLLMBaseURL:             cfg.VLLMBaseURL,
			VLLMServiceName:         cfg.VLLMServiceName,
			LLMPauseMode:            cfg.LLMPauseMode,
			MaxConcurrentActivities: cfg.MaxConcurrentActivities,
		},
	}

	switch cfg.Executor {
	case config.GPUExecutorDocker:
		rCfg := gpuexec.DockerRunnerConfigFromApp(appCfg, store)
		if strings.TrimSpace(cfg.RuntimeDir) != "" {
			rCfg.RuntimeDir = cfg.RuntimeDir
		}
		r, err := gpuexec.NewDockerRunner(rCfg)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrGPUWorkerInvalidConfig, err)
		}
		return r, nil
	case config.GPUExecutorK8s:
		if k8sFactory == nil {
			k8sFactory = func() (gpuexec.K8sClient, error) { return gpuexec.NewInClusterK8sClient() }
		}
		k8sClient, err := k8sFactory()
		if err != nil {
			return nil, fmt.Errorf("gpu-worker: create k8s client: %w", err)
		}
		rCfg := gpuexec.K8sJobRunnerConfigFromApp(appCfg, k8sClient, store)
		if v := strings.TrimSpace(cfg.K8sJobNamespace); v != "" {
			rCfg.JobNamespace = v
		}
		if v := strings.TrimSpace(cfg.K8sVLLMNamespace); v != "" {
			rCfg.VLLMNamespace = v
		}
		if v := strings.TrimSpace(cfg.K8sVLLMDeployment); v != "" {
			rCfg.VLLMDeploymentName = v
		}
		if v := strings.TrimSpace(cfg.K8sNodeHostname); v != "" {
			rCfg.NodeHostname = v
		}
		if v := strings.TrimSpace(cfg.K8sS3SecretName); v != "" {
			rCfg.S3SecretName = v
		}
		r, err := gpuexec.NewK8sJobRunner(rCfg)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrGPUWorkerInvalidConfig, err)
		}
		return r, nil
	default:
		return nil, fmt.Errorf("%w: unsupported executor %q", ErrGPUWorkerInvalidConfig, string(cfg.Executor))
	}
}

// NewGPUWorkerOptions derives the Temporal worker options enforcing the
// single-concurrency GB10 invariant and disabling workflow polling.
//
// Pre-conditions: cfg is validated by LoadGPUWorkerConfig.
// Post-conditions: returns worker.Options with
// MaxConcurrentActivityExecutionSize 1 and DisableWorkflowWorker true, or the
// zero options and an error wrapping ErrGPUWorkerInvalidConfig when
// MaxConcurrentActivities is not exactly 1.
func NewGPUWorkerOptions(cfg GPUWorkerConfig) (worker.Options, error) {
	if cfg.MaxConcurrentActivities != 1 {
		return worker.Options{}, fmt.Errorf("%w: max_concurrent_activities must be 1, got %d", ErrGPUWorkerInvalidConfig, cfg.MaxConcurrentActivities)
	}
	return worker.Options{MaxConcurrentActivityExecutionSize: 1, DisableWorkflowWorker: true}, nil
}

// RegisterGPUWorker registers both GPU activity sets on w.
//
// Pre-conditions: w, gpuActs and batchActs are non-nil.
// Post-conditions: returns nil once both activity sets are registered, or an
// error wrapping ErrGPUWorkerInvalidConfig without registering anything.
func RegisterGPUWorker(w WorkerRegistrar, gpuActs *workflows.GPUActivities, batchActs *workflows.BatchGPUActivities) error {
	if isNilValue(w) || gpuActs == nil || batchActs == nil {
		return fmt.Errorf("%w: registrar and activity sets are required", ErrGPUWorkerInvalidConfig)
	}
	w.RegisterActivity(gpuActs)
	w.RegisterActivity(batchActs)
	return nil
}

// NewHealthServer builds the health probe HTTP server bound to addr.
//
// Pre-conditions: addr is a non-blank host:port string; checkTemporal and
// checkS3 are non-nil.
// Post-conditions: returns a *http.Server serving the probe routes with the
// default read, header and idle timeouts, or a nil server and an error
// wrapping ErrGPUWorkerInvalidConfig on bad input. The GPU worker holds no
// database dependency, so the DB probe always reports healthy.
func NewHealthServer(addr string, checkTemporal, checkS3 web.ProbeFunc) (*http.Server, error) {
	if strings.TrimSpace(addr) == "" || checkTemporal == nil || checkS3 == nil {
		return nil, fmt.Errorf("%w: health address and probes are required", ErrGPUWorkerInvalidConfig)
	}

	probe, err := web.NewProbeHandler(web.ProbeHandlerConfig{
		CheckDB:       func(context.Context) error { return nil },
		CheckTemporal: checkTemporal,
		CheckS3:       checkS3,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrGPUWorkerInvalidConfig, err)
	}

	mux := http.NewServeMux()
	probe.RegisterRoutes(mux)

	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: defaultReadHeaderTime,
		ReadTimeout:       defaultReadTime,
		IdleTimeout:       defaultIdleTime,
		MaxHeaderBytes:    1 << 20,
	}, nil
}

// ServeWorker reconciles orphaned workloads, starts the worker and optional
// health server, blocks until ctx is cancelled, then shuts both down.
//
// Pre-conditions: ctx, runner and w are non-nil; ln is a listening socket when
// healthSrv is non-nil; logger may be nil.
// Post-conditions: runner.ReconcileOrphans is always invoked before w.Start,
// and a failed reconciliation closes ln and returns without ever starting the
// worker. On return the worker is stopped and, when present, healthSrv is shut
// down within defaultShutdownGrace; a non-nil error signals a failed start,
// serve or shutdown step.
func ServeWorker(ctx context.Context, runner gpuexec.Runner, w ManagedWorker, healthSrv *http.Server, ln net.Listener, logger *slog.Logger) error {
	if ctx == nil || isNilValue(runner) || isNilValue(w) || (healthSrv != nil && isNilValue(ln)) {
		return fmt.Errorf("%w: ctx, runner, worker, and listener (when healthSrv set) are required", ErrGPUWorkerInvalidConfig)
	}

	// Orphan reconciliation must precede polling so a crashed previous run
	// cannot leak CUDA capacity before this worker accepts its first activity.
	if err := runner.ReconcileOrphans(ctx); err != nil {
		if !isNilValue(ln) {
			_ = ln.Close()
		}
		return fmt.Errorf("gpu-worker: reconcile orphans: %w", err)
	}

	if err := w.Start(); err != nil {
		if !isNilValue(ln) {
			_ = ln.Close()
		}
		return err
	}

	if healthSrv == nil {
		<-ctx.Done()
		if logger != nil {
			logger.Info("gpu-worker shutting down")
		}
		w.Stop()
		return nil
	}

	errCh := make(chan error, 1)
	go func() {
		if err := healthSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		if logger != nil {
			logger.Info("gpu-worker shutting down")
		}
		w.Stop()
		shutCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownGrace)
		defer cancel()
		shutErr := healthSrv.Shutdown(shutCtx)
		serveErr := <-errCh
		return errors.Join(shutErr, serveErr)
	case err := <-errCh:
		w.Stop()
		_ = ln.Close()
		return err
	}
}

// run assembles the GPU worker from the environment and drives its lifecycle.
//
// Pre-conditions: ctx carries cancellation from the signal handler; logger is
// non-nil.
// Post-conditions: loads config via LoadGPUWorkerConfig(os.LookupEnv), builds
// the runner, dials Temporal, registers both activity sets, serves and blocks
// until ctx is cancelled or a fatal step fails, wrapping config faults so they
// remain comparable to ErrGPUWorkerInvalidConfig.
func run(ctx context.Context, logger *slog.Logger) error {
	if ctx == nil {
		return fmt.Errorf("%w: context is nil", ErrGPUWorkerInvalidConfig)
	}
	if logger == nil {
		return fmt.Errorf("%w: logger is nil", ErrGPUWorkerInvalidConfig)
	}

	cfg, err := LoadGPUWorkerConfig(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("gpu-worker: load config: %w", err)
	}

	s3Client, err := s3store.New(cfg.S3)
	if err != nil {
		return fmt.Errorf("gpu-worker: init s3: %w", err)
	}

	runner, err := BuildRunner(cfg, s3Client, nil)
	if err != nil {
		return fmt.Errorf("gpu-worker: build runner: %w", err)
	}

	tc, err := client.Dial(client.Options{HostPort: cfg.TemporalHost, Namespace: cfg.TemporalNamespace})
	if err != nil {
		return fmt.Errorf("gpu-worker: dial temporal: %w", err)
	}
	defer tc.Close()

	gpuActs, err := workflows.NewGPUActivities(workflows.GPUActivitiesConfig{
		Runner:       runner,
		Store:        s3Client,
		TTSImage:     cfg.TTSImage,
		AlignerImage: cfg.AlignerImage,
		ImageImage:   cfg.ImageImage,
		VideoImage:   cfg.VideoImage,
	})
	if err != nil {
		return fmt.Errorf("gpu-worker: init gpu activities: %w", err)
	}

	batchActs, err := workflows.NewBatchGPUActivities(runner)
	if err != nil {
		return fmt.Errorf("gpu-worker: init batch gpu activities: %w", err)
	}

	opts, err := NewGPUWorkerOptions(cfg)
	if err != nil {
		return fmt.Errorf("gpu-worker: build worker options: %w", err)
	}

	w := worker.New(tc, cfg.TaskQueue, opts)
	if err := RegisterGPUWorker(w, gpuActs, batchActs); err != nil {
		return err
	}

	var healthSrv *http.Server
	var ln net.Listener
	if cfg.HealthPort > 0 {
		addr := fmt.Sprintf(":%d", cfg.HealthPort)
		checkTemporal := func(c context.Context) error {
			_, hErr := tc.CheckHealth(c, &client.CheckHealthRequest{})
			return hErr
		}
		healthSrv, err = NewHealthServer(addr, checkTemporal, s3Client.HealthCheck)
		if err != nil {
			return err
		}
		ln, err = net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("gpu-worker: listen %s: %w", addr, err)
		}
	}

	logger.Info("gpu-worker starting",
		slog.String("executor", string(cfg.Executor)),
		slog.String("task_queue", cfg.TaskQueue),
		slog.Int("health_port", cfg.HealthPort),
	)

	return ServeWorker(ctx, runner, w, healthSrv, ln, logger)
}

// main wires signal-based cancellation and a JSON logger, then runs the worker.
//
// Pre-conditions: the process environment is available; stdout is writable.
// Post-conditions: exits with status 1 when run returns a non-nil error.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(ctx, logger); err != nil {
		logger.Error("gpu-worker exited", slog.String("err", err.Error()))
		os.Exit(1)
	}
}
