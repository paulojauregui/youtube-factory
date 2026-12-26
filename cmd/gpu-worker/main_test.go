// Package main tests for the GPU worker binary. These tests pin the
// configuration parsing, runner construction, activity registration and
// serve-loop ordering contracts documented in cmd/gpu-worker/main.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/gpuexec"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
	"github.com/paulojauregui/youtube-factory/internal/web"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
)

const (
	testAccessKey      = "AKIATESTACCESSKEY"
	testSecretKey      = "super-secret-value"
	testCustomQueue    = "yt-gpu-custom"
	testHealthDeadline = 10 * time.Second
)

var (
	errTestK8sFactory  = errors.New("gpu worker test: k8s client factory failure")
	errTestReconcile   = errors.New("gpu worker test: reconcile orphans failure")
	errTestWorkerStart = errors.New("gpu worker test: worker start failure")
)

// lookupFrom adapts a fixed environment map into a config.LookupFunc.
//
// Pre-conditions: env is non-nil; lookups are read-only after the call.
// Post-conditions: the returned func reports (value, true) for keys present in
// env and ("", false) otherwise.
func lookupFrom(env map[string]string) config.LookupFunc {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

// validEnv returns the minimal environment that must load successfully.
//
// Pre-conditions: t is a running test.
// Post-conditions: the map carries valid S3 credentials and an absolute AI
// models host dir, and no DB, Telegram or B-roll variables.
func validEnv(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		"S3_ACCESS_KEY":      testAccessKey,
		"S3_SECRET_KEY":      testSecretKey,
		"AI_MODELS_HOST_DIR": t.TempDir(),
	}
}

// mustLoadConfig loads a GPU worker config from a valid environment.
//
// Pre-conditions: t is a running test; executor is assigned verbatim to the
// resulting config and may be an arbitrary string for negative cases.
// Post-conditions: a fully defaulted GPUWorkerConfig is returned, or t fails.
func mustLoadConfig(t *testing.T, executor config.GPUExecutorMode) GPUWorkerConfig {
	t.Helper()
	cfg, err := LoadGPUWorkerConfig(lookupFrom(validEnv(t)))
	if err != nil {
		t.Fatalf("LoadGPUWorkerConfig error = %v, want nil", err)
	}
	cfg.Executor = executor
	return cfg
}

// okProbe returns a web.ProbeFunc that always reports healthy.
//
// Pre-conditions: none.
// Post-conditions: callers receive a probe that never returns an error.
func okProbe() web.ProbeFunc {
	return func(context.Context) error { return nil }
}

// testLogger returns a silent structured logger for ServeWorker tests.
//
// Pre-conditions: none.
// Post-conditions: log records are discarded so -race output stays readable.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// eventLog records ordered lifecycle events shared by ServeWorker doubles.
//
// Pre-conditions: the zero value is usable.
// Post-conditions: all mutations are mutex-guarded and safe under -race.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

// add appends an event name.
//
// Pre-conditions: name is a non-empty lifecycle identifier.
// Post-conditions: name is the last recorded event.
func (l *eventLog) add(name string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, name)
}

// snapshot returns a copy of the recorded event order.
//
// Pre-conditions: none.
// Post-conditions: the returned slice is safe to mutate and never aliases the
// internal buffer.
func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.events))
	copy(out, l.events)
	return out
}

// count returns how often an event was recorded.
//
// Pre-conditions: none.
// Post-conditions: the result is non-negative and equals the occurrences of
// name in the recorded order.
func (l *eventLog) count(name string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, e := range l.events {
		if e == name {
			n++
		}
	}
	return n
}

// fakeRunner is a gpuexec.Runner double that records reconciliation only.
//
// Pre-conditions: log is non-nil before any method call.
// Post-conditions: ReconcileOrphans records "reconcile_orphans" then returns
// reconErr; every other method is an inert stub.
type fakeRunner struct {
	log      *eventLog
	reconErr error
}

// ReconcileOrphans records the call and forwards the configured error.
//
// Pre-conditions: log is non-nil.
// Post-conditions: "reconcile_orphans" is appended and f.reconErr is returned.
func (f *fakeRunner) ReconcileOrphans(_ context.Context) error {
	f.log.add("reconcile_orphans")
	return f.reconErr
}

// PauseLLM is an inert stub.
//
// Pre-conditions: none.
// Post-conditions: a zero PauseMode and nil error are returned.
func (f *fakeRunner) PauseLLM(_ context.Context) (gpuexec.PauseMode, error) {
	var mode gpuexec.PauseMode
	return mode, nil
}

// RunStage is an inert stub.
//
// Pre-conditions: onLog may be nil.
// Post-conditions: a zero StageResult and nil error are returned.
func (f *fakeRunner) RunStage(_ context.Context, _ gpuexec.StageSpec, _ func(string)) (gpuexec.StageResult, error) {
	return gpuexec.StageResult{}, nil
}

// RestoreLLM is an inert stub.
//
// Pre-conditions: none.
// Post-conditions: nil is returned.
func (f *fakeRunner) RestoreLLM(_ context.Context, _ gpuexec.PauseMode) error { return nil }

// fakeWorker is a ManagedWorker double recording start and stop calls.
//
// Pre-conditions: log is non-nil before any method call.
// Post-conditions: Start records "worker_start" and returns startErr; Stop
// records "worker_stop".
type fakeWorker struct {
	log      *eventLog
	startErr error
}

// RegisterActivity satisfies WorkerRegistrar.
//
// Pre-conditions: a may be any value.
// Post-conditions: the activity is accepted without inspection.
func (f *fakeWorker) RegisterActivity(_ interface{}) {}

// Start records the start and forwards the configured error.
//
// Pre-conditions: log is non-nil.
// Post-conditions: "worker_start" is appended once and f.startErr is returned.
func (f *fakeWorker) Start() error {
	f.log.add("worker_start")
	return f.startErr
}

// Stop records the stop.
//
// Pre-conditions: log is non-nil.
// Post-conditions: "worker_stop" is appended once.
func (f *fakeWorker) Stop() { f.log.add("worker_stop") }

// fakeRegistrar is a WorkerRegistrar double capturing registered activities.
//
// Pre-conditions: the zero value is usable.
// Post-conditions: registered preserves registration order.
type fakeRegistrar struct {
	registered []interface{}
}

// RegisterActivity records the activity.
//
// Pre-conditions: a may be any value, including an untyped nil.
// Post-conditions: a is appended to registered.
func (r *fakeRegistrar) RegisterActivity(a interface{}) { r.registered = append(r.registered, a) }

// fakeK8sClient satisfies gpuexec.K8sClient via interface embedding.
//
// Pre-conditions: no method is exercised by BuildRunner.
// Post-conditions: the value is assignable to gpuexec.K8sClient.
type fakeK8sClient struct {
	gpuexec.K8sClient
}

// waitHTTPStatus polls an HTTP endpoint until it answers with the wanted code.
//
// Pre-conditions: addr is a "host:port" string of a listener whose server is
// being started concurrently; want is the expected success status code.
// Post-conditions: the endpoint answered with want, or t fails after the
// health deadline elapses.
func waitHTTPStatus(t *testing.T, addr, path string, want int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(testHealthDeadline)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + path)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("GET http://%s%s never returned %d within %s", addr, path, want, testHealthDeadline)
}

// TestLoadGPUWorkerConfig pins defaults, overrides and validation errors.
//
// Pre-conditions: LoadGPUWorkerConfig and ErrGPUWorkerInvalidConfig follow the
// documented contracts.
// Post-conditions: docker/k8s defaults and overrides are asserted, and every
// invalid environment yields an error wrapping ErrGPUWorkerInvalidConfig
// without leaking the S3 secret value.
func TestLoadGPUWorkerConfig(t *testing.T) {
	t.Run("docker defaults", func(t *testing.T) {
		cfg, err := LoadGPUWorkerConfig(lookupFrom(map[string]string{
			"S3_ACCESS_KEY": testAccessKey,
			"S3_SECRET_KEY": testSecretKey,
		}))
		if err != nil {
			t.Fatalf("LoadGPUWorkerConfig(docker) error = %v, want nil", err)
		}
		if cfg.Executor != config.GPUExecutorDocker {
			t.Errorf("Executor = %q, want %q", cfg.Executor, config.GPUExecutorDocker)
		}
		if cfg.TaskQueue != workflows.TaskQueueGPU {
			t.Errorf("TaskQueue = %q, want %q", cfg.TaskQueue, workflows.TaskQueueGPU)
		}
		if cfg.MaxConcurrentActivities != 1 {
			t.Errorf("MaxConcurrentActivities = %d, want 1", cfg.MaxConcurrentActivities)
		}
		if cfg.VLLMBaseURL != gpuexec.DefaultVLLMBaseURL {
			t.Errorf("VLLMBaseURL = %q, want %q", cfg.VLLMBaseURL, gpuexec.DefaultVLLMBaseURL)
		}
		if cfg.HealthPort != 8081 {
			t.Errorf("HealthPort = %d, want 8081", cfg.HealthPort)
		}
	})

	t.Run("k8s overrides", func(t *testing.T) {
		env := validEnv(t)
		env["GPU_EXECUTOR"] = string(config.GPUExecutorK8s)
		env["TEMPORAL_TASK_QUEUE"] = testCustomQueue
		env["HEALTH_PORT"] = "0"
		cfg, err := LoadGPUWorkerConfig(lookupFrom(env))
		if err != nil {
			t.Fatalf("LoadGPUWorkerConfig(k8s) error = %v, want nil", err)
		}
		if cfg.TaskQueue != testCustomQueue {
			t.Errorf("TaskQueue = %q, want %q", cfg.TaskQueue, testCustomQueue)
		}
		if cfg.VLLMBaseURL != gpuexec.DefaultK8sVLLMBaseURL {
			t.Errorf("VLLMBaseURL = %q, want %q", cfg.VLLMBaseURL, gpuexec.DefaultK8sVLLMBaseURL)
		}
		if cfg.HealthPort != 0 {
			t.Errorf("HealthPort = %d, want 0", cfg.HealthPort)
		}
	})

	invalid := []struct {
		name   string
		mutate func(env map[string]string)
	}{
		{"missing access key", func(env map[string]string) { delete(env, "S3_ACCESS_KEY") }},
		{"missing secret key", func(env map[string]string) { delete(env, "S3_SECRET_KEY") }},
		{"invalid executor", func(env map[string]string) { env["GPU_EXECUTOR"] = "vmware" }},
		{"max concurrent activities 2", func(env map[string]string) { env["MAX_CONCURRENT_ACTIVITIES"] = "2" }},
		{"relative models host dir", func(env map[string]string) { env["AI_MODELS_HOST_DIR"] = "models/relative" }},
		{"negative health port", func(env map[string]string) { env["HEALTH_PORT"] = "-1" }},
		{"health port above 65535", func(env map[string]string) { env["HEALTH_PORT"] = "70000" }},
	}
	for _, tc := range invalid {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := validEnv(t)
			tc.mutate(env)
			_, err := LoadGPUWorkerConfig(lookupFrom(env))
			if !errors.Is(err, ErrGPUWorkerInvalidConfig) {
				t.Fatalf("LoadGPUWorkerConfig error = %v, want ErrGPUWorkerInvalidConfig", err)
			}
			if strings.Contains(err.Error(), testSecretKey) {
				t.Fatalf("error message leaks secret %q: %s", testSecretKey, err)
			}
		})
	}

	t.Run("nil lookup", func(t *testing.T) {
		if _, err := LoadGPUWorkerConfig(nil); !errors.Is(err, ErrGPUWorkerInvalidConfig) {
			t.Fatalf("LoadGPUWorkerConfig(nil) error = %v, want ErrGPUWorkerInvalidConfig", err)
		}
	})
}

// TestBuildRunner pins runner selection and its validation contract.
//
// Pre-conditions: BuildRunner accepts a config, a non-nil
// gpuexec.ResultStore and a K8sClientFactory.
// Post-conditions: docker yields *gpuexec.DockerRunner, k8s consumes the
// factory and yields *gpuexec.K8sJobRunner, factory errors propagate, and nil
// store or unknown executor wrap ErrGPUWorkerInvalidConfig.
func TestBuildRunner(t *testing.T) {
	store := new(s3store.Client)

	t.Run("docker runner", func(t *testing.T) {
		factory := func() (gpuexec.K8sClient, error) {
			t.Error("docker path must not call the k8s client factory")
			return fakeK8sClient{}, nil
		}
		r, err := BuildRunner(mustLoadConfig(t, config.GPUExecutorDocker), store, factory)
		if err != nil {
			t.Fatalf("BuildRunner(docker) error = %v, want nil", err)
		}
		if _, ok := r.(*gpuexec.DockerRunner); !ok {
			t.Fatalf("runner type = %T, want *gpuexec.DockerRunner", r)
		}
	})

	t.Run("k8s runner uses factory", func(t *testing.T) {
		var calls int
		factory := func() (gpuexec.K8sClient, error) {
			calls++
			return fakeK8sClient{}, nil
		}
		r, err := BuildRunner(mustLoadConfig(t, config.GPUExecutorK8s), store, factory)
		if err != nil {
			t.Fatalf("BuildRunner(k8s) error = %v, want nil", err)
		}
		if calls != 1 {
			t.Errorf("k8sFactory calls = %d, want 1", calls)
		}
		if _, ok := r.(*gpuexec.K8sJobRunner); !ok {
			t.Fatalf("runner type = %T, want *gpuexec.K8sJobRunner", r)
		}
	})

	t.Run("k8s factory error propagates", func(t *testing.T) {
		factory := func() (gpuexec.K8sClient, error) { return nil, errTestK8sFactory }
		_, err := BuildRunner(mustLoadConfig(t, config.GPUExecutorK8s), store, factory)
		if !errors.Is(err, errTestK8sFactory) {
			t.Fatalf("BuildRunner(k8s) error = %v, want %v", err, errTestK8sFactory)
		}
	})

	t.Run("nil store", func(t *testing.T) {
		_, err := BuildRunner(mustLoadConfig(t, config.GPUExecutorDocker), nil, nil)
		if !errors.Is(err, ErrGPUWorkerInvalidConfig) {
			t.Fatalf("BuildRunner(nil store) error = %v, want ErrGPUWorkerInvalidConfig", err)
		}
	})

	t.Run("unknown executor", func(t *testing.T) {
		_, err := BuildRunner(mustLoadConfig(t, "vmware"), store, nil)
		if !errors.Is(err, ErrGPUWorkerInvalidConfig) {
			t.Fatalf("BuildRunner(unknown executor) error = %v, want ErrGPUWorkerInvalidConfig", err)
		}
	})
}

// TestNewGPUWorkerOptionsAndRegister pins worker option validation and
// activity registration.
//
// Pre-conditions: workflows.NewGPUActivities and NewBatchGPUActivities accept
// the gpuexec.Runner double.
// Post-conditions: MaxConcurrentActivities == 1 yields a single-activity,
// workflow-disabled worker, 0 and 2 are rejected, and RegisterGPUWorker
// rejects nils while registering both activity structs.
func TestNewGPUWorkerOptionsAndRegister(t *testing.T) {
	t.Run("single activity options", func(t *testing.T) {
		cfg := mustLoadConfig(t, config.GPUExecutorDocker)
		cfg.MaxConcurrentActivities = 1
		opts, err := NewGPUWorkerOptions(cfg)
		if err != nil {
			t.Fatalf("NewGPUWorkerOptions error = %v, want nil", err)
		}
		if opts.MaxConcurrentActivityExecutionSize != 1 {
			t.Errorf("MaxConcurrentActivityExecutionSize = %d, want 1", opts.MaxConcurrentActivityExecutionSize)
		}
		if !opts.DisableWorkflowWorker {
			t.Error("DisableWorkflowWorker = false, want true")
		}
	})

	for _, n := range []int{0, 2} {
		n := n
		t.Run(fmt.Sprintf("reject concurrency %d", n), func(t *testing.T) {
			cfg := mustLoadConfig(t, config.GPUExecutorDocker)
			cfg.MaxConcurrentActivities = n
			if _, err := NewGPUWorkerOptions(cfg); !errors.Is(err, ErrGPUWorkerInvalidConfig) {
				t.Fatalf("NewGPUWorkerOptions(%d) error = %v, want ErrGPUWorkerInvalidConfig", n, err)
			}
		})
	}

	rec := &eventLog{}
	runner := &fakeRunner{log: rec}
	gpuActs, err := workflows.NewGPUActivities(workflows.GPUActivitiesConfig{Runner: runner, Store: new(s3store.Client)})
	if err != nil {
		t.Fatalf("workflows.NewGPUActivities error = %v, want nil", err)
	}
	batchActs, err := workflows.NewBatchGPUActivities(runner)
	if err != nil {
		t.Fatalf("workflows.NewBatchGPUActivities error = %v, want nil", err)
	}

	nilCases := []struct {
		name      string
		reg       WorkerRegistrar
		gpuActs   *workflows.GPUActivities
		batchActs *workflows.BatchGPUActivities
	}{
		{"nil registrar", nil, gpuActs, batchActs},
		{"nil gpu activities", &fakeRegistrar{}, nil, batchActs},
		{"nil batch activities", &fakeRegistrar{}, gpuActs, nil},
	}
	for _, tc := range nilCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if err := RegisterGPUWorker(tc.reg, tc.gpuActs, tc.batchActs); !errors.Is(err, ErrGPUWorkerInvalidConfig) {
				t.Fatalf("RegisterGPUWorker(%s) error = %v, want ErrGPUWorkerInvalidConfig", tc.name, err)
			}
		})
	}

	t.Run("registers both activity structs", func(t *testing.T) {
		reg := &fakeRegistrar{}
		if err := RegisterGPUWorker(reg, gpuActs, batchActs); err != nil {
			t.Fatalf("RegisterGPUWorker error = %v, want nil", err)
		}
		if len(reg.registered) != 2 {
			t.Fatalf("registered = %d activities, want 2", len(reg.registered))
		}
		if _, ok := reg.registered[0].(*workflows.GPUActivities); !ok {
			t.Errorf("registered[0] type = %T, want *workflows.GPUActivities", reg.registered[0])
		}
		if _, ok := reg.registered[1].(*workflows.BatchGPUActivities); !ok {
			t.Errorf("registered[1] type = %T, want *workflows.BatchGPUActivities", reg.registered[1])
		}
	})
}

// TestServeWorkerReconcileOrphansOrderingAndLifecycle pins the serve-loop
// contract: reconcile before start, stop on cancellation, health exposure.
//
// Pre-conditions: ServeWorker validates its inputs, gates worker start on
// ReconcileOrphans and shuts the health server down on ctx cancellation.
// Post-conditions: success yields ["reconcile_orphans", "worker_start",
// "worker_stop"], reconcile failure prevents worker_start, a nil health server
// still runs the full lifecycle, and invalid inputs are rejected.
func TestServeWorkerReconcileOrphansOrderingAndLifecycle(t *testing.T) {
	logger := testLogger()

	t.Run("success with health server", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen error = %v, want nil", err)
		}
		defer func() { _ = ln.Close() }()

		healthSrv, err := NewHealthServer(ln.Addr().String(), okProbe(), okProbe())
		if err != nil {
			t.Fatalf("NewHealthServer error = %v, want nil", err)
		}

		rec := &eventLog{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- ServeWorker(ctx, &fakeRunner{log: rec}, &fakeWorker{log: rec}, healthSrv, ln, logger)
		}()

		waitHTTPStatus(t, ln.Addr().String(), "/healthz", http.StatusOK)
		waitHTTPStatus(t, ln.Addr().String(), "/ready", http.StatusOK)
		cancel()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("ServeWorker error = %v, want nil", err)
			}
		case <-time.After(testHealthDeadline):
			t.Fatal("ServeWorker did not return after context cancellation")
		}

		want := []string{"reconcile_orphans", "worker_start", "worker_stop"}
		if got := rec.snapshot(); !reflect.DeepEqual(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})

	t.Run("reconcile failure blocks worker start", func(t *testing.T) {
		rec := &eventLog{}
		runner := &fakeRunner{log: rec, reconErr: errTestReconcile}
		worker := &fakeWorker{log: rec}
		err := ServeWorker(context.Background(), runner, worker, nil, nil, logger)
		if !errors.Is(err, errTestReconcile) {
			t.Fatalf("ServeWorker error = %v, want %v", err, errTestReconcile)
		}
		if got := rec.count("worker_start"); got != 0 {
			t.Fatalf("worker_start calls = %d, want 0 (events = %v)", got, rec.snapshot())
		}
	})

	t.Run("nil health server lifecycle", func(t *testing.T) {
		rec := &eventLog{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- ServeWorker(ctx, &fakeRunner{log: rec}, &fakeWorker{log: rec}, nil, nil, logger)
		}()

		deadline := time.Now().Add(testHealthDeadline)
		for rec.count("worker_start") == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if rec.count("worker_start") != 1 {
			t.Fatalf("worker_start calls = %d, want 1 (events = %v)", rec.count("worker_start"), rec.snapshot())
		}
		cancel()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("ServeWorker error = %v, want nil", err)
			}
		case <-time.After(testHealthDeadline):
			t.Fatal("ServeWorker did not return after context cancellation")
		}
		if rec.count("worker_stop") != 1 {
			t.Fatalf("worker_stop calls = %d, want 1 (events = %v)", rec.count("worker_stop"), rec.snapshot())
		}
	})

	runner := &fakeRunner{log: &eventLog{}}
	worker := &fakeWorker{log: &eventLog{}, startErr: errTestWorkerStart}
	t.Run("invalid inputs", func(t *testing.T) {
		cases := []struct {
			name      string
			ctx       context.Context
			runner    gpuexec.Runner
			worker    ManagedWorker
			healthSrv *http.Server
			ln        net.Listener
		}{
			{"nil ctx", nil, runner, worker, nil, nil},
			{"nil runner", context.Background(), nil, worker, nil, nil},
			{"nil worker", context.Background(), runner, nil, nil, nil},
			{"health server without listener", context.Background(), runner, worker, &http.Server{}, nil},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				err := ServeWorker(tc.ctx, tc.runner, tc.worker, tc.healthSrv, tc.ln, logger)
				if !errors.Is(err, ErrGPUWorkerInvalidConfig) {
					t.Fatalf("ServeWorker(%s) error = %v, want ErrGPUWorkerInvalidConfig", tc.name, err)
				}
			})
		}
	})
}

// TestGPUWorkerLLMPauseMode verifies LLM_PAUSE_MODE loading, validation and
// wiring through BuildRunner to a no-op PauseLLM/RestoreLLM path.
func TestGPUWorkerLLMPauseMode(t *testing.T) {
	t.Run("default auto", func(t *testing.T) {
		cfg, err := LoadGPUWorkerConfig(lookupFrom(validEnv(t)))
		if err != nil {
			t.Fatalf("LoadGPUWorkerConfig error = %v, want nil", err)
		}
		if cfg.LLMPauseMode != config.LLMPauseModeAuto {
			t.Fatalf("LLMPauseMode = %q, want %q", cfg.LLMPauseMode, config.LLMPauseModeAuto)
		}
	})

	t.Run("explicit none wired to docker runner", func(t *testing.T) {
		env := validEnv(t)
		env["LLM_PAUSE_MODE"] = config.LLMPauseModeNone
		env["GPU_RUNTIME_DIR"] = t.TempDir()
		cfg, err := LoadGPUWorkerConfig(lookupFrom(env))
		if err != nil {
			t.Fatalf("LoadGPUWorkerConfig(none) error = %v, want nil", err)
		}
		if cfg.LLMPauseMode != config.LLMPauseModeNone {
			t.Fatalf("LLMPauseMode = %q, want %q", cfg.LLMPauseMode, config.LLMPauseModeNone)
		}

		store, err := s3store.New(cfg.S3)
		if err != nil {
			t.Fatalf("s3store.New: %v", err)
		}
		runner, err := BuildRunner(cfg, store, nil)
		if err != nil {
			t.Fatalf("BuildRunner(none): %v", err)
		}
		mode, err := runner.PauseLLM(context.Background())
		if err != nil || mode != gpuexec.PauseModeNone {
			t.Fatalf("PauseLLM(none) = (%q, %v), want (%q, nil)", mode, err, gpuexec.PauseModeNone)
		}
		if err := runner.RestoreLLM(context.Background(), mode); err != nil {
			t.Fatalf("RestoreLLM(none) = %v, want nil", err)
		}
	})

	t.Run("invalid pause mode rejected", func(t *testing.T) {
		env := validEnv(t)
		env["LLM_PAUSE_MODE"] = "bogus"
		if _, err := LoadGPUWorkerConfig(lookupFrom(env)); !errors.Is(err, ErrGPUWorkerInvalidConfig) {
			t.Fatalf("LoadGPUWorkerConfig(bogus) err = %v, want ErrGPUWorkerInvalidConfig", err)
		}
	})
}
