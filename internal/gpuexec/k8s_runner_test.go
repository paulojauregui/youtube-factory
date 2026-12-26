package gpuexec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// fakeK8sResultStore is an in-memory ResultStore backed by JSON round trips.
//
// Pre-conditions: built by newTestK8sResultStore; manifests and getErr are
// only mutated through the exported helpers before or after a runner call.
// Post-conditions: GetJSON deep-copies via encoding/json so callers can never
// alias the stored manifest, and every field access holds mu.
type fakeK8sResultStore struct {
	mu        sync.Mutex
	manifests map[string]StageResultManifest
	getErr    error
	getKeys   []string
}

var _ ResultStore = (*fakeK8sResultStore)(nil)

// newTestK8sResultStore returns an empty store preloaded with manifests.
//
// Pre-conditions: keys are object store keys; manifests are copied defensively.
// Post-conditions: the returned store is safe for concurrent use.
func newTestK8sResultStore(manifests map[string]StageResultManifest) *fakeK8sResultStore {
	store := &fakeK8sResultStore{manifests: make(map[string]StageResultManifest, len(manifests))}
	for key, manifest := range manifests {
		store.manifests[key] = manifest
	}
	return store
}

// GetJSON decodes the stored manifest for key into dst.
//
// Pre-conditions: dst must be a non-nil pointer compatible with
// StageResultManifest; ctx is unused by the fake.
// Post-conditions: returns ErrStageResultMissing for unknown keys, getErr when
// injected, and the object metadata for hits.
func (f *fakeK8sResultStore) GetJSON(_ context.Context, key string, dst any) (s3store.ObjectMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.getKeys = append(f.getKeys, key)
	if f.getErr != nil {
		return s3store.ObjectMeta{}, f.getErr
	}
	manifest, ok := f.manifests[key]
	if !ok {
		return s3store.ObjectMeta{}, fmt.Errorf("%w: key %s not found", ErrStageResultMissing, key)
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return s3store.ObjectMeta{}, err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return s3store.ObjectMeta{}, err
	}
	return s3store.ObjectMeta{Key: key, Size: int64(len(raw)), ContentType: "application/json"}, nil
}

// keys returns the keys requested so far, in call order.
//
// Pre-conditions: none.
// Post-conditions: the returned slice is a copy and never nil.
func (f *fakeK8sResultStore) keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.getKeys...)
}

// fakeK8sClient is a scriptable K8sClient used by the runner tests.
//
// Pre-conditions: build with newTestK8sClient; inject behaviour via the fn
// hooks and error fields before starting runner work.
// Post-conditions: every field read or write holds mu, so the fake is race
// free under go test -race even when runner goroutines poll concurrently.
type fakeK8sClient struct {
	mu sync.Mutex

	scale           map[string]int32
	pods            map[string][]K8sPod
	jobs            map[string]K8sJob
	createdJobs     []K8sJob
	deletedJobs     []string
	deletedPolicies []string
	deleteCtxErrs   []error
	scaleUpdates    []int32
	listPodsCall    int
	getJobCall      int
	listJobsSel     []string

	streamFn   func(ctx context.Context, namespace, podName, containerName string, follow bool) (io.ReadCloser, error)
	getJobFn   func(call int, namespace, name string) (*K8sJob, error)
	listPodsFn func(call int, namespace, selector string) ([]K8sPod, error)

	getScaleErr    error
	updateScaleErr error
	listPodsErr    error
	createJobErr   error
	getJobErr      error
	listJobsErr    error
	deleteJobErr   error
}

var _ K8sClient = (*fakeK8sClient)(nil)

// newTestK8sClient returns a fake client with empty maps and no injected errs.
//
// Pre-conditions: none.
// Post-conditions: the client is safe for concurrent use.
func newTestK8sClient() *fakeK8sClient {
	return &fakeK8sClient{
		scale: make(map[string]int32),
		pods:  make(map[string][]K8sPod),
		jobs:  make(map[string]K8sJob),
	}
}

func k8sFakeKey(namespace, name string) string { return namespace + "/" + name }

// setScale publishes the replica count reported by GetDeploymentScale.
//
// Pre-conditions: namespace and name identify the Deployment.
// Post-conditions: subsequent GetDeploymentScale calls return replicas until
// UpdateDeploymentScale mutates it.
func (f *fakeK8sClient) setScale(namespace, name string, replicas int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scale[k8sFakeKey(namespace, name)] = replicas
}

// setPods publishes the pod list reported by ListPods for a selector.
//
// Pre-conditions: selector matches the selector the runner passes verbatim.
// Post-conditions: ListPods returns a copy of pods unless listPodsFn is set.
func (f *fakeK8sClient) setPods(namespace, selector string, pods ...K8sPod) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pods[k8sFakeKey(namespace, selector)] = append([]K8sPod(nil), pods...)
}

// setJobs publishes the jobs reported by ListJobs and GetJob.
//
// Pre-conditions: every job carries Metadata.Name and Metadata.Namespace.
// Post-conditions: ListJobs returns the jobs sorted by name for determinism.
func (f *fakeK8sClient) setJobs(jobs ...K8sJob) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs = make(map[string]K8sJob, len(jobs))
	for _, job := range jobs {
		f.jobs[k8sFakeKey(job.Metadata.Namespace, job.Metadata.Name)] = job
	}
}

// GetDeploymentScale reports the scripted replica count or getScaleErr.
func (f *fakeK8sClient) GetDeploymentScale(_ context.Context, namespace, name string) (int32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getScaleErr != nil {
		return 0, f.getScaleErr
	}
	return f.scale[k8sFakeKey(namespace, name)], nil
}

// UpdateDeploymentScale records the requested replica count.
func (f *fakeK8sClient) UpdateDeploymentScale(_ context.Context, namespace, name string, replicas int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateScaleErr != nil {
		return f.updateScaleErr
	}
	f.scale[k8sFakeKey(namespace, name)] = replicas
	f.scaleUpdates = append(f.scaleUpdates, replicas)
	return nil
}

// ListPods replays listPodsFn by call index, else the scripted pod list.
func (f *fakeK8sClient) ListPods(_ context.Context, namespace, labelSelector string) ([]K8sPod, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listPodsCall++
	if f.listPodsErr != nil {
		return nil, f.listPodsErr
	}
	if f.listPodsFn != nil {
		return f.listPodsFn(f.listPodsCall, namespace, labelSelector)
	}
	return append([]K8sPod(nil), f.pods[k8sFakeKey(namespace, labelSelector)]...), nil
}

// StreamPodLogs delegates to streamFn, or yields an empty stream.
func (f *fakeK8sClient) StreamPodLogs(ctx context.Context, namespace, podName, containerName string, follow bool) (io.ReadCloser, error) {
	f.mu.Lock()
	hook := f.streamFn
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, namespace, podName, containerName, follow)
	}
	return io.NopCloser(strings.NewReader("")), nil
}

// CreateJob records a copy of the submitted Job.
func (f *fakeK8sClient) CreateJob(_ context.Context, namespace string, job *K8sJob) (*K8sJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createJobErr != nil {
		return nil, f.createJobErr
	}
	if job != nil {
		f.createdJobs = append(f.createdJobs, *job)
	}
	return job, nil
}

// GetJob replays getJobFn by call index, else the scripted Job.
func (f *fakeK8sClient) GetJob(_ context.Context, namespace, name string) (*K8sJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getJobCall++
	if f.getJobErr != nil {
		return nil, f.getJobErr
	}
	if f.getJobFn != nil {
		return f.getJobFn(f.getJobCall, namespace, name)
	}
	job, ok := f.jobs[k8sFakeKey(namespace, name)]
	if !ok {
		return nil, fmt.Errorf("%w: job %s/%s", ErrK8sNotFound, namespace, name)
	}
	return &job, nil
}

// ListJobs returns the scripted jobs sorted by name.
func (f *fakeK8sClient) ListJobs(_ context.Context, namespace, labelSelector string) ([]K8sJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listJobsSel = append(f.listJobsSel, labelSelector)
	if f.listJobsErr != nil {
		return nil, f.listJobsErr
	}
	var out []K8sJob
	for _, job := range f.jobs {
		if job.Metadata.Namespace == namespace {
			out = append(out, job)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Metadata.Name < out[j].Metadata.Name })
	return out, nil
}

// DeleteJob records the name, propagation policy and context error.
func (f *fakeK8sClient) DeleteJob(ctx context.Context, _, name string, propagationPolicy string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletedJobs = append(f.deletedJobs, name)
	f.deletedPolicies = append(f.deletedPolicies, propagationPolicy)
	f.deleteCtxErrs = append(f.deleteCtxErrs, ctx.Err())
	return f.deleteJobErr
}

// scaleUpdateCalls returns every replica count requested, in call order.
func (f *fakeK8sClient) scaleUpdateCalls() []int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int32(nil), f.scaleUpdates...)
}

// deletedJobNames returns every deleted job name, in call order.
func (f *fakeK8sClient) deletedJobNames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deletedJobs...)
}

// deletedPropagationPolicies returns the propagation policy per delete call.
func (f *fakeK8sClient) deletedPropagationPolicies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deletedPolicies...)
}

// listPodsCalls returns how many times ListPods was invoked.
func (f *fakeK8sClient) listPodsCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listPodsCall
}

// newTestK8sRunner builds a fast K8sJobRunner for tests.
//
// Pre-conditions: client and store must be non-nil; baseURL may be empty to
// select the documented default vLLM endpoint.
// Post-conditions: polling intervals are shrunk to milliseconds so lifecycle
// tests finish quickly, and t.Fatal reports any construction failure.
func newTestK8sRunner(t *testing.T, client K8sClient, store ResultStore, baseURL string, opts ...K8sJobRunnerOption) *K8sJobRunner {
	t.Helper()

	if baseURL == "" {
		baseURL = DefaultK8sVLLMBaseURL
	}
	cfg := K8sJobRunnerConfig{
		S3Endpoint:        "http://seaweedfs-s3:8333",
		S3Bucket:          "youtube-factory",
		VLLMBaseURL:       baseURL,
		PollInterval:      time.Millisecond,
		ProbeTimeout:      500 * time.Millisecond,
		ScaleDownTimeout:  200 * time.Millisecond,
		RestoreTimeout:    200 * time.Millisecond,
		PodStartTimeout:   200 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		Client:            client,
		ResultStore:       store,
	}
	runner, err := NewK8sJobRunner(cfg, opts...)
	if err != nil {
		t.Fatalf("NewK8sJobRunner: %v", err)
	}
	return runner
}

// newTestK8sBaseConfig returns a minimal config that passes validation.
//
// Pre-conditions: none.
// Post-conditions: callers mutate the returned value to build negative cases.
func newTestK8sBaseConfig() K8sJobRunnerConfig {
	return K8sJobRunnerConfig{
		S3Endpoint:      "http://seaweedfs-s3:8333",
		S3Bucket:        "youtube-factory",
		AIModelsHostDir: "/var/lib/ai-models",
		VLLMBaseURL:     "http://vllm-dgx.ai-infra.svc.cluster.local:8000",
		Client:          newTestK8sClient(),
		ResultStore:     newTestK8sResultStore(nil),
	}
}

// newTestK8sVLLMServer serves canned responses for the readiness probe.
//
// Pre-conditions: statuses must be non-empty; the last status repeats forever.
// Post-conditions: requests are served in order and the server is closed by
// t.Cleanup.
func newTestK8sVLLMServer(t *testing.T, statuses ...int) *httptest.Server {
	t.Helper()

	if len(statuses) == 0 {
		statuses = []int{http.StatusOK}
	}
	var (
		mu    sync.Mutex
		calls int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		idx := calls
		calls++
		mu.Unlock()

		status := statuses[len(statuses)-1]
		if idx < len(statuses) {
			status = statuses[idx]
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// newTestK8sSleepGuardServer fails the test if a vLLM sleep route is called.
//
// Pre-conditions: statuses are served for readiness probes in call order.
// Post-conditions: any /sleep or /is_sleeping request is a hard test failure.
func newTestK8sSleepGuardServer(t *testing.T, statuses ...int) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sleep" || r.URL.Path == "/is_sleeping" {
			t.Errorf("unexpected call to vllm route %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		status := http.StatusOK
		if len(statuses) > 0 {
			status = statuses[0]
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// newTestK8sPod builds a vLLM pod in the given phase, optionally terminating.
//
// Pre-conditions: phase is a Kubernetes pod phase string.
// Post-conditions: deleting sets a non-nil DeletionTimestamp only.
func newTestK8sPod(name, phase string, deleting bool) K8sPod {
	pod := K8sPod{Metadata: K8sObjectMeta{Name: name, Namespace: DefaultK8sVLLMNamespace}}
	pod.Status.Phase = phase
	if deleting {
		now := time.Now().UTC()
		pod.Metadata.DeletionTimestamp = &now
	}
	return pod
}

// newTestK8sJob builds a minimal Job carrying only identity metadata.
//
// Pre-conditions: namespace and name identify the orphan workload.
// Post-conditions: the returned Job is accepted by the fake client listings.
func newTestK8sJob(namespace, name string) K8sJob {
	return K8sJob{Metadata: K8sObjectMeta{Name: name, Namespace: namespace}}
}

func TestK8sJobRunnerNewValidation(t *testing.T) {
	t.Run("defaults applied", func(t *testing.T) {
		runner, err := NewK8sJobRunner(newTestK8sBaseConfig())
		if err != nil {
			t.Fatalf("NewK8sJobRunner: %v", err)
		}
		checks := []struct {
			name string
			got  any
			want any
		}{
			{name: "job namespace", got: runner.cfg.JobNamespace, want: "youtube-factory"},
			{name: "vllm namespace", got: runner.cfg.VLLMNamespace, want: "ai-infra"},
			{name: "vllm deployment", got: runner.cfg.VLLMDeploymentName, want: "vllm-qwen38"},
			{name: "vllm selector", got: runner.cfg.VLLMPodSelector, want: "app.kubernetes.io/name=vllm-qwen38"},
			{name: "vllm base url", got: runner.cfg.VLLMBaseURL, want: "http://vllm-dgx.ai-infra.svc.cluster.local:8000"},
			{name: "node hostname", got: runner.cfg.NodeHostname, want: "happy"},
			{name: "ai models dir", got: runner.cfg.AIModelsHostDir, want: "/var/lib/ai-models"},
			{name: "s3 secret", got: runner.cfg.S3SecretName, want: "youtube-factory-secrets"},
			{name: "container uid", got: runner.cfg.ContainerUID, want: int64(10001)},
			{name: "container gid", got: runner.cfg.ContainerGID, want: int64(10001)},
			{name: "ttl seconds", got: runner.cfg.TTLSeconds, want: int32(600)},
			{name: "scale down timeout", got: runner.cfg.ScaleDownTimeout, want: 90 * time.Second},
			{name: "restore timeout", got: runner.cfg.RestoreTimeout, want: 150 * time.Second},
		}
		for _, check := range checks {
			if check.got != check.want {
				t.Errorf("%s = %v, want %v", check.name, check.got, check.want)
			}
		}
		if runner.now == nil || runner.sleep == nil || runner.httpClient == nil {
			t.Fatal("runner must own a clock, sleep function and http client")
		}
	})

	t.Run("config from app", func(t *testing.T) {
		app := config.Config{
			VLLM:      config.VLLMConfig{URL: "http://vllm-pref:8000"},
			GPUWindow: config.GPUWindowConfig{VLLMBaseURL: "http://vllm-window:8000", AIModelsHostDir: "/models"},
			S3:        config.S3Config{Endpoint: "http://seaweedfs-s3:8333", Bucket: "youtube-factory"},
		}
		client := newTestK8sClient()
		store := newTestK8sResultStore(nil)
		cfg := K8sJobRunnerConfigFromApp(app, client, store)
		if cfg.VLLMBaseURL != "http://vllm-pref:8000" {
			t.Fatalf("VLLMBaseURL = %q, want cfg.VLLM.URL preferred", cfg.VLLMBaseURL)
		}
		if cfg.AIModelsHostDir != "/models" || cfg.S3Endpoint != "http://seaweedfs-s3:8333" || cfg.S3Bucket != "youtube-factory" {
			t.Fatalf("unexpected projection: %+v", cfg)
		}
		if cfg.Client != K8sClient(client) || cfg.ResultStore != ResultStore(store) {
			t.Fatal("client and store must be injected verbatim")
		}

		app.VLLM.URL = ""
		if got := K8sJobRunnerConfigFromApp(app, client, store).VLLMBaseURL; got != "http://vllm-window:8000" {
			t.Fatalf("fallback VLLMBaseURL = %q, want GPUWindow.VLLMBaseURL", got)
		}
	})

	t.Run("invalid configs wrap ErrInvalidConfig", func(t *testing.T) {
		typedNilClient := (*HTTPK8sClient)(nil)
		typedNilStore := (*fakeK8sResultStore)(nil)
		cases := []struct {
			name   string
			mutate func(*K8sJobRunnerConfig)
		}{
			{name: "missing s3 endpoint", mutate: func(c *K8sJobRunnerConfig) { c.S3Endpoint = "" }},
			{name: "invalid s3 endpoint scheme", mutate: func(c *K8sJobRunnerConfig) { c.S3Endpoint = "ftp://seaweedfs-s3:8333" }},
			{name: "missing s3 bucket", mutate: func(c *K8sJobRunnerConfig) { c.S3Bucket = "   " }},
			{name: "relative ai models dir", mutate: func(c *K8sJobRunnerConfig) { c.AIModelsHostDir = "var/lib/ai-models" }},
			{name: "invalid vllm base url", mutate: func(c *K8sJobRunnerConfig) { c.VLLMBaseURL = "http//vllm:8000" }},
			{name: "negative uid", mutate: func(c *K8sJobRunnerConfig) { c.ContainerUID = -1 }},
			{name: "negative gid", mutate: func(c *K8sJobRunnerConfig) { c.ContainerGID = -1 }},
			{name: "negative ttl", mutate: func(c *K8sJobRunnerConfig) { c.TTLSeconds = -1 }},
			{name: "negative scale down timeout", mutate: func(c *K8sJobRunnerConfig) { c.ScaleDownTimeout = -time.Second }},
			{name: "nil client", mutate: func(c *K8sJobRunnerConfig) { c.Client = nil }},
			{name: "typed nil client", mutate: func(c *K8sJobRunnerConfig) { c.Client = typedNilClient }},
			{name: "nil result store", mutate: func(c *K8sJobRunnerConfig) { c.ResultStore = nil }},
			{name: "typed nil result store", mutate: func(c *K8sJobRunnerConfig) { c.ResultStore = typedNilStore }},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				cfg := newTestK8sBaseConfig()
				tc.mutate(&cfg)
				runner, err := NewK8sJobRunner(cfg)
				if err == nil {
					t.Fatalf("NewK8sJobRunner(%s) returned runner, want error", tc.name)
				}
				if runner != nil {
					t.Fatalf("NewK8sJobRunner(%s) returned %v alongside error", tc.name, runner)
				}
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("error = %v, want wrap of %v", err, ErrInvalidConfig)
				}
			})
		}
	})

	t.Run("http k8s client rejects bad inputs", func(t *testing.T) {
		if _, err := NewHTTPK8sClient("http//api:6443", "token", nil); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid url error = %v, want wrap of %v", err, ErrInvalidConfig)
		}
		const secret = "super-secret-token"
		for _, token := range []string{secret + "\r\n", secret + "\n", secret + "\x00"} {
			client, err := NewHTTPK8sClient("https://api:6443", token, nil)
			if err == nil {
				t.Fatalf("NewHTTPK8sClient accepted unsafe token %q", token)
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("error = %v, want wrap of %v", err, ErrInvalidConfig)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("error leaked bearer token: %v", err)
			}
			if client != nil {
				t.Fatal("client must be nil on error")
			}
		}
		if _, err := NewHTTPK8sClient("https://api:6443", "valid-token", nil); err != nil {
			t.Fatalf("NewHTTPK8sClient valid: %v", err)
		}
	})
}

func TestK8sJobRunnerPauseLLMScaleZero(t *testing.T) {
	srv := newTestK8sSleepGuardServer(t)
	client := newTestK8sClient()
	client.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 1)
	client.listPodsFn = func(call int, _, _ string) ([]K8sPod, error) {
		switch call {
		case 1:
			return []K8sPod{newTestK8sPod("vllm-run", "Running", false)}, nil
		case 2:
			return []K8sPod{newTestK8sPod("vllm-run", "Running", true)}, nil
		case 3:
			return []K8sPod{newTestK8sPod("vllm-old", "Succeeded", false)}, nil
		default:
			return nil, nil
		}
	}

	runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), srv.URL)
	mode, err := runner.PauseLLM(context.Background())
	if err != nil {
		t.Fatalf("PauseLLM: %v", err)
	}
	if mode != PauseModeK8sScaleZero {
		t.Fatalf("mode = %q, want %q", mode, PauseModeK8sScaleZero)
	}
	updates := client.scaleUpdateCalls()
	if len(updates) != 1 || updates[0] != 0 {
		t.Fatalf("scale updates = %v, want [0]", updates)
	}
	if got := client.listPodsCalls(); got < 3 {
		t.Fatalf("ListPods calls = %d, want >= 3 to wait through Running and Terminating pods", got)
	}

	t.Run("already paused", func(t *testing.T) {
		idle := newTestK8sClient()
		idle.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 0)
		paused := newTestK8sRunner(t, idle, newTestK8sResultStore(nil), srv.URL)
		mode, err := paused.PauseLLM(context.Background())
		if err != nil {
			t.Fatalf("PauseLLM already paused: %v", err)
		}
		if mode != PauseModeAlreadyPaused {
			t.Fatalf("mode = %q, want %q", mode, PauseModeAlreadyPaused)
		}
		if got := idle.scaleUpdateCalls(); len(got) != 0 {
			t.Fatalf("scale updates = %v, want none", got)
		}
	})

	t.Run("pod stuck running", func(t *testing.T) {
		stuck := newTestK8sClient()
		stuck.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 1)
		stuck.listPodsFn = func(int, string, string) ([]K8sPod, error) {
			return []K8sPod{newTestK8sPod("vllm-stuck", "Running", false)}, nil
		}
		stuckRunner := newTestK8sRunner(t, stuck, newTestK8sResultStore(nil), srv.URL)
		if _, err := stuckRunner.PauseLLM(context.Background()); err == nil {
			t.Fatal("PauseLLM with stuck pod = nil, want timeout error")
		}
	})

	t.Run("nil context", func(t *testing.T) {
		nilCtxRunner := newTestK8sRunner(t, newTestK8sClient(), newTestK8sResultStore(nil), srv.URL)
		if _, err := nilCtxRunner.PauseLLM(nil); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("PauseLLM(nil) error = %v, want wrap of %v", err, ErrInvalidConfig)
		}
	})
}

func TestK8sJobRunnerRestoreLLM(t *testing.T) {
	t.Run("scale zero waits for readiness", func(t *testing.T) {
		srv := newTestK8sVLLMServer(t, http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK)
		client := newTestK8sClient()
		client.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 0)
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), srv.URL)

		if err := runner.RestoreLLM(context.Background(), PauseModeK8sScaleZero); err != nil {
			t.Fatalf("RestoreLLM: %v", err)
		}
		updates := client.scaleUpdateCalls()
		if len(updates) != 1 || updates[0] != 1 {
			t.Fatalf("scale updates = %v, want [1]", updates)
		}
	})

	t.Run("already paused is a no-op", func(t *testing.T) {
		client := newTestK8sClient()
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")
		if err := runner.RestoreLLM(context.Background(), PauseModeAlreadyPaused); err != nil {
			t.Fatalf("RestoreLLM already paused: %v", err)
		}
		if got := client.scaleUpdateCalls(); len(got) != 0 {
			t.Fatalf("scale updates = %v, want none", got)
		}
	})

	t.Run("unsupported mode", func(t *testing.T) {
		client := newTestK8sClient()
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")
		if err := runner.RestoreLLM(context.Background(), PauseModeSystemdStop); !errors.Is(err, ErrLLMRestoreFailed) {
			t.Fatalf("RestoreLLM(systemd) error = %v, want wrap of %v", err, ErrLLMRestoreFailed)
		}
		if got := client.scaleUpdateCalls(); len(got) != 0 {
			t.Fatalf("scale updates = %v, want none", got)
		}
	})

	t.Run("scale up failure", func(t *testing.T) {
		client := newTestK8sClient()
		client.updateScaleErr = errors.New("api server unavailable")
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")
		if err := runner.RestoreLLM(context.Background(), PauseModeK8sScaleZero); !errors.Is(err, ErrLLMRestoreFailed) {
			t.Fatalf("RestoreLLM scale error = %v, want wrap of %v", err, ErrLLMRestoreFailed)
		}
	})

	t.Run("readiness timeout", func(t *testing.T) {
		srv := newTestK8sVLLMServer(t, http.StatusServiceUnavailable)
		runner := newTestK8sRunner(t, newTestK8sClient(), newTestK8sResultStore(nil), srv.URL)
		if err := runner.RestoreLLM(context.Background(), PauseModeK8sScaleZero); !errors.Is(err, ErrLLMRestoreFailed) {
			t.Fatalf("RestoreLLM timeout error = %v, want wrap of %v", err, ErrLLMRestoreFailed)
		}
	})

	t.Run("nil context", func(t *testing.T) {
		runner := newTestK8sRunner(t, newTestK8sClient(), newTestK8sResultStore(nil), "http://127.0.0.1:1")
		if err := runner.RestoreLLM(nil, PauseModeK8sScaleZero); !errors.Is(err, ErrLLMRestoreFailed) {
			t.Fatalf("RestoreLLM(nil) error = %v, want wrap of %v", err, ErrLLMRestoreFailed)
		}
	})
}

func TestK8sJobRunnerReconcileOrphans(t *testing.T) {
	t.Run("deletes orphans and restores scale", func(t *testing.T) {
		srv := newTestK8sVLLMServer(t, http.StatusOK)
		client := newTestK8sClient()
		client.setJobs(newTestK8sJob(DefaultK8sJobNamespace, "yt-video-1"), newTestK8sJob(DefaultK8sJobNamespace, "yt-tts-2"))
		client.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 0)
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), srv.URL)

		if err := runner.ReconcileOrphans(context.Background()); err != nil {
			t.Fatalf("ReconcileOrphans: %v", err)
		}
		deleted := client.deletedJobNames()
		if len(deleted) != 2 {
			t.Fatalf("deleted jobs = %v, want both orphan jobs", deleted)
		}
		sort.Strings(deleted)
		if deleted[0] != "yt-tts-2" || deleted[1] != "yt-video-1" {
			t.Fatalf("deleted jobs = %v, want [yt-tts-2 yt-video-1]", deleted)
		}
		for _, policy := range client.deletedPropagationPolicies() {
			if policy != "Background" {
				t.Fatalf("propagation policy = %q, want Background", policy)
			}
		}
		updates := client.scaleUpdateCalls()
		if len(updates) != 1 || updates[0] != 1 {
			t.Fatalf("scale updates = %v, want [1]", updates)
		}
	})

	t.Run("clean cluster is a no-op", func(t *testing.T) {
		client := newTestK8sClient()
		client.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 1)
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")
		if err := runner.ReconcileOrphans(context.Background()); err != nil {
			t.Fatalf("ReconcileOrphans clean = %v, want nil", err)
		}
		if got := client.deletedJobNames(); len(got) != 0 {
			t.Fatalf("deleted jobs = %v, want none", got)
		}
		if got := client.scaleUpdateCalls(); len(got) != 0 {
			t.Fatalf("scale updates = %v, want none", got)
		}
	})

	t.Run("errors wrap ErrOrphanReconcile", func(t *testing.T) {
		cases := []struct {
			name   string
			inject func(*fakeK8sClient)
		}{
			{name: "list jobs", inject: func(c *fakeK8sClient) { c.listJobsErr = errors.New("list boom") }},
			{name: "delete job", inject: func(c *fakeK8sClient) {
				c.setJobs(newTestK8sJob(DefaultK8sJobNamespace, "yt-video-1"))
				c.deleteJobErr = errors.New("delete boom")
			}},
			{name: "get scale", inject: func(c *fakeK8sClient) { c.getScaleErr = errors.New("scale boom") }},
			{name: "update scale", inject: func(c *fakeK8sClient) {
				c.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 0)
				c.updateScaleErr = errors.New("update boom")
			}},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				client := newTestK8sClient()
				tc.inject(client)
				runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")
				if err := runner.ReconcileOrphans(context.Background()); !errors.Is(err, ErrOrphanReconcile) {
					t.Fatalf("ReconcileOrphans error = %v, want wrap of %v", err, ErrOrphanReconcile)
				}
			})
		}
	})

	t.Run("nil context", func(t *testing.T) {
		runner := newTestK8sRunner(t, newTestK8sClient(), newTestK8sResultStore(nil), "http://127.0.0.1:1")
		if err := runner.ReconcileOrphans(nil); !errors.Is(err, ErrOrphanReconcile) {
			t.Fatalf("ReconcileOrphans(nil) error = %v, want wrap of %v", err, ErrOrphanReconcile)
		}
	})
}

// TestK8sJobRunnerRunStageJobSpecAndSuccess drives RunStage end to end against
// the fakes and asserts both the generated Job manifest and the happy-path
// result.
//
// Pre-conditions: the fakes must be able to serve a Pending, Running and
// Succeeded pod phase plus an Active then Succeeded job, and the result store
// must hold the manifest under spec.ResultS3Key.
// Post-conditions: RunStage returns a zero exit code carrying the stored
// manifest values, emits the streamed progress heartbeat, and deletes the
// finished job with a Background propagation policy.
func TestK8sJobRunnerRunStageJobSpecAndSuccess(t *testing.T) {
	spec := StageSpec{
		RunID:          "run-123",
		Stage:          StageVideo,
		SceneNumber:    2,
		Image:          "ghcr.io/paulojauregui/youtube-factory-ml-video:v1",
		SpecS3Key:      "runs/r1/spec.json",
		ResultS3Key:    "runs/r1/result.json",
		ShmSizeGiB:     32,
		TimeoutSeconds: 60,
	}
	jobName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)

	store := newTestK8sResultStore(map[string]StageResultManifest{
		"runs/r1/result.json": {
			ExitCode:        0,
			DurationSeconds: 12.5,
			PeakMemoryGiB:   54.2,
			ModelUsed:       "Wan2.2-A14B",
			Outputs: map[string]StageOutputMeta{
				"clip": {Key: "runs/r1/clip.mp4"},
			},
		},
	})

	client := newTestK8sClient()

	client.listPodsFn = func(call int, _, _ string) ([]K8sPod, error) {
		meta := K8sObjectMeta{Name: "pod-1", Namespace: DefaultK8sJobNamespace}
		switch call {
		case 1:
			return []K8sPod{{Metadata: meta, Status: K8sPodStatus{Phase: "Pending"}}}, nil
		case 2:
			return []K8sPod{{Metadata: meta, Status: K8sPodStatus{
				Phase:             "Running",
				ContainerStatuses: []K8sContainerStatus{{Name: DefaultK8sStageContainer}},
			}}}, nil
		default:
			return []K8sPod{{Metadata: meta, Status: K8sPodStatus{
				Phase: "Succeeded",
				ContainerStatuses: []K8sContainerStatus{{
					Name:  DefaultK8sStageContainer,
					State: K8sContainerState{Terminated: &K8sContainerStateTerminated{ExitCode: 0}},
				}},
			}}}, nil
		}
	}

	client.getJobFn = func(call int, _, name string) (*K8sJob, error) {
		meta := K8sObjectMeta{Name: name, Namespace: DefaultK8sJobNamespace}
		if call == 1 {
			return &K8sJob{Metadata: meta, Status: K8sJobStatus{Active: 1}}, nil
		}
		return &K8sJob{Metadata: meta, Status: K8sJobStatus{Succeeded: 1}}, nil
	}

	client.streamFn = func(_ context.Context, _, _, _ string, _ bool) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("loading weights\n" +
			"{\"type\":\"progress\",\"stage\":\"video\",\"scene\":2,\"step\":10,\"total_steps\":30," +
			"\"mem_gib\":50.1,\"elapsed_sec\":12.3,\"message\":\"denoising\"}\n")), nil
	}

	var (
		hbMu       sync.Mutex
		heartbeats []string
	)
	hbFunc := func(detail string) {
		hbMu.Lock()
		defer hbMu.Unlock()
		heartbeats = append(heartbeats, detail)
	}

	runner := newTestK8sRunner(t, client, store, "http://127.0.0.1:1")

	res, err := runner.RunStage(context.Background(), spec, hbFunc)
	if err != nil {
		t.Fatalf("RunStage error = %v, want nil", err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("ExitCode = %d, want 0", res.ExitCode)
	}
	if res.ModelUsed != "Wan2.2-A14B" {
		t.Fatalf("ModelUsed = %q, want %q", res.ModelUsed, "Wan2.2-A14B")
	}
	if got := res.OutputKeys["clip"]; got != "runs/r1/clip.mp4" {
		t.Fatalf("OutputKeys[clip] = %q, want %q", got, "runs/r1/clip.mp4")
	}

	hbMu.Lock()
	var sawProgress bool
	for _, message := range heartbeats {
		if strings.Contains(message, "denoising") {
			sawProgress = true
			break
		}
	}
	hbMu.Unlock()
	if !sawProgress {
		t.Fatalf("heartbeats = %v, want one containing %q", heartbeats, "denoising")
	}

	client.mu.Lock()
	if len(client.createdJobs) != 1 {
		jobCount := len(client.createdJobs)
		client.mu.Unlock()
		t.Fatalf("createdJobs len = %d, want 1", jobCount)
	}
	job := client.createdJobs[0]
	client.mu.Unlock()

	if job.Metadata.Name != jobName {
		t.Fatalf("Metadata.Name = %q, want %q", job.Metadata.Name, jobName)
	}
	if job.Metadata.Namespace != DefaultK8sJobNamespace {
		t.Fatalf("Metadata.Namespace = %q, want %q", job.Metadata.Namespace, DefaultK8sJobNamespace)
	}
	for key, want := range map[string]string{
		LabelAppKey:   LabelAppValue,
		LabelRunIDKey: "run-123",
		LabelStageKey: string(StageVideo),
	} {
		if got := job.Metadata.Labels[key]; got != want {
			t.Fatalf("Metadata.Labels[%q] = %q, want %q", key, got, want)
		}
	}

	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Fatalf("Spec.BackoffLimit = %v, want 0", derefInt32ForTest(job.Spec.BackoffLimit))
	}
	if job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished != 600 {
		t.Fatalf("Spec.TTLSecondsAfterFinished = %v, want 600", derefInt32ForTest(job.Spec.TTLSecondsAfterFinished))
	}
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != int64(spec.TimeoutSeconds) {
		t.Fatalf("Spec.ActiveDeadlineSeconds = %v, want %d", derefInt64ForTest(job.Spec.ActiveDeadlineSeconds), spec.TimeoutSeconds)
	}

	podSpec := job.Spec.Template.Spec
	if got := podSpec.NodeSelector["kubernetes.io/hostname"]; got != "happy" {
		t.Fatalf("NodeSelector[kubernetes.io/hostname] = %q, want %q", got, "happy")
	}
	var sawToleration bool
	for _, toleration := range podSpec.Tolerations {
		if toleration.Key == "gpu" && toleration.Operator == "Equal" &&
			toleration.Value == "gb10" && toleration.Effect == "NoSchedule" {
			sawToleration = true
			break
		}
	}
	if !sawToleration {
		t.Fatalf("Tolerations = %+v, want gpu=gb10:NoSchedule", podSpec.Tolerations)
	}

	sc := podSpec.SecurityContext
	if sc == nil {
		t.Fatalf("Pod SecurityContext = nil, want non-nil")
	}
	if sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
		t.Fatalf("Pod RunAsNonRoot = %v, want true", derefBoolForTest(sc.RunAsNonRoot))
	}
	for name, got := range map[string]*int64{
		"RunAsUser":  sc.RunAsUser,
		"RunAsGroup": sc.RunAsGroup,
		"FSGroup":    sc.FSGroup,
	} {
		if got == nil || *got != 10001 {
			t.Fatalf("Pod %s = %v, want 10001", name, derefInt64ForTest(got))
		}
	}

	if len(podSpec.Containers) != 1 {
		t.Fatalf("Containers len = %d, want 1", len(podSpec.Containers))
	}
	container := podSpec.Containers[0]
	if container.Name != DefaultK8sStageContainer {
		t.Fatalf("Container.Name = %q, want %q", container.Name, DefaultK8sStageContainer)
	}
	if got := container.Resources.Limits["nvidia.com/gpu"]; got != "1" {
		t.Fatalf("Limits[nvidia.com/gpu] = %q, want %q", got, "1")
	}
	if container.SecurityContext == nil {
		t.Fatalf("Container SecurityContext = nil, want non-nil")
	}
	if container.SecurityContext.AllowPrivilegeEscalation == nil ||
		*container.SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("Container AllowPrivilegeEscalation = %v, want false",
			derefBoolForTest(container.SecurityContext.AllowPrivilegeEscalation))
	}
	if len(container.EnvFrom) != 1 || container.EnvFrom[0].SecretRef == nil ||
		container.EnvFrom[0].SecretRef.Name != "youtube-factory-secrets" {
		t.Fatalf("Container EnvFrom = %+v, want secret ref %q", container.EnvFrom, "youtube-factory-secrets")
	}

	env := make(map[string]string, len(container.Env))
	for _, entry := range container.Env {
		env[entry.Name] = entry.Value
	}
	for _, forbidden := range []string{"S3_ACCESS_KEY", "S3_SECRET_KEY"} {
		if _, ok := env[forbidden]; ok {
			t.Fatalf("Container Env contains %q, want credentials only via EnvFrom", forbidden)
		}
	}
	for _, name := range []string{"STAGE_SPEC_S3_KEY", "STAGE_RESULT_S3_KEY", "S3_ENDPOINT", "S3_BUCKET"} {
		if _, ok := env[name]; !ok {
			t.Fatalf("Container Env missing %q, have %v", name, env)
		}
	}
	if env["STAGE_SPEC_S3_KEY"] != spec.SpecS3Key {
		t.Fatalf("STAGE_SPEC_S3_KEY = %q, want %q", env["STAGE_SPEC_S3_KEY"], spec.SpecS3Key)
	}
	if env["STAGE_RESULT_S3_KEY"] != spec.ResultS3Key {
		t.Fatalf("STAGE_RESULT_S3_KEY = %q, want %q", env["STAGE_RESULT_S3_KEY"], spec.ResultS3Key)
	}
	if env["HF_HOME"] != "/models" {
		t.Fatalf("HF_HOME = %q, want %q", env["HF_HOME"], "/models")
	}
	if env["HF_HUB_OFFLINE"] != "1" {
		t.Fatalf("HF_HUB_OFFLINE = %q, want %q", env["HF_HUB_OFFLINE"], "1")
	}

	mounts := make(map[string]K8sVolumeMount, len(container.VolumeMounts))
	for _, mount := range container.VolumeMounts {
		mounts[mount.MountPath] = mount
	}
	models, ok := mounts["/models"]
	if !ok {
		t.Fatalf("VolumeMounts = %+v, want /models", container.VolumeMounts)
	}
	if !models.ReadOnly {
		t.Fatalf("VolumeMount /models ReadOnly = false, want true")
	}
	shm, ok := mounts["/dev/shm"]
	if !ok {
		t.Fatalf("VolumeMounts = %+v, want /dev/shm", container.VolumeMounts)
	}
	if shm.ReadOnly {
		t.Fatalf("VolumeMount /dev/shm ReadOnly = true, want false")
	}

	volumes := make(map[string]K8sVolume, len(podSpec.Volumes))
	for _, volume := range podSpec.Volumes {
		volumes[volume.Name] = volume
	}
	var hostPathVolume, shmVolume *K8sVolume
	for i := range podSpec.Volumes {
		volume := podSpec.Volumes[i]
		if volume.HostPath != nil {
			hostPathVolume = &volume
		}
		if volume.EmptyDir != nil {
			shmVolume = &volume
		}
	}
	if hostPathVolume == nil || hostPathVolume.HostPath.Path != "/var/lib/ai-models" {
		t.Fatalf("Volumes = %+v, want hostPath /var/lib/ai-models", podSpec.Volumes)
	}
	if shmVolume == nil || shmVolume.EmptyDir.Medium != "Memory" {
		t.Fatalf("Volumes = %+v, want emptyDir medium Memory", podSpec.Volumes)
	}
	if shmVolume.EmptyDir.SizeLimit != "32Gi" {
		t.Fatalf("EmptyDir.SizeLimit = %q, want %q", shmVolume.EmptyDir.SizeLimit, "32Gi")
	}
	if len(volumes) < 2 {
		t.Fatalf("Volumes len = %d, want at least 2", len(volumes))
	}

	if got, want := client.deletedJobNames(), []string{jobName}; !equalStringsForTest(got, want) {
		t.Fatalf("deletedJobNames = %v, want %v", got, want)
	}
	if got, want := client.deletedPropagationPolicies(), []string{"Background"}; !equalStringsForTest(got, want) {
		t.Fatalf("deletedPropagationPolicies = %v, want %v", got, want)
	}
}

// derefInt32ForTest renders an optional int32 for failure messages.
//
// Pre-conditions: p may be nil.
// Post-conditions: returns "<nil>" for nil, otherwise the decimal value.
func derefInt32ForTest(p *int32) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.Itoa(int(*p))
}

// derefInt64ForTest renders an optional int64 for failure messages.
//
// Pre-conditions: p may be nil.
// Post-conditions: returns "<nil>" for nil, otherwise the decimal value.
func derefInt64ForTest(p *int64) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.FormatInt(*p, 10)
}

// derefBoolForTest renders an optional bool for failure messages.
//
// Pre-conditions: p may be nil.
// Post-conditions: returns "<nil>" for nil, otherwise "true" or "false".
func derefBoolForTest(p *bool) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.FormatBool(*p)
}

// equalStringsForTest reports whether two string slices are element-wise equal.
//
// Pre-conditions: neither slice is mutated.
// Post-conditions: nil and empty slices compare equal only to each other.
func equalStringsForTest(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestK8sJobRunnerRunStageExitCodesAndOOM asserts RunStage maps container exit
// codes onto the documented sentinel errors and StageResult flags, and always
// cascade-deletes the Job it created with a Background propagation policy.
//
// Pre-conditions: the fake client hooks script one terminal observation per
// case (terminated container state plus Job counters) and the result store is
// preloaded only where a manifest is expected.
// Post-conditions: every subtest sees the documented wrapped sentinel, the
// reported ExitCode/OOMKilled pair, and exactly one cascade-deleted Job.
func TestK8sJobRunnerRunStageExitCodesAndOOM(t *testing.T) {
	validSpec := StageSpec{
		RunID:          "run-exit",
		Stage:          StageImage,
		SceneNumber:    1,
		Image:          "ghcr.io/paulojauregui/youtube-factory-ml-image:v1",
		SpecS3Key:      "runs/r1/spec.json",
		ResultS3Key:    "runs/r1/result.json",
		ShmSizeGiB:     16,
		TimeoutSeconds: 30,
	}

	t.Run("nil_ctx", func(t *testing.T) {
		client := newTestK8sClient()
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")

		if _, err := runner.RunStage(nil, validSpec, nil); !errors.Is(err, ErrInvalidSpec) {
			t.Fatalf("RunStage(nil ctx) err = %v, want wrap of %v", err, ErrInvalidSpec)
		}
	})

	t.Run("invalid_spec", func(t *testing.T) {
		client := newTestK8sClient()
		runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")

		if _, err := runner.RunStage(context.Background(), StageSpec{}, nil); !errors.Is(err, ErrInvalidSpec) {
			t.Fatalf("RunStage(empty spec) err = %v, want wrap of %v", err, ErrInvalidSpec)
		}
	})

	tests := []struct {
		name          string
		terminated    *K8sContainerStateTerminated
		jobStatus     K8sJobStatus
		manifests     map[string]StageResultManifest
		wantErr       error
		wantExitCode  int
		wantOOMKilled bool
	}{
		{
			name:         "exit_2",
			terminated:   &K8sContainerStateTerminated{ExitCode: 2},
			jobStatus:    K8sJobStatus{Failed: 1},
			wantErr:      ErrStageNonRetryable,
			wantExitCode: 2,
		},
		{
			name:         "exit_65",
			terminated:   &K8sContainerStateTerminated{ExitCode: 65},
			jobStatus:    K8sJobStatus{Failed: 1},
			wantErr:      ErrStageNonRetryable,
			wantExitCode: 65,
		},
		{
			name:         "exit_69",
			terminated:   &K8sContainerStateTerminated{ExitCode: 69},
			jobStatus:    K8sJobStatus{Failed: 1},
			wantErr:      ErrStageRetryable,
			wantExitCode: 69,
		},
		{
			name:          "exit_75",
			terminated:    &K8sContainerStateTerminated{ExitCode: 75},
			jobStatus:     K8sJobStatus{Failed: 1},
			wantErr:       ErrStageOOM,
			wantExitCode:  75,
			wantOOMKilled: true,
		},
		{
			name:          "exit_137_oom_killed",
			terminated:    &K8sContainerStateTerminated{ExitCode: 137, Reason: K8sReasonOOMKilled},
			jobStatus:     K8sJobStatus{Failed: 1},
			wantErr:       ErrStageOOM,
			wantExitCode:  137,
			wantOOMKilled: true,
		},
		{
			name:         "exit_137_other",
			terminated:   &K8sContainerStateTerminated{ExitCode: 137, Reason: "Error"},
			jobStatus:    K8sJobStatus{Failed: 1},
			wantErr:      ErrStageFailed,
			wantExitCode: 137,
		},
		{
			name:         "exit_0_missing_manifest",
			terminated:   &K8sContainerStateTerminated{ExitCode: 0},
			jobStatus:    K8sJobStatus{Succeeded: 1},
			manifests:    map[string]StageResultManifest{},
			wantErr:      ErrStageResultMissing,
			wantExitCode: 0,
		},
		{
			name:          "exit_0_manifest_exit_75",
			terminated:    &K8sContainerStateTerminated{ExitCode: 0},
			jobStatus:     K8sJobStatus{Succeeded: 1},
			manifests:     map[string]StageResultManifest{validSpec.ResultS3Key: {ExitCode: 75}},
			wantErr:       ErrStageOOM,
			wantExitCode:  75,
			wantOOMKilled: true,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			client := newTestK8sClient()
			jobName := BuildWorkloadName(validSpec.Stage, validSpec.RunID, validSpec.SceneNumber)

			client.getJobFn = func(_ int, _, name string) (*K8sJob, error) {
				return &K8sJob{
					Metadata: K8sObjectMeta{Name: name, Namespace: DefaultK8sJobNamespace},
					Status:   tc.jobStatus,
				}, nil
			}
			client.listPodsFn = func(_ int, _, _ string) ([]K8sPod, error) {
				return []K8sPod{
					{
						Metadata: K8sObjectMeta{Name: jobName + "-abcde", Namespace: DefaultK8sJobNamespace},
						Status: K8sPodStatus{
							Phase: "Running",
							ContainerStatuses: []K8sContainerStatus{
								{Name: DefaultK8sStageContainer, State: K8sContainerState{Terminated: tc.terminated}},
							},
						},
					},
				}, nil
			}
			client.streamFn = func(_ context.Context, _, _, _ string, _ bool) (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader("")), nil
			}

			runner := newTestK8sRunner(t, client, newTestK8sResultStore(tc.manifests), "http://127.0.0.1:1")

			res, err := runner.RunStage(context.Background(), validSpec, nil)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RunStage err = %v, want wrap of %v", err, tc.wantErr)
			}
			if res.ExitCode != tc.wantExitCode {
				t.Fatalf("ExitCode = %d, want %d", res.ExitCode, tc.wantExitCode)
			}
			if res.OOMKilled != tc.wantOOMKilled {
				t.Fatalf("OOMKilled = %v, want %v", res.OOMKilled, tc.wantOOMKilled)
			}

			if got := client.deletedJobNames(); len(got) != 1 {
				t.Fatalf("deletedJobNames() = %v, want exactly one deletion", got)
			}
			if got := client.deletedPropagationPolicies(); !equalStringsForTest(got, []string{"Background"}) {
				t.Fatalf("deletedPropagationPolicies() = %v, want [Background]", got)
			}
		})
	}
}

// TestK8sJobRunnerRunStageCancellationDeletesJob asserts that cancelling the
// caller context while the stage logs are streaming aborts RunStage with
// context.Canceled and still cascade-deletes the Job on a detached context.
//
// Pre-conditions: the fake client streams from an io.Pipe that is never closed
// and keeps reporting an Active Job plus one Running pod, so RunStage blocks in
// log streaming until the caller context is cancelled.
// Post-conditions: RunStage returns a context.Canceled wrap, the Job is deleted
// exactly once with the Background propagation policy, and the delete context
// recorded by the fake is not cancelled, proving the detached teardown.
func TestK8sJobRunnerRunStageCancellationDeletesJob(t *testing.T) {
	spec := StageSpec{
		RunID:          "run-cancel",
		Stage:          StageVideo,
		SceneNumber:    1,
		Image:          "ghcr.io/paulojauregui/youtube-factory-ml-video:v1",
		SpecS3Key:      "runs/rc/spec.json",
		ResultS3Key:    "runs/rc/result.json",
		ShmSizeGiB:     16,
		TimeoutSeconds: 30,
	}
	jobName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)

	client := newTestK8sClient()
	client.listPodsFn = func(_ int, _, _ string) ([]K8sPod, error) {
		return []K8sPod{
			{
				Metadata: K8sObjectMeta{Name: "pod-cancel", Namespace: DefaultK8sJobNamespace},
				Status:   K8sPodStatus{Phase: "Running"},
			},
		}, nil
	}
	client.getJobFn = func(_ int, _, name string) (*K8sJob, error) {
		return &K8sJob{
			Metadata: K8sObjectMeta{Name: name, Namespace: DefaultK8sJobNamespace},
			Status:   K8sJobStatus{Active: 1},
		}, nil
	}

	pr, pw := io.Pipe()
	defer pw.Close()

	streamingStarted := make(chan struct{})
	var startOnce sync.Once
	client.streamFn = func(_ context.Context, _, _, _ string, _ bool) (io.ReadCloser, error) {
		startOnce.Do(func() { close(streamingStarted) })
		return pr, nil
	}

	runner := newTestK8sRunner(t, client, newTestK8sResultStore(nil), "http://127.0.0.1:1")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		select {
		case <-streamingStarted:
		case <-time.After(500 * time.Millisecond):
		}
		cancel()
	}()

	done := make(chan error, 1)
	go func() {
		_, err := runner.RunStage(ctx, spec, nil)
		done <- err
	}()

	var err error
	select {
	case err = <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("RunStage did not return within 2s of context cancellation")
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunStage err = %v, want wrap of %v", err, context.Canceled)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		client.mu.Lock()
		deletions := len(client.deleteCtxErrs)
		client.mu.Unlock()
		if deletions >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if got, want := client.deletedJobNames(), []string{jobName}; !equalStringsForTest(got, want) {
		t.Fatalf("deletedJobNames() = %v, want %v", got, want)
	}
	if got := client.deletedPropagationPolicies(); !equalStringsForTest(got, []string{"Background"}) {
		t.Fatalf("deletedPropagationPolicies() = %v, want [Background]", got)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.deleteCtxErrs) != 1 {
		t.Fatalf("deleteCtxErrs len = %d, want 1", len(client.deleteCtxErrs))
	}
	if client.deleteCtxErrs[0] != nil {
		t.Fatalf("delete ctx err = %v, want nil (detached context must not inherit cancellation)", client.deleteCtxErrs[0])
	}
}

// TestK8sJobRunnerHTTPClientWireProtocol pins HTTPK8sClient to the exact
// Kubernetes wire protocol expected by the GPU runner: paths, query
// parameters, JSON shapes, auth header and status-code mapping.
//
// Pre-conditions: none; the test owns its httptest server and client and both
// are closed before returning.
// Post-conditions: every request carried "Bearer test-k8s-token", each typed
// call round-tripped the documented fixture, and 404 mapped to ErrK8sNotFound
// for reads while staying idempotent for deletes.
func TestK8sJobRunnerHTTPClientWireProtocol(t *testing.T) {
	const (
		wireToken   = "test-k8s-token"
		wireNS      = "ai-infra"
		wireDeploy  = "vllm-qwen38"
		wireJobNS   = "youtube-factory"
		wireJobName = "yt-job-1"
		wirePodName = "pod-1"
		wirePodSel  = "app.kubernetes.io/name=vllm-qwen38"
		wireJobSel  = "app=youtube-factory-ml"
	)

	var (
		wireMu        sync.Mutex
		gotScalePut   *K8sScale
		gotCreatedJob *K8sJob
		wireRequests  []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, want := r.Header.Get("Authorization"), "Bearer "+wireToken; got != want {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"kind":"Status","message":"unauthorized"}`))
			return
		}
		writeJSON := func(status int, v any) {
			raw, err := json.Marshal(v)
			if err != nil {
				t.Errorf("marshal wire fixture: %v", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(raw)
		}
		writeStatus := func(status int, message string) {
			writeJSON(status, map[string]string{"kind": "Status", "reason": "BadRequest", "message": message})
		}
		q := r.URL.Query()
		path := r.URL.Path

		wireMu.Lock()
		wireRequests = append(wireRequests, r.Method+" "+path)
		wireMu.Unlock()

		switch {
		case r.Method == http.MethodGet && path == "/apis/apps/v1/namespaces/ai-infra/deployments/vllm-qwen38/scale":
			writeJSON(http.StatusOK, K8sScale{APIVersion: "autoscaling/v1", Kind: "Scale",
				Metadata: K8sObjectMeta{Name: wireDeploy, Namespace: wireNS},
				Spec:     K8sScaleSpec{Replicas: 1}, Status: K8sScaleStatus{Replicas: 1}})
		case r.Method == http.MethodPut && path == "/apis/apps/v1/namespaces/ai-infra/deployments/vllm-qwen38/scale":
			var scale K8sScale
			if err := json.NewDecoder(r.Body).Decode(&scale); err != nil {
				writeStatus(http.StatusBadRequest, "bad scale body")
				return
			}
			wireMu.Lock()
			gotScalePut = &scale
			wireMu.Unlock()
			writeJSON(http.StatusOK, scale)
		case r.Method == http.MethodGet && path == "/api/v1/namespaces/ai-infra/pods":
			if q.Get("labelSelector") != wirePodSel {
				writeStatus(http.StatusBadRequest, "bad labelSelector")
				return
			}
			writeJSON(http.StatusOK, K8sPodList{Items: []K8sPod{{
				Metadata: K8sObjectMeta{Name: wirePodName, Namespace: wireNS},
				Status:   K8sPodStatus{Phase: "Running"},
			}}})
		case r.Method == http.MethodGet && path == "/api/v1/namespaces/youtube-factory/pods/pod-1/log":
			if q.Get("container") != "stage" || q.Get("follow") != "true" {
				writeStatus(http.StatusBadRequest, "bad log params")
				return
			}
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("line1\nline2\n"))
		case r.Method == http.MethodPost && path == "/apis/batch/v1/namespaces/youtube-factory/jobs":
			var job K8sJob
			if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
				writeStatus(http.StatusBadRequest, "bad job body")
				return
			}
			wireMu.Lock()
			gotCreatedJob = &job
			wireMu.Unlock()
			writeJSON(http.StatusCreated, job)
		case r.Method == http.MethodGet && path == "/apis/batch/v1/namespaces/youtube-factory/jobs/yt-job-1":
			writeJSON(http.StatusOK, newWireK8sJobFixture())
		case r.Method == http.MethodGet && path == "/apis/batch/v1/namespaces/youtube-factory/jobs/missing-job":
			writeJSON(http.StatusNotFound, map[string]string{"kind": "Status", "reason": "NotFound", "message": "not found"})
		case r.Method == http.MethodGet && path == "/apis/batch/v1/namespaces/youtube-factory/jobs":
			if q.Get("labelSelector") != wireJobSel {
				writeStatus(http.StatusBadRequest, "bad labelSelector")
				return
			}
			writeJSON(http.StatusOK, K8sJobList{Items: []K8sJob{*newWireK8sJobFixture()}})
		case r.Method == http.MethodDelete && strings.HasPrefix(path, "/apis/batch/v1/namespaces/youtube-factory/jobs/"):
			if q.Get("propagationPolicy") != "Background" {
				writeStatus(http.StatusBadRequest, "bad propagationPolicy")
				return
			}
			if path == "/apis/batch/v1/namespaces/youtube-factory/jobs/missing-job" {
				writeJSON(http.StatusNotFound, map[string]string{"kind": "Status", "reason": "NotFound", "message": "not found"})
				return
			}
			writeJSON(http.StatusOK, newWireK8sJobFixture())
		default:
			writeStatus(http.StatusNotImplemented, "unexpected request")
		}
	}))
	defer srv.Close()

	client, err := NewHTTPK8sClient(srv.URL, wireToken, srv.Client())
	if err != nil {
		t.Fatalf("NewHTTPK8sClient: %v", err)
	}
	ctx := context.Background()

	if got, scaleErr := client.GetDeploymentScale(ctx, wireNS, wireDeploy); scaleErr != nil || got != 1 {
		t.Fatalf("GetDeploymentScale = (%d, %v), want (1, nil)", got, scaleErr)
	}
	if putErr := client.UpdateDeploymentScale(ctx, wireNS, wireDeploy, 0); putErr != nil {
		t.Fatalf("UpdateDeploymentScale: %v", putErr)
	}
	wireMu.Lock()
	scalePut := gotScalePut
	wireMu.Unlock()
	if scalePut == nil {
		t.Fatalf("PUT scale body was not decoded")
	}
	if scalePut.Spec.Replicas != 0 {
		t.Fatalf("PUT scale Spec.Replicas = %d, want 0", scalePut.Spec.Replicas)
	}
	if scalePut.Metadata.Name != wireDeploy || scalePut.Metadata.Namespace != wireNS {
		t.Fatalf("PUT scale metadata = %+v, want name %q namespace %q", scalePut.Metadata, wireDeploy, wireNS)
	}

	pods, podErr := client.ListPods(ctx, wireNS, wirePodSel)
	if podErr != nil {
		t.Fatalf("ListPods: %v", podErr)
	}
	if len(pods) != 1 || pods[0].Metadata.Name != wirePodName {
		t.Fatalf("ListPods = %+v, want one pod named %q", pods, wirePodName)
	}

	stream, streamErr := client.StreamPodLogs(ctx, wireJobNS, wirePodName, "stage", true)
	if streamErr != nil {
		t.Fatalf("StreamPodLogs: %v", streamErr)
	}
	logged, readErr := io.ReadAll(stream)
	closeErr := stream.Close()
	if readErr != nil {
		t.Fatalf("read log stream: %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("close log stream: %v", closeErr)
	}
	if got, want := string(logged), "line1\nline2\n"; got != want {
		t.Fatalf("log stream = %q, want %q", got, want)
	}

	created, createErr := client.CreateJob(ctx, wireJobNS, newWireK8sJobFixture())
	if createErr != nil {
		t.Fatalf("CreateJob: %v", createErr)
	}
	if created == nil || created.Metadata.Name != wireJobName {
		t.Fatalf("CreateJob = %+v, want job named %q", created, wireJobName)
	}
	wireMu.Lock()
	posted := gotCreatedJob
	wireMu.Unlock()
	if posted == nil || posted.Metadata.Name != wireJobName || posted.Spec.Template.Spec.RestartPolicy != "Never" {
		t.Fatalf("POST job body = %+v, want job named %q with restartPolicy Never", posted, wireJobName)
	}

	gotJob, getErr := client.GetJob(ctx, wireJobNS, wireJobName)
	if getErr != nil {
		t.Fatalf("GetJob: %v", getErr)
	}
	if gotJob.Metadata.Name != wireJobName || gotJob.Status.Succeeded != 1 {
		t.Fatalf("GetJob = %+v, want %q with 1 succeeded", gotJob, wireJobName)
	}
	if _, missingErr := client.GetJob(ctx, wireJobNS, "missing-job"); !errors.Is(missingErr, ErrK8sNotFound) {
		t.Fatalf("GetJob missing err = %v, want wrap of %v", missingErr, ErrK8sNotFound)
	}

	jobs, listErr := client.ListJobs(ctx, wireJobNS, wireJobSel)
	if listErr != nil {
		t.Fatalf("ListJobs: %v", listErr)
	}
	if len(jobs) != 1 || jobs[0].Metadata.Name != wireJobName {
		t.Fatalf("ListJobs = %+v, want one job named %q", jobs, wireJobName)
	}

	if delErr := client.DeleteJob(ctx, wireJobNS, wireJobName, "Background"); delErr != nil {
		t.Fatalf("DeleteJob: %v", delErr)
	}
	if missingDelErr := client.DeleteJob(ctx, wireJobNS, "missing-job", "Background"); missingDelErr != nil {
		t.Fatalf("DeleteJob missing = %v, want nil (idempotent)", missingDelErr)
	}

	wireMu.Lock()
	defer wireMu.Unlock()
	if len(wireRequests) < 9 {
		t.Fatalf("server saw %d requests (%v), want at least 9", len(wireRequests), wireRequests)
	}
}

// newWireK8sJobFixture returns the batch/v1 Job document used by the wire test.
//
// Pre-conditions: callers must not mutate the returned value across goroutines.
// Post-conditions: the Job is named yt-job-1 and carries a single stage container.
func newWireK8sJobFixture() *K8sJob {
	return &K8sJob{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Metadata:   K8sObjectMeta{Name: "yt-job-1", Namespace: "youtube-factory", Labels: map[string]string{"app": "youtube-factory-ml"}},
		Spec: K8sJobSpec{
			Template: K8sPodTemplateSpec{
				Metadata: K8sObjectMeta{Labels: map[string]string{"app": "youtube-factory-ml"}},
				Spec: K8sPodSpec{
					RestartPolicy: "Never",
					Containers:    []K8sContainer{{Name: "stage", Image: "registry.local/youtube-factory/gpu-stage:test"}},
				},
			},
		},
		Status: K8sJobStatus{Succeeded: 1},
	}
}

// Contract: TestK8sJobRunnerConcurrencyRace drives the lifecycle lock and the
// stage polling loops from four goroutines at once under the race detector.
// Pre-conditions: the fake client returns no pods for the vLLM selector so
// PauseLLM never blocks, an already succeeded stage pod for every job-name
// selector, and the result store serves the manifest at runs/race/result.json.
// Post-conditions: both pause/restore/reconcile loops and both RunStage calls
// report nil errors and every stage emits at least one heartbeat.
func TestK8sJobRunnerConcurrencyRace(t *testing.T) {
	srv := newTestK8sVLLMServer(t, http.StatusOK)
	client := newTestK8sClient()
	client.setScale(DefaultK8sVLLMNamespace, DefaultK8sVLLMDeployment, 1)

	client.listPodsFn = func(_ int, _, selector string) ([]K8sPod, error) {
		if selector == DefaultK8sVLLMPodSelector {
			return nil, nil
		}
		if strings.HasPrefix(selector, "job-name=") {
			return []K8sPod{{
				Metadata: K8sObjectMeta{Name: "pod-race", Namespace: DefaultK8sJobNamespace},
				Status: K8sPodStatus{Phase: "Succeeded", ContainerStatuses: []K8sContainerStatus{{
					Name:  DefaultK8sStageContainer,
					State: K8sContainerState{Terminated: &K8sContainerStateTerminated{ExitCode: 0}},
				}}},
			}}, nil
		}
		return nil, nil
	}
	client.getJobFn = func(_ int, namespace, name string) (*K8sJob, error) {
		return &K8sJob{Metadata: K8sObjectMeta{Name: name, Namespace: namespace}, Status: K8sJobStatus{Succeeded: 1}}, nil
	}
	client.streamFn = func(_ context.Context, _, _, _ string, _ bool) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(
			"{\"type\":\"progress\",\"stage\":\"tts\",\"step\":1,\"total_steps\":1,\"message\":\"ok\"}\n")), nil
	}

	store := newTestK8sResultStore(map[string]StageResultManifest{
		"runs/race/result.json": {ExitCode: 0, ModelUsed: "Orpheus-3B"},
	})
	runner := newTestK8sRunner(t, client, store, srv.URL)

	var (
		hbMu    sync.Mutex
		hbTotal int
		hbFunc  = func(_ string) {
			hbMu.Lock()
			defer hbMu.Unlock()
			hbTotal++
		}
		wg    sync.WaitGroup
		errCh = make(chan error, 6)
		ctx   = context.Background()
	)

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mode, pauseErr := runner.PauseLLM(ctx)
			if pauseErr != nil {
				errCh <- fmt.Errorf("PauseLLM: %w", pauseErr)
				return
			}
			if restoreErr := runner.RestoreLLM(ctx, mode); restoreErr != nil {
				errCh <- fmt.Errorf("RestoreLLM: %w", restoreErr)
			}
			if reconcErr := runner.ReconcileOrphans(ctx); reconcErr != nil {
				errCh <- fmt.Errorf("ReconcileOrphans: %w", reconcErr)
			}
		}()
	}

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			spec := StageSpec{
				RunID:          fmt.Sprintf("race-%d", i),
				Stage:          StageTTS,
				SceneNumber:    i + 1,
				Image:          "ghcr.io/paulojauregui/youtube-factory-ml-tts:v1",
				SpecS3Key:      fmt.Sprintf("runs/race-%d/spec.json", i),
				ResultS3Key:    "runs/race/result.json",
				ShmSizeGiB:     16,
				TimeoutSeconds: 10,
			}
			if _, runErr := runner.RunStage(ctx, spec, hbFunc); runErr != nil {
				errCh <- fmt.Errorf("RunStage race-%d: %w", i, runErr)
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for runErr := range errCh {
		t.Errorf("concurrent gpuexec call: %v", runErr)
	}

	hbMu.Lock()
	defer hbMu.Unlock()
	if hbTotal == 0 {
		t.Error("heartbeats = 0, want at least one heartbeat per RunStage")
	}
}

// TestK8sJobRunnerLLMPauseModeNone verifies that LLM_PAUSE_MODE=none turns
// PauseLLM and RestoreLLM into no-ops returning PauseModeNone and skips
// deployment scale checks during ReconcileOrphans.
func TestK8sJobRunnerLLMPauseModeNone(t *testing.T) {
	t.Parallel()

	client := newTestK8sClient()
	client.getScaleErr = errors.New("unexpected GetDeploymentScale call in LLM_PAUSE_MODE=none")
	client.updateScaleErr = errors.New("unexpected UpdateDeploymentScale call in LLM_PAUSE_MODE=none")

	cfg := K8sJobRunnerConfig{
		VLLMBaseURL:     "http://127.0.0.1:8000",
		LLMPauseMode:    config.LLMPauseModeNone,
		AIModelsHostDir: t.TempDir(),
		S3Endpoint:      "http://127.0.0.1:8333",
		S3Bucket:        "youtube-factory",
		Client:          client,
		ResultStore:     newTestK8sResultStore(nil),
	}
	runner, err := NewK8sJobRunner(cfg)
	if err != nil {
		t.Fatalf("NewK8sJobRunner(none): %v", err)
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
	if err := runner.ReconcileOrphans(context.Background()); err != nil {
		t.Fatalf("ReconcileOrphans(none) err = %v, want nil", err)
	}

	badCfg := cfg
	badCfg.LLMPauseMode = "invalid"
	if _, err := NewK8sJobRunner(badCfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewK8sJobRunner(invalid) err = %v, want ErrInvalidConfig", err)
	}
}
