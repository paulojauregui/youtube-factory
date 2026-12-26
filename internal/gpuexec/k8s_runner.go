package gpuexec

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// Contract: constants define the default Kubernetes placement, resource and
// lifecycle values used to build GPU Job manifests. All values are immutable
// configuration defaults with no runtime side effects.
// Pre-conditions: none; constants are compile-time values.
// Post-conditions: callers receive immutable defaults and must not mutate them.
const (
	DefaultK8sJobNamespace              = "youtube-factory"
	DefaultK8sVLLMNamespace             = "ai-infra"
	DefaultK8sVLLMDeployment            = "vllm-qwen38"
	DefaultK8sVLLMPodSelector           = "app.kubernetes.io/name=vllm-qwen38"
	DefaultK8sVLLMBaseURL               = "http://vllm-dgx.ai-infra.svc.cluster.local:8000"
	DefaultK8sNodeHostname              = "happy"
	DefaultK8sNodeSelectorKey           = "kubernetes.io/hostname"
	DefaultK8sGPUTaintKey               = "gpu"
	DefaultK8sGPUTaintValue             = "gb10"
	DefaultK8sGPUTaintEffect            = "NoSchedule"
	DefaultK8sGPUResourceName           = "nvidia.com/gpu"
	DefaultK8sGPUResourceQuantity       = "1"
	DefaultK8sContainerUID        int64 = 10001
	DefaultK8sContainerGID        int64 = 10001
	DefaultK8sTTLSeconds          int32 = 600
	DefaultK8sBackoffLimit        int32 = 0
	DefaultK8sS3SecretName              = "youtube-factory-secrets"
	DefaultK8sStageContainer            = "stage"
	DefaultK8sShmMountPath              = "/dev/shm"
	DefaultK8sScaleDownTimeout          = 90 * time.Second
	DefaultK8sRestoreTimeout            = 150 * time.Second
	DefaultK8sPodStartTimeout           = 120 * time.Second
	DefaultK8sPropagationPolicy         = "Background"
	K8sReasonOOMKilled                  = "OOMKilled"
)

// Contract: sentinel errors report Kubernetes-level failures that callers can
// detect with errors.Is. They carry no state and must never be mutated.
// Pre-conditions: callers compare with errors.Is and never mutate the value.
// Post-conditions: sentinel identity is stable for the lifetime of the process.
var (
	ErrK8sNotFound = errors.New("gpuexec: kubernetes resource not found")
)

// K8sObjectMeta is the Kubernetes ObjectMeta wire subset used by gpuexec.
// Pre-conditions: fields are optional except where a parent type requires it.
// Post-conditions: serialized JSON contains only non-zero, non-nil fields.
type K8sObjectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	DeletionTimestamp *time.Time        `json:"deletionTimestamp,omitempty"`
}

// K8sScaleSpec is the spec payload of the Scale subresource.
// Pre-conditions: Replicas must be greater than or equal to zero.
// Post-conditions: Replicas is the desired replica count sent to the API.
type K8sScaleSpec struct {
	Replicas int32 `json:"replicas"`
}

// K8sScaleStatus is the status payload of the Scale subresource.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: Replicas reflects the currently observed replica count.
type K8sScaleStatus struct {
	Replicas int32 `json:"replicas"`
}

// K8sScale is the Scale subresource document for a Deployment.
// Pre-conditions: Metadata.Name and Metadata.Namespace identify the target.
// Post-conditions: Spec.Replicas is the requested count, Status the observed.
type K8sScale struct {
	APIVersion string         `json:"apiVersion,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Metadata   K8sObjectMeta  `json:"metadata,omitempty"`
	Spec       K8sScaleSpec   `json:"spec"`
	Status     K8sScaleStatus `json:"status,omitempty"`
}

// K8sToleration allows a pod to schedule onto nodes carrying a taint.
// Pre-conditions: Key and Effect should match the node taint being tolerated.
// Post-conditions: serialized toleration entry matches the Kubernetes schema.
type K8sToleration struct {
	Key      string `json:"key,omitempty"`
	Operator string `json:"operator,omitempty"`
	Value    string `json:"value,omitempty"`
	Effect   string `json:"effect,omitempty"`
}

// K8sPodSecurityContext is the pod-level security settings wire subset.
// Pre-conditions: pointer fields are nil when intentionally unspecified.
// Post-conditions: only explicitly set fields are emitted in the manifest.
type K8sPodSecurityContext struct {
	RunAsNonRoot *bool  `json:"runAsNonRoot,omitempty"`
	RunAsUser    *int64 `json:"runAsUser,omitempty"`
	RunAsGroup   *int64 `json:"runAsGroup,omitempty"`
	FSGroup      *int64 `json:"fsGroup,omitempty"`
}

// K8sSecurityContext is the container-level security settings wire subset.
// Pre-conditions: pointer fields are nil when intentionally unspecified.
// Post-conditions: only explicitly set fields are emitted in the manifest.
type K8sSecurityContext struct {
	RunAsNonRoot             *bool  `json:"runAsNonRoot,omitempty"`
	RunAsUser                *int64 `json:"runAsUser,omitempty"`
	RunAsGroup               *int64 `json:"runAsGroup,omitempty"`
	AllowPrivilegeEscalation *bool  `json:"allowPrivilegeEscalation,omitempty"`
}

// K8sResourceRequirements holds container limit and request quantities.
// Pre-conditions: map keys are valid Kubernetes resource names.
// Post-conditions: values are canonical quantity strings such as "1".
type K8sResourceRequirements struct {
	Limits   map[string]string `json:"limits,omitempty"`
	Requests map[string]string `json:"requests,omitempty"`
}

// K8sEnvVar is a single literal container environment variable.
// Pre-conditions: Name must be non-empty and a valid environment identifier.
// Post-conditions: Name is always serialized, Value only when non-empty.
type K8sEnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
}

// K8sSecretEnvSource references a Secret whose keys become env vars.
// Pre-conditions: Name must be non-empty and name an existing Secret.
// Post-conditions: serialized reference targets the named Secret.
type K8sSecretEnvSource struct {
	Name string `json:"name"`
}

// K8sEnvFromSource is a container envFrom entry backed by a Secret.
// Pre-conditions: SecretRef should be non-nil for gpuexec usage.
// Post-conditions: omitted entirely when SecretRef is nil.
type K8sEnvFromSource struct {
	SecretRef *K8sSecretEnvSource `json:"secretRef,omitempty"`
}

// K8sVolumeMount attaches a named volume to a container path.
// Pre-conditions: Name must match a volume declared on the pod spec.
// Post-conditions: MountPath and Name are present in the serialized output.
type K8sVolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

// K8sHostPathVolumeSource mounts a node filesystem path into a pod.
// Pre-conditions: Path must be non-empty; Type should be a valid hostPath type.
// Post-conditions: Path is always serialized, Type only when non-empty.
type K8sHostPathVolumeSource struct {
	Path string `json:"path"`
	Type string `json:"type,omitempty"`
}

// K8sEmptyDirVolumeSource is an ephemeral pod-scoped volume source.
// Pre-conditions: Medium should be "" or "Memory"; SizeLimit a quantity string.
// Post-conditions: only non-empty fields are emitted in the manifest.
type K8sEmptyDirVolumeSource struct {
	Medium    string `json:"medium,omitempty"`
	SizeLimit string `json:"sizeLimit,omitempty"`
}

// K8sVolume is a pod volume backed by exactly one source.
// Pre-conditions: Name is required and exactly one source field is non-nil.
// Post-conditions: the non-nil source is the one serialized.
type K8sVolume struct {
	Name     string                   `json:"name"`
	HostPath *K8sHostPathVolumeSource `json:"hostPath,omitempty"`
	EmptyDir *K8sEmptyDirVolumeSource `json:"emptyDir,omitempty"`
}

// K8sContainer is the container subset used to build gpuexec pod specs.
// Pre-conditions: Name and Image must be non-empty.
// Post-conditions: optional collections are omitted when empty.
type K8sContainer struct {
	Name            string                  `json:"name"`
	Image           string                  `json:"image"`
	Env             []K8sEnvVar             `json:"env,omitempty"`
	EnvFrom         []K8sEnvFromSource      `json:"envFrom,omitempty"`
	Resources       K8sResourceRequirements `json:"resources,omitempty"`
	SecurityContext *K8sSecurityContext     `json:"securityContext,omitempty"`
	VolumeMounts    []K8sVolumeMount        `json:"volumeMounts,omitempty"`
}

// K8sPodSpec is the pod specification wire subset for gpuexec jobs.
// Pre-conditions: Containers must contain at least one entry.
// Post-conditions: Containers is always serialized; other fields are optional.
type K8sPodSpec struct {
	RestartPolicy   string                 `json:"restartPolicy,omitempty"`
	NodeSelector    map[string]string      `json:"nodeSelector,omitempty"`
	Tolerations     []K8sToleration        `json:"tolerations,omitempty"`
	SecurityContext *K8sPodSecurityContext `json:"securityContext,omitempty"`
	Containers      []K8sContainer         `json:"containers"`
	Volumes         []K8sVolume            `json:"volumes,omitempty"`
}

// K8sPodTemplateSpec is the pod template embedded in a Job spec.
// Pre-conditions: Spec.Containers must be non-empty for a valid Job.
// Post-conditions: Metadata carries the labels used by pod selectors.
type K8sPodTemplateSpec struct {
	Metadata K8sObjectMeta `json:"metadata,omitempty"`
	Spec     K8sPodSpec    `json:"spec"`
}

// K8sJobSpec is the Job specification wire subset for gpuexec.
// Pre-conditions: pointer fields are nil when the API default is desired.
// Post-conditions: Template is always serialized; limits only when set.
type K8sJobSpec struct {
	BackoffLimit            *int32             `json:"backoffLimit,omitempty"`
	TTLSecondsAfterFinished *int32             `json:"ttlSecondsAfterFinished,omitempty"`
	ActiveDeadlineSeconds   *int64             `json:"activeDeadlineSeconds,omitempty"`
	Template                K8sPodTemplateSpec `json:"template"`
}

// K8sJobCondition reports a Job-level transition state.
// Pre-conditions: Type and Status are API-provided strings.
// Post-conditions: Reason and Message are omitted when empty.
type K8sJobCondition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// K8sJobStatus is the observed status of a Job as reported by the API.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: counters and conditions reflect the current Job state.
type K8sJobStatus struct {
	Active     int32             `json:"active,omitempty"`
	Succeeded  int32             `json:"succeeded,omitempty"`
	Failed     int32             `json:"failed,omitempty"`
	Conditions []K8sJobCondition `json:"conditions,omitempty"`
}

// K8sJob is the batch/v1 Job document used to submit gpuexec stages.
// Pre-conditions: Metadata.Name and Spec.Template must be populated.
// Post-conditions: Status is read-only and ignored when creating a Job.
type K8sJob struct {
	APIVersion string        `json:"apiVersion,omitempty"`
	Kind       string        `json:"kind,omitempty"`
	Metadata   K8sObjectMeta `json:"metadata"`
	Spec       K8sJobSpec    `json:"spec"`
	Status     K8sJobStatus  `json:"status,omitempty"`
}

// K8sJobList is the list response for Job queries.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: Items contains zero or more Jobs from the namespace.
type K8sJobList struct {
	Items []K8sJob `json:"items"`
}

// K8sContainerStateRunning marks a container as currently running.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: StartedAt is nil when the API omitted the timestamp.
type K8sContainerStateRunning struct {
	StartedAt *time.Time `json:"startedAt,omitempty"`
}

// K8sContainerStateWaiting marks a container as not yet running.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: Reason carries values such as K8sReasonOOMKilled.
type K8sContainerStateWaiting struct {
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// K8sContainerStateTerminated marks a container as exited.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: ExitCode is the process exit status, 0 means success.
type K8sContainerStateTerminated struct {
	ExitCode int32  `json:"exitCode"`
	Reason   string `json:"reason,omitempty"`
	Message  string `json:"message,omitempty"`
}

// K8sContainerState holds exactly one non-nil terminal or active state.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: at most one of Running, Waiting, Terminated is non-nil.
type K8sContainerState struct {
	Running    *K8sContainerStateRunning    `json:"running,omitempty"`
	Waiting    *K8sContainerStateWaiting    `json:"waiting,omitempty"`
	Terminated *K8sContainerStateTerminated `json:"terminated,omitempty"`
}

// K8sContainerStatus is the per-container observed status of a pod.
// Pre-conditions: Name and State are provided by the API server.
// Post-conditions: State identifies the container's current lifecycle phase.
type K8sContainerStatus struct {
	Name  string            `json:"name"`
	State K8sContainerState `json:"state"`
}

// K8sPodStatus is the observed status of a pod as reported by the API.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: ContainerStatuses is empty before containers are created.
type K8sPodStatus struct {
	Phase             string               `json:"phase,omitempty"`
	Reason            string               `json:"reason,omitempty"`
	Message           string               `json:"message,omitempty"`
	ContainerStatuses []K8sContainerStatus `json:"containerStatuses,omitempty"`
}

// K8sPod is the pod document subset used for status and log discovery.
// Pre-conditions: Metadata identifies the pod within its namespace.
// Post-conditions: Status is read-only; Spec is optional on reads.
type K8sPod struct {
	Metadata K8sObjectMeta `json:"metadata"`
	Spec     K8sPodSpec    `json:"spec,omitempty"`
	Status   K8sPodStatus  `json:"status,omitempty"`
}

// K8sPodList is the list response for pod queries.
// Pre-conditions: populated only by the API server on read.
// Post-conditions: Items contains zero or more pods matching the selector.
type K8sPodList struct {
	Items []K8sPod `json:"items"`
}

// K8sClient abstracts the Kubernetes API calls required by the GPU runner.
// Pre-conditions: ctx governs cancellation; namespace and name must be set.
// Post-conditions: implementations return ErrK8sNotFound for missing resources.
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

// defaultK8sHTTPTimeout bounds non-streaming Kubernetes API round trips.
// Pre-conditions: none; it is a compile-time duration.
// Post-conditions: clients built by this package apply it via http.Client.Timeout.
const (
	defaultK8sHTTPTimeout = 30 * time.Second
	inClusterTokenPath    = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath       = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

// HTTPK8sClient talks to the Kubernetes API server over plain HTTP/JSON.
// Pre-conditions: built by NewHTTPK8sClient or NewInClusterK8sClient.
// Post-conditions: all requests target baseURL and are safe for concurrent use.
type HTTPK8sClient struct {
	baseURL     string
	bearerToken string
	httpClient  *http.Client
}

var _ K8sClient = (*HTTPK8sClient)(nil)

// NewHTTPK8sClient builds an API-server client for apiServerURL.
// Pre-conditions: apiServerURL is an http/https URL; bearerToken holds no CR, LF or NUL.
// Post-conditions: httpClient defaults to a timed client when nil; token is never echoed.
func NewHTTPK8sClient(apiServerURL, bearerToken string, httpClient *http.Client) (*HTTPK8sClient, error) {
	normalized, err := parseHTTPURL(apiServerURL, "k8s_api_server_url")
	if err != nil {
		return nil, err
	}
	if hasUnsafeByte(bearerToken) {
		return nil, fmt.Errorf("%w: bearer token contains CR, LF or NUL", ErrInvalidConfig)
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultK8sHTTPTimeout}
	}
	return &HTTPK8sClient{
		baseURL:     strings.TrimRight(normalized, "/"),
		bearerToken: bearerToken,
		httpClient:  httpClient,
	}, nil
}

// NewInClusterK8sClient builds a client from in-cluster service account data.
// Pre-conditions: KUBERNETES_SERVICE_HOST/PORT are set and the token and CA files exist.
// Post-conditions: returns an HTTPS client pinned to the cluster CA and TLS 1.2 minimum.
func NewInClusterK8sClient() (*HTTPK8sClient, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" {
		return nil, fmt.Errorf("%w: KUBERNETES_SERVICE_HOST is required", ErrInvalidConfig)
	}
	if port == "" {
		return nil, fmt.Errorf("%w: KUBERNETES_SERVICE_PORT is required", ErrInvalidConfig)
	}
	tokenBytes, err := os.ReadFile(inClusterTokenPath)
	if err != nil {
		return nil, fmt.Errorf("gpuexec: read service account token: %w", err)
	}
	caBytes, err := os.ReadFile(inClusterCAPath)
	if err != nil {
		return nil, fmt.Errorf("gpuexec: read service account CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("%w: service account CA bundle holds no PEM certificate", ErrInvalidConfig)
	}
	client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		},
		Timeout: defaultK8sHTTPTimeout,
	}
	return NewHTTPK8sClient("https://"+net.JoinHostPort(host, port), strings.TrimSpace(string(tokenBytes)), client)
}

// GetDeploymentScale reads the replica count of a Deployment scale subresource.
// Pre-conditions: ctx is non-nil; namespace and name are non-empty and CR/LF/NUL free.
// Post-conditions: returns Spec.Replicas, or ErrK8sNotFound when the Deployment is absent.
func (c *HTTPK8sClient) GetDeploymentScale(ctx context.Context, namespace, name string) (int32, error) {
	if err := validateK8sTarget(ctx, namespace, name); err != nil {
		return 0, err
	}
	var scale K8sScale
	path := k8sURLPath(fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s/scale",
		url.PathEscape(namespace), url.PathEscape(name)), nil)
	if err := c.doK8sJSON(ctx, http.MethodGet, path, nil, &scale, false); err != nil {
		return 0, err
	}
	return scale.Spec.Replicas, nil
}

// UpdateDeploymentScale writes the replica count of a Deployment scale subresource.
// Pre-conditions: ctx is non-nil; namespace and name are non-empty and CR/LF/NUL free.
// Post-conditions: the API stores replicas, or ErrK8sNotFound is returned for a missing Deployment.
func (c *HTTPK8sClient) UpdateDeploymentScale(ctx context.Context, namespace, name string, replicas int32) error {
	if err := validateK8sTarget(ctx, namespace, name); err != nil {
		return err
	}
	body := K8sScale{
		APIVersion: "autoscaling/v1",
		Kind:       "Scale",
		Metadata:   K8sObjectMeta{Name: name, Namespace: namespace},
		Spec:       K8sScaleSpec{Replicas: replicas},
	}
	path := k8sURLPath(fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s/scale",
		url.PathEscape(namespace), url.PathEscape(name)), nil)
	return c.doK8sJSON(ctx, http.MethodPut, path, body, nil, false)
}

// ListPods lists the pods in a namespace, optionally filtered by label selector.
// Pre-conditions: ctx is non-nil and namespace is non-empty and CR/LF/NUL free.
// Post-conditions: returns the API item list; an empty list is not an error.
func (c *HTTPK8sClient) ListPods(ctx context.Context, namespace, labelSelector string) ([]K8sPod, error) {
	if err := validateK8sTarget(ctx, namespace, ""); err != nil {
		return nil, err
	}
	query := url.Values{}
	if labelSelector != "" {
		query.Set("labelSelector", labelSelector)
	}
	var list K8sPodList
	path := k8sURLPath(fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(namespace)), query)
	if err := c.doK8sJSON(ctx, http.MethodGet, path, nil, &list, false); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// StreamPodLogs opens the log stream of one container in a pod.
// Pre-conditions: ctx is non-nil; namespace and podName are non-empty and CR/LF/NUL free.
// Post-conditions: caller must Close the returned body; it is bounded by ctx, not by a timeout.
func (c *HTTPK8sClient) StreamPodLogs(ctx context.Context, namespace, podName, containerName string, follow bool) (io.ReadCloser, error) {
	if err := validateK8sTarget(ctx, namespace, podName); err != nil {
		return nil, err
	}
	if containerName != "" && hasUnsafeByte(containerName) {
		return nil, fmt.Errorf("%w: container name contains CR, LF or NUL", ErrInvalidConfig)
	}
	query := url.Values{}
	if containerName != "" {
		query.Set("container", containerName)
	}
	followParam := "false"
	if follow {
		followParam = "true"
	}
	query.Set("follow", followParam)
	path := k8sURLPath(fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/log",
		url.PathEscape(namespace), url.PathEscape(podName)), query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, fmt.Errorf("gpuexec: build log request: %w", err)
	}
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	req.Header.Set("Accept", "application/json, text/plain, */*")
	// Shallow copy drops the client timeout so streaming relies on ctx cancellation.
	streamClient := *c.httpClient
	streamClient.Timeout = 0
	resp, err := streamClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("gpuexec: stream pod logs %s: %w", path, err)
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	detail := readK8sBodyText(resp)
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: GET %s: %s", ErrK8sNotFound, path, detail)
	}
	return nil, fmt.Errorf("gpuexec: GET %s: unexpected status %d: %s", path, resp.StatusCode, detail)
}

// CreateJob submits a Job manifest to a namespace.
// Pre-conditions: ctx is non-nil, namespace is valid and job is non-nil.
// Post-conditions: returns the Job as accepted by the API server.
func (c *HTTPK8sClient) CreateJob(ctx context.Context, namespace string, job *K8sJob) (*K8sJob, error) {
	if err := validateK8sTarget(ctx, namespace, ""); err != nil {
		return nil, err
	}
	if job == nil {
		return nil, fmt.Errorf("%w: job must not be nil", ErrInvalidConfig)
	}
	created := &K8sJob{}
	path := k8sURLPath(fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", url.PathEscape(namespace)), nil)
	if err := c.doK8sJSON(ctx, http.MethodPost, path, job, created, false); err != nil {
		return nil, err
	}
	return created, nil
}

// GetJob reads a single Job from a namespace.
// Pre-conditions: ctx is non-nil; namespace and name are non-empty and CR/LF/NUL free.
// Post-conditions: returns the Job, or ErrK8sNotFound when it does not exist.
func (c *HTTPK8sClient) GetJob(ctx context.Context, namespace, name string) (*K8sJob, error) {
	if err := validateK8sTarget(ctx, namespace, name); err != nil {
		return nil, err
	}
	job := &K8sJob{}
	path := k8sURLPath(fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs/%s",
		url.PathEscape(namespace), url.PathEscape(name)), nil)
	if err := c.doK8sJSON(ctx, http.MethodGet, path, nil, job, false); err != nil {
		return nil, err
	}
	return job, nil
}

// ListJobs lists the jobs in a namespace, optionally filtered by label selector.
// Pre-conditions: ctx is non-nil and namespace is non-empty and CR/LF/NUL free.
// Post-conditions: returns the API item list; an empty list is not an error.
func (c *HTTPK8sClient) ListJobs(ctx context.Context, namespace, labelSelector string) ([]K8sJob, error) {
	if err := validateK8sTarget(ctx, namespace, ""); err != nil {
		return nil, err
	}
	query := url.Values{}
	if labelSelector != "" {
		query.Set("labelSelector", labelSelector)
	}
	var list K8sJobList
	path := k8sURLPath(fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", url.PathEscape(namespace)), query)
	if err := c.doK8sJSON(ctx, http.MethodGet, path, nil, &list, false); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// DeleteJob removes a Job, optionally cascading per propagationPolicy.
// Pre-conditions: ctx is non-nil; namespace and name are non-empty and CR/LF/NUL free.
// Post-conditions: returns nil for both a successful delete and an already-absent Job.
func (c *HTTPK8sClient) DeleteJob(ctx context.Context, namespace, name string, propagationPolicy string) error {
	if err := validateK8sTarget(ctx, namespace, name); err != nil {
		return err
	}
	query := url.Values{}
	if propagationPolicy != "" {
		query.Set("propagationPolicy", propagationPolicy)
	}
	path := k8sURLPath(fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs/%s",
		url.PathEscape(namespace), url.PathEscape(name)), query)
	return c.doK8sJSON(ctx, http.MethodDelete, path, nil, nil, true)
}

// doK8sJSON performs one JSON API call, sharing auth, status and decoding rules.
// Pre-conditions: path starts with "/" and is already escaped; dst is a pointer or nil.
// Post-conditions: resp.Body is always drained and closed; 404 maps to ErrK8sNotFound
// unless allowNotFound is true, in which case it is reported as success.
func (c *HTTPK8sClient) doK8sJSON(ctx context.Context, method, path string, reqBody, dst any, allowNotFound bool) error {
	var body io.Reader
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("gpuexec: encode request for %s %s: %w", method, path, err)
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return fmt.Errorf("gpuexec: build %s request for %s: %w", method, path, err)
	}
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("gpuexec: %s %s: %w", method, path, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		detail := readK8sBodyText(resp)
		if allowNotFound {
			return nil
		}
		return fmt.Errorf("%w: %s %s: %s", ErrK8sNotFound, method, path, detail)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		detail := readK8sBodyText(resp)
		return fmt.Errorf("gpuexec: %s %s: unexpected status %d: %s", method, path, resp.StatusCode, detail)
	}
	if dst == nil {
		_ = readK8sBodyText(resp)
		return nil
	}
	raw, readErr := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if readErr != nil {
		return fmt.Errorf("gpuexec: read response for %s %s: %w", method, path, readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("gpuexec: close response for %s %s: %w", method, path, closeErr)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("gpuexec: decode response for %s %s: %w", method, path, err)
	}
	return nil
}

// k8sURLPath appends encoded query parameters to an escaped resource path.
// Pre-conditions: path begins with "/" and is already percent-escaped.
// Post-conditions: returns path unchanged for an empty query, otherwise path?query.
func k8sURLPath(path string, query url.Values) string {
	if len(query) == 0 {
		return path
	}
	return path + "?" + query.Encode()
}

// readK8sBodyText drains and closes resp.Body for error reporting.
// Pre-conditions: resp is non-nil and no longer needed for decoding.
// Post-conditions: body is closed and the text is clamped to maxStderrBytes.
func readK8sBodyText(resp *http.Response) string {
	if resp == nil || resp.Body == nil {
		return ""
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxStderrBytes))
	if err != nil {
		return ""
	}
	return truncateBytes(string(raw), maxStderrBytes)
}

// validateK8sTarget checks the shared pre-conditions of every API call.
// Pre-conditions: name is empty when the call is namespace-scoped only.
// Post-conditions: returns ErrInvalidConfig for a nil ctx or empty/CR/LF/NUL arguments.
func validateK8sTarget(ctx context.Context, namespace, name string) error {
	if ctx == nil {
		return fmt.Errorf("%w: ctx must not be nil", ErrInvalidConfig)
	}
	if namespace == "" {
		return fmt.Errorf("%w: namespace is required", ErrInvalidConfig)
	}
	if hasUnsafeByte(namespace) {
		return fmt.Errorf("%w: namespace contains CR, LF or NUL", ErrInvalidConfig)
	}
	if name == "" {
		return nil
	}
	if hasUnsafeByte(name) {
		return fmt.Errorf("%w: resource name contains CR, LF or NUL", ErrInvalidConfig)
	}
	return nil
}

// Contract: K8sJobRunnerConfig is the declarative description of the
// Kubernetes placement, endpoint and timing inputs used by K8sJobRunner.
// Pre-conditions: values must be normalised and validated by NewK8sJobRunner.
// Post-conditions: the value is a plain data holder owned by the constructor.
type K8sJobRunnerConfig struct {
	JobNamespace       string        `json:"job_namespace"`
	VLLMNamespace      string        `json:"vllm_namespace"`
	VLLMDeploymentName string        `json:"vllm_deployment_name"`
	VLLMPodSelector    string        `json:"vllm_pod_selector"`
	VLLMBaseURL        string        `json:"vllm_base_url"`
	LLMPauseMode       string        `json:"llm_pause_mode,omitempty"`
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

// Contract: K8sJobRunnerConfigFromApp projects application configuration onto a
// K8sJobRunnerConfig and injects the Kubernetes client and result store.
// Pre-conditions: cfg carries the application settings; client and store may be
// nil, in which case NewK8sJobRunner rejects the resulting config.
// Post-conditions: the returned config is unvalidated and must be passed to
// NewK8sJobRunner before it drives any Kubernetes operation.
func K8sJobRunnerConfigFromApp(cfg config.Config, client K8sClient, store ResultStore) K8sJobRunnerConfig {
	return K8sJobRunnerConfig{
		VLLMBaseURL:     firstNonEmpty(cfg.VLLM.URL, cfg.GPUWindow.VLLMBaseURL),
		LLMPauseMode:    cfg.GPUWindow.LLMPauseMode,
		AIModelsHostDir: cfg.GPUWindow.AIModelsHostDir,
		S3Endpoint:      cfg.S3.Endpoint,
		S3Bucket:        cfg.S3.Bucket,
		Client:          client,
		ResultStore:     store,
	}
}

// Contract: K8sJobRunnerOption customises a K8sJobRunner during construction.
// Pre-conditions: options run after defaults are applied and never see a nil
// receiver; implementations must only mutate the supplied runner.
// Post-conditions: the runner reflects every applied option deterministically.
type K8sJobRunnerOption func(*K8sJobRunner)

// Contract: WithK8sHTTPClient overrides the HTTP client used for vLLM probes.
// Pre-conditions: client must be safe for concurrent use; nil is ignored.
// Post-conditions: the runner probes readiness through the supplied client.
func WithK8sHTTPClient(client *http.Client) K8sJobRunnerOption {
	return func(r *K8sJobRunner) {
		if client != nil {
			r.httpClient = client
		}
	}
}

// Contract: WithK8sNowFunc overrides the clock used for timeout bookkeeping.
// Pre-conditions: now must be safe for concurrent use; nil is ignored.
// Post-conditions: all runner deadlines derive from the supplied clock.
func WithK8sNowFunc(now func() time.Time) K8sJobRunnerOption {
	return func(r *K8sJobRunner) {
		if now != nil {
			r.now = now
		}
	}
}

// Contract: WithK8sSleepFunc overrides the cancellable wait used while polling.
// Pre-conditions: sleep must honour context cancellation; nil is ignored.
// Post-conditions: every runner poll interval uses the supplied sleep function.
func WithK8sSleepFunc(sleep func(context.Context, time.Duration) error) K8sJobRunnerOption {
	return func(r *K8sJobRunner) {
		if sleep != nil {
			r.sleep = sleep
		}
	}
}

// Contract: K8sJobRunner drives GPU Jobs and the vLLM deployment lifecycle
// against a Kubernetes API endpoint without holding latent HTTP connections.
// Pre-conditions: build instances with NewK8sJobRunner so cfg is validated.
// Post-conditions: the runner is safe for concurrent use; lifecycle methods
// serialise on lifecycleMu and never call the vLLM /sleep endpoints directly.
type K8sJobRunner struct {
	cfg         K8sJobRunnerConfig
	httpClient  *http.Client
	now         func() time.Time
	sleep       func(context.Context, time.Duration) error
	lifecycleMu sync.Mutex
}

// Contract: NewK8sJobRunner validates cfg, applies documented defaults and
// returns a ready runner or an error naming the first invalid input.
// Pre-conditions: cfg.Client and cfg.ResultStore must be non-nil; numeric
// fields, durations, identifiers, endpoints and paths must satisfy the rules
// enforced below.
// Post-conditions: on success every cfg field is normalised, no zero-value
// default remains, and the runner uses the default clock, sleep and client.
func NewK8sJobRunner(cfg K8sJobRunnerConfig, opts ...K8sJobRunnerOption) (*K8sJobRunner, error) {
	if strings.TrimSpace(cfg.JobNamespace) == "" {
		cfg.JobNamespace = DefaultK8sJobNamespace
	}
	if strings.TrimSpace(cfg.VLLMNamespace) == "" {
		cfg.VLLMNamespace = DefaultK8sVLLMNamespace
	}
	if strings.TrimSpace(cfg.VLLMDeploymentName) == "" {
		cfg.VLLMDeploymentName = DefaultK8sVLLMDeployment
	}
	if strings.TrimSpace(cfg.VLLMPodSelector) == "" {
		cfg.VLLMPodSelector = DefaultK8sVLLMPodSelector
	}
	if strings.TrimSpace(cfg.VLLMBaseURL) == "" {
		cfg.VLLMBaseURL = DefaultK8sVLLMBaseURL
	}
	if cfg.LLMPauseMode == "" {
		cfg.LLMPauseMode = config.LLMPauseModeAuto
	}
	if cfg.LLMPauseMode != config.LLMPauseModeAuto && cfg.LLMPauseMode != config.LLMPauseModeNone {
		return nil, fmt.Errorf("%w: llm_pause_mode must be %q or %q, got %q",
			ErrInvalidConfig, config.LLMPauseModeAuto, config.LLMPauseModeNone, cfg.LLMPauseMode)
	}
	if strings.TrimSpace(cfg.NodeHostname) == "" {
		cfg.NodeHostname = DefaultK8sNodeHostname
	}
	if strings.TrimSpace(cfg.AIModelsHostDir) == "" {
		cfg.AIModelsHostDir = DefaultAIModelsHostDir
	}
	if strings.TrimSpace(cfg.S3SecretName) == "" {
		cfg.S3SecretName = DefaultK8sS3SecretName
	}
	if cfg.ContainerUID == 0 {
		cfg.ContainerUID = DefaultK8sContainerUID
	}
	if cfg.ContainerGID == 0 {
		cfg.ContainerGID = DefaultK8sContainerGID
	}
	if cfg.TTLSeconds == 0 {
		cfg.TTLSeconds = DefaultK8sTTLSeconds
	}
	if cfg.ProbeTimeout == 0 {
		cfg.ProbeTimeout = DefaultProbeTimeout
	}
	if cfg.ScaleDownTimeout == 0 {
		cfg.ScaleDownTimeout = DefaultK8sScaleDownTimeout
	}
	if cfg.RestoreTimeout == 0 {
		cfg.RestoreTimeout = DefaultK8sRestoreTimeout
	}
	if cfg.PodStartTimeout == 0 {
		cfg.PodStartTimeout = DefaultK8sPodStartTimeout
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = DefaultHeartbeatInterval
	}

	if cfg.ContainerUID < 0 {
		return nil, fmt.Errorf("%w: container uid must not be negative", ErrInvalidConfig)
	}
	if cfg.ContainerGID < 0 {
		return nil, fmt.Errorf("%w: container gid must not be negative", ErrInvalidConfig)
	}
	if cfg.TTLSeconds < 0 {
		return nil, fmt.Errorf("%w: ttl seconds must not be negative", ErrInvalidConfig)
	}
	for _, timed := range []struct {
		name  string
		value time.Duration
	}{
		{name: "probe timeout", value: cfg.ProbeTimeout},
		{name: "scale down timeout", value: cfg.ScaleDownTimeout},
		{name: "restore timeout", value: cfg.RestoreTimeout},
		{name: "pod start timeout", value: cfg.PodStartTimeout},
		{name: "poll interval", value: cfg.PollInterval},
		{name: "heartbeat interval", value: cfg.HeartbeatInterval},
	} {
		if timed.value < 0 {
			return nil, fmt.Errorf("%w: %s must not be negative", ErrInvalidConfig, timed.name)
		}
	}

	baseURL, err := parseHTTPURL(cfg.VLLMBaseURL, "vllm_base_url")
	if err != nil {
		return nil, err
	}
	cfg.VLLMBaseURL = strings.TrimRight(baseURL, "/")

	if strings.TrimSpace(cfg.S3Endpoint) == "" {
		return nil, fmt.Errorf("%w: s3_endpoint is required", ErrInvalidConfig)
	}
	s3Endpoint, err := parseHTTPURL(cfg.S3Endpoint, "s3_endpoint")
	if err != nil {
		return nil, err
	}
	cfg.S3Endpoint = strings.TrimRight(s3Endpoint, "/")

	if strings.TrimSpace(cfg.S3Bucket) == "" {
		return nil, fmt.Errorf("%w: s3_bucket is required", ErrInvalidConfig)
	}
	if err := validateAbsPath(cfg.AIModelsHostDir, "ai_models_host_dir"); err != nil {
		return nil, err
	}

	for _, identified := range []struct {
		name  string
		value string
	}{
		{name: "job namespace", value: cfg.JobNamespace},
		{name: "vllm namespace", value: cfg.VLLMNamespace},
		{name: "vllm deployment name", value: cfg.VLLMDeploymentName},
		{name: "vllm pod selector", value: cfg.VLLMPodSelector},
		{name: "node hostname", value: cfg.NodeHostname},
		{name: "s3 secret name", value: cfg.S3SecretName},
	} {
		if strings.TrimSpace(identified.value) == "" {
			return nil, fmt.Errorf("%w: %s is required", ErrInvalidConfig, identified.name)
		}
		if strings.IndexFunc(identified.value, isControlRune) >= 0 {
			return nil, fmt.Errorf("%w: %s contains control characters", ErrInvalidConfig, identified.name)
		}
	}

	if cfg.Client == nil || isTypedNil(cfg.Client) {
		return nil, fmt.Errorf("%w: kubernetes client is required", ErrInvalidConfig)
	}
	if cfg.ResultStore == nil || isTypedNil(cfg.ResultStore) {
		return nil, fmt.Errorf("%w: result store is required", ErrInvalidConfig)
	}

	runner := &K8sJobRunner{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: cfg.ProbeTimeout},
		now:        time.Now,
		sleep:      defaultSleep,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(runner)
		}
	}
	return runner, nil
}

// Contract: ReconcileOrphans deletes leftover GPU Jobs owned by this
// application and restores a vLLM deployment that was left scaled to zero.
// Pre-conditions: ctx must be non-nil, the caller holds no lifecycle lock and
// accepts that every Job matching the application labels is deleted.
// Post-conditions: matching Jobs are deleted, a zero-replica deployment is
// scaled back up and probed for readiness, and accumulated failures are
// reported wrapped in ErrOrphanReconcile.
func (r *K8sJobRunner) ReconcileOrphans(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrOrphanReconcile)
	}
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()

	var errs []error
	jobs, err := r.cfg.Client.ListJobs(ctx, r.cfg.JobNamespace, fmt.Sprintf("%s=%s", LabelAppKey, LabelAppValue))
	if err != nil {
		errs = append(errs, fmt.Errorf("list jobs: %w", err))
	} else {
		for _, job := range jobs {
			name := job.Metadata.Name
			delErr := r.cfg.Client.DeleteJob(ctx, r.cfg.JobNamespace, name, DefaultK8sPropagationPolicy)
			if delErr != nil && !errors.Is(delErr, ErrK8sNotFound) {
				errs = append(errs, fmt.Errorf("delete job %s: %w", name, delErr))
			}
		}
	}

	if r.cfg.LLMPauseMode != config.LLMPauseModeNone {
		replicas, err := r.cfg.Client.GetDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName)
		if err != nil {
			errs = append(errs, fmt.Errorf("get deployment scale: %w", err))
		} else if replicas == 0 {
			if restoreErr := r.restoreLocked(ctx, PauseModeK8sScaleZero); restoreErr != nil {
				errs = append(errs, restoreErr)
			}
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrOrphanReconcile, errors.Join(errs...))
	}
	return nil
}

// Contract: PauseLLM scales the vLLM deployment to zero and waits until no pods
// remain, using only the Kubernetes API and never the HTTP sleep routes.
// Pre-conditions: ctx must be non-nil, the caller holds no lifecycle lock, and
// ScaleDownTimeout and PollInterval are validated positive values.
// Post-conditions: when LLMPauseMode is "none", returns (PauseModeNone, nil)
// without contacting the Kubernetes API; otherwise the deployment reports zero
// replicas with neither running nor terminating pods, or an error reports the
// shortfall alongside the pause mode that was attempted.
func (r *K8sJobRunner) PauseLLM(ctx context.Context) (PauseMode, error) {
	if ctx == nil {
		return "", fmt.Errorf("%w: nil context", ErrInvalidConfig)
	}
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()

	if r.cfg.LLMPauseMode == config.LLMPauseModeNone {
		return PauseModeNone, nil
	}

	replicas, err := r.cfg.Client.GetDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName)
	if err != nil {
		return "", fmt.Errorf("gpuexec: get deployment scale: %w", err)
	}
	mode := PauseModeAlreadyPaused
	if replicas > 0 {
		mode = PauseModeK8sScaleZero
		if scaleErr := r.cfg.Client.UpdateDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName, 0); scaleErr != nil {
			return "", fmt.Errorf("gpuexec: scale deployment to zero: %w", scaleErr)
		}
	}

	deadline := r.now().Add(r.cfg.ScaleDownTimeout)
	for {
		pods, listErr := r.cfg.Client.ListPods(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMPodSelector)
		if listErr != nil {
			return "", fmt.Errorf("gpuexec: list vllm pods: %w", listErr)
		}
		running := 0
		terminating := 0
		for _, pod := range pods {
			if pod.Metadata.DeletionTimestamp != nil {
				terminating++
				continue
			}
			if pod.Status.Phase == "Running" {
				running++
			}
		}
		if running == 0 && terminating == 0 {
			return mode, nil
		}
		if !r.now().Before(deadline) {
			return "", fmt.Errorf("gpuexec: timed out waiting for vllm-qwen38 scale-down (running=%d, terminating=%d)",
				running, terminating)
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return "", fmt.Errorf("gpuexec: wait for vllm pods to terminate: %w", sleepErr)
		}
	}
}

// Contract: RestoreLLM returns the vLLM deployment to a serving state for the
// pause mode recorded by an earlier PauseLLM call.
// Pre-conditions: ctx must be non-nil, mode must be a PauseMode produced by
// PauseLLM, and the caller must hold no lifecycle lock.
// Post-conditions: an already paused deployment is untouched, a scaled-down
// deployment is scaled to one replica and probed until it serves, and every
// failure is wrapped in ErrLLMRestoreFailed.
func (r *K8sJobRunner) RestoreLLM(ctx context.Context, mode PauseMode) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", ErrLLMRestoreFailed)
	}
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()

	return r.restoreLocked(ctx, mode)
}

// Contract: restoreLocked performs the unlocked restore work shared by
// RestoreLLM and ReconcileOrphans.
// Pre-conditions: the caller holds r.lifecycleMu, ctx is non-nil and mode is
// PauseModeNone, PauseModeAlreadyPaused or PauseModeK8sScaleZero.
// Post-conditions: co-resident/none and already-paused work are no-ops,
// scaled-down work leaves the deployment at one replica serving requests, and
// unsupported modes error.
func (r *K8sJobRunner) restoreLocked(ctx context.Context, mode PauseMode) error {
	if r.cfg.LLMPauseMode == config.LLMPauseModeNone || mode == PauseModeNone {
		return nil
	}
	switch mode {
	case PauseModeAlreadyPaused:
		return nil
	case PauseModeK8sScaleZero:
		if err := r.cfg.Client.UpdateDeploymentScale(ctx, r.cfg.VLLMNamespace, r.cfg.VLLMDeploymentName, 1); err != nil {
			return fmt.Errorf("%w: scale deployment to one: %v", ErrLLMRestoreFailed, err)
		}
		return r.waitForK8sVLLMReady(ctx)
	default:
		return fmt.Errorf("%w: unsupported pause mode %q", ErrLLMRestoreFailed, mode)
	}
}

// Contract: waitForK8sVLLMReady polls the vLLM model listing endpoint until the
// deployment answers with HTTP 200 or RestoreTimeout expires.
// Pre-conditions: the deployment is scaled up, ctx is non-nil, and
// RestoreTimeout, ProbeTimeout and PollInterval are validated values.
// Post-conditions: nil is returned only after a 200 response; otherwise an
// error wrapped in ErrLLMRestoreFailed reports the last probe outcome.
func (r *K8sJobRunner) waitForK8sVLLMReady(ctx context.Context) error {
	deadline := r.now().Add(r.cfg.RestoreTimeout)
	for {
		status, err := doHTTPStatus(ctx, r.httpClient, http.MethodGet, r.cfg.VLLMBaseURL+"/v1/models", r.cfg.ProbeTimeout, nil)
		if err == nil && status == http.StatusOK {
			return nil
		}
		if !r.now().Before(deadline) {
			if err != nil {
				return fmt.Errorf("%w: vllm readiness probe failed: %v", ErrLLMRestoreFailed, err)
			}
			return fmt.Errorf("%w: vllm readiness probe returned status %d", ErrLLMRestoreFailed, status)
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return fmt.Errorf("%w: wait for vllm readiness: %v", ErrLLMRestoreFailed, sleepErr)
		}
	}
}

// Contract: buildStageJob renders the batch/v1 Job manifest used to execute a
// single GPU stage pod on the pinned node.
// Pre-conditions: jobName must be a valid RFC 1123 label; spec should satisfy
// StageSpec.Validate so the image, keys and sizes are meaningful. The runner
// must be built via NewK8sJobRunner so namespace, uid/gid and S3 settings are
// populated.
// Post-conditions: the returned Job pins the workload to r.cfg.NodeHostname,
// tolerates the GPU taint, requests exactly one GPU, runs as the configured
// non-root uid/gid, mounts the model hostPath read-only plus a memory-backed
// /dev/shm of spec.ShmSizeGiB, injects the stage S3 keys and endpoint as env
// and pulls S3 credentials from r.cfg.S3SecretName. The manifest is a fresh
// document per call; mutating it never affects the runner or spec.
func (r *K8sJobRunner) buildStageJob(spec StageSpec, jobName string) *K8sJob {
	backoffLimit := int32(DefaultK8sBackoffLimit)
	ttl := r.cfg.TTLSeconds
	activeDeadline := int64(spec.TimeoutSeconds)

	runAsNonRoot := true
	allowPrivEsc := false
	uid := r.cfg.ContainerUID
	gid := r.cfg.ContainerGID

	runID := strings.TrimSpace(spec.RunID)
	labels := map[string]string{
		LabelAppKey:   LabelAppValue,
		LabelRunIDKey: runID,
		LabelStageKey: string(spec.Stage),
	}
	podLabels := map[string]string{
		LabelAppKey:   LabelAppValue,
		LabelRunIDKey: runID,
		LabelStageKey: string(spec.Stage),
		"job-name":    jobName,
	}

	return &K8sJob{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Metadata: K8sObjectMeta{
			Name:      jobName,
			Namespace: r.cfg.JobNamespace,
			Labels:    labels,
		},
		Spec: K8sJobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &activeDeadline,
			Template: K8sPodTemplateSpec{
				Metadata: K8sObjectMeta{Labels: podLabels},
				Spec: K8sPodSpec{
					RestartPolicy: "Never",
					NodeSelector: map[string]string{
						DefaultK8sNodeSelectorKey: r.cfg.NodeHostname,
					},
					Tolerations: []K8sToleration{{
						Key:      DefaultK8sGPUTaintKey,
						Operator: "Equal",
						Value:    DefaultK8sGPUTaintValue,
						Effect:   DefaultK8sGPUTaintEffect,
					}},
					SecurityContext: &K8sPodSecurityContext{
						RunAsNonRoot: &runAsNonRoot,
						RunAsUser:    &uid,
						RunAsGroup:   &gid,
						FSGroup:      &gid,
					},
					Containers: []K8sContainer{{
						Name:  DefaultK8sStageContainer,
						Image: strings.TrimSpace(spec.Image),
						SecurityContext: &K8sSecurityContext{
							RunAsNonRoot:             &runAsNonRoot,
							RunAsUser:                &uid,
							RunAsGroup:               &gid,
							AllowPrivilegeEscalation: &allowPrivEsc,
						},
						Resources: K8sResourceRequirements{
							Limits: map[string]string{
								DefaultK8sGPUResourceName: DefaultK8sGPUResourceQuantity,
							},
							Requests: map[string]string{
								DefaultK8sGPUResourceName: DefaultK8sGPUResourceQuantity,
							},
						},
						Env: []K8sEnvVar{
							{Name: "STAGE_SPEC_S3_KEY", Value: strings.TrimSpace(spec.SpecS3Key)},
							{Name: "STAGE_RESULT_S3_KEY", Value: strings.TrimSpace(spec.ResultS3Key)},
							{Name: "S3_ENDPOINT", Value: r.cfg.S3Endpoint},
							{Name: "S3_BUCKET", Value: r.cfg.S3Bucket},
							{Name: "HF_HOME", Value: DefaultContainerModelsDir},
							{Name: "HF_HUB_OFFLINE", Value: "1"},
						},
						EnvFrom: []K8sEnvFromSource{{
							SecretRef: &K8sSecretEnvSource{Name: r.cfg.S3SecretName},
						}},
						VolumeMounts: []K8sVolumeMount{
							{Name: "ai-models", MountPath: DefaultContainerModelsDir, ReadOnly: true},
							{Name: "dshm", MountPath: DefaultK8sShmMountPath, ReadOnly: false},
						},
					}},
					Volumes: []K8sVolume{
						{
							Name: "ai-models",
							HostPath: &K8sHostPathVolumeSource{
								Path: r.cfg.AIModelsHostDir,
								Type: "Directory",
							},
						},
						{
							Name: "dshm",
							EmptyDir: &K8sEmptyDirVolumeSource{
								Medium:    "Memory",
								SizeLimit: fmt.Sprintf("%dGi", spec.ShmSizeGiB),
							},
						},
					},
				},
			},
		},
	}
}

// Contract: isK8sJobTerminal reports whether a Job document has finished.
// Pre-conditions: job may be nil, which is treated as not terminal.
// Post-conditions: returns true only when the succeeded or failed counter is
// positive, or a Complete/Failed condition is reported as True.
func isK8sJobTerminal(job *K8sJob) bool {
	if job == nil {
		return false
	}
	if job.Status.Succeeded > 0 || job.Status.Failed > 0 {
		return true
	}
	for _, cond := range job.Status.Conditions {
		if (cond.Type == "Complete" || cond.Type == "Failed") && cond.Status == "True" {
			return true
		}
	}
	return false
}

// Contract: waitForStagePod polls until the stage pod leaves Pending or the
// Job reaches a terminal state, so callers can stream logs or read an exit.
// Pre-conditions: ctx must be non-nil and jobName must name an existing Job in
// r.cfg.JobNamespace; the runner must carry a positive PodStartTimeout and
// PollInterval and a non-nil Client.
// Post-conditions: on success returns the first matching pod, possibly the zero
// value when only the Job finished, together with the latest Job document.
// Returns an error when PodStartTimeout expires or ctx is cancelled first.
func (r *K8sJobRunner) waitForStagePod(ctx context.Context, jobName string) (K8sPod, *K8sJob, error) {
	deadline := r.now().Add(r.cfg.PodStartTimeout)
	selector := "job-name=" + jobName

	var lastPod K8sPod
	var lastJob *K8sJob

	for {
		pods, podErr := r.cfg.Client.ListPods(ctx, r.cfg.JobNamespace, selector)
		if podErr == nil && len(pods) > 0 {
			lastPod = pods[0]
		}

		job, jobErr := r.cfg.Client.GetJob(ctx, r.cfg.JobNamespace, jobName)
		if jobErr == nil {
			lastJob = job
		}

		if lastPod.Metadata.Name != "" && lastPod.Status.Phase != "" && lastPod.Status.Phase != "Pending" {
			return lastPod, lastJob, nil
		}
		if isK8sJobTerminal(lastJob) {
			return lastPod, lastJob, nil
		}

		if !r.now().Before(deadline) {
			return lastPod, lastJob, fmt.Errorf("gpuexec: timed out after %v waiting for stage pod of job %q to start", r.cfg.PodStartTimeout, jobName)
		}
		if err := ctx.Err(); err != nil {
			return lastPod, lastJob, err
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return lastPod, lastJob, sleepErr
		}
	}
}

// Contract: streamStageLogs follows the stage container logs, forwarding each
// line to onLine and returning a bounded tail of the output.
// Pre-conditions: ctx must be non-nil and podName must identify a pod in
// r.cfg.JobNamespace; onLine may be nil when the caller only wants the tail.
// Post-conditions: the log stream is always closed before returning, even on
// context cancellation. Returns "" when the stream cannot be opened; otherwise
// the trimmed tail never exceeds maxStderrBytes.
func (r *K8sJobRunner) streamStageLogs(ctx context.Context, podName string, onLine func(string)) string {
	rc, err := r.cfg.Client.StreamPodLogs(ctx, r.cfg.JobNamespace, podName, DefaultK8sStageContainer, true)
	if err != nil {
		return ""
	}

	var closeOnce sync.Once
	closeStream := func() {
		closeOnce.Do(func() { _ = rc.Close() })
	}

	done := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			closeStream()
		case <-done:
		}
	}()

	var tail []string
	tailBytes := 0

	scanner := bufio.NewScanner(rc)
	scanner.Buffer(make([]byte, 0, streamLineBufBytes), streamLineBufBytes)
	for scanner.Scan() {
		line := scanner.Text()
		if onLine != nil {
			onLine(line)
		}
		if line == "" {
			continue
		}
		tail = append(tail, line)
		tailBytes += len(line) + 1
		for tailBytes > maxStderrBytes && len(tail) > 1 {
			dropped := tail[0]
			tail = tail[1:]
			tailBytes -= len(dropped) + 1
		}
	}

	closeStream()
	close(done)
	<-watchDone

	return truncateBytes(strings.TrimSpace(strings.Join(tail, "\n")), maxStderrBytes)
}

// Contract: waitForStageExit blocks until the stage container reports a
// terminated state or the owning Job becomes terminal.
// Pre-conditions: ctx must be non-nil; lastPod and lastJob are the most recent
// observations from waitForStagePod and may be the zero value or nil.
// Post-conditions: returns the latest pod and Job seen. If the inputs already
// show completion no poll is issued. Returns ctx.Err() when the context is
// cancelled, otherwise only returns once termination is observed.
func (r *K8sJobRunner) waitForStageExit(ctx context.Context, jobName string, lastPod K8sPod, lastJob *K8sJob) (K8sPod, *K8sJob, error) {
	selector := "job-name=" + jobName

	for {
		if stageTerminated(lastPod) != nil || isK8sJobTerminal(lastJob) {
			return lastPod, lastJob, nil
		}
		if err := ctx.Err(); err != nil {
			return lastPod, lastJob, err
		}
		if sleepErr := r.sleep(ctx, r.cfg.PollInterval); sleepErr != nil {
			return lastPod, lastJob, sleepErr
		}

		if job, jobErr := r.cfg.Client.GetJob(ctx, r.cfg.JobNamespace, jobName); jobErr == nil {
			lastJob = job
		}
		if pods, podErr := r.cfg.Client.ListPods(ctx, r.cfg.JobNamespace, selector); podErr == nil && len(pods) > 0 {
			lastPod = pods[0]
		}
	}
}

// Contract: stageTerminated locates the terminated state of the stage container.
// Pre-conditions: pod may be the zero value or carry unrelated containers.
// Post-conditions: returns the terminated state only for the stage container,
// matched by DefaultK8sStageContainer or, as a fallback, when exactly one
// container status exists. Returns nil when the container is still running or
// the status is missing.
func stageTerminated(pod K8sPod) *K8sContainerStateTerminated {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != DefaultK8sStageContainer && len(pod.Status.ContainerStatuses) != 1 {
			continue
		}
		if cs.State.Terminated != nil {
			return cs.State.Terminated
		}
	}
	return nil
}

// Contract: extractStagePodExit derives the stage exit code, an OOM flag and a
// diagnostic string from the terminal observations of a stage run.
// Pre-conditions: pod and job should be the values returned by
// waitForStageExit; job may be nil.
// Post-conditions: exitCode is the container exit status, 0 when the Job
// succeeded without a container status, and -1 when nothing is known.
// oomKilled is true when the container, the pod or the exit code reports OOM;
// in the pod-level-only case exitCode is normalised to ExitCodeSIGKILL. diag is
// the first non-empty message found across the container, pod and Job
// conditions, and may be empty.
func extractStagePodExit(pod K8sPod, job *K8sJob) (int, bool, string) {
	term := stageTerminated(pod)

	exitCode := -1
	diag := ""

	if term != nil {
		exitCode = int(term.ExitCode)
		diag = firstNonEmpty(term.Message, term.Reason)
	} else if job != nil && job.Status.Succeeded > 0 {
		exitCode = 0
	}

	oomKilled := (term != nil && term.Reason == K8sReasonOOMKilled) ||
		pod.Status.Reason == K8sReasonOOMKilled ||
		exitCode == ExitCodeTempFailOOM
	if term == nil && oomKilled {
		exitCode = ExitCodeSIGKILL
	}

	diag = firstNonEmpty(diag, pod.Status.Message, pod.Status.Reason, jobConditionDiag(job))

	return exitCode, oomKilled, diag
}

// Contract: jobConditionDiag returns the first informative message reported by a
// Job condition that is True.
// Pre-conditions: job may be nil.
// Post-conditions: returns the first non-empty Message, falling back to Reason,
// from the True conditions in API order; "" when none carry detail.
func jobConditionDiag(job *K8sJob) string {
	if job == nil {
		return ""
	}
	for _, cond := range job.Status.Conditions {
		if cond.Status != "True" {
			continue
		}
		if msg := firstNonEmpty(cond.Message, cond.Reason); msg != "" {
			return msg
		}
	}
	return ""
}

var _ Runner = (*K8sJobRunner)(nil)

// RunStage executes one pipeline stage as a Kubernetes Job, streams its logs,
// emits throttled heartbeats and resolves the stage outcome from the pod exit
// status plus the uploaded result manifest.
//
// Pre-conditions: ctx is non-nil and spec.Validate() succeeds; r.cfg.Client,
// r.cfg.ResultStore and r.now are initialised; heartbeat may be nil.
// Post-conditions: the created Job is always deleted before returning. On
// success a manifest-backed StageResult (duration floored at the measured wall
// clock) is returned with a nil error; on any failure a best-effort
// StageResult (ExitCode -1 when the exit status is unknown) is returned
// together with a wrapped error.
func (r *K8sJobRunner) RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error) {
	if ctx == nil {
		return StageResult{}, fmt.Errorf("%w: nil context", ErrInvalidSpec)
	}
	if err := spec.Validate(); err != nil {
		return StageResult{}, err
	}

	stageCtx, cancel := context.WithTimeout(ctx, time.Duration(spec.TimeoutSeconds)*time.Second)
	defer cancel()

	start := r.now()
	jobName := BuildWorkloadName(spec.Stage, spec.RunID, spec.SceneNumber)

	if _, err := r.cfg.Client.CreateJob(stageCtx, r.cfg.JobNamespace, r.buildStageJob(spec, jobName)); err != nil {
		return StageResult{}, fmt.Errorf("gpuexec: create k8s job %s: %w", jobName, err)
	}

	var deleteOnce sync.Once
	cleanupJob := func() {
		deleteOnce.Do(func() {
			delCtx, delCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer delCancel()
			_ = r.cfg.Client.DeleteJob(delCtx, r.cfg.JobNamespace, jobName, DefaultK8sPropagationPolicy)
		})
	}
	defer cleanupJob()

	var (
		hbMu   sync.Mutex
		lastHB time.Time
	)
	lastDetail := fmt.Sprintf("{\"type\":\"keepalive\",\"stage\":%q}", string(spec.Stage))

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

	var (
		keepaliveStop chan struct{}
		keepaliveDone chan struct{}
		stopOnce      sync.Once
		stopKeepalive = func() {}
	)
	if heartbeat != nil && r.cfg.HeartbeatInterval > 0 {
		interval := r.cfg.HeartbeatInterval
		keepaliveStop = make(chan struct{})
		keepaliveDone = make(chan struct{})
		go func() {
			defer close(keepaliveDone)
			ticker := time.NewTicker(keepaliveTickInterval(interval))
			defer ticker.Stop()
			for {
				select {
				case <-keepaliveStop:
					return
				case now := <-ticker.C:
					hbMu.Lock()
					due := lastHB.IsZero() || now.Sub(lastHB) >= interval
					detail := lastDetail
					hbMu.Unlock()
					if due {
						emit(detail, now)
					}
				}
			}
		}()
		stopKeepalive = func() {
			stopOnce.Do(func() {
				close(keepaliveStop)
				<-keepaliveDone
			})
		}
	}

	pod, job, waitErr := r.waitForStagePod(stageCtx, jobName)
	if waitErr != nil && stageCtx.Err() == nil && !isK8sJobTerminal(job) {
		stopKeepalive()
		elapsed := r.now().Sub(start).Seconds()
		if elapsed < 0 {
			elapsed = 0
		}
		return StageResult{ExitCode: -1, DurationSeconds: elapsed}, waitErr
	}

	var logDiag string
	if pod.Metadata.Name != "" && stageCtx.Err() == nil {
		logDiag = r.streamStageLogs(stageCtx, pod.Metadata.Name, onLine)
	}

	finalPod, finalJob, exitErr := r.waitForStageExit(stageCtx, jobName, pod, job)
	stopKeepalive()

	elapsed := r.now().Sub(start).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}

	if stageCtx.Err() != nil {
		cleanupJob()
		return StageResult{ExitCode: -1, DurationSeconds: elapsed}, stageCtx.Err()
	}
	if exitErr != nil {
		return StageResult{ExitCode: -1, DurationSeconds: elapsed}, exitErr
	}

	exitCode, oomKilled, podDiag := extractStagePodExit(finalPod, finalJob)
	if exitCode == 0 && !oomKilled {
		var manifest StageResultManifest
		if _, err := r.cfg.ResultStore.GetJSON(stageCtx, strings.TrimSpace(spec.ResultS3Key), &manifest); err != nil {
			return StageResult{ExitCode: 0, DurationSeconds: elapsed}, fmt.Errorf("%w: %v", ErrStageResultMissing, err)
		}
		if manifest.ExitCode != 0 {
			out := manifest.ToStageResult()
			oom := manifest.ExitCode == ExitCodeTempFailOOM
			out.OOMKilled = oom
			if out.DurationSeconds <= 0 {
				out.DurationSeconds = elapsed
			}
			return out, ErrorForExit(spec.Stage, manifest.ExitCode, oom, firstNonEmpty(podDiag, logDiag))
		}
		out := manifest.ToStageResult()
		if out.DurationSeconds <= 0 {
			out.DurationSeconds = elapsed
		}
		return out, nil
	}

	return StageResult{ExitCode: exitCode, OOMKilled: oomKilled, DurationSeconds: elapsed},
		ErrorForExit(spec.Stage, exitCode, oomKilled, firstNonEmpty(podDiag, logDiag))
}
