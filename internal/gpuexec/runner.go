// Package gpuexec defines the contract layer used to schedule and observe
// GPU-bound stages (text to speech, image generation, video generation and
// forced alignment) that run as short-lived container workloads.
//
// The package intentionally stays free of any container runtime, orchestration
// or cloud dependency: it only models what the pipeline needs to describe a
// stage, classify how that stage terminated, parse its progress output and
// read back the result manifest it published. Concrete runners depend on this
// package, never the other way around.
//
// Pre-conditions: callers must supply validated StageSpec values and must treat
// every error returned by this package as authoritative.
// Post-conditions: all exported helpers are pure, allocation-light and free of
// I/O, so they are safe to call from any goroutine and safe to unit test
// without a GPU, a container runtime or an object store.
package gpuexec

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/paulojauregui/youtube-factory/internal/s3store"
)

// StageKind enumerates the GPU stages the pipeline can schedule.
//
// Pre-conditions: values of this type must only be produced from the declared
// constants below; any other string is not a valid stage.
// Post-conditions: the wire values are stable, lowercase and safe to embed in
// workload names, object keys and labels.
type StageKind string

// Supported GPU stage kinds.
//
// Pre-conditions: none; these constants are compile-time values.
// Post-conditions: each value is lowercase ASCII, non-empty, and accepted by
// StageKind.Valid. The set is closed: unknown stage strings are rejected.
const (
	// StageTTS is the text to speech stage.
	StageTTS StageKind = "tts"
	// StageImage is the image generation stage.
	StageImage StageKind = "image"
	// StageVideo is the video generation stage.
	StageVideo StageKind = "video"
	// StageAligner is the forced alignment stage.
	StageAligner StageKind = "aligner"
)

// Valid reports whether s is one of the known stage kinds.
//
// Pre-conditions: none; s may be any string, including the empty string.
// Post-conditions: returns true if and only if s equals one of StageTTS,
// StageImage, StageVideo or StageAligner. The call has no side effects.
func (s StageKind) Valid() bool {
	switch s {
	case StageTTS, StageImage, StageVideo, StageAligner:
		return true
	default:
		return false
	}
}

// PauseMode enumerates how the always-on LLM service was, or should be,
// suspended so a GPU stage can reclaim the device.
//
// Pre-conditions: values of this type must only be produced from the declared
// constants below.
// Post-conditions: the wire values are stable, lowercase ASCII and safe to
// persist in state stores or logs.
type PauseMode string

// Supported LLM pause modes.
//
// Pre-conditions: none; these constants are compile-time values.
// Post-conditions: each value is accepted by PauseMode.Valid. The set is
// closed: unknown mode strings are rejected.
const (
	// PauseModeSleepL2 asks the service to enter its low-power sleep state.
	PauseModeSleepL2 PauseMode = "sleep_l2"
	// PauseModeSystemdStop stops the systemd unit backing the service.
	PauseModeSystemdStop PauseMode = "systemd_stop"
	// PauseModeK8sScaleZero scales the Kubernetes deployment to zero replicas.
	PauseModeK8sScaleZero PauseMode = "k8s_scale_zero"
	// PauseModeAlreadyPaused records that no action was needed because the
	// service was already suspended when the stage started.
	PauseModeAlreadyPaused PauseMode = "already_paused"
	// PauseModeNone records that pausing is disabled because the LLM service
	// runs co-resident with GPU stages.
	PauseModeNone PauseMode = "none"
)

// Valid reports whether m is one of the known pause modes.
//
// Pre-conditions: none; m may be any string, including the empty string.
// Post-conditions: returns true if and only if m equals one of
// PauseModeSleepL2, PauseModeSystemdStop, PauseModeK8sScaleZero,
// PauseModeAlreadyPaused or PauseModeNone. The call has no side effects.
func (m PauseMode) Valid() bool {
	switch m {
	case PauseModeSleepL2, PauseModeSystemdStop, PauseModeK8sScaleZero, PauseModeAlreadyPaused, PauseModeNone:
		return true
	default:
		return false
	}
}

// Workload and container contract constants shared by every concrete runner.
//
// Pre-conditions: none; these constants are compile-time values and must be
// treated as read-only by callers.
// Post-conditions: the values below are the single source of truth for the
// label keys, container security settings and resource defaults that a GPU
// workload must carry. Runners that deviate from them produce workloads that
// the platform reconciler considers orphans.
const (
	// LabelAppKey is the label key used to tag every GPU workload owned by
	// this pipeline.
	LabelAppKey = "app"
	// LabelAppValue is the label value paired with LabelAppKey.
	LabelAppValue = "youtube-factory-ml"
	// LabelRunIDKey is the label key carrying the pipeline run identifier.
	LabelRunIDKey = "run_id"
	// LabelStageKey is the label key carrying the stage kind.
	LabelStageKey = "stage"
	// DefaultContainerUser is the uid:gid pair GPU workloads must run as.
	DefaultContainerUser = "10001:10001"
	// DefaultContainerModelsDir is the in-container mount point for model
	// weights.
	DefaultContainerModelsDir = "/models"
	// MinShmSizeGiB is the smallest accepted shared memory allocation for a
	// GPU workload.
	MinShmSizeGiB = 16
	// DefaultShmSizeGiB is the shared memory allocation used when the caller
	// does not choose one.
	DefaultShmSizeGiB = 16
	// DefaultMinMemAvailableGiB is the amount of system memory, in GiB, that
	// must be available before a stage is admitted.
	DefaultMinMemAvailableGiB = 80.0
	// DefaultHeartbeatInterval is how often a running stage is expected to
	// emit a progress signal.
	DefaultHeartbeatInterval = 15 * time.Second
)

// ExitClass groups the terminal outcomes of a GPU stage into the retry
// decision the orchestrator must take.
//
// Pre-conditions: values of this type must only be produced from the declared
// constants below or by ClassifyExitCode.
// Post-conditions: the wire values are stable, lowercase ASCII and safe to
// persist alongside a run record.
// keepaliveTickInterval returns the polling cadence used by background heartbeat
// keepalives so heartbeats fire before 1.5x interval elapses even after an
// early stdout progress event.
//
// Pre-conditions: interval is strictly positive.
// Post-conditions: returns at least 1ms and at most interval/2 (or 1ms).
func keepaliveTickInterval(interval time.Duration) time.Duration {
	tick := interval / 2
	if tick < time.Millisecond {
		return time.Millisecond
	}
	return tick
}

type ExitClass string

// Exit codes a GPU stage is allowed to terminate with, and the exit classes
// they map to.
//
// Pre-conditions: none; these constants are compile-time values.
// Post-conditions: ExitCodeSuccess is the only successful code. The failure
// codes follow the sysexits convention where a matching code exists so logs
// stay readable for operators. Every contract code maps to exactly one
// ExitClass through ClassifyExitCode.
const (
	// ExitCodeSuccess is the successful exit code.
	ExitCodeSuccess = 0
	// ExitCodeInvalidArgs is returned when the stage received unusable
	// arguments.
	ExitCodeInvalidArgs = 2
	// ExitCodeDataErr is returned when the stage input data failed schema or
	// content validation.
	ExitCodeDataErr = 65
	// ExitCodeUnavailable is returned when a dependency the stage needs is
	// temporarily unreachable.
	ExitCodeUnavailable = 69
	// ExitCodeTempFailOOM is returned when the stage gave up because it could
	// not obtain enough memory.
	ExitCodeTempFailOOM = 75
	// ExitCodeSIGKILL is the 128+9 code reported when the runtime killed the
	// container with SIGKILL, typically the kernel OOM killer.
	ExitCodeSIGKILL = 137

	// ExitClassSuccess means the stage completed normally.
	ExitClassSuccess ExitClass = "success"
	// ExitClassNonRetryable means retrying without changing the input cannot
	// succeed.
	ExitClassNonRetryable ExitClass = "non_retryable"
	// ExitClassOOMDowngrade means the stage exhausted GPU or system memory and
	// must be downgraded, for example with a smaller batch or model, before a
	// retry.
	ExitClassOOMDowngrade ExitClass = "oom_downgrade"
	// ExitClassRetryable means the failure is transient and a plain retry is
	// appropriate.
	ExitClassRetryable ExitClass = "retryable"
	// ExitClassUnknown means the exit code is outside the contract and a human
	// must inspect the stage.
	ExitClassUnknown ExitClass = "unknown"
)

// Sentinel errors returned by this package and by concrete Runner
// implementations.
//
// Pre-conditions: callers must classify these with errors.Is rather than string
// comparison.
// Post-conditions: every stage spec validation error wraps ErrInvalidSpec and
// every runner configuration error wraps ErrInvalidConfig; every stage failure
// returned by a Runner wraps exactly one of ErrStageNonRetryable, ErrStageOOM,
// ErrStageRetryable, ErrStageFailed or ErrStageResultMissing; admission, LLM
// restore and orphan reconciliation failures wrap ErrInsufficientMemory,
// ErrLLMRestoreFailed or ErrOrphanReconcile.
var (
	// ErrInvalidSpec is returned when a StageSpec violates its contract.
	ErrInvalidSpec = errors.New("gpuexec: invalid stage spec")
	// ErrInvalidConfig is returned when a runner configuration is unusable.
	ErrInvalidConfig = errors.New("gpuexec: invalid runner configuration")
	// ErrStageNonRetryable is returned when a stage failed on bad input or a
	// schema error that a retry cannot fix.
	ErrStageNonRetryable = errors.New("gpuexec: stage failed with non-retryable input or schema error")
	// ErrStageOOM is returned when a stage exhausted GPU or system memory.
	ErrStageOOM = errors.New("gpuexec: stage exhausted gpu or system memory")
	// ErrStageRetryable is returned when a stage failed on a transient error.
	ErrStageRetryable = errors.New("gpuexec: stage failed with transient error")
	// ErrStageFailed is returned when a stage exited with an exit code that is
	// outside the contract.
	ErrStageFailed = errors.New("gpuexec: stage failed with unexpected exit code")
	// ErrStageResultMissing is returned when the stage result manifest is
	// absent or unparsable.
	ErrStageResultMissing = errors.New("gpuexec: stage result manifest missing or invalid")
	// ErrInsufficientMemory is returned when the host lacks the memory
	// required to admit a stage.
	ErrInsufficientMemory = errors.New("gpuexec: available memory below minimum threshold")
	// ErrLLMRestoreFailed is returned when the vllm service could not be
	// restored after a stage finished.
	ErrLLMRestoreFailed = errors.New("gpuexec: failed to restore vllm service")
	// ErrOrphanReconcile is returned when orphaned workloads could not be
	// reconciled.
	ErrOrphanReconcile = errors.New("gpuexec: failed to reconcile orphan workloads")
)

// maxStderrTailBytes bounds the stderr tail kept inside a StageError.
//
// Pre-conditions: none.
// Post-conditions: StageError.StderrTail never exceeds this many bytes.
const maxStderrTailBytes = 512

// progressEventType is the only ProgressEvent.Type value accepted as a
// heartbeat.
//
// Pre-conditions: none.
// Post-conditions: ParseProgressLine returns false for any line whose decoded
// type is not this value.
const progressEventType = "progress"

// maxWorkloadNameLen is the longest workload name accepted as a Docker or DNS
// label.
//
// Pre-conditions: none.
// Post-conditions: BuildWorkloadName never returns a name longer than this.
const maxWorkloadNameLen = 63

// workloadNamePrefix is the fixed prefix of every GPU workload name.
//
// Pre-conditions: none.
// Post-conditions: BuildWorkloadName always returns a name that starts with
// this prefix, which is what lets the reconciler recognize its own workloads.
const workloadNamePrefix = "yt"

// workloadNameSuffixLen is the number of hex characters of the sha256 digest
// appended to a workload name.
//
// Pre-conditions: none.
// Post-conditions: BuildWorkloadName appends exactly this many lowercase hex
// characters derived from the raw stage, run id and scene number.
const workloadNameSuffixLen = 8

// ResultStore is the read-only slice of the object store that a runner needs
// to fetch stage specifications and result manifests.
//
// Pre-conditions: implementations must be safe for concurrent use and must
// honor ctx cancellation.
// Post-conditions: GetJSON returns the object metadata together with the
// decoded payload; a missing or unparsable object is reported as an error and
// must be translated by the caller into ErrStageResultMissing when it concerns
// a stage result manifest.
type ResultStore interface {
	// GetJSON downloads the JSON object stored at key and decodes it into dst.
	GetJSON(ctx context.Context, key string, dst any) (s3store.ObjectMeta, error)
}

// StageSpec describes one GPU stage execution request.
//
// Pre-conditions: a StageSpec is only usable after Validate returns nil.
// Post-conditions: a validated spec carries a usable run identifier, a known
// stage kind, a non-negative scene number, an image reference that cannot be
// parsed as a command line flag, two distinct object keys, a shared memory
// allocation of at least MinShmSizeGiB and a strictly positive timeout.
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

// Validate checks the StageSpec contract.
//
// Pre-conditions: none; s may be a zero value. The spec is inspected by value,
// so the caller's copy is never mutated.
// Post-conditions: returns nil only if RunID and Image are non-empty after
// trimming and contain no whitespace (unicode.IsSpace) and no ASCII control
// character (below 0x20 or 0x7f), Image does not start with '-', Stage is a
// known stage kind, SceneNumber is not negative, SpecS3Key and ResultS3Key both
// satisfy s3store.ValidateKey and differ from each other after trimming,
// ShmSizeGiB is at least MinShmSizeGiB and TimeoutSeconds is strictly positive.
// On failure the returned error wraps ErrInvalidSpec and names the offending
// field; the first violation found is reported.
func (s StageSpec) Validate() error {
	if err := validateOpaqueToken(s.RunID, "run_id"); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	if !s.Stage.Valid() {
		return fmt.Errorf("%w: unknown stage %q", ErrInvalidSpec, string(s.Stage))
	}
	if s.SceneNumber < 0 {
		return fmt.Errorf("%w: scene_number must be >= 0, got %d", ErrInvalidSpec, s.SceneNumber)
	}
	if err := validateOpaqueToken(s.Image, "image"); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	if strings.HasPrefix(strings.TrimSpace(s.Image), "-") {
		return fmt.Errorf("%w: image %q must not start with '-'", ErrInvalidSpec, s.Image)
	}
	if err := s3store.ValidateKey(s.SpecS3Key); err != nil {
		return fmt.Errorf("%w: spec_s3_key: %v", ErrInvalidSpec, err)
	}
	if err := s3store.ValidateKey(s.ResultS3Key); err != nil {
		return fmt.Errorf("%w: result_s3_key: %v", ErrInvalidSpec, err)
	}
	if strings.TrimSpace(s.SpecS3Key) == strings.TrimSpace(s.ResultS3Key) {
		return fmt.Errorf("%w: spec_s3_key and result_s3_key must differ, both are %q", ErrInvalidSpec, s.SpecS3Key)
	}
	if s.ShmSizeGiB < MinShmSizeGiB {
		return fmt.Errorf("%w: shm_size_gib must be >= %d, got %d", ErrInvalidSpec, MinShmSizeGiB, s.ShmSizeGiB)
	}
	if s.TimeoutSeconds <= 0 {
		return fmt.Errorf("%w: timeout_seconds must be > 0, got %d", ErrInvalidSpec, s.TimeoutSeconds)
	}
	return nil
}

// StageResult reports the outcome of a single stage execution as read back from
// the stage result manifest.
//
// Pre-conditions: values are produced by Runner.RunStage or by
// StageResultManifest.ToStageResult; every field carries decoded data and must
// be treated as untrusted input.
// Post-conditions: ExitCode is the code the workload terminated with, OOMKilled
// reports the runtime's own verdict (independent of ExitCode), DurationSeconds
// and PeakMemoryGiB are measurements of the completed run, ModelUsed names the
// checkpoint that served the request, and OutputKeys maps a logical output name
// to its object key, possibly nil when a stage published no outputs.
type StageResult struct {
	ExitCode        int
	OOMKilled       bool
	DurationSeconds float64
	PeakMemoryGiB   float64
	ModelUsed       string
	OutputKeys      map[string]string
}

// Runner schedules and observes GPU stages on a concrete execution platform.
//
// Pre-conditions: implementations must be safe for concurrent use, must
// validate every StageSpec with StageSpec.Validate before starting work, and
// must honor ctx cancellation by tearing the workload down.
// Post-conditions: every method either completes its work or returns an error
// wrapping the matching sentinel from this package; RunStage always returns a
// StageResult whose ExitCode reflects the workload's real exit code, and no
// method may leave a workload running once it has returned.
type Runner interface {
	// ReconcileOrphans reclaims workloads that survived a crash of the
	// pipeline process.
	ReconcileOrphans(ctx context.Context) error
	// PauseLLM suspends the always-on LLM service and reports the mode used.
	PauseLLM(ctx context.Context) (PauseMode, error)
	// RunStage executes spec once, invoking heartbeat with progress details
	// while the workload is alive.
	RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)
	// RestoreLLM brings the LLM service back using the mode returned by
	// PauseLLM.
	RestoreLLM(ctx context.Context, mode PauseMode) error
}

// StageError is a structured description of a failed stage execution.
//
// Pre-conditions: a StageError is only produced by ErrorForExit; Class must be
// one of the ExitClass constants other than ExitClassSuccess, and Cause must be
// the sentinel error matching Class.
// Post-conditions: StderrTail holds at most maxStderrTailBytes bytes of trimmed
// stderr, and OOMKilled is true whenever the runtime reported an OOM kill or
// the workload exited with ExitCodeTempFailOOM.
type StageError struct {
	Stage      StageKind
	ExitCode   int
	OOMKilled  bool
	Class      ExitClass
	StderrTail string
	Cause      error
}

// Error implements the error interface.
//
// Pre-conditions: e may be a nil pointer or hold zero fields; the call never
// panics.
// Post-conditions: returns a single-line message naming the stage, the exit
// class, the exit code, whether the workload was OOM killed, the trimmed stderr
// tail when present, and the wrapped cause when present.
func (e *StageError) Error() string {
	if e == nil {
		return "gpuexec: stage error unavailable"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "gpuexec: stage %q", string(e.Stage))
	if e.Class != "" {
		fmt.Fprintf(&b, " %s", string(e.Class))
	}
	fmt.Fprintf(&b, " (exit_code=%d", e.ExitCode)
	if e.OOMKilled {
		b.WriteString(", oom_killed=true")
	}
	b.WriteString(")")
	if e.StderrTail != "" {
		fmt.Fprintf(&b, ": stderr=%q", e.StderrTail)
	}
	if e.Cause != nil {
		fmt.Fprintf(&b, ": %v", e.Cause)
	}
	return b.String()
}

// Unwrap exposes the sentinel cause for errors.Is.
//
// Pre-conditions: e may be nil.
// Post-conditions: returns e.Cause, which is nil only for a nil receiver or a
// hand-built StageError; errors.Is then reports false for every sentinel.
func (e *StageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ClassifyExitCode maps a workload exit code to its retry class.
//
// Pre-conditions: exitCode is the code the workload terminated with (negative
// codes and codes above 255 are accepted and land in the unknown class unless
// they match a contract code); runtimeOOMKilled is the runtime's own OOM
// verdict and must not be inferred from exitCode by the caller.
// Post-conditions: returns ExitClassSuccess only when exitCode equals
// ExitCodeSuccess and runtimeOOMKilled is false; ExitClassOOMDowngrade when
// exitCode equals ExitCodeTempFailOOM or runtimeOOMKilled is true;
// ExitClassNonRetryable for ExitCodeInvalidArgs and ExitCodeDataErr;
// ExitClassRetryable for ExitCodeUnavailable; ExitClassUnknown otherwise. The
// mapping is deterministic, total and free of side effects.
func ClassifyExitCode(exitCode int, runtimeOOMKilled bool) ExitClass {
	switch {
	case exitCode == ExitCodeSuccess && !runtimeOOMKilled:
		return ExitClassSuccess
	case exitCode == ExitCodeTempFailOOM || runtimeOOMKilled:
		return ExitClassOOMDowngrade
	case exitCode == ExitCodeInvalidArgs || exitCode == ExitCodeDataErr:
		return ExitClassNonRetryable
	case exitCode == ExitCodeUnavailable:
		return ExitClassRetryable
	default:
		return ExitClassUnknown
	}
}

// ErrorForExit builds the structured failure for a stage execution.
//
// Pre-conditions: exitCode and runtimeOOMKilled are the observations reported
// by the runtime for a completed workload; stderrTail may be empty, untrimmed
// or arbitrarily long.
// Post-conditions: returns nil when ClassifyExitCode reports ExitClassSuccess;
// otherwise returns a *StageError whose Class is that class and whose Cause
// wraps ErrStageOOM for ExitClassOOMDowngrade, ErrStageNonRetryable for
// ExitClassNonRetryable, ErrStageRetryable for ExitClassRetryable and
// ErrStageFailed for ExitClassUnknown or any unrecognized class. OOMKilled is
// true when the runtime reported an OOM kill or exitCode equals
// ExitCodeTempFailOOM, and StderrTail is stderrTail trimmed of surrounding
// whitespace then truncated to at most maxStderrTailBytes bytes.
func ErrorForExit(stage StageKind, exitCode int, runtimeOOMKilled bool, stderrTail string) error {
	class := ClassifyExitCode(exitCode, runtimeOOMKilled)
	var cause error
	switch class {
	case ExitClassSuccess:
		return nil
	case ExitClassOOMDowngrade:
		cause = ErrStageOOM
	case ExitClassNonRetryable:
		cause = ErrStageNonRetryable
	case ExitClassRetryable:
		cause = ErrStageRetryable
	default:
		cause = ErrStageFailed
	}
	return &StageError{
		Stage:      stage,
		ExitCode:   exitCode,
		OOMKilled:  runtimeOOMKilled || exitCode == ExitCodeTempFailOOM,
		Class:      class,
		StderrTail: truncateBytes(strings.TrimSpace(stderrTail), maxStderrTailBytes),
		Cause:      cause,
	}
}

// ProgressEvent is one progress record emitted by a running stage on stdout.
//
// Pre-conditions: values are only produced by ParseProgressLine from lines the
// workload printed, so every field is untrusted input.
// Post-conditions: Type is "progress" for events accepted by ParseProgressLine,
// Scene is the scene being processed, Step and TotalSteps track the per-scene
// work counter, MemGiB and ElapsedSec are the workload's self-reported memory
// and wall-clock usage, and Message carries the human-readable detail.
type ProgressEvent struct {
	Type       string  `json:"type"`
	Stage      string  `json:"stage"`
	Scene      int     `json:"scene"`
	Step       int     `json:"step"`
	TotalSteps int     `json:"total_steps"`
	MemGiB     float64 `json:"mem_gib"`
	ElapsedSec float64 `json:"elapsed_sec"`
	Message    string  `json:"message"`
}

// ParseProgressLine decodes a workload stdout line into a ProgressEvent.
//
// Pre-conditions: line is a single line of workload output, possibly carrying
// leading or trailing whitespace or a trailing CR; it is never modified.
// Post-conditions: returns (event, true) if and only if the trimmed line starts
// with '{', decodes as JSON without error and decodes to Type "progress";
// otherwise returns the zero event and false. Plain text lines, JSON documents
// of another type and malformed JSON are all rejected rather than escalated.
func ParseProgressLine(line string) (ProgressEvent, bool) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "{") {
		return ProgressEvent{}, false
	}
	var event ProgressEvent
	if err := json.Unmarshal([]byte(trimmed), &event); err != nil {
		return ProgressEvent{}, false
	}
	if event.Type != progressEventType {
		return ProgressEvent{}, false
	}
	return event, true
}

// HeartbeatDetail renders the event as the compact string handed to the
// heartbeat callback.
//
// Pre-conditions: none; e may be a zero value.
// Post-conditions: returns a single-line compact JSON object that preserves
// Type, contains no newline or tab characters so it stays safe to log, and is
// never empty.
func (e ProgressEvent) HeartbeatDetail() string {
	encoded, err := json.Marshal(e)
	if err != nil {
		// ProgressEvent only holds JSON-encodable scalar fields, so this path
		// is unreachable in practice; keep the fallback non-empty and valid.
		return `{"type":"progress"}`
	}
	return string(encoded)
}

// StageOutputMeta describes one artifact a stage published to the object store.
//
// Pre-conditions: values are decoded from an untrusted stage result manifest.
// Post-conditions: Key is the object key, SHA256 is the hex digest the stage
// computed for the payload, and SizeBytes is the payload size in bytes.
type StageOutputMeta struct {
	Key       string `json:"key"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// StageResultManifest is the JSON document a stage publishes at
// StageSpec.ResultS3Key when it finishes.
//
// Pre-conditions: values are decoded from untrusted object store content and
// must be re-validated by the caller before being trusted.
// Post-conditions: ExitCode is the code the workload exited with,
// DurationSeconds and PeakMemoryGiB are the workload's own measurements,
// ModelUsed names the model checkpoint that served the request, and Outputs
// maps a logical output name to its object metadata.
type StageResultManifest struct {
	ExitCode        int                        `json:"exit_code"`
	DurationSeconds float64                    `json:"duration_seconds"`
	PeakMemoryGiB   float64                    `json:"peak_memory_gib"`
	ModelUsed       string                     `json:"model_used"`
	Outputs         map[string]StageOutputMeta `json:"outputs"`
}

// ToStageResult projects the manifest onto the runner-facing StageResult.
//
// Pre-conditions: none; m may be the zero value.
// Post-conditions: returns a StageResult carrying the manifest's exit code,
// duration, peak memory and model. OutputKeys is a freshly allocated deep copy
// of the logical name to output key mapping that shares no storage with
// m.Outputs, and is nil when and only when m publishes no outputs, so callers
// can never alias or mutate the manifest.
func (m StageResultManifest) ToStageResult() StageResult {
	result := StageResult{
		ExitCode:        m.ExitCode,
		DurationSeconds: m.DurationSeconds,
		PeakMemoryGiB:   m.PeakMemoryGiB,
		ModelUsed:       m.ModelUsed,
	}
	if len(m.Outputs) == 0 {
		return result
	}
	result.OutputKeys = make(map[string]string, len(m.Outputs))
	for name, meta := range m.Outputs {
		result.OutputKeys[name] = meta.Key
	}
	return result
}

// BuildWorkloadName derives the platform workload name for a stage.
//
// Pre-conditions: stage must satisfy StageKind.Valid for a readable name;
// runID is any identifier and may contain characters outside the allowed set,
// which are sanitized away; sceneNumber is a scene index where 0 means "not
// scene scoped".
// Post-conditions: returns "yt-<stage>-<short_id>" where short_id is built from
// the sanitized runID, then the scene number as "s<n>" when sceneNumber is
// greater than zero, and finally an 8-character lowercase hex sha256 suffix of
// "<stage>:<runID>:<sceneNumber>". The result is strictly lowercase
// [a-z0-9-], is separated by single '-', starts and ends with an alphanumeric
// character, is at most maxWorkloadNameLen bytes long, and two distinct
// (stage, runID, sceneNumber) triples produce distinct names because the digest
// is computed from the raw, unsanitized inputs. The call is pure.
func BuildWorkloadName(stage StageKind, runID string, sceneNumber int) string {
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%d", string(stage), runID, sceneNumber)))
	suffix := hex.EncodeToString(digest[:])[:workloadNameSuffixLen]

	// Components whose size is bounded by the contract and that must survive
	// intact; the digest is appended last so it is never sacrificed to a long
	// run id.
	parts := []string{workloadNamePrefix, strings.ToLower(string(stage))}
	if sceneNumber > 0 {
		parts = append(parts, fmt.Sprintf("s%d", sceneNumber))
	}
	parts = append(parts, suffix)

	fixedLen := len(suffix)
	for _, part := range parts {
		fixedLen += len(part) + 1 // component plus its separating '-'
	}
	// fixedLen now assumes an extra component (the run id) is inserted; the
	// digest keeps priority, so the run id is shortened to whatever fits.
	if budget := maxWorkloadNameLen - fixedLen; budget > 0 {
		if sanitized := sanitizeNameComponent(runID); sanitized != "" {
			if len(sanitized) > budget {
				sanitized = sanitized[:budget]
			}
			parts = insertBeforeSuffix(parts, sanitized)
		}
	}

	// Drop empty components (an empty stage or a fully sanitized run id) so the
	// joined name never carries repeated or leading/trailing separators.
	kept := parts[:0]
	for _, part := range parts {
		if part != "" {
			kept = append(kept, part)
		}
	}
	name := strings.Join(kept, "-")
	if name == workloadNamePrefix || name == "" {
		// Degenerate inputs (empty stage and empty run id) still need a name
		// that carries the digest so distinct calls stay distinct.
		name = workloadNamePrefix + "-" + suffix
	}
	if len(name) > maxWorkloadNameLen {
		// Unreachable for contract-valid inputs; guarantees the length bound
		// even if a caller passes an out-of-contract stage string.
		name = strings.Trim(name[:maxWorkloadNameLen], "-")
	}
	return name
}

// insertBeforeSuffix inserts component just before the trailing digest
// component of parts.
//
// Pre-conditions: parts must be non-empty and its last element is the digest
// component; component must already be sanitized and length-clamped. parts is
// not required to be freshly allocated but is never aliased by the result.
// Post-conditions: returns a new slice equal to parts with component inserted at
// index len(parts)-1, leaving the caller's slice untouched.
func insertBeforeSuffix(parts []string, component string) []string {
	out := make([]string, 0, len(parts)+1)
	out = append(out, parts[:len(parts)-1]...)
	out = append(out, component)
	return append(out, parts[len(parts)-1])
}

// validateOpaqueToken checks a single-token spec field (run id, image
// reference).
//
// Pre-conditions: value is the raw field value; field is the human-readable
// field name used in the error message.
// Post-conditions: returns nil only if value is non-empty after trimming and
// contains no whitespace (unicode.IsSpace) and no ASCII control character
// (below 0x20 or 0x7f); otherwise names the field and the violation.
func validateOpaqueToken(value, field string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	for _, r := range value {
		if unicode.IsSpace(r) {
			return fmt.Errorf("%s must not contain whitespace", field)
		}
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%s must not contain control character U+%04X", field, r)
		}
	}
	return nil
}

// truncateBytes clamps s to at most n leading bytes.
//
// Pre-conditions: n must be non-negative; s may be any string, including one
// that is not valid UTF-8.
// Post-conditions: returns s unchanged when len(s) <= n, otherwise the first n
// bytes of s. The result never exceeds n bytes and never reorders content.
func truncateBytes(s string, n int) string {
	if n < 0 {
		return ""
	}
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// sanitizeNameComponent reduces an arbitrary identifier to a single lowercase
// [a-z0-9] run.
//
// Pre-conditions: s may be any string, including the empty string and non-ASCII
// content.
// Post-conditions: returns a possibly empty string containing only ASCII
// letters (lowercased) and digits, with no separators, so it is safe to embed
// in a Docker or DNS label.
func sanitizeNameComponent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(s) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		}
	}
	return b.String()
}
