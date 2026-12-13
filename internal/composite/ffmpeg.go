package composite

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// Video, audio and loudness defaults applied by the FFmpeg 8.0.1 compositor.
// Pre-conditions: none; these are compile-time pipeline invariants.
// Post-conditions: callers receive consistent 1080x1920@30fps H.264 and -14 LUFS AAC settings.
const (
	TargetFPS                 = 30
	DefaultCRF                = 20
	DefaultPreset             = "slow"
	DefaultVideoProfile       = "high"
	DefaultVideoLevel         = "4.2"
	DefaultAudioBitrate       = "192k"
	DefaultAudioSampleRate    = 48000
	DefaultBGMVolume          = 0.35
	DefaultSidechainAttackMS  = 40.0
	DefaultSidechainReleaseMS = 350.0
)

// Sentinel errors returned by compositor validation and process execution.
// Pre-conditions: none.
// Post-conditions: callers can classify failures via errors.Is without parsing error text.
var (
	ErrInvalidRequest = errors.New("composite: invalid composite request")
	ErrFFmpegFailed   = errors.New("composite: ffmpeg execution failed")
)

// CommandRunner abstracts process execution so tests can stub ffmpeg invocations.
// Pre-conditions: ctx is non-nil; name is a program resolvable by the runner; args are already tokenized.
// Post-conditions: stdout and stderr hold the captured streams and err is non-nil only when the process failed or ctx ended.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (stdout []byte, stderr []byte, err error)
}

// ExecRunner is the default CommandRunner backed by os/exec.
// Pre-conditions: the calling goroutine keeps ctx alive for the duration of Run.
// Post-conditions: Run returns whatever ffmpeg wrote, with buffers allocated even on failure.
type ExecRunner struct{}

// Run executes name with args, capturing both output streams.
// Pre-conditions: ctx is non-nil; name and args are safe to pass to exec.CommandContext.
// Post-conditions: stdout/stderr contain the full captured bytes; err wraps the exit failure when the process exits non-zero.
func (ExecRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.Bytes(), stderr.Bytes(), err
	}
	return stdout.Bytes(), stderr.Bytes(), nil
}

// CompositeRequest describes a single deterministic render of the finished short.
// Pre-conditions: paths are local filesystem paths visible to the ffmpeg process.
// Post-conditions: Validate reports precisely the malformed field combinations rejected by the pipeline.
type CompositeRequest struct {
	Clips              []string
	NarrationPath      string
	BGMPath            string
	SubtitlesPath      string
	LUTPath            string
	FontsDir           string
	OutputVideoPath    string
	ContactSheetPath   string
	ContactSheetInputs []string
	AudioEnvelopePath  string
	EnvelopeBuckets    int
	CRF                int
	Preset             string
	BGMVolume          float64
}

// Validate checks the request invariants required before any process is spawned.
// Pre-conditions: r is a value copy of the caller's request; no files need to exist yet.
// Post-conditions: nil is returned only when every required path is set, the LUT ends in .cube, CRF is in [0,51], BGMVolume is non-negative and EnvelopeBuckets is within [0,MaxEnvelopeBuckets]; otherwise an error wrapping ErrInvalidRequest is returned.
func (r CompositeRequest) Validate() error {
	if len(r.Clips) == 0 {
		return fmt.Errorf("%w: at least one clip is required", ErrInvalidRequest)
	}
	for i, clip := range r.Clips {
		if strings.TrimSpace(clip) == "" {
			return fmt.Errorf("%w: clip %d is blank", ErrInvalidRequest, i)
		}
	}
	if strings.TrimSpace(r.NarrationPath) == "" {
		return fmt.Errorf("%w: narration path is blank", ErrInvalidRequest)
	}
	if strings.TrimSpace(r.SubtitlesPath) == "" {
		return fmt.Errorf("%w: subtitles path is blank", ErrInvalidRequest)
	}
	if strings.TrimSpace(r.LUTPath) == "" {
		return fmt.Errorf("%w: lut path is blank", ErrInvalidRequest)
	}
	if !strings.HasSuffix(strings.ToLower(r.LUTPath), ".cube") {
		return fmt.Errorf("%w: lut path %q must end in .cube", ErrInvalidRequest, r.LUTPath)
	}
	if strings.TrimSpace(r.OutputVideoPath) == "" {
		return fmt.Errorf("%w: output video path is blank", ErrInvalidRequest)
	}
	if r.CRF < 0 || r.CRF > 51 {
		return fmt.Errorf("%w: crf %d out of range [0,51]", ErrInvalidRequest, r.CRF)
	}
	if r.BGMVolume < 0 {
		return fmt.Errorf("%w: bgm volume %v must be >= 0", ErrInvalidRequest, r.BGMVolume)
	}
	if r.EnvelopeBuckets < 0 || r.EnvelopeBuckets > MaxEnvelopeBuckets {
		return fmt.Errorf("%w: envelope buckets %d out of range [0,%d]", ErrInvalidRequest, r.EnvelopeBuckets, MaxEnvelopeBuckets)
	}
	return nil
}

// CompositeResult is the evidence bundle produced by a successful Composite call.
// Pre-conditions: produced only by Compositor.Composite after ffmpeg exited successfully.
// Post-conditions: OutputVideoPath exists on disk with VideoSizeBytes > 0 and FilterComplex/FFmpegArgs match the invocation performed.
type CompositeResult struct {
	OutputVideoPath string
	VideoSizeBytes  int64
	FilterComplex   string
	FFmpegArgs      []string
	ASSReport       *ASSReport
	ContactSheet    *ContactSheetResult
	AudioEnvelope   *AudioEnvelope
}

// ResolveLUTPath maps brand tokens onto a LUT file inside a managed directory.
// Pre-conditions: lutDir is a directory owned by the pipeline; tokens.LUTName is a bare filename from configuration.
// Post-conditions: on success the returned path is filepath.Join(lutDir, tokens.LUTName) with a .cube suffix; on failure an error wrapping ErrInvalidRequest explains the rejected token.
func ResolveLUTPath(lutDir string, tokens config.BrandTokens) (string, error) {
	if strings.TrimSpace(lutDir) == "" {
		return "", fmt.Errorf("%w: lut directory is blank", ErrInvalidRequest)
	}
	name := strings.TrimSpace(tokens.LUTName)
	if name == "" {
		return "", fmt.Errorf("%w: lut name is blank", ErrInvalidRequest)
	}
	if !strings.HasSuffix(strings.ToLower(name), ".cube") {
		return "", fmt.Errorf("%w: lut name %q must end in .cube", ErrInvalidRequest, name)
	}
	if strings.ContainsAny(name, `/\`) || strings.Contains(name, "..") {
		return "", fmt.Errorf("%w: lut name %q must be a bare filename", ErrInvalidRequest, name)
	}
	return filepath.Join(lutDir, name), nil
}

// Option customises a Compositor before it is used.
// Pre-conditions: the option closure must only mutate Compositor fields.
// Post-conditions: applying the option leaves the Compositor usable by NewCompositor.
type Option func(*Compositor)

// WithFFmpegBinary overrides the ffmpeg executable path.
// Pre-conditions: bin is a non-blank path or executable name.
// Post-conditions: the Compositor invokes bin instead of the default "ffmpeg".
func WithFFmpegBinary(bin string) Option {
	return func(c *Compositor) {
		if strings.TrimSpace(bin) != "" {
			c.ffmpegBin = bin
		}
	}
}

// WithCommandRunner overrides process execution, typically to inject a fake runner.
// Pre-conditions: runner is non-nil.
// Post-conditions: every ffmpeg invocation performed by the Compositor goes through runner.
func WithCommandRunner(runner CommandRunner) Option {
	return func(c *Compositor) {
		if runner != nil {
			c.runner = runner
		}
	}
}

// Compositor renders requests with a configured ffmpeg binary and runner.
// Pre-conditions: ffmpegBin is non-blank and runner is non-nil.
// Post-conditions: the zero value is not valid; always construct via NewCompositor.
type Compositor struct {
	ffmpegBin string
	runner    CommandRunner
}

// NewCompositor builds a Compositor applying opts over pipeline defaults.
// Pre-conditions: opts may be empty; any supplied option must be non-nil.
// Post-conditions: ffmpegBin defaults to "ffmpeg" and runner defaults to ExecRunner{}; an error wrapping ErrInvalidRequest is returned if an option left the struct unusable.
func NewCompositor(opts ...Option) (*Compositor, error) {
	c := &Compositor{ffmpegBin: "ffmpeg", runner: ExecRunner{}}
	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("%w: nil option", ErrInvalidRequest)
		}
		opt(c)
	}
	if strings.TrimSpace(c.ffmpegBin) == "" {
		return nil, fmt.Errorf("%w: ffmpeg binary is blank", ErrInvalidRequest)
	}
	if c.runner == nil {
		return nil, fmt.Errorf("%w: command runner is nil", ErrInvalidRequest)
	}
	return c, nil
}

// EscapeFilterPath quotes a path for use inside an ffmpeg filtergraph value.
// Pre-conditions: p is a filesystem path that may contain separators, colons or quotes.
// Post-conditions: the result is a single-quoted token safe to embed in a filter argument.
func EscapeFilterPath(p string) string {
	esc := strings.ReplaceAll(p, `\`, `\\`)
	esc = strings.ReplaceAll(esc, `:`, `\:`)
	esc = strings.ReplaceAll(esc, `'`, `'\\\''`)
	return "'" + esc + "'"
}

// BuildFilterComplex renders the filtergraph string for a request.
// Pre-conditions: req must satisfy Validate and describe clips plus a narration stream.
// Post-conditions: the returned graph always exposes [vout] and [aout]; the LUT and ASS filters are applied after concatenation and before the video output label, and the audio branch uses sidechain ducking only when BGMPath is set.
func BuildFilterComplex(req CompositeRequest) (string, error) {
	if err := req.Validate(); err != nil {
		return "", err
	}
	n := len(req.Clips)
	scale := "scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,setsar=1,fps=30,format=yuv420p"
	var video string
	if n == 1 {
		video = fmt.Sprintf("[0:v]%s[vcat]", scale)
	} else {
		parts := make([]string, 0, n+1)
		refs := make([]string, 0, n)
		for i := 0; i < n; i++ {
			parts = append(parts, fmt.Sprintf("[%d:v]%s[v%d]", i, scale, i))
			refs = append(refs, fmt.Sprintf("[v%d]", i))
		}
		parts = append(parts, fmt.Sprintf("%sconcat=n=%d:v=1:a=0[vcat]", strings.Join(refs, ""), n))
		video = strings.Join(parts, ";")
	}

	lut := fmt.Sprintf("[vcat]lut3d=file=%s:interp=tetrahedral,ass=filename=%s", EscapeFilterPath(req.LUTPath), EscapeFilterPath(req.SubtitlesPath))
	if strings.TrimSpace(req.FontsDir) != "" {
		lut += ":fontsdir=" + EscapeFilterPath(req.FontsDir)
	}
	lut += "[vout]"

	narrIdx := n
	bgmIdx := n + 1
	var audio string
	if strings.TrimSpace(req.BGMPath) != "" {
		vol := req.BGMVolume
		if vol <= 0 {
			vol = DefaultBGMVolume
		}
		audio = fmt.Sprintf(
			"[%d:a]aresample=%d,aformat=sample_fmts=fltp:channel_layouts=stereo,asplit=2[narr_sc][narr_mix];"+
				"[%d:a]aresample=%d,aformat=sample_fmts=fltp:channel_layouts=stereo,volume=%s[bgm_in];"+
				"[bgm_in][narr_sc]sidechaincompress=threshold=%v:ratio=%v:attack=%d:release=%d[bgm_duck];"+
				"[narr_mix][bgm_duck]amix=inputs=2:duration=first:dropout_transition=2:normalize=0[amixed];"+
				"[amixed]loudnorm=I=%v:TP=%v:LRA=%v[aout]",
			narrIdx, DefaultAudioSampleRate,
			bgmIdx, DefaultAudioSampleRate,
			strconv.FormatFloat(vol, 'g', -1, 64),
			DefaultSidechainThreshold, DefaultSidechainRatio,
			int(DefaultSidechainAttackMS), int(DefaultSidechainReleaseMS),
			TargetLoudnormI, TargetLoudnormTP, TargetLoudnormLRA,
		)
	} else {
		audio = fmt.Sprintf(
			"[%d:a]aresample=%d,aformat=sample_fmts=fltp:channel_layouts=stereo,loudnorm=I=%v:TP=%v:LRA=%v[aout]",
			narrIdx, DefaultAudioSampleRate, TargetLoudnormI, TargetLoudnormTP, TargetLoudnormLRA,
		)
	}

	return strings.Join([]string{video, lut, audio}, ";"), nil
}

// BuildFFmpegArgs assembles the full argv for the composite render.
// Pre-conditions: req must satisfy Validate; CRF 0 and a blank Preset are treated as "use defaults".
// Post-conditions: args start with "-y", contain one -i per clip, the narration -i, an optional looped BGM -i, then the filtergraph, mapped [vout]/[aout], libx264/aac encoding flags, faststart, -shortest and the output path; the second return value is the filtergraph used.
func BuildFFmpegArgs(req CompositeRequest) ([]string, string, error) {
	fc, err := BuildFilterComplex(req)
	if err != nil {
		return nil, "", err
	}
	crf := req.CRF
	if crf == 0 {
		crf = DefaultCRF
	}
	preset := req.Preset
	if strings.TrimSpace(preset) == "" {
		preset = DefaultPreset
	}

	args := []string{"-y"}
	for _, clip := range req.Clips {
		args = append(args, "-i", clip)
	}
	args = append(args, "-i", req.NarrationPath)
	if strings.TrimSpace(req.BGMPath) != "" {
		args = append(args, "-stream_loop", "-1", "-i", req.BGMPath)
	}
	args = append(args,
		"-filter_complex", fc,
		"-map", "[vout]",
		"-map", "[aout]",
		"-c:v", "libx264",
		"-crf", strconv.Itoa(crf),
		"-preset", preset,
		"-profile:v", DefaultVideoProfile,
		"-level", DefaultVideoLevel,
		"-pix_fmt", "yuv420p",
		"-c:a", "aac",
		"-b:a", DefaultAudioBitrate,
		"-ar", strconv.Itoa(DefaultAudioSampleRate),
		"-movflags", "+faststart",
		"-shortest",
		req.OutputVideoPath,
	)
	return args, fc, nil
}

// GenerateContactSheet renders a montage of the given inputs.
// Pre-conditions: ctx is non-nil; inputs is non-empty; outputPath is writable.
// Post-conditions: on success a ContactSheetResult describing outputPath is returned, otherwise the underlying error is propagated.
func (c *Compositor) GenerateContactSheet(ctx context.Context, inputs []string, outputPath string) (*ContactSheetResult, error) {
	return generateContactSheet(ctx, c.runner.Run, c.ffmpegBin, inputs, outputPath)
}

// GenerateAudioEnvelope renders the narration-vs-mix loudness envelope sample.
// Pre-conditions: ctx is non-nil; narrationPath and mixPath exist; buckets is within [0,MaxEnvelopeBuckets].
// Post-conditions: on success an AudioEnvelope written to outputPath is returned, otherwise the underlying error is propagated.
func (c *Compositor) GenerateAudioEnvelope(ctx context.Context, narrationPath, mixPath, outputPath string, buckets int) (*AudioEnvelope, error) {
	return generateAudioEnvelope(ctx, c.runner.Run, c.ffmpegBin, narrationPath, mixPath, outputPath, buckets)
}

// Composite renders the request end to end and collects the QC artefacts.
// Pre-conditions: ctx is non-nil; req satisfies Validate; the subtitles ASS file and LUT file exist on disk.
// Post-conditions: on success the output video exists with a positive size, ASSReport is populated, and ContactSheet/AudioEnvelope are set when their target paths were requested; on failure no partial success is reported and errors wrap ErrFFmpegFailed for process or artefact problems.
func (c *Compositor) Composite(ctx context.Context, req CompositeRequest) (*CompositeResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: context: %v", ErrFFmpegFailed, err)
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}
	assReport, err := ValidateASSFile(req.SubtitlesPath)
	if err != nil {
		return nil, err
	}
	lutInfo, err := os.Stat(req.LUTPath)
	if err != nil {
		return nil, fmt.Errorf("%w: lut %s: %v", ErrInvalidRequest, req.LUTPath, err)
	}
	if lutInfo.Size() <= 0 {
		return nil, fmt.Errorf("%w: lut %s is empty", ErrInvalidRequest, req.LUTPath)
	}

	args, fc, err := BuildFFmpegArgs(req)
	if err != nil {
		return nil, err
	}
	if _, stderr, runErr := c.runner.Run(ctx, c.ffmpegBin, args...); runErr != nil {
		return nil, fmt.Errorf("%w: %v: %s", ErrFFmpegFailed, runErr, tail(stderr, 512))
	}
	info, err := os.Stat(req.OutputVideoPath)
	if err != nil {
		return nil, fmt.Errorf("%w: output %s missing: %v", ErrFFmpegFailed, req.OutputVideoPath, err)
	}
	if info.Size() <= 0 {
		return nil, fmt.Errorf("%w: output %s is empty", ErrFFmpegFailed, req.OutputVideoPath)
	}

	res := &CompositeResult{
		OutputVideoPath: req.OutputVideoPath,
		VideoSizeBytes:  info.Size(),
		FilterComplex:   fc,
		FFmpegArgs:      args,
		ASSReport:       assReport,
	}
	if strings.TrimSpace(req.ContactSheetPath) != "" {
		inputs := req.ContactSheetInputs
		if len(inputs) == 0 {
			inputs = req.Clips
		}
		sheet, sheetErr := c.GenerateContactSheet(ctx, inputs, req.ContactSheetPath)
		if sheetErr != nil {
			return nil, fmt.Errorf("%w: contact sheet: %v", ErrFFmpegFailed, sheetErr)
		}
		res.ContactSheet = sheet
	}
	if strings.TrimSpace(req.AudioEnvelopePath) != "" {
		env, envErr := c.GenerateAudioEnvelope(ctx, req.NarrationPath, req.OutputVideoPath, req.AudioEnvelopePath, req.EnvelopeBuckets)
		if envErr != nil {
			return nil, fmt.Errorf("%w: audio envelope: %v", ErrFFmpegFailed, envErr)
		}
		res.AudioEnvelope = env
	}
	return res, nil
}

// tail returns at most the last n bytes of b as a string.
// Pre-conditions: n >= 0.
// Post-conditions: the returned string is b truncated to its trailing n bytes without copying when b is already short.
func tail(b []byte, n int) string {
	if n <= 0 || len(b) <= n {
		return string(b)
	}
	return string(b[len(b)-n:])
}
