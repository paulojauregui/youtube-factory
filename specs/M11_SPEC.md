# Milestone M11 Specification: FFmpeg 8.0.1 Compositor, LUT, -14 LUFS, Safe-Zone QA & Contact Sheet

**Target Worktree:** `/tmp/agy-worktrees/youtube-factory-M11`
**Branch:** current checked-out worktree branch (`agy-wt/M11`)
**Primary Owner:** `@spark-coder`
**Target Files:**
- `internal/composite/safezone.go`
- `internal/composite/safezone_ass.go`
- `internal/composite/contact_sheet.go`
- `internal/composite/envelope.go`
- `internal/composite/ffmpeg.go`
- `internal/composite/safezone_test.go`
- `internal/composite/ffmpeg_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/composite && go vet ./internal/composite/... && go test -v -race ./internal/composite/...
```

---

## 1. Module & Dependency Contract

- Module path: `github.com/paulojauregui/youtube-factory` (`go 1.27`).
- Package: `composite` (`internal/composite`).
- Do NOT modify `go.mod` or `go.sum`; zero new external dependencies are required.
- Allowed imports: Go standard library only (`bytes`, `context`, `encoding/binary`, `encoding/json`, `errors`, `fmt`, `image`, `image/color`, `image/draw`, `image/jpeg`, `image/png`, `math`, `os`, `os/exec`, `path/filepath`, `strconv`, `strings`, `testing`, `unicode/utf8`) plus `github.com/paulojauregui/youtube-factory/internal/config` (for `config.BrandTokens` in `ResolveLUTPath`).
- Zero external test/mock libraries (`testify`, `gomock`, etc. are prohibited); use pure Go `testing`, `image`, `image/png`, and `os/exec`.

---

## 2. General Engineering Invariants

1. **Design by Contract (DbC):** Every exported type, constant block, sentinel error block, constructor, function, and method in `internal/composite` MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
2. **Zero Emojis:** No emojis anywhere in source code, comments, error messages, or tests.
3. **Concurrency Safety:** `*Compositor` is immutable after construction and safe for concurrent calls across goroutines.
4. **Fail-Fast Validation:** `Compositor.Composite` MUST run `ValidateASSFile` before executing FFmpeg so invalid subtitle geometry fails immediately with `*SafeZoneError` without wasting CPU cycles.

---

## 3. Safe-Zone QA Contract (`internal/composite/safezone.go`)

### 3.1 Constants
Frame and dead-zone geometry (`1080x1920`, origin `(0,0)` at top-left, `+x` right, `+y` down), plus ASS subtitle invariants:
```go
const (
	FrameWidth  = 1080
	FrameHeight = 1920

	TopDeadZoneMaxY    = 220
	BottomDeadZoneMinY = 1500
	RightDeadZoneMinX  = 900
	RightRailMinY      = 860
	RightRailMaxY      = 1500
	LeftOverscanMaxX   = 72

	RequiredASSAlignment = 2
	MinASSMarginL        = 180
	MinASSMarginR        = 180
	MinASSMarginV        = 480
	MaxASSLinesPerEvent  = 2
	SoftMaxASSLineChars  = 16
	HardMaxASSLineChars  = 18

	DefaultOverlayAlphaThreshold uint8 = 16
)
```

### 3.2 Sentinel Error & Violation Types
- `var ErrSafeZoneViolation = errors.New("composite: safe-zone violation")`
- `SafeZoneViolation`:
  ```go
  type SafeZoneViolation struct {
  	Rule     string `json:"rule"`
  	Location string `json:"location"`
  	Message  string `json:"message"`
  }
  ```
- `SafeZoneError`:
  ```go
  type SafeZoneError struct {
  	Violations []SafeZoneViolation
  }
  ```
  - `(e *SafeZoneError) Error() string`: deterministic summary listing violations (`location [rule]: message`); handles nil receiver or empty slice cleanly.
  - `(e *SafeZoneError) Unwrap() error`: returns `ErrSafeZoneViolation` so `errors.Is(err, ErrSafeZoneViolation)` is always `true`.

### 3.3 Geometry & Pillow Pixel-Bounds Types and Functions
- `Rect`:
  ```go
  type Rect struct {
  	X      int `json:"x"`
  	Y      int `json:"y"`
  	Width  int `json:"width"`
  	Height int `json:"height"`
  }
  ```
  - `(r Rect) Right() int`: returns `r.X + r.Width`.
  - `(r Rect) Bottom() int`: returns `r.Y + r.Height`.
  - `(r Rect) Empty() bool`: returns `r.Width <= 0 || r.Height <= 0`.
- `PillowTextLayout`:
  ```go
  type PillowTextLayout struct {
  	FrameWidth    int    `json:"frame_width"`
  	FrameHeight   int    `json:"frame_height"`
  	HeadlineBoxes []Rect `json:"headline_boxes"`
  	SeriesBadge   *Rect  `json:"series_badge,omitempty"`
  }
  ```
- `ValidateTextBox(location string, box Rect) []SafeZoneViolation`:
  - Rejects empty/negative box (`Width <= 0 || Height <= 0`).
  - Rejects out-of-frame bounds (`X < 0 || Y < 0 || Right() > FrameWidth || Bottom() > FrameHeight`).
  - Rejects left overscan (`X < LeftOverscanMaxX`).
  - Rejects top dead zone (`Y < TopDeadZoneMaxY`).
  - Rejects bottom dead zone (`Bottom() > BottomDeadZoneMinY`).
  - Rejects right dead zone (`Right() > RightDeadZoneMinX`).
- `ValidatePillowLayout(layout PillowTextLayout) error`:
  - Asserts `FrameWidth == FrameWidth (1080)`, `FrameHeight == FrameHeight (1920)`.
  - Asserts `len(HeadlineBoxes) >= 1` and `len(HeadlineBoxes) <= 3`.
  - Validates every element of `HeadlineBoxes` (location `"headline_line_1"`, etc.) and optional `SeriesBadge` (location `"series_badge"`) via `ValidateTextBox`.
  - Returns `*SafeZoneError` wrapping `ErrSafeZoneViolation` if any violation exists; otherwise `nil`.
- `ValidateOverlayPixels(img image.Image, alphaThreshold uint8) error` and `ValidateOverlayPNGFile(path string, alphaThreshold uint8) error`:
  - Asserts `img != nil` and `img.Bounds().Dx() == FrameWidth && img.Bounds().Dy() == FrameHeight`.
  - Iterates over all pixels; converts alpha `_, _, _, a := img.At(px, py).RGBA()`, `a8 := uint8(a >> 8)`. For pixels with `a8 > alphaThreshold`, normalizes coordinates `x = px - bounds.Min.X`, `y = py - bounds.Min.Y` and checks:
    - `y < TopDeadZoneMaxY` (top dead zone)
    - `y >= BottomDeadZoneMinY` (bottom dead zone)
    - `x >= RightDeadZoneMinX` (right dead zone)
    - `x < LeftOverscanMaxX` (left overscan)
  - Aggregates at most one violation per violated dead-zone region (recording count and first offending `(x, y)` coordinate) and returns `*SafeZoneError` if any violation occurred.
  - `ValidateOverlayPNGFile` opens and decodes PNG via `png.Decode` and delegates to `ValidateOverlayPixels`.

### 3.4 ASS Subtitle Parser & Validator
- `ASSStyle`:
  ```go
  type ASSStyle struct {
  	Name      string
  	FontName  string
  	FontSize  float64
  	Alignment int
  	MarginL   int
  	MarginR   int
  	MarginV   int
  }
  ```
- `ASSReport`:
  ```go
  type ASSReport struct {
  	PlayResX      int
  	PlayResY      int
  	Styles        map[string]ASSStyle
  	DialogueCount int
  	Warnings      []string
  }
  ```
- `ValidateASS(content string) (*ASSReport, error)` and `ValidateASSFile(path string) (*ASSReport, error)`:
  - Strips leading UTF-8 BOM (`\xef\xbb\xbf`) and `\r`.
  - Parses `[Script Info]`: requires `PlayResX == 1080` and `PlayResY == 1920`.
  - Parses `[V4+ Styles]`: reads `Format:` header dynamically (trimming whitespace) to locate `Name`, `Fontname`, `Fontsize`, `Alignment`, `MarginL`, `MarginR`, `MarginV`. Requires at least one `Style:` entry.
  - For each parsed style:
    - Asserts `Alignment == 2` (`RequiredASSAlignment`).
    - Asserts `MarginL >= 180` (`MinASSMarginL`), `MarginR >= 180` (`MinASSMarginR`), `MarginV >= 480` (`MinASSMarginV`), and `FontSize > 0`.
    - Computes `left = MarginL`, `right = PlayResX - MarginR`, `bottom = PlayResY - MarginV`: asserts `left < right`, `right <= RightDeadZoneMinX`, `bottom <= BottomDeadZoneMinY`.
    - Computes estimated 2-line block top `estTop = bottom - int(math.Ceil(float64(MaxASSLinesPerEvent)*FontSize*1.35))`; asserts `estTop >= TopDeadZoneMaxY`.
  - Parses `[Events]`: reads `Format:` header dynamically to locate `Style`, `MarginL`, `MarginR`, `MarginV`, `Text`; splits `Dialogue:` payload with `strings.SplitN(..., ",", len(cols))` so commas in `Text` stay intact.
  - For each `Dialogue:` event:
    - Resolves style (uses event `Style` if non-empty, else `"Default"`). Errors if missing.
    - Computes effective margins (`MarginL`, `MarginR`, `MarginV`): if dialogue override `!= 0`, uses dialogue margin, else style margin. Asserts `effMarginL >= 180`, `effMarginR >= 180`, `effMarginV >= 480`, `PlayResX - effMarginR <= 900`, `PlayResY - effMarginV <= 1500`.
    - Inspects ASS override blocks `{...}`:
      - Parses `\pos(x,y)` and `\move(x1,y1,x2,y2[,t1,t2])` coordinates; rejects any point with `y < 220`, `y > 1500`, `x > 900`, or `x < 72`.
      - Parses `\an<N>`; rejects if `N != 2`.
    - Strips `{...}` override blocks to compute visible text; replaces `\h` with `" "`; splits lines on `\N` and `\n`.
      - Asserts line count `<= 2` (`MaxASSLinesPerEvent`).
      - Counts trimmed runes per line (`utf8.RuneCountInString(strings.TrimSpace(line))`): rejects if `> 18` (`HardMaxASSLineChars`); appends warning to `report.Warnings` if `> 16` (`SoftMaxASSLineChars`) and `<= 18`.
      - Checks estimated dialogue bounding box (`bottom = PlayResY - effMarginV`, `top = bottom - int(math.Ceil(float64(lineCount)*style.FontSize*1.35))`, `left = effMarginL`, `right = PlayResX - effMarginR`) against `y < 220`, `y > 1500`, `x > 900`, `x < 72`.
  - Returns `(report, nil)` on zero violations, or `(report, &SafeZoneError{Violations: violations})` otherwise.

---

## 4. FFmpeg Compositor, Contact Sheet & Audio Envelope Contract (`internal/composite/ffmpeg.go`)

### 4.1 Constants & Sentinel Errors
```go
const (
	TargetFPS                 = 30
	DefaultCRF                = 20
	DefaultPreset             = "slow"
	DefaultVideoProfile       = "high"
	DefaultVideoLevel         = "4.2"
	DefaultAudioBitrate       = "192k"
	DefaultAudioSampleRate    = 48000
	DefaultBGMVolume          = 0.35
	DefaultSidechainThreshold = 0.03
	DefaultSidechainRatio     = 6.0
	DefaultSidechainAttackMS  = 40.0
	DefaultSidechainReleaseMS = 350.0
	TargetLoudnormI           = -14.0
	TargetLoudnormTP          = -1.5
	TargetLoudnormLRA         = 11.0

	ContactSheetCols     = 4
	ContactSheetRows     = 2
	ContactSheetMaxTiles = 8
	ContactSheetGutterPx = 8
	MaxContactSheetBytes = 409600

	DefaultEnvelopeBuckets   = 120
	MaxEnvelopeBuckets       = 240
	MaxEnvelopeBytes         = 16384
	EnvelopeDecodeSampleRate = 8000
)
```
Sentinel errors:
- `var ErrInvalidRequest = errors.New("composite: invalid composite request")`
- `var ErrFFmpegFailed = errors.New("composite: ffmpeg execution failed")`
- `var ErrContactSheetTooLarge = errors.New("composite: contact sheet exceeds 400KB size budget")`

### 4.2 Process Runner Interface
```go
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (stdout []byte, stderr []byte, err error)
}

type ExecRunner struct{}
```
`ExecRunner.Run` executes `exec.CommandContext(ctx, name, args...)`, capturing stdout and stderr independently.

### 4.3 Request, Result & Audio Envelope Types
- `CompositeRequest`:
  - `Clips []string` (required, `>= 1` non-empty clip paths)
  - `NarrationPath string` (required, non-empty)
  - `BGMPath string` (optional; when non-empty enables looped BGM + `sidechaincompress` ducking + `amix`)
  - `SubtitlesPath string` (required, non-empty `.ass` file)
  - `LUTPath string` (required, non-empty `.cube` file)
  - `FontsDir string` (optional directory passed as `:fontsdir=...` to `ass` filter)
  - `OutputVideoPath string` (required, non-empty `.mp4` destination)
  - `ContactSheetPath string` (optional; if non-empty, generates `2x4` `< 400 KB` contact sheet PNG)
  - `ContactSheetInputs []string` (optional; defaults to `Clips` when empty)
  - `AudioEnvelopePath string` (optional; if non-empty, generates `audio_envelope.json`)
  - `EnvelopeBuckets int` (optional; defaults to `DefaultEnvelopeBuckets` = 120; must be `<= MaxEnvelopeBuckets`)
  - `CRF int` (optional; `0` defaults to `DefaultCRF` = 20; must be `0..51`)
  - `Preset string` (optional; `""` defaults to `DefaultPreset` = `"slow"`)
  - `BGMVolume float64` (optional; `<= 0` defaults to `DefaultBGMVolume` = `0.35` when BGM is used; negative values rejected)
- `(r CompositeRequest) Validate() error`: validates required fields, `.cube` suffix on `LUTPath`, `CRF` in `0..51`, `BGMVolume >= 0`, `EnvelopeBuckets` in `0..MaxEnvelopeBuckets`. Wraps `ErrInvalidRequest`.
- `CompositeResult`:
  - `OutputVideoPath string`
  - `VideoSizeBytes int64`
  - `FilterComplex string`
  - `FFmpegArgs []string`
  - `ASSReport *ASSReport`
  - `ContactSheet *ContactSheetResult`
  - `AudioEnvelope *AudioEnvelope`
- `ContactSheetResult`:
  - `OutputPath string`
  - `Width int`
  - `Height int`
  - `TileWidth int`
  - `TileHeight int`
  - `TileCount int`
  - `SizeBytes int64`
- `AudioEnvelope`:
  ```go
  type AudioEnvelope struct {
  	SampleRateHz   int       `json:"sample_rate_hz"`
  	DurationSec    float64   `json:"duration_sec"`
  	BucketCount    int       `json:"bucket_count"`
  	BucketSec      float64   `json:"bucket_sec"`
  	TargetLUFS     float64   `json:"target_lufs"`
  	TruePeakDBTP   float64   `json:"true_peak_dbtp"`
  	LRA            float64   `json:"lra"`
  	NarrationPeaks []float64 `json:"narration_peaks"`
  	MixPeaks       []float64 `json:"mix_peaks,omitempty"`
  	DuckingGain    []float64 `json:"ducking_gain,omitempty"`
  }
  ```
- `ResolveLUTPath(lutDir string, tokens config.BrandTokens) (string, error)`:
  - Validates `lutDir != ""`, `tokens.LUTName` ends in `.cube`, and `tokens.LUTName` has no path traversal (`..`, `/`, `\`). Returns `filepath.Join(lutDir, tokens.LUTName)`.

### 4.4 Compositor, Filtergraph, Contact Sheet & Envelope Functions
- `type Option func(*Compositor)`:
  - `WithFFmpegBinary(bin string) Option`
  - `WithCommandRunner(runner CommandRunner) Option`
- `NewCompositor(opts ...Option) (*Compositor, error)`:
  - Defaults `ffmpegBin = "ffmpeg"` and `runner = ExecRunner{}`. Rejects empty binary or nil runner.
- `EscapeFilterPath(p string) string`:
  - Escapes `\` -> `\\`, `:` -> `\:`, `'` -> `'\\\''`, and wraps in single quotes `'...'`.
- `BuildFilterComplex(req CompositeRequest) (string, error)`:
  - Validates `req`.
  - Video normalization & concatenation:
    - Single clip: `[0:v]scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,setsar=1,fps=30,format=yuv420p[vcat]`
    - Multi-clip (`N > 1`): for each clip `i`: `[i:v]scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,setsar=1,fps=30,format=yuv420p[v{i}]`, followed by `[v0]...[v{N-1}]concat=n={N}:v=1:a=0[vcat]`.
  - LUT + ASS burn-in (LUT strictly BEFORE `ass`):
    - Without `FontsDir`: `[vcat]lut3d=file=<esc(LUTPath)>:interp=tetrahedral,ass=filename=<esc(SubtitlesPath)>[vout]`
    - With `FontsDir`: `[vcat]lut3d=file=<esc(LUTPath)>:interp=tetrahedral,ass=filename=<esc(SubtitlesPath)>:fontsdir=<esc(FontsDir)>[vout]`
  - Audio graph (`narrIdx = len(req.Clips)`, `bgmIdx = len(req.Clips) + 1`):
    - With `BGMPath != ""`:
      `[{narrIdx}:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,asplit=2[narr_sc][narr_mix];[{bgmIdx}:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,volume=<vol>[bgm_in];[bgm_in][narr_sc]sidechaincompress=threshold=0.03:ratio=6:attack=40:release=350[bgm_duck];[narr_mix][bgm_duck]amix=inputs=2:duration=first:dropout_transition=2:normalize=0[amixed];[amixed]loudnorm=I=-14:TP=-1.5:LRA=11[aout]`
    - Without `BGMPath`:
      `[{narrIdx}:a]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,loudnorm=I=-14:TP=-1.5:LRA=11[aout]`
- `BuildFFmpegArgs(req CompositeRequest) ([]string, string, error)`:
  - Builds args: `-y`, `-i <clip>`..., `-i <NarrationPath>`, (optional `-stream_loop -1 -i <BGMPath>`), `-filter_complex <fc>`, `-map [vout] -map [aout]`, `-c:v libx264 -crf <crf> -preset <preset> -profile:v high -level 4.2 -pix_fmt yuv420p`, `-c:a aac -b:a 192k -ar 48000`, `-movflags +faststart`, `-shortest`, `<OutputVideoPath>`.
- `(c *Compositor) Composite(ctx context.Context, req CompositeRequest) (*CompositeResult, error)`:
  1. Checks `ctx.Err()` and `req.Validate()`.
  2. Runs `ValidateASSFile(req.SubtitlesPath)` BEFORE invoking FFmpeg.
  3. Checks `os.Stat(req.LUTPath)` exists.
  4. Builds args and runs `c.runner.Run(ctx, c.ffmpegBin, args...)`. On error, wraps `ErrFFmpegFailed` with truncated stderr tail (`<= 512` bytes).
  5. Stats `OutputVideoPath`; returns `ErrFFmpegFailed` if missing or empty.
  6. If `req.ContactSheetPath != ""`, generates contact sheet via `c.GenerateContactSheet`.
  7. If `req.AudioEnvelopePath != ""`, generates audio envelope via `c.GenerateAudioEnvelope`.
- `GenerateContactSheetFromImages(images []image.Image, outputPath string) (*ContactSheetResult, error)` and `(c *Compositor) GenerateContactSheet(ctx context.Context, inputs []string, outputPath string) (*ContactSheetResult, error)`:
  - Samples up to 8 inputs evenly across `[0, len-1]`.
  - Decodes `.png`/`.jpg`/`.jpeg` via Go `image.Decode`, or video clips via FFmpeg `image2pipe` PNG extraction.
  - Renders `4 cols x 2 rows` grid with `8px` `#0A0A0C` gutters, center-cropped `9:16` tiles, and built-in 5x7 bitmap corner labels (`S01`..`S08`).
  - Quantizes into a 256-color palette (`6x6x6` RGB cube + 40-step grayscale including `#0A0A0C` and `#F4F4F6`) and encodes with `png.BestCompression`.
  - Steps down tile size ladder `{(270, 480), (216, 384), (180, 320), (144, 256)}` until `len(pngBytes) < MaxContactSheetBytes` (`409600`). Returns `ErrContactSheetTooLarge` if still `>= 409600`.
- `ComputeEnvelopeFromPCM(samples []float64, buckets int) []float64` and `ComputeDuckingGain(narrationPeaks []float64, threshold, ratio float64) []float64`:
  - Computes normalized `[0, 1]` bucket peak amplitudes rounded to 3 decimal places, and sidechain ducking gain curve rounded to 3 decimal places.
- `(c *Compositor) GenerateAudioEnvelope(ctx context.Context, narrationPath, mixPath, outputPath string, buckets int) (*AudioEnvelope, error)`:
  - Extracts mono `8000` Hz `s16le` PCM via `c.runner.Run` (`-v error -i <path> -ac 1 -ar 8000 -f s16le -`), computes `NarrationPeaks`, optional `MixPeaks`, and `DuckingGain`, validates JSON size `<= MaxEnvelopeBytes`, writes `outputPath`, and returns `*AudioEnvelope`.
