package composite

import (
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// fakeRunner records every process invocation and replays a canned result.
//
// Pre-conditions: used only from a single goroutine inside a test.
// Post-conditions: calls counts Run invocations in registration order.
type fakeRunner struct {
	calls  int
	stdout []byte
	stderr []byte
	err    error
}

// Run satisfies CommandRunner without touching a real ffmpeg binary.
func (f *fakeRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	f.calls++
	return f.stdout, f.stderr, f.err
}

// assDocument renders a minimal ASS file with the given playback resolution.
//
// Pre-conditions: playResX/playResY are decimal strings; margins follow the
// locked subtitle contract (180/180/480) with alignment 2.
// Post-conditions: the returned text carries one short dialogue event.
func assDocument(playResX, playResY string) string {
	var b strings.Builder
	b.WriteString("[Script Info]\nScriptType: v4.00+\nPlayResX: " + playResX + "\nPlayResY: " + playResY + "\nWrapped Style: Default\n\n")
	b.WriteString("[V4+ Styles]\nFormat: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n")
	b.WriteString("Style: Default,Arial,64,&H00FFFFFF,&H000000FF,&H00000000,&H00000000,0,0,0,0,100,100,0,0,1,2,0,2,180,180,480,1\n\n")
	b.WriteString("[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n")
	b.WriteString("Dialogue: 0,0:00:00.00,0:00:02.00,Default,,0,0,0,,hello\n")
	return b.String()
}

// writeFile writes content to name inside dir and returns the full path.
//
// Pre-conditions: dir is a writable directory (typically t.TempDir()).
// Post-conditions: the file exists with 0o644 permissions, or the test fails.
func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	return p
}

func TestBuildFilterComplexAndArgs(t *testing.T) {
	dir := t.TempDir()
	base := CompositeRequest{
		NarrationPath:   filepath.Join(dir, "narration.wav"),
		SubtitlesPath:   filepath.Join(dir, "subs.ass"),
		LUTPath:         filepath.Join(dir, "luts", "archival_amber_film.cube"),
		OutputVideoPath: filepath.Join(dir, "out.mp4"),
		BGMVolume:       0.25,
	}

	single := base
	single.Clips = []string{filepath.Join(dir, "clip0.mp4")}
	graph, err := BuildFilterComplex(single)
	if err != nil {
		t.Fatalf("BuildFilterComplex single: %v", err)
	}
	for _, want := range []string{
		"scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,setsar=1,fps=30,format=yuv420p",
		"lut3d=file=",
		":interp=tetrahedral",
		"ass=filename=",
		"loudnorm=I=-14:TP=-1.5:LRA=11",
	} {
		if !strings.Contains(graph, want) {
			t.Errorf("single-clip graph missing %q\ngraph=%s", want, graph)
		}
	}
	if i, j := strings.Index(graph, "lut3d=file="), strings.Index(graph, "ass=filename="); !(i >= 0 && j >= 0 && i < j) {
		t.Errorf("lut3d (idx %d) must precede ass (idx %d)\ngraph=%s", i, j, graph)
	}
	if strings.Contains(graph, "sidechaincompress") {
		t.Errorf("single-clip graph must not duck without BGM: %s", graph)
	}

	singleArgs, singleFilter, err := BuildFFmpegArgs(single)
	if err != nil {
		t.Fatalf("BuildFFmpegArgs single: %v", err)
	}
	joinedSingle := strings.Join(singleArgs, " ") + " " + singleFilter
	for _, want := range []string{"-movflags", "+faststart"} {
		if !strings.Contains(joinedSingle, want) {
			t.Errorf("single-clip args missing %q: %s", want, joinedSingle)
		}
	}

	stereo := base
	stereo.Clips = []string{filepath.Join(dir, "clip0.mp4"), filepath.Join(dir, "clip1.mp4")}
	stereo.BGMPath = filepath.Join(dir, "bgm.mp3")
	stereo.FontsDir = filepath.Join(dir, "fonts")
	graph2, err := BuildFilterComplex(stereo)
	if err != nil {
		t.Fatalf("BuildFilterComplex two clips: %v", err)
	}
	for _, want := range []string{
		"concat=n=2:v=1:a=0",
		":fontsdir=",
		"sidechaincompress=threshold=0.03:ratio=6:attack=40:release=350",
		"amix=inputs=2:duration=first",
		"loudnorm=I=-14:TP=-1.5:LRA=11",
	} {
		if !strings.Contains(graph2, want) {
			t.Errorf("two-clip graph missing %q\ngraph=%s", want, graph2)
		}
	}
	args2, _, err := BuildFFmpegArgs(stereo)
	if err != nil {
		t.Fatalf("BuildFFmpegArgs two clips: %v", err)
	}
	if joined := strings.Join(args2, " "); !strings.Contains(joined, "-stream_loop") {
		t.Errorf("looped BGM input missing -stream_loop: %s", joined)
	}

	escaped := EscapeFilterPath("/tmp/dir with spaces:1/sub's.ass")
	if !strings.HasPrefix(escaped, "'") || !strings.HasSuffix(escaped, "'") {
		t.Errorf("escaped path must be single-quoted: %s", escaped)
	}
	if !strings.Contains(escaped, `\:`) {
		t.Errorf("escaped path must escape colons: %s", escaped)
	}
	if !strings.Contains(escaped, `\'`) && !strings.Contains(escaped, `'\''`) {
		t.Errorf("escaped path must escape the apostrophe: %s", escaped)
	}

	lutDir := t.TempDir()
	writeFile(t, lutDir, "archival_amber_film.cube", "TITLE archival\nLUT_3D_SIZE 2\n0 0 0\n1 1 1\n")
	got, err := ResolveLUTPath(lutDir, config.BrandTokens{LUTName: "archival_amber_film.cube"})
	if err != nil {
		t.Fatalf("ResolveLUTPath valid: %v", err)
	}
	if got != filepath.Join(lutDir, "archival_amber_film.cube") {
		t.Errorf("ResolveLUTPath = %q, want %q", got, filepath.Join(lutDir, "archival_amber_film.cube"))
	}
	for _, bad := range []string{"../evil.cube", "bad.txt"} {
		if _, err := ResolveLUTPath(lutDir, config.BrandTokens{LUTName: bad}); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("ResolveLUTPath(%q) = %v, want ErrInvalidRequest", bad, err)
		}
	}
}

func TestCompositorMockedRunner(t *testing.T) {
	dir := t.TempDir()
	lut := writeFile(t, dir, "look.cube", "TITLE archival\nLUT_3D_SIZE 2\n0 0 0\n1 1 1\n")
	req := CompositeRequest{
		Clips:           []string{filepath.Join(dir, "clip0.mp4")},
		NarrationPath:   filepath.Join(dir, "narration.wav"),
		SubtitlesPath:   writeFile(t, dir, "bad.ass", assDocument("720", "1280")),
		LUTPath:         lut,
		OutputVideoPath: filepath.Join(dir, "out.mp4"),
		BGMVolume:       0.25,
	}
	runner := &fakeRunner{}
	comp, err := NewCompositor(WithFFmpegBinary("/usr/bin/ffmpeg"), WithCommandRunner(runner))
	if err != nil {
		t.Fatalf("NewCompositor: %v", err)
	}
	if _, err := comp.Composite(context.Background(), req); !errors.Is(err, ErrSafeZoneViolation) {
		t.Fatalf("Composite with bad ASS = %v, want ErrSafeZoneViolation", err)
	}
	if runner.calls != 0 {
		t.Fatalf("ffmpeg invoked %d times before validation, want 0", runner.calls)
	}

	req.SubtitlesPath = writeFile(t, dir, "good.ass", assDocument("1080", "1920"))
	runner.stderr = []byte("codec err")
	runner.err = errors.New("exit 1")
	if _, err := comp.Composite(context.Background(), req); !errors.Is(err, ErrFFmpegFailed) {
		t.Fatalf("Composite with failing runner = %v, want ErrFFmpegFailed", err)
	} else if !strings.Contains(err.Error(), "codec err") {
		t.Fatalf("error must surface stderr, got %v", err)
	}
	if runner.calls == 0 {
		t.Fatal("runner must have been invoked for the valid request")
	}
}

func TestAudioEnvelopeAndContactSheetUnit(t *testing.T) {
	env := ComputeEnvelopeFromPCM([]float64{0.01, -0.5, 0.02, 0.8}, 2)
	if len(env) != 2 {
		t.Fatalf("envelope length = %d, want 2", len(env))
	}
	if env[0] != 0.5 || env[1] != 0.8 {
		t.Fatalf("envelope = %v, want [0.5 0.8]", env)
	}

	gain := ComputeDuckingGain([]float64{0.01, 0.8}, 0.03, 6.0)
	if len(gain) != 2 || gain[0] != 1.0 {
		t.Fatalf("gain = %v, want quiet bucket 1.0", gain)
	}
	if !(gain[1] > 0 && gain[1] < 1.0) {
		t.Fatalf("loud bucket gain = %v, want (0,1)", gain[1])
	}

	rnd := rand.New(rand.NewSource(42))
	images := make([]image.Image, 0, 8)
	for i := 0; i < 8; i++ {
		img := image.NewRGBA(image.Rect(0, 0, 270, 480))
		for by := 0; by < 480; by += 12 {
			for bx := 0; bx < 270; bx += 12 {
				c := color.RGBA{R: uint8(rnd.Intn(256)), G: uint8(rnd.Intn(256)), B: uint8(rnd.Intn(256)), A: 255}
				for y := by; y < by+12 && y < 480; y++ {
					for x := bx; x < bx+12 && x < 270; x++ {
						img.Set(x, y, c)
					}
				}
			}
		}
		images = append(images, img)
	}
	out := filepath.Join(t.TempDir(), "sheet.png")
	res, err := GenerateContactSheetFromImages(images, out)
	if err != nil {
		t.Fatalf("GenerateContactSheetFromImages: %v", err)
	}
	if res.TileCount != 8 {
		t.Errorf("TileCount = %d, want 8", res.TileCount)
	}
	if res.SizeBytes >= MaxContactSheetBytes {
		t.Errorf("SizeBytes = %d, want < %d", res.SizeBytes, MaxContactSheetBytes)
	}
	f, err := os.Open(out)
	if err != nil {
		t.Fatalf("open sheet: %v", err)
	}
	defer f.Close()
	if _, err := png.Decode(f); err != nil {
		t.Fatalf("png.Decode: %v", err)
	}
}
