package composite

import (
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"math"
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

// scriptedRunner dispatches each Run call to a user-provided callback for
// deterministic multi-step tests involving ffprobe and ffmpeg.
//
// Pre-conditions: fn is non-nil; used from a single goroutine inside a test.
// Post-conditions: records every invoked executable name in names.
type scriptedRunner struct {
	names []string
	fn    func(ctx context.Context, name string, args ...string) ([]byte, []byte, error)
}

// Run satisfies CommandRunner by delegating to s.fn.
func (s *scriptedRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	s.names = append(s.names, name)
	return s.fn(ctx, name, args...)
}

func TestPerSceneDurationLockFilterAndValidation(t *testing.T) {
	dir := t.TempDir()
	const baseScale = "scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,setsar=1,fps=30,format=yuv420p"

	makeReq := func(clips int) CompositeRequest {
		c := make([]string, clips)
		for i := range c {
			c[i] = filepath.Join(dir, "clip"+string(rune('0'+i))+".mp4")
		}
		return CompositeRequest{
			Clips:           c,
			NarrationPath:   filepath.Join(dir, "narration.wav"),
			SubtitlesPath:   filepath.Join(dir, "subs.ass"),
			LUTPath:         filepath.Join(dir, "look.cube"),
			OutputVideoPath: filepath.Join(dir, "out.mp4"),
			BGMVolume:       0.25,
		}
	}

	t.Run("empty SceneDurationsSec preserves exact base filter", func(t *testing.T) {
		req := makeReq(1)
		graph, err := BuildFilterComplex(req)
		if err != nil {
			t.Fatalf("BuildFilterComplex: %v", err)
		}
		wantPrefix := "[0:v]" + baseScale + "[vcat];"
		if !strings.HasPrefix(graph, wantPrefix) {
			t.Fatalf("graph prefix mismatch:\ngot:  %s\nwant prefix: %s", graph, wantPrefix)
		}
		if strings.Contains(graph, "setpts=") || strings.Contains(graph, "tpad=") || strings.Contains(graph, "trim=") {
			t.Fatalf("unexpected retiming filter without SceneDurationsSec: %s", graph)
		}
	})

	t.Run("setpts within range without tpad", func(t *testing.T) {
		req := makeReq(1)
		req.SceneDurationsSec = []float64{5.6}
		req.ClipDurationsSec = []float64{5.0}
		graph, err := BuildFilterComplex(req)
		if err != nil {
			t.Fatalf("BuildFilterComplex: %v", err)
		}
		want := "[0:v]" + baseScale + ",setpts=1.1200*PTS,trim=duration=5.600,setpts=PTS-STARTPTS[vcat];"
		if !strings.HasPrefix(graph, want) {
			t.Fatalf("in-range setpts mismatch:\ngot:  %s\nwant prefix: %s", graph, want)
		}
		if strings.Contains(graph, "tpad=") {
			t.Fatalf("in-range retiming must not emit tpad: %s", graph)
		}
	})

	t.Run("lower clamp 0.80x and upper clamp 1.25x with tpad", func(t *testing.T) {
		req := makeReq(4)
		req.SceneDurationsSec = []float64{
			3.0,  // ratio 0.60 -> clamped to 0.80, eff 4.0 >= 3.0 -> trim only
			6.28, // ratio 1.256 -> clamped to 1.25, eff 6.25 (within 0.05 of 6.28) -> no tpad
			8.0,  // ratio 1.60 -> clamped to 1.25, eff 6.25 < 7.95 -> tpad 1.750s + trim 8.000s
			0.0,  // zero target -> exact base filter unchanged
		}
		req.ClipDurationsSec = []float64{5.0, 5.0, 5.0, 5.0}
		graph, err := BuildFilterComplex(req)
		if err != nil {
			t.Fatalf("BuildFilterComplex: %v", err)
		}
		for _, want := range []string{
			"[0:v]" + baseScale + ",setpts=0.8000*PTS,trim=duration=3.000,setpts=PTS-STARTPTS[v0];",
			"[1:v]" + baseScale + ",setpts=1.2500*PTS,trim=duration=6.280,setpts=PTS-STARTPTS[v1];",
			"[2:v]" + baseScale + ",setpts=1.2500*PTS,tpad=stop_mode=clone:stop_duration=1.750,trim=duration=8.000,setpts=PTS-STARTPTS[v2];",
			"[3:v]" + baseScale + "[v3];",
		} {
			if !strings.Contains(graph, want) {
				t.Errorf("multi-clip graph missing %q\ngraph=%s", want, graph)
			}
		}
	})

	t.Run("validation rejects mismatched negative NaN and Inf durations", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*CompositeRequest)
		}{
			{"scene length mismatch", func(r *CompositeRequest) { r.SceneDurationsSec = []float64{5.0} }},
			{"clip length mismatch", func(r *CompositeRequest) { r.ClipDurationsSec = []float64{5.0} }},
			{"scene negative", func(r *CompositeRequest) { r.SceneDurationsSec = []float64{5.0, -0.1} }},
			{"clip negative", func(r *CompositeRequest) { r.ClipDurationsSec = []float64{-1.0, 5.0} }},
			{"scene NaN", func(r *CompositeRequest) { r.SceneDurationsSec = []float64{math.NaN(), 5.0} }},
			{"clip NaN", func(r *CompositeRequest) { r.ClipDurationsSec = []float64{5.0, math.NaN()} }},
			{"scene +Inf", func(r *CompositeRequest) { r.SceneDurationsSec = []float64{math.Inf(1), 5.0} }},
			{"clip -Inf", func(r *CompositeRequest) { r.ClipDurationsSec = []float64{5.0, math.Inf(-1)} }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := makeReq(2)
				tc.mutate(&req)
				if err := req.Validate(); !errors.Is(err, ErrInvalidRequest) {
					t.Fatalf("Validate() = %v, want ErrInvalidRequest", err)
				}
			})
		}
	})

	t.Run("Composite probes clips via ffprobe and degrades gracefully on probe failure", func(t *testing.T) {
		lut := writeFile(t, dir, "look.cube", "TITLE archival\nLUT_3D_SIZE 2\n0 0 0\n1 1 1\n")
		ass := writeFile(t, dir, "subs.ass", assDocument("1080", "1920"))

		out1 := filepath.Join(dir, "out_probed.mp4")
		req1 := CompositeRequest{
			Clips:             []string{filepath.Join(dir, "clip0.mp4")},
			SceneDurationsSec: []float64{8.0},
			NarrationPath:     filepath.Join(dir, "narration.wav"),
			SubtitlesPath:     ass,
			LUTPath:           lut,
			OutputVideoPath:   out1,
		}
		okRunner := &scriptedRunner{
			fn: func(_ context.Context, name string, _ ...string) ([]byte, []byte, error) {
				if strings.HasSuffix(name, "ffprobe") {
					return []byte("5.000\n"), nil, nil
				}
				if err := os.WriteFile(out1, []byte("mp4-bytes"), 0o644); err != nil {
					return nil, nil, err
				}
				return nil, nil, nil
			},
		}
		comp, err := NewCompositor(WithFFmpegBinary("/usr/bin/ffmpeg"), WithCommandRunner(okRunner))
		if err != nil {
			t.Fatalf("NewCompositor: %v", err)
		}
		res, err := comp.Composite(context.Background(), req1)
		if err != nil {
			t.Fatalf("Composite probed: %v", err)
		}
		if len(okRunner.names) != 2 || okRunner.names[0] != "/usr/bin/ffprobe" || okRunner.names[1] != "/usr/bin/ffmpeg" {
			t.Fatalf("unexpected command sequence: %v", okRunner.names)
		}
		if !strings.Contains(res.FilterComplex, "setpts=1.2500*PTS,tpad=stop_mode=clone:stop_duration=1.750,trim=duration=8.000,setpts=PTS-STARTPTS") {
			t.Fatalf("probed FilterComplex missing expected duration lock: %s", res.FilterComplex)
		}

		out2 := filepath.Join(dir, "out_fallback.mp4")
		req2 := req1
		req2.OutputVideoPath = out2
		failProbeRunner := &scriptedRunner{
			fn: func(_ context.Context, name string, _ ...string) ([]byte, []byte, error) {
				if strings.HasSuffix(name, "ffprobe") {
					return nil, []byte("probe failed"), errors.New("exit 1")
				}
				if err := os.WriteFile(out2, []byte("mp4-bytes"), 0o644); err != nil {
					return nil, nil, err
				}
				return nil, nil, nil
			},
		}
		comp2, err := NewCompositor(WithFFmpegBinary("ffmpeg"), WithCommandRunner(failProbeRunner))
		if err != nil {
			t.Fatalf("NewCompositor: %v", err)
		}
		res2, err := comp2.Composite(context.Background(), req2)
		if err != nil {
			t.Fatalf("Composite with failing ffprobe should still succeed: %v", err)
		}
		if strings.Contains(res2.FilterComplex, "setpts=") || strings.Contains(res2.FilterComplex, "tpad=") {
			t.Fatalf("failed probe must disable per-scene scaling, got: %s", res2.FilterComplex)
		}
	})
}
