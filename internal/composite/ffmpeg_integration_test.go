package composite

// TestCompositorIntegrationFFmpeg drives Compositor.Composite end to end using
// synthetic lavfi media and a real ffmpeg/ffprobe toolchain.
// Pre-conditions: none; every input is generated inside a fresh temp dir and
// the test self-skips when ffmpeg or ffprobe is not on PATH.
// Post-conditions: the MP4 is 1080x1920 h264/aac at 30fps with moov ahead of
// mdat, the contact sheet is a decodable PNG under MaxContactSheetBytes with 2
// tiles, and env.json is a valid AudioEnvelope under MaxEnvelopeBytes with
// every bucket value normalized into [0, 1].

import (
	"bytes"
	"context"
	"encoding/json"
	"image/png"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCompositorIntegrationFFmpeg(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}
	ffprobe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	dir := t.TempDir()
	video := []string{"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p"}
	srcs := []struct {
		name, filter string
		tail         []string
	}{
		{"clip1.mp4", "color=c=blue:s=720x1280:d=1:r=24", video},
		{"clip2.mp4", "color=c=red:s=1280x720:d=1:r=25", video},
		{"narration.wav", "sine=frequency=440:sample_rate=24000:duration=2", []string{"-ac", "1"}},
		{"bgm.wav", "sine=frequency=220:sample_rate=48000:duration=1", []string{"-ac", "2"}},
	}
	inputs := make(map[string]string, len(srcs))
	for _, s := range srcs {
		p := filepath.Join(dir, s.name)
		args := append([]string{"-y", "-f", "lavfi", "-i", s.filter}, s.tail...)
		if out, err := exec.CommandContext(ctx, ffmpeg, append(args, p)...).CombinedOutput(); err != nil {
			t.Fatalf("generate %s: %v: %s", s.name, err, out)
		}
		inputs[s.name] = p
	}

	lut := "TITLE \"Id\"\nLUT_3D_SIZE 2\n0 0 0\n1 0 0\n0 1 0\n1 1 0\n0 0 1\n1 0 1\n0 1 1\n1 1 1\n"
	if err := os.WriteFile(filepath.Join(dir, "id.cube"), []byte(lut), 0o644); err != nil {
		t.Fatalf("write id.cube: %v", err)
	}
	ass := "[Script Info]\nScriptType: v4.00+\nPlayResX: 1080\nPlayResY: 1920\n\n[V4+ Styles]\n" +
		"Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n" +
		"Style: Default,DejaVu Sans,64,&H00F4F4F6,&H0038BDF8,&H0008080A,&H99000000,-1,0,0,0,100,100,0,0,1,4,2,2,180,180,480,1\n\n[Events]\n" +
		"Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n" +
		"Dialogue: 0,0:00:00.00,0:00:01.80,Default,,0,0,0,,Hello World\n"
	if err := os.WriteFile(filepath.Join(dir, "subs.ass"), []byte(ass), 0o644); err != nil {
		t.Fatalf("write subs.ass: %v", err)
	}

	sheet, envPath, final := filepath.Join(dir, "sheet.png"), filepath.Join(dir, "env.json"), filepath.Join(dir, "final.mp4")
	comp, err := NewCompositor(WithFFmpegBinary(ffmpeg))
	if err != nil {
		t.Fatalf("NewCompositor: %v", err)
	}
	res, err := comp.Composite(ctx, CompositeRequest{
		Clips: []string{inputs["clip1.mp4"], inputs["clip2.mp4"]}, NarrationPath: inputs["narration.wav"],
		BGMPath: inputs["bgm.wav"], SubtitlesPath: filepath.Join(dir, "subs.ass"), LUTPath: filepath.Join(dir, "id.cube"),
		Preset: "ultrafast", ContactSheetPath: sheet, ContactSheetInputs: []string{inputs["clip1.mp4"], inputs["clip2.mp4"]},
		AudioEnvelopePath: envPath, EnvelopeBuckets: DefaultEnvelopeBuckets, OutputVideoPath: final,
	})
	if err != nil {
		t.Fatalf("Composite: %v", err)
	}
	if res.VideoSizeBytes <= 0 {
		t.Fatalf("VideoSizeBytes = %d, want > 0", res.VideoSizeBytes)
	}

	out, err := exec.CommandContext(ctx, ffprobe, "-v", "error",
		"-show_entries", "stream=codec_name,width,height,r_frame_rate,sample_rate", "-of", "json", final).CombinedOutput()
	if err != nil {
		t.Fatalf("ffprobe: %v: %s", err, out)
	}
	var probe struct {
		Streams []struct {
			CodecName  string `json:"codec_name"`
			Width      int    `json:"width"`
			Height     int    `json:"height"`
			RFrameRate string `json:"r_frame_rate"`
			SampleRate string `json:"sample_rate"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(out, &probe); err != nil {
		t.Fatalf("decode ffprobe json: %v: %s", err, out)
	}
	var videoStream, audioStream bool
	for _, s := range probe.Streams {
		switch s.CodecName {
		case "h264":
			videoStream = true
			if s.Width != 1080 || s.Height != 1920 || s.RFrameRate != "30/1" {
				t.Fatalf("video stream = %dx%d @ %s, want 1080x1920 @ 30/1", s.Width, s.Height, s.RFrameRate)
			}
		case "aac":
			audioStream = true
			if s.SampleRate != "48000" {
				t.Fatalf("audio sample_rate = %q, want 48000", s.SampleRate)
			}
		}
	}
	if !videoStream || !audioStream {
		t.Fatalf("missing streams: video=%v audio=%v in %s", videoStream, audioStream, out)
	}

	mp4, err := os.ReadFile(final)
	if err != nil {
		t.Fatalf("read final.mp4: %v", err)
	}
	if moov, mdat := bytes.Index(mp4, []byte("moov")), bytes.Index(mp4, []byte("mdat")); moov < 0 || mdat < 0 || moov >= mdat {
		t.Fatalf("faststart layout broken: moov=%d mdat=%d", moov, mdat)
	}

	info, err := os.Stat(sheet)
	if err != nil {
		t.Fatalf("stat sheet.png: %v", err)
	}
	if info.Size() >= MaxContactSheetBytes {
		t.Fatalf("sheet size = %d bytes, want < %d", info.Size(), MaxContactSheetBytes)
	}
	sh, err := os.Open(sheet)
	if err != nil {
		t.Fatalf("open sheet.png: %v", err)
	}
	_, decErr := png.Decode(sh)
	sh.Close()
	if decErr != nil {
		t.Fatalf("decode sheet.png: %v", decErr)
	}
	if res.ContactSheet == nil || res.ContactSheet.TileCount != 2 {
		t.Fatalf("ContactSheet = %+v, want 2 tiles", res.ContactSheet)
	}

	raw, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("read env.json: %v", err)
	}
	if len(raw) > MaxEnvelopeBytes {
		t.Fatalf("envelope size = %d bytes, want <= %d", len(raw), MaxEnvelopeBytes)
	}
	var env AudioEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("decode env.json: %v: %s", err, strings.TrimSpace(string(raw)))
	}
	if env.TargetLUFS != -14 {
		t.Fatalf("TargetLUFS = %v, want -14", env.TargetLUFS)
	}
	inUnit := func(label string, vals []float64) {
		t.Helper()
		if len(vals) != DefaultEnvelopeBuckets {
			t.Fatalf("len(%s) = %d, want %d", label, len(vals), DefaultEnvelopeBuckets)
		}
		for i, v := range vals {
			if v < 0 || v > 1 {
				t.Fatalf("%s[%d] = %v, want in [0,1]", label, i, v)
			}
		}
	}
	inUnit("NarrationPeaks", env.NarrationPeaks)
	inUnit("DuckingGain", env.DuckingGain)
}
