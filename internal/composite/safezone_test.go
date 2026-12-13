package composite

import (
	"errors"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// assDoc describes one generated ASS document used by the safe-zone tests.
// Numeric fields are kept as strings so documents can be built with the stdlib
// packages already imported by this file.
//
// Pre-conditions: every field is non-empty; styleMrg and margins are "L,R,V".
// Post-conditions: script renders a UTF-8 BOM, CRLF separated document with a
// single Dialogue line, exercising BOM/CRLF tolerance in every caller.
type assDoc struct {
	playResX  string
	playResY  string
	fontsize  string
	alignment string
	styleMrg  string
	margins   string
	text      string
}

func newASSDoc() assDoc {
	return assDoc{
		playResX:  "1080",
		playResY:  "1920",
		fontsize:  "64",
		alignment: "2",
		styleMrg:  "180,180,480",
		margins:   "180,180,480",
		text:      `{\c&H0038BDF8&}AI{\c&H00F4F4F6&}\Nsecond line here`,
	}
}

func (d assDoc) script() string {
	m := strings.Split(d.styleMrg, ",")
	style := strings.Join([]string{
		"Default", "Arial", d.fontsize, "&H00F4F4F6", "&H00000000", "&H00000000",
		"&H00000000", "-1", "0", "0", "0", "100", "100", "0", "0", "1", "0",
		"0", d.alignment, m[0], m[1], m[2], "1",
	}, ",")
	lines := []string{
		"[Script Info]",
		"ScriptType: v4.00+",
		"PlayResX: " + d.playResX,
		"PlayResY: " + d.playResY,
		"",
		"[V4+ Styles]",
		"Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, " +
			"Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, " +
			"Shadow, Alignment, MarginL, MarginR, MarginV, Encoding",
		"Style: " + style,
		"",
		"[Events]",
		"Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text",
		"Dialogue: 0,0:00:01.00,0:00:03.00,Default,," + d.margins + ",," + d.text,
	}
	return "\ufeff" + strings.Join(lines, "\r\n") + "\r\n"
}

// TestSafeZoneASSValid asserts conformant scripts are accepted.
//
// Pre-conditions: FrameWidth/FrameHeight are 1080x1920 and
// DefaultOverlayAlphaThreshold is 16.
// Post-conditions: the conformant script returns no error with zero violations
// and zero warnings; a 17 rune line returns no error but warns.
func TestSafeZoneASSValid(t *testing.T) {
	if FrameWidth != 1080 || FrameHeight != 1920 {
		t.Fatalf("frame constants drifted: got %dx%d want 1080x1920", FrameWidth, FrameHeight)
	}
	if DefaultOverlayAlphaThreshold != 16 {
		t.Fatalf("DefaultOverlayAlphaThreshold = %d want 16", DefaultOverlayAlphaThreshold)
	}

	report, err := ValidateASS(newASSDoc().script())
	if err != nil {
		t.Fatalf("ValidateASS on conformant script: err = %v want nil", err)
	}
	if report == nil {
		t.Fatal("ValidateASS on conformant script: report = nil want non-nil")
	}
	if len(report.Warnings) != 0 {
		t.Fatalf("Warnings = %v want none", report.Warnings)
	}

	doc := newASSDoc()
	doc.text = "abcdefghijklmnopq" // 17 runes: tolerated but warned about.
	report, err = ValidateASS(doc.script())
	if err != nil {
		t.Fatalf("ValidateASS on 17 rune line: err = %v want nil", err)
	}
	if len(report.Warnings) == 0 {
		t.Fatal("ValidateASS on 17 rune line: Warnings empty want at least one")
	}
}

// TestSafeZoneASSViolations asserts every rejected script shape is reported as
// a safe-zone violation.
//
// Pre-conditions: each case mutates the conformant document from newASSDoc.
// Post-conditions: ValidateASS returns an error satisfying
// errors.Is(err, ErrSafeZoneViolation); a missing file yields *SafeZoneError.
func TestSafeZoneASSViolations(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*assDoc)
	}{
		{"playresx 720", func(d *assDoc) { d.playResX = "720" }},
		{"playresy 1280", func(d *assDoc) { d.playResY = "1280" }},
		{"alignment 8", func(d *assDoc) { d.alignment = "8" }},
		{"marginL too small", func(d *assDoc) { d.styleMrg, d.margins = "120,180,480", "120,180,480" }},
		{"marginR too small", func(d *assDoc) { d.styleMrg, d.margins = "180,100,480", "180,100,480" }},
		{"marginV too small", func(d *assDoc) { d.styleMrg, d.margins = "180,180,300", "180,180,300" }},
		{"dialogue margin override", func(d *assDoc) { d.margins = "100,0,0" }},
		{"three lines", func(d *assDoc) { d.text = `One\NTwo\NThree` }},
		{"line too long", func(d *assDoc) { d.text = "This line is way too long" }},
		{"pos above safe zone", func(d *assDoc) { d.text = `{\pos(540,100)}hi` }},
		{"pos below safe zone", func(d *assDoc) { d.text = `{\pos(540,1600)}hi` }},
		{"pos right of safe zone", func(d *assDoc) { d.text = `{\pos(950,1200)}hi` }},
		{"pos left of safe zone", func(d *assDoc) { d.text = `{\pos(30,1200)}hi` }},
		{"move endpoint right", func(d *assDoc) { d.text = `{\move(200,1300,960,1300)}hi` }},
		{"an8 override", func(d *assDoc) { d.text = `{\an8}hi` }},
		{"oversized fontsize", func(d *assDoc) { d.fontsize = "600" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := newASSDoc()
			tc.mutate(&doc)
			if _, err := ValidateASS(doc.script()); !errors.Is(err, ErrSafeZoneViolation) {
				t.Fatalf("ValidateASS: err = %v want ErrSafeZoneViolation", err)
			}
		})
	}

	t.Run("missing file", func(t *testing.T) {
		_, err := ValidateASSFile(filepath.Join(t.TempDir(), "absent.ass"))
		var sze *SafeZoneError
		if !errors.As(err, &sze) {
			t.Fatalf("ValidateASSFile on missing path: err = %v want *SafeZoneError", err)
		}
	})
}

// TestSafeZonePillowLayout asserts headline and badge geometry constraints.
//
// Pre-conditions: Rect fields are pixel coordinates inside the 1080x1920
// frame.
// Post-conditions: the conformant layout validates cleanly and each malformed
// layout yields an error satisfying errors.Is(err, ErrSafeZoneViolation).
func TestSafeZonePillowLayout(t *testing.T) {
	valid := func() PillowTextLayout {
		return PillowTextLayout{
			FrameWidth:  FrameWidth,
			FrameHeight: FrameHeight,
			HeadlineBoxes: []Rect{
				{X: 96, Y: 1060, Width: 800, Height: 90},
				{X: 96, Y: 1170, Width: 800, Height: 90},
			},
			SeriesBadge: &Rect{X: 96, Y: 260, Width: 220, Height: 48},
		}
	}
	if err := ValidatePillowLayout(valid()); err != nil {
		t.Fatalf("ValidatePillowLayout on conformant layout: err = %v want nil", err)
	}

	cases := []struct {
		name   string
		mutate func(*PillowTextLayout)
	}{
		{"wrong frame size", func(l *PillowTextLayout) { l.FrameWidth, l.FrameHeight = 720, 1280 }},
		{"zero headlines", func(l *PillowTextLayout) { l.HeadlineBoxes = nil }},
		{"four headlines", func(l *PillowTextLayout) {
			l.HeadlineBoxes = append(l.HeadlineBoxes,
				Rect{X: 96, Y: 1280, Width: 800, Height: 40},
				Rect{X: 96, Y: 1390, Width: 800, Height: 40})
		}},
		{"top dead zone", func(l *PillowTextLayout) { l.HeadlineBoxes[0].Y = 150 }},
		{"bottom dead zone", func(l *PillowTextLayout) {
			l.HeadlineBoxes[1].Y, l.HeadlineBoxes[1].Height = 1450, 100
		}},
		{"right dead zone", func(l *PillowTextLayout) {
			l.HeadlineBoxes[0].X, l.HeadlineBoxes[0].Width = 200, 750
		}},
		{"left overscan", func(l *PillowTextLayout) { l.HeadlineBoxes[0].X = 50 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			layout := valid()
			tc.mutate(&layout)
			if err := ValidatePillowLayout(layout); !errors.Is(err, ErrSafeZoneViolation) {
				t.Fatalf("ValidatePillowLayout: err = %v want ErrSafeZoneViolation", err)
			}
		})
	}
}

// drawOpaque paints one fully opaque pixel into a transparent frame.
//
// Pre-conditions: img is non-nil and (x, y) lies inside img.Bounds().
// Post-conditions: only pixel (x, y) is opaque; the rest stays transparent.
func drawOpaque(img *image.NRGBA, x, y int) {
	img.SetNRGBA(x, y, color.NRGBA{R: 244, G: 244, B: 246, A: 255})
}

// TestSafeZoneOverlayPixels asserts raster safe-zone enforcement.
//
// Pre-conditions: synthetic frames are 1080x1920 and fully transparent before
// a pixel is drawn.
// Post-conditions: an opaque pixel inside the safe zone passes for both the
// in-memory image and its PNG encoding; dead-zone pixels fail with
// ErrSafeZoneViolation.
func TestSafeZoneOverlayPixels(t *testing.T) {
	frame := func() *image.NRGBA { return image.NewNRGBA(image.Rect(0, 0, FrameWidth, FrameHeight)) }

	safe := frame()
	drawOpaque(safe, 400, 1100)
	if err := ValidateOverlayPixels(safe, DefaultOverlayAlphaThreshold); err != nil {
		t.Fatalf("ValidateOverlayPixels on safe pixel: err = %v want nil", err)
	}

	cases := []struct {
		name string
		x    int
		y    int
	}{
		{"top dead zone", 400, 100},
		{"bottom dead zone", 400, 1550},
		{"right dead zone", 950, 1100},
		{"left overscan", 40, 1100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			img := frame()
			drawOpaque(img, tc.x, tc.y)
			if err := ValidateOverlayPixels(img, DefaultOverlayAlphaThreshold); !errors.Is(err, ErrSafeZoneViolation) {
				t.Fatalf("ValidateOverlayPixels(%d,%d): err = %v want ErrSafeZoneViolation", tc.x, tc.y, err)
			}
		})
	}

	t.Run("png file", func(t *testing.T) {
		dir := t.TempDir()
		write := func(name string, img *image.NRGBA) string {
			path := filepath.Join(dir, name)
			f, err := os.Create(path)
			if err != nil {
				t.Fatalf("create %s: %v", path, err)
			}
			defer f.Close()
			if err := png.Encode(f, img); err != nil {
				t.Fatalf("encode %s: %v", path, err)
			}
			return path
		}
		if err := ValidateOverlayPNGFile(write("safe.png", safe), DefaultOverlayAlphaThreshold); err != nil {
			t.Fatalf("ValidateOverlayPNGFile on safe overlay: err = %v want nil", err)
		}
		unsafe := frame()
		drawOpaque(unsafe, 400, 100)
		if err := ValidateOverlayPNGFile(write("unsafe.png", unsafe), DefaultOverlayAlphaThreshold); !errors.Is(err, ErrSafeZoneViolation) {
			t.Fatalf("ValidateOverlayPNGFile on unsafe overlay: err = %v want ErrSafeZoneViolation", err)
		}
	})
}
