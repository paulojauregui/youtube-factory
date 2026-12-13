package composite

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	_ "image/jpeg"
	"image/png"
	"os"
	"path/filepath"
	"strings"
)

// Pre-conditions: These constants are compile-time layout and budget invariants shared by every contact sheet renderer.
// Post-conditions: A sheet is a 4x2 grid of at most 8 tiles separated by 8px gutters and capped at a 400KB encoded budget.
const (
	ContactSheetCols     = 4
	ContactSheetRows     = 2
	ContactSheetMaxTiles = 8
	ContactSheetGutterPx = 8
	MaxContactSheetBytes = 409600
)

// Pre-conditions: Returned only when every rung of the size ladder still encodes above MaxContactSheetBytes.
// Post-conditions: Callers treat it as a terminal QC failure and must not write any output file.
var ErrContactSheetTooLarge = errors.New("composite: contact sheet exceeds 400KB size budget")

// Pre-conditions: Populated only by GenerateContactSheetFromImages after a successful, budget-compliant encode.
// Post-conditions: OutputPath exists on disk with Width x Height pixels, TileCount tiles of TileWidth x TileHeight, and SizeBytes encoded bytes.
type ContactSheetResult struct {
	OutputPath string
	Width      int
	Height     int
	TileWidth  int
	TileHeight int
	TileCount  int
	SizeBytes  int64
}

// contactSheetSizeLadder is the descending tile ladder tried until the encoded sheet fits the budget.
var contactSheetSizeLadder = [][2]int{{270, 480}, {216, 384}, {180, 320}, {144, 256}}

// Pre-conditions: None; the palette is static and free of randomness or ambient state.
// Post-conditions: Exactly 256 entries are returned: a 6x6x6 RGB cube followed by a 40-step grayscale ramp spanning #0A0A0C to #F4F4F6.
func contactSheetPalette() color.Palette {
	pal := make(color.Palette, 0, 256)
	for r := 0; r < 6; r++ {
		for g := 0; g < 6; g++ {
			for b := 0; b < 6; b++ {
				pal = append(pal, color.RGBA{uint8(r * 51), uint8(g * 51), uint8(b * 51), 255})
			}
		}
	}
	for i := 0; i < 40; i++ {
		v := uint8(10 + i*(244-10)/39)
		pal = append(pal, color.RGBA{v, v, v + 2, 255})
	}
	return pal
}

// contactSheetGlyphs holds 3x5 row-major bitmasks (bit 2 = leftmost pixel) for the badge alphabet.
var contactSheetGlyphs = map[rune][5]uint8{
	'S': {0x04, 0x07, 0x04, 0x01, 0x07},
	'0': {0x07, 0x05, 0x05, 0x05, 0x07},
	'1': {0x02, 0x06, 0x02, 0x02, 0x07},
	'2': {0x07, 0x01, 0x07, 0x04, 0x07},
	'3': {0x07, 0x01, 0x07, 0x01, 0x07},
	'4': {0x05, 0x05, 0x07, 0x01, 0x01},
	'5': {0x07, 0x04, 0x07, 0x01, 0x07},
	'6': {0x07, 0x04, 0x07, 0x05, 0x07},
	'7': {0x07, 0x01, 0x02, 0x02, 0x02},
	'8': {0x07, 0x05, 0x07, 0x05, 0x07},
	'9': {0x07, 0x05, 0x07, 0x01, 0x07},
}

// Pre-conditions: images must be non-empty and outputPath must be non-blank; each image should have positive bounds.
// Post-conditions: outputPath holds a paletted PNG of at most 8 evenly sampled tiles encoded below MaxContactSheetBytes, or ErrContactSheetTooLarge is returned and nothing is written.
func GenerateContactSheetFromImages(images []image.Image, outputPath string) (*ContactSheetResult, error) {
	if len(images) == 0 {
		return nil, errors.New("composite: contact sheet requires at least one image")
	}
	if strings.TrimSpace(outputPath) == "" {
		return nil, errors.New("composite: contact sheet output path is blank")
	}
	sel := contactSheetSampleImages(images, ContactSheetMaxTiles)
	pal := contactSheetPalette()
	for _, size := range contactSheetSizeLadder {
		canvas := contactSheetRender(sel, size[0], size[1], pal)
		var buf bytes.Buffer
		enc := &png.Encoder{CompressionLevel: png.BestCompression}
		if err := enc.Encode(&buf, canvas); err != nil {
			return nil, fmt.Errorf("composite: encode contact sheet: %w", err)
		}
		if buf.Len() >= MaxContactSheetBytes {
			continue
		}
		if err := os.WriteFile(outputPath, buf.Bytes(), 0o644); err != nil {
			return nil, fmt.Errorf("composite: write contact sheet %q: %w", outputPath, err)
		}
		return &ContactSheetResult{
			OutputPath: outputPath,
			Width:      canvas.Rect.Dx(),
			Height:     canvas.Rect.Dy(),
			TileWidth:  size[0],
			TileHeight: size[1],
			TileCount:  len(sel),
			SizeBytes:  int64(buf.Len()),
		}, nil
	}
	return nil, ErrContactSheetTooLarge
}

// Pre-conditions: ctx must be non-nil, run must be a safe ffmpeg invoker, inputs must be non-empty and outputPath non-blank.
// Post-conditions: Every sampled input contributes one decoded frame; delegate results and errors pass through unchanged.
func generateContactSheet(ctx context.Context, run func(context.Context, string, ...string) ([]byte, []byte, error), ffmpegBin string, inputs []string, outputPath string) (*ContactSheetResult, error) {
	if len(inputs) == 0 {
		return nil, errors.New("composite: contact sheet requires at least one input")
	}
	if strings.TrimSpace(outputPath) == "" {
		return nil, errors.New("composite: contact sheet output path is blank")
	}
	sel := contactSheetSampleStrings(inputs, ContactSheetMaxTiles)
	imgs := make([]image.Image, 0, len(sel))
	for _, p := range sel {
		img, err := contactSheetDecodeFrame(ctx, run, ffmpegBin, p)
		if err != nil {
			return nil, err
		}
		imgs = append(imgs, img)
	}
	return GenerateContactSheetFromImages(imgs, outputPath)
}

// Pre-conditions: ctx must be non-nil, run must be non-nil for non-image extensions, and p must be a readable path or stream.
// Post-conditions: A decodable image.Image is returned, or a wrapped error naming p and any ffmpeg stderr.
func contactSheetDecodeFrame(ctx context.Context, run func(context.Context, string, ...string) ([]byte, []byte, error), ffmpegBin, p string) (image.Image, error) {
	switch strings.ToLower(filepath.Ext(p)) {
	case ".png", ".jpg", ".jpeg":
		f, err := os.Open(p)
		if err != nil {
			return nil, fmt.Errorf("composite: open contact sheet input %q: %w", p, err)
		}
		defer f.Close()
		img, _, err := image.Decode(f)
		if err != nil {
			return nil, fmt.Errorf("composite: decode contact sheet input %q: %w", p, err)
		}
		return img, nil
	}
	stdout, stderr, err := run(ctx, ffmpegBin, "-v", "error", "-i", p, "-frames:v", "1", "-f", "image2pipe", "-vcodec", "png", "-")
	if err != nil {
		return nil, fmt.Errorf("composite: extract contact sheet frame %q: %w: %s", p, err, strings.TrimSpace(string(stderr)))
	}
	img, _, err := image.Decode(bytes.NewReader(stdout))
	if err != nil {
		return nil, fmt.Errorf("composite: decode extracted contact sheet frame %q: %w", p, err)
	}
	return img, nil
}

// Pre-conditions: imgs must be non-empty and no longer than ContactSheetCols*ContactSheetRows; tw and th must be positive; pal must hold 256 entries.
// Post-conditions: A (cols*tw+(cols+1)*gutter) x (rows*th+(rows+1)*gutter) #0A0A0C canvas is returned with tiles at slot (i mod cols, i div cols), each badged S01..S08.
func contactSheetRender(imgs []image.Image, tw, th int, pal color.Palette) *image.Paletted {
	cols, rows, g := ContactSheetCols, ContactSheetRows, ContactSheetGutterPx
	canvas := image.NewPaletted(image.Rect(0, 0, cols*tw+(cols+1)*g, rows*th+(rows+1)*g), pal)
	draw.Draw(canvas, canvas.Rect, image.NewUniform(color.RGBA{10, 10, 12, 255}), image.Point{}, draw.Src)
	for i, src := range imgs {
		if i >= cols*rows {
			break
		}
		tx := g + (i%cols)*(tw+g)
		ty := g + (i/cols)*(th+g)
		tile := contactSheetRenderTile(src, pal, tw, th)
		contactSheetDrawBadge(tile, fmt.Sprintf("S%02d", i+1))
		draw.Draw(canvas, image.Rect(tx, ty, tx+tw, ty+th), tile, image.Point{}, draw.Over)
	}
	return canvas
}

// Pre-conditions: tw and th must be positive; pal must be non-empty; src may have any bounds.
// Post-conditions: A paletted tw x th tile is returned whose pixels come from nearest-neighbor sampling of src's center-crop, or a blank tile when src has degenerate bounds.
func contactSheetRenderTile(src image.Image, pal color.Palette, tw, th int) *image.Paletted {
	tile := image.NewPaletted(image.Rect(0, 0, tw, th), pal)
	b := src.Bounds()
	sx, sy := b.Dx(), b.Dy()
	if sx <= 0 || sy <= 0 {
		return tile
	}
	switch {
	case sx*th > sy*tw:
		nw := maxInt(sy*tw/th, 1)
		x0 := b.Min.X + (sx-nw)/2
		b = image.Rect(x0, b.Min.Y, x0+nw, b.Max.Y)
	case sy*tw > sx*th:
		nh := maxInt(sx*th/tw, 1)
		y0 := b.Min.Y + (sy-nh)/2
		b = image.Rect(b.Min.X, y0, b.Max.X, y0+nh)
	}
	for y := 0; y < th; y++ {
		srcY := b.Min.Y + (2*y+1)*b.Dy()/(2*th)
		for x := 0; x < tw; x++ {
			srcX := b.Min.X + (2*x+1)*b.Dx()/(2*tw)
			tile.SetColorIndex(x, y, uint8(pal.Index(src.At(srcX, srcY))))
		}
	}
	return tile
}

// Pre-conditions: label must be non-empty and drawn from contactSheetGlyphs (unknown runes are skipped); dst must be at least as large as the badge box.
// Post-conditions: A 4+len(label)*4 wide by 9 tall #0A0A0C box is painted at the tile's top-left corner with the label rendered in #F4F4F6 3x5 glyphs.
func contactSheetDrawBadge(dst *image.Paletted, label string) {
	const pad = 2
	w := 2*pad + len(label)*3 + (len(label) - 1)
	dark := uint8(dst.Palette.Index(color.RGBA{10, 10, 12, 255}))
	light := uint8(dst.Palette.Index(color.RGBA{244, 244, 246, 255}))
	for y := 0; y < 2*pad+5; y++ {
		for x := 0; x < w; x++ {
			dst.SetColorIndex(x, y, dark)
		}
	}
	for i, r := range label {
		glyph, ok := contactSheetGlyphs[r]
		if !ok {
			continue
		}
		ox := pad + i*4
		for row := 0; row < 5; row++ {
			for col := 0; col < 3; col++ {
				if glyph[row]&(1<<(2-col)) != 0 {
					dst.SetColorIndex(ox+col, pad+row, light)
				}
			}
		}
	}
}

// Pre-conditions: limit must be positive; images may be empty.
// Post-conditions: At most limit entries are returned, always including images[0] and the final image, evenly spread across the slice.
func contactSheetSampleImages(images []image.Image, limit int) []image.Image {
	if limit < 2 || len(images) <= limit {
		return images
	}
	out := make([]image.Image, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, images[i*(len(images)-1)/(limit-1)])
	}
	return out
}

// Pre-conditions: limit must be positive; values may be empty.
// Post-conditions: At most limit entries are returned, always including values[0] and the final value, evenly spread across the slice.
func contactSheetSampleStrings(values []string, limit int) []string {
	if limit < 2 || len(values) <= limit {
		return values
	}
	out := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, values[i*(len(values)-1)/(limit-1)])
	}
	return out
}

// Pre-conditions: None.
// Post-conditions: The greater operand is returned.
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
