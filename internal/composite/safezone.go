package composite

import (
	"errors"
	"fmt"
	"image"
	"image/png"
	"os"
	"strings"
)

// Frame geometry and safe-zone bounds for 1080x1920 vertical composites.
//
// Dead zones describe platform chrome (status bar, progress slider, right
// interaction rail) that composited content must never paint into. The ASS
// constants bound burned-in subtitle events so they stay inside the readable
// band regardless of player chrome.
//
// Pre-conditions: none; these are compile-time 1080x1920 safe-zone invariants.
// Post-conditions: validators enforce these exact bounds across ASS and Pillow inputs.
const (
	// FrameWidth is the composited frame width in pixels.
	FrameWidth = 1080

	// FrameHeight is the composited frame height in pixels.
	FrameHeight = 1920

	// TopDeadZoneMaxY is the first row (exclusive bound) that content may occupy.
	TopDeadZoneMaxY = 220

	// BottomDeadZoneMinY is the first row that content must not reach.
	BottomDeadZoneMinY = 1500

	// RightDeadZoneMinX is the first column that content must not reach.
	RightDeadZoneMinX = 900

	// RightRailMinY is the first row occupied by the right interaction rail.
	RightRailMinY = 860

	// RightRailMaxY is the last row occupied by the right interaction rail.
	RightRailMaxY = 1500

	// LeftOverscanMaxX is the last column swallowed by phone overscan on the left.
	LeftOverscanMaxX = 72

	// RequiredASSAlignment is the ASS \an value that anchors subtitles bottom-center.
	RequiredASSAlignment = 2

	// MinASSMarginL is the minimum ASS left margin in pixels.
	MinASSMarginL = 180

	// MinASSMarginR is the minimum ASS right margin in pixels.
	MinASSMarginR = 180

	// MinASSMarginV is the minimum ASS vertical margin in pixels.
	MinASSMarginV = 480

	// MaxASSLinesPerEvent is the maximum number of lines a single event may carry.
	MaxASSLinesPerEvent = 2

	// SoftMaxASSLineChars is the preferred maximum character count per line.
	SoftMaxASSLineChars = 16

	// HardMaxASSLineChars is the absolute maximum character count per line.
	HardMaxASSLineChars = 18

	// DefaultOverlayAlphaThreshold is the alpha value above which an overlay pixel
	// is considered painted when scanning for safe-zone intrusions.
	DefaultOverlayAlphaThreshold uint8 = 16
)

// ErrSafeZoneViolation is the sentinel wrapped by every safe-zone failure so
// callers can branch with errors.Is regardless of violation cardinality.
//
// Pre-conditions: none.
// Post-conditions: errors.Is(err, ErrSafeZoneViolation) is true for every *SafeZoneError.
var ErrSafeZoneViolation = errors.New("composite: safe-zone violation")

// SafeZoneViolation is a single failed safe-zone check.
//
// Pre-conditions: Rule, Location and Message are populated by a validator.
// Post-conditions: serializes deterministically to JSON for audit and dashboard display.
type SafeZoneViolation struct {
	// Rule is the stable machine-readable identifier of the violated rule.
	Rule string `json:"rule"`
	// Location names the offending element, box or pixel coordinate.
	Location string `json:"location"`
	// Message is the human-readable explanation of the failure.
	Message string `json:"message"`
}

// SafeZoneError aggregates one or more SafeZoneViolation values and unwraps to
// ErrSafeZoneViolation.
//
// Pre-conditions: constructed with at least one SafeZoneViolation on failure.
// Post-conditions: Error() formats all violations and Unwrap() returns ErrSafeZoneViolation.
type SafeZoneError struct {
	// Violations holds every detected failure in deterministic check order.
	Violations []SafeZoneViolation
}

// Error renders the aggregated violations.
//
// Pre-conditions: none; a nil receiver is tolerated.
//
// Post-conditions: returns "location [rule]: message" per violation joined by
// "; ". For a nil receiver or an empty violation set it returns the sentinel
// message instead of the empty string.
func (e *SafeZoneError) Error() string {
	if e == nil || len(e.Violations) == 0 {
		return ErrSafeZoneViolation.Error()
	}

	parts := make([]string, 0, len(e.Violations))
	for _, v := range e.Violations {
		parts = append(parts, fmt.Sprintf("%s [%s]: %s", v.Location, v.Rule, v.Message))
	}

	return strings.Join(parts, "; ")
}

// Unwrap exposes the sentinel so errors.Is(err, ErrSafeZoneViolation) holds.
//
// Pre-conditions: none; a nil receiver is tolerated.
//
// Post-conditions: always returns ErrSafeZoneViolation.
func (e *SafeZoneError) Unwrap() error {
	return ErrSafeZoneViolation
}

// Rect is an axis-aligned pixel rectangle in frame coordinates.
type Rect struct {
	// X is the left edge in pixels from the frame origin.
	X int `json:"x"`
	// Y is the top edge in pixels from the frame origin.
	Y int `json:"y"`
	// Width is the horizontal extent in pixels.
	Width int `json:"width"`
	// Height is the vertical extent in pixels.
	Height int `json:"height"`
}

// Right returns the exclusive right edge of the rectangle.
//
// Pre-conditions: none.
//
// Post-conditions: returns X + Width.
func (r Rect) Right() int {
	return r.X + r.Width
}

// Bottom returns the exclusive bottom edge of the rectangle.
//
// Pre-conditions: none.
//
// Post-conditions: returns Y + Height.
func (r Rect) Bottom() int {
	return r.Y + r.Height
}

// Empty reports whether the rectangle carries no area.
//
// Pre-conditions: none.
//
// Post-conditions: returns true when Width or Height is non-positive.
func (r Rect) Empty() bool {
	return r.Width <= 0 || r.Height <= 0
}

// PillowTextLayout is the pixel-bounds record emitted by the Pillow headline
// renderer, validated against the composite safe zones.
type PillowTextLayout struct {
	// FrameWidth is the frame width the layout was rendered against.
	FrameWidth int `json:"frame_width"`
	// FrameHeight is the frame height the layout was rendered against.
	FrameHeight int `json:"frame_height"`
	// HeadlineBoxes holds one box per rendered headline line, top to bottom.
	HeadlineBoxes []Rect `json:"headline_boxes"`
	// SeriesBadge is the optional badge box rendered beside the headline.
	SeriesBadge *Rect `json:"series_badge,omitempty"`
}

// ValidateTextBox checks a single text box against every frame safe zone.
//
// Pre-conditions: location is a non-empty identifier for the box under test;
// box is expressed in frame pixel coordinates.
//
// Post-conditions: returns one violation per failed rule in the order
// empty_box, frame_bounds, left_overscan, top_dead_zone, bottom_dead_zone,
// right_dead_zone; an empty (possibly nil) slice means the box is compliant.
func ValidateTextBox(location string, box Rect) []SafeZoneViolation {
	var violations []SafeZoneViolation

	add := func(rule string, message string) {
		violations = append(violations, SafeZoneViolation{
			Rule:     rule,
			Location: location,
			Message:  message,
		})
	}

	if box.Empty() {
		add("empty_box", fmt.Sprintf("box has non-positive size %dx%d", box.Width, box.Height))
	}

	if box.X < 0 || box.Y < 0 || box.Right() > FrameWidth || box.Bottom() > FrameHeight {
		add(
			"frame_bounds",
			fmt.Sprintf(
				"box x=%d y=%d w=%d h=%d (right=%d bottom=%d) escapes frame %dx%d",
				box.X, box.Y, box.Width, box.Height, box.Right(), box.Bottom(), FrameWidth, FrameHeight,
			),
		)
	}

	if box.X < LeftOverscanMaxX {
		add(
			"left_overscan",
			fmt.Sprintf("left edge x=%d is inside the overscan band x<%d", box.X, LeftOverscanMaxX),
		)
	}

	if box.Y < TopDeadZoneMaxY {
		add(
			"top_dead_zone",
			fmt.Sprintf("top edge y=%d is inside the top dead zone y<%d", box.Y, TopDeadZoneMaxY),
		)
	}

	if box.Bottom() > BottomDeadZoneMinY {
		add(
			"bottom_dead_zone",
			fmt.Sprintf("bottom edge y=%d is inside the bottom dead zone y>=%d", box.Bottom(), BottomDeadZoneMinY),
		)
	}

	if box.Right() > RightDeadZoneMinX {
		add(
			"right_dead_zone",
			fmt.Sprintf("right edge x=%d is inside the right dead zone x>=%d", box.Right(), RightDeadZoneMinX),
		)
	}

	return violations
}

// ValidatePillowLayout checks a Pillow headline layout against the frame
// contract and every box safe zone.
//
// Pre-conditions: layout is the serialised output of the headline renderer;
// HeadlineBoxes are ordered top to bottom.
//
// Post-conditions: returns nil when the frame size matches, the headline line
// count is within [1,3] and every headline box plus the optional series badge
// pass ValidateTextBox; otherwise returns a *SafeZoneError carrying every
// violation in check order.
func ValidatePillowLayout(layout PillowTextLayout) error {
	var violations []SafeZoneViolation

	if layout.FrameWidth != FrameWidth || layout.FrameHeight != FrameHeight {
		violations = append(violations, SafeZoneViolation{
			Rule:     "frame_size",
			Location: "pillow_layout",
			Message: fmt.Sprintf(
				"layout frame %dx%d does not match expected %dx%d",
				layout.FrameWidth, layout.FrameHeight, FrameWidth, FrameHeight,
			),
		})
	}

	if len(layout.HeadlineBoxes) < 1 || len(layout.HeadlineBoxes) > 3 {
		violations = append(violations, SafeZoneViolation{
			Rule:     "headline_line_count",
			Location: "pillow_layout",
			Message: fmt.Sprintf(
				"headline line count %d is outside the supported range [1,3]",
				len(layout.HeadlineBoxes),
			),
		})
	}

	for i := range layout.HeadlineBoxes {
		location := fmt.Sprintf("headline_line_%d", i+1)
		violations = append(violations, ValidateTextBox(location, layout.HeadlineBoxes[i])...)
	}

	if layout.SeriesBadge != nil {
		violations = append(violations, ValidateTextBox("series_badge", *layout.SeriesBadge)...)
	}

	if len(violations) == 0 {
		return nil
	}

	return &SafeZoneError{Violations: violations}
}

// overlayRegionHit accumulates the violation count and first offending pixel
// for one scanned safe-zone region.
type overlayRegionHit struct {
	// rule is the SafeZoneViolation.Rule emitted for this region.
	rule string
	// message describes the region in human-readable terms.
	message string
	// matched reports whether any opaque pixel landed in this region.
	matched bool
	// count is the number of opaque pixels that landed in this region.
	count int
	// firstX is the frame-relative x of the first offending pixel.
	firstX int
	// firstY is the frame-relative y of the first offending pixel.
	firstY int
}

// ValidateOverlayPixels scans every pixel of an overlay for opaque content
// inside the frame dead zones and the left overscan band.
//
// Pre-conditions: img is either nil or a fully materialised image of exactly
// FrameWidth x FrameHeight; alphaThreshold is the inclusive maximum tolerated
// alpha (use DefaultOverlayAlphaThreshold when unsure).
//
// Post-conditions: returns nil when img is non-nil, correctly sized and no
// pixel with alpha greater than alphaThreshold falls into a forbidden region;
// otherwise returns a *SafeZoneError with at most one violation per region,
// each reporting the region's pixel count and first offending coordinate. A nil
// image or a size mismatch is rejected before the pixel scan begins.
func ValidateOverlayPixels(img image.Image, alphaThreshold uint8) error {
	if img == nil {
		return errors.New("composite: overlay image is nil")
	}

	bounds := img.Bounds()
	if bounds.Dx() != FrameWidth || bounds.Dy() != FrameHeight {
		return &SafeZoneError{Violations: []SafeZoneViolation{{
			Rule:     "frame_dimensions",
			Location: "overlay_bounds",
			Message: fmt.Sprintf(
				"overlay bounds %dx%d do not match required %dx%d",
				bounds.Dx(), bounds.Dy(), FrameWidth, FrameHeight,
			),
		}}}
	}

	hits := []*overlayRegionHit{
		{rule: "top_dead_zone", message: fmt.Sprintf("top dead zone y<%d", TopDeadZoneMaxY)},
		{rule: "bottom_dead_zone", message: fmt.Sprintf("bottom dead zone y>=%d", BottomDeadZoneMinY)},
		{rule: "right_dead_zone", message: fmt.Sprintf("right dead zone x>=%d", RightDeadZoneMinX)},
		{rule: "left_overscan", message: fmt.Sprintf("left overscan band x<%d", LeftOverscanMaxX)},
	}

	record := func(hit *overlayRegionHit, x int, y int) {
		if !hit.matched {
			hit.matched = true
			hit.firstX = x
			hit.firstY = y
		}
		hit.count++
	}

	for py := bounds.Min.Y; py < bounds.Max.Y; py++ {
		for px := bounds.Min.X; px < bounds.Max.X; px++ {
			_, _, _, a := img.At(px, py).RGBA()
			if uint8(a>>8) <= alphaThreshold {
				continue
			}

			x := px - bounds.Min.X
			y := py - bounds.Min.Y

			if y < TopDeadZoneMaxY {
				record(hits[0], x, y)
			}
			if y >= BottomDeadZoneMinY {
				record(hits[1], x, y)
			}
			if x >= RightDeadZoneMinX {
				record(hits[2], x, y)
			}
			if x < LeftOverscanMaxX {
				record(hits[3], x, y)
			}
		}
	}

	var violations []SafeZoneViolation
	for _, hit := range hits {
		if !hit.matched {
			continue
		}

		violations = append(violations, SafeZoneViolation{
			Rule:     hit.rule,
			Location: fmt.Sprintf("overlay_pixels(%d,%d)", hit.firstX, hit.firstY),
			Message: fmt.Sprintf(
				"%d opaque pixel(s) exceed alpha threshold %d in the %s",
				hit.count, alphaThreshold, hit.message,
			),
		})
	}

	if len(violations) == 0 {
		return nil
	}

	return &SafeZoneError{Violations: violations}
}

// ValidateOverlayPNGFile decodes the PNG at path and validates its alpha
// coverage against the frame safe zones.
//
// Pre-conditions: path is a non-empty filesystem path to a readable PNG of
// exactly FrameWidth x FrameHeight; alphaThreshold is the inclusive maximum
// tolerated alpha.
//
// Post-conditions: returns nil when the file opens, decodes as PNG and passes
// ValidateOverlayPixels; I/O and decode failures are returned as wrapped
// errors, safe-zone failures as *SafeZoneError. The file handle is always
// closed before returning.
func ValidateOverlayPNGFile(path string, alphaThreshold uint8) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("composite: overlay png path is empty")
	}

	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("composite: open overlay png %s: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	img, decodeErr := png.Decode(f)
	if decodeErr != nil {
		return fmt.Errorf("composite: decode overlay png %s: %w", path, decodeErr)
	}

	return ValidateOverlayPixels(img, alphaThreshold)
}
