"""Thumbnail composition primitives for 1080x1920 vertical YouTube frames.

Part 1: constants, brand style model, font resolution/loading, and scrim overlay.
Part 2: headline layout, badge/headline drawing, and PNG byte rendering.

Pre-conditions: callers supply validated text/brand inputs and readable font files;
    no network or object-storage access happens in this module.
Post-conditions: rendered outputs are RGB PNG bytes sized to the 1080x1920 vertical
    frame contract; pure helpers never mutate their inputs.
"""

from __future__ import annotations

import io
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from PIL import Image, ImageDraw, ImageFont
from pydantic import BaseModel, ConfigDict, field_validator

CANVAS_WIDTH: int = 1080
CANVAS_HEIGHT: int = 1920
SCRIM_START_Y: int = 860
SCRIM_END_Y: int = 1560
SCRIM_MAX_ALPHA_FRACTION: float = 0.86
SCRIM_MAX_ALPHA: int = round(SCRIM_MAX_ALPHA_FRACTION * 255)
SCRIM_RGB: tuple[int, int, int] = (10, 10, 12)
SAFE_BOX_X_MIN: int = 96
SAFE_BOX_X_MAX: int = 984
SAFE_BOX_Y_MIN: int = 1060
SAFE_BOX_Y_MAX: int = 1380
HEADLINE_MAX_LINES: int = 3
FONT_SIZE_MAX: int = 96
FONT_SIZE_MIN: int = 68
FONT_SIZE_STEP: int = 4
LINE_SPACING_PX: int = 12
STROKE_WIDTH_PX: int = 4
STROKE_RGB: tuple[int, int, int] = (8, 8, 10)
BADGE_X: int = 96
BADGE_Y: int = 260
BADGE_MAX_HEIGHT: int = 56
BADGE_BG_RGBA: tuple[int, int, int, int] = (10, 10, 12, 199)

_SYSTEM_FONT_CANDIDATES: tuple[str, ...] = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
)


def parse_hex_rgb(color: str) -> tuple[int, int, int]:
    """Parse a ``#RRGGBB`` string into an (r, g, b) tuple.

    Pre-conditions: ``color`` is a 7 character string beginning with ``#``
    followed by exactly 6 hexadecimal digits (case insensitive).
    Post-conditions: returns ``(r, g, b)`` with each channel in ``[0, 255]``;
    raises ``ValueError`` for any other input.
    """
    if not isinstance(color, str) or len(color) != 7 or not color.startswith("#"):
        raise ValueError(f"invalid hex color, expected #RRGGBB: {color!r}")
    digits = color[1:]
    if not all(c in "0123456789abcdefABCDEF" for c in digits):
        raise ValueError(f"invalid hex color, non-hexadecimal digits: {color!r}")
    return (int(digits[0:2], 16), int(digits[2:4], 16), int(digits[4:6], 16))


class ThumbnailBrandStyle(BaseModel):
    """Brand styling knobs used when rendering a thumbnail overlay layer.

    Pre-conditions: colour fields must be ``#RRGGBB`` strings.
    Post-conditions: instance is frozen, unknown fields are ignored, and colour
    values are stored uppercased.
    """

    model_config = ConfigDict(extra="ignore", frozen=True, str_strip_whitespace=True)

    font_family: str = "DejaVu Sans"
    font_file: str = "DejaVuSans-Bold.ttf"
    primary_color: str = "#F4F4F6"
    active_word_color: str = "#38BDF8"
    series_badge_label: str = ""
    flux_style_anchor: str = ""

    @field_validator("primary_color", "active_word_color")
    @classmethod
    def _validate_hex(cls, value: str) -> str:
        """Validate and uppercase a hex colour field.

        Pre-conditions: ``value`` is a candidate ``#RRGGBB`` string.
        Post-conditions: returns the uppercased canonical form or raises
        ``ValueError`` via :func:`parse_hex_rgb`.
        """
        parse_hex_rgb(value)
        return value.upper()


def resolve_font_path(font_file: str, fonts_dir: Path | None = None) -> Path | None:
    """Locate ``font_file`` across candidate directories and system fallbacks.

    Pre-conditions: ``font_file`` is a non-empty font filename; ``fonts_dir`` is
    either ``None`` or an existing directory path.
    Post-conditions: returns the first readable path found, or ``None`` when no
    candidate exists.
    """
    names = [font_file, Path(font_file).name]

    search_dirs: list[Path] = []
    if fonts_dir is not None:
        search_dirs.append(Path(fonts_dir))
    env_dir = os.environ.get("YT_FONTS_DIR")
    if env_dir:
        search_dirs.append(Path(env_dir))
    search_dirs.append(Path("/app/assets/fonts"))
    search_dirs.append(Path("assets/fonts"))

    candidates: list[Path] = []
    for directory in search_dirs:
        for name in names:
            candidates.append(directory / name)
    for system_path in _SYSTEM_FONT_CANDIDATES:
        candidates.append(Path(system_path))

    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


def load_font(
    font_file: str,
    size: int,
    fonts_dir: Path | None = None,
) -> tuple[ImageFont.FreeTypeFont | ImageFont.ImageFont, str | None]:
    """Load a truetype font at ``size``, falling back to the PIL default.

    Pre-conditions: ``size >= 1``.
    Post-conditions: returns ``(font, resolved_path)`` when a file was found,
    otherwise ``(default_font, None)``; raises ``ValueError`` if ``size < 1``.
    """
    if size < 1:
        raise ValueError(f"font size must be >= 1, got {size}")
    path = resolve_font_path(font_file, fonts_dir=fonts_dir)
    if path is not None:
        return ImageFont.truetype(str(path), size=size), str(path)
    try:
        return ImageFont.load_default(size=size), None
    except TypeError:
        return ImageFont.load_default(), None


def build_scrim_overlay(width: int = CANVAS_WIDTH, height: int = CANVAS_HEIGHT) -> Image.Image:
    """Build a vertical dark alpha gradient overlay for headline legibility.

    Pre-conditions: ``width > 0`` and ``height > 0``.
    Post-conditions: returns an ``(width, height)`` RGBA image whose alpha is
    ``0`` above ``SCRIM_START_Y``, ramps linearly to ``SCRIM_MAX_ALPHA`` at
    ``SCRIM_END_Y``, and stays at ``SCRIM_MAX_ALPHA`` below it.
    """
    if width <= 0 or height <= 0:
        raise ValueError(f"overlay size must be positive, got {(width, height)}")

    arr = np.zeros((height, width, 4), dtype=np.uint8)
    arr[..., 0] = SCRIM_RGB[0]
    arr[..., 1] = SCRIM_RGB[1]
    arr[..., 2] = SCRIM_RGB[2]

    span = SCRIM_END_Y - SCRIM_START_Y
    for y in range(height):
        if y < SCRIM_START_Y:
            alpha = 0
        elif y <= SCRIM_END_Y:
            alpha = round(SCRIM_MAX_ALPHA * (y - SCRIM_START_Y) / span)
        else:
            alpha = SCRIM_MAX_ALPHA
        arr[y, :, 3] = alpha

    return Image.fromarray(arr)


def apply_dark_gradient_scrim(image: Image.Image) -> Image.Image:
    """Composite the standard dark scrim over a canvas-sized image.

    Pre-conditions: ``image.size == (CANVAS_WIDTH, CANVAS_HEIGHT)``.
    Post-conditions: returns a new RGBA image; the input is left unmodified.
    """
    if image.size != (CANVAS_WIDTH, CANVAS_HEIGHT):
        raise ValueError(f"image must be {(CANVAS_WIDTH, CANVAS_HEIGHT)}, got {image.size}")
    return Image.alpha_composite(image.convert("RGBA"), build_scrim_overlay())


_Font = ImageFont.FreeTypeFont | ImageFont.ImageFont

BADGE_FONT_SIZE_START: int = 28
BADGE_FONT_SIZE_MIN: int = 8
BADGE_FONT_SIZE_STEP: int = 2
BADGE_HORIZONTAL_PAD_PX: int = 18
BADGE_VERTICAL_PAD_PX: int = 10
BADGE_CORNER_RADIUS_PX: int = 8
ELLIPSIS: str = "..."
_EMPHASIS_PUNCTUATION: str = ".,!?;:'\""


@dataclass(frozen=True)
class HeadlineLayout:
    """Wrapped headline text plus the metrics required to draw it.

    Pre-conditions: produced only by :func:`layout_headline`; ``lines`` is
    non-empty and each entry is non-blank.
    Post-conditions: immutable snapshot of text fitting the headline safe box,
    with ``truncated`` set when content had to be dropped.
    """

    lines: tuple[str, ...]
    font_size: int
    line_heights: tuple[int, ...]
    total_width: int
    total_height: int
    truncated: bool


@dataclass(frozen=True)
class ThumbnailRenderReport:
    """Geometry and provenance recorded while rendering a thumbnail.

    Pre-conditions: produced only by :func:`render_thumbnail`; boxes are
    ``(x0, y0, x1, y1)`` canvas pixels with ``x0 <= x1`` and ``y0 <= y1``.
    Post-conditions: immutable snapshot matching the returned image.
    """

    width: int
    height: int
    layout: HeadlineLayout
    headline_bbox: tuple[int, int, int, int]
    badge_bbox: tuple[int, int, int, int] | None
    font_path_used: str | None


def _measure(draw: ImageDraw.ImageDraw, text: str, font: _Font, stroke: int) -> tuple[int, int]:
    """Measure ``text`` ink size including stroke.

    Pre-conditions: ``draw`` is a scratch drawer, ``font`` is loaded,
    ``stroke >= 0``.
    Post-conditions: returns ``(width, height)`` derived from the text bbox, or
    ``(0, 0)`` for empty text.
    """
    if not text:
        return (0, 0)
    bbox = draw.textbbox((0, 0), text, font=font, stroke_width=stroke)
    return (int(bbox[2] - bbox[0]), int(bbox[3] - bbox[1]))


def _shrink_with_ellipsis(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: _Font,
    max_width: int,
) -> str:
    """Trim ``text`` with a trailing ellipsis until it fits ``max_width``.

    Pre-conditions: ``text`` is non-blank, ``max_width > 0``, ``font`` loaded.
    Post-conditions: returns the longest prefix plus ``"..."`` whose measured
    width fits ``max_width``; ``"..."`` alone when nothing else can.
    """
    chars = list(text.rstrip())
    while chars:
        candidate = "".join(chars).rstrip() + ELLIPSIS
        if _measure(draw, candidate, font, STROKE_WIDTH_PX)[0] <= max_width:
            return candidate
        chars.pop()
    return ELLIPSIS


def _fit_text(draw: ImageDraw.ImageDraw, text: str, font: _Font, max_width: int) -> str:
    """Return ``text`` when it fits ``max_width``, otherwise ellipsis-trimmed.

    Pre-conditions: ``text`` is non-blank, ``max_width > 0``, ``font`` loaded.
    Post-conditions: the returned string always measures at most ``max_width``.
    """
    if _measure(draw, text, font, STROKE_WIDTH_PX)[0] <= max_width:
        return text
    return _shrink_with_ellipsis(draw, text, font, max_width)


def _stack_height(draw: ImageDraw.ImageDraw, lines: Sequence[str], font: _Font) -> int:
    """Stacked pixel height of ``lines`` including inter-line spacing.

    Pre-conditions: ``lines`` is non-empty and ``font`` is loaded.
    Post-conditions: returns ``sum(heights) + LINE_SPACING_PX * (n - 1)``.
    """
    heights = [_measure(draw, line, font, STROKE_WIDTH_PX)[1] for line in lines]
    return sum(heights) + LINE_SPACING_PX * (len(heights) - 1)


def _wrap_lines(
    draw: ImageDraw.ImageDraw,
    words: Sequence[str],
    font: _Font,
    max_width: int,
) -> tuple[list[str], list[int], list[int]]:
    """Greedily wrap ``words`` into lines no wider than ``max_width``.

    Pre-conditions: ``words`` is non-empty, ``max_width > 0``, ``font`` loaded.
    Post-conditions: returns ``(lines, line_widths, line_heights)`` of equal
    length; a single word wider than ``max_width`` forms its own oversized line.
    """
    lines: list[str] = []
    widths: list[int] = []
    heights: list[int] = []
    current: list[str] = []

    def _flush() -> None:
        if not current:
            return
        text = " ".join(current)
        width, height = _measure(draw, text, font, STROKE_WIDTH_PX)
        lines.append(text)
        widths.append(width)
        heights.append(height)
        current.clear()

    for word in words:
        candidate = " ".join([*current, word])
        width, _ = _measure(draw, candidate, font, STROKE_WIDTH_PX)
        if current and width > max_width:
            _flush()
            current.append(word)
        else:
            current.append(word)
    _flush()
    return lines, widths, heights


def _truncate_to_lines(
    draw: ImageDraw.ImageDraw,
    words: Sequence[str],
    font: _Font,
    max_width: int,
    max_height: int,
) -> HeadlineLayout:
    """Pack ``words`` into at most ``HEADLINE_MAX_LINES`` ellipsis-trimmed lines.

    Pre-conditions: ``words`` is non-empty, ``font`` is the ``FONT_SIZE_MIN``
    face, ``max_width > 0``, ``max_height > 0``.
    Post-conditions: returns a ``truncated=True`` layout with non-blank lines of
    at most ``max_width`` each and a stacked height at most ``max_height``.
    """
    lines: list[str] = []
    remaining = list(words)
    while remaining and len(lines) < HEADLINE_MAX_LINES:
        final = len(lines) == HEADLINE_MAX_LINES - 1
        current: list[str] = []
        while remaining:
            candidate = " ".join([*current, remaining[0]])
            probe = (
                _shrink_with_ellipsis(draw, candidate, font, max_width)
                if final and len(remaining) > 1
                else candidate
            )
            if current and _measure(draw, probe, font, STROKE_WIDTH_PX)[0] > max_width:
                break
            current.append(remaining.pop(0))
        if not current:
            current = [remaining.pop(0)]
        line = " ".join(current)
        if remaining or len(line) > len(" ".join(words)):
            line = _shrink_with_ellipsis(draw, line, font, max_width)
        lines.append(_fit_text(draw, line, font, max_width))

    while len(lines) > 1 and _stack_height(draw, lines, font) > max_height:
        last = _shrink_with_ellipsis(draw, lines[-1], font, max_width)
        lines.pop()
        lines[-1] = last
    if not lines:
        lines = [_fit_text(draw, " ".join(words), font, max_width)]

    line_heights = tuple(_measure(draw, line, font, STROKE_WIDTH_PX)[1] for line in lines)
    line_widths = tuple(_measure(draw, line, font, STROKE_WIDTH_PX)[0] for line in lines)
    return HeadlineLayout(
        lines=tuple(lines),
        font_size=FONT_SIZE_MIN,
        line_heights=line_heights,
        total_width=max(line_widths),
        total_height=sum(line_heights) + LINE_SPACING_PX * (len(line_heights) - 1),
        truncated=True,
    )


def layout_headline(
    headline: str,
    brand_style: ThumbnailBrandStyle,
    fonts_dir: Path | None = None,
) -> HeadlineLayout:
    """Pick the largest font size whose wrapped headline fits the safe box.

    Pre-conditions: ``headline`` holds at least one non-whitespace character;
    ``fonts_dir`` is ``None`` or a directory path.
    Post-conditions: returns a layout with ``FONT_SIZE_MIN <= font_size <=
    FONT_SIZE_MAX``, at most ``HEADLINE_MAX_LINES`` non-blank lines each at most
    ``SAFE_BOX_X_MAX - SAFE_BOX_X_MIN`` wide, stacked height at most
    ``SAFE_BOX_Y_MAX - SAFE_BOX_Y_MIN``; raises ``ValueError`` if blank.
    """
    normalized = " ".join(headline.split())
    if not normalized:
        raise ValueError("headline must contain at least one non-whitespace character")

    max_width = SAFE_BOX_X_MAX - SAFE_BOX_X_MIN
    max_height = SAFE_BOX_Y_MAX - SAFE_BOX_Y_MIN
    draw = ImageDraw.Draw(Image.new("RGBA", (1, 1)))

    for font_size in range(FONT_SIZE_MAX, FONT_SIZE_MIN - 1, -FONT_SIZE_STEP):
        font, _ = load_font(brand_style.font_file, font_size, fonts_dir=fonts_dir)
        lines, line_widths, line_heights = _wrap_lines(draw, normalized.split(), font, max_width)
        total_height = sum(line_heights) + LINE_SPACING_PX * (len(line_heights) - 1)
        if (
            len(lines) <= HEADLINE_MAX_LINES
            and all(width <= max_width for width in line_widths)
            and total_height <= max_height
        ):
            return HeadlineLayout(
                lines=tuple(lines),
                font_size=font_size,
                line_heights=tuple(line_heights),
                total_width=max(line_widths),
                total_height=total_height,
                truncated=False,
            )

    font, _ = load_font(brand_style.font_file, FONT_SIZE_MIN, fonts_dir=fonts_dir)
    return _truncate_to_lines(draw, normalized.split(), font, max_width, max_height)


def _draw_series_badge(
    draw: ImageDraw.ImageDraw,
    brand_style: ThumbnailBrandStyle,
    fonts_dir: Path | None,
) -> tuple[tuple[int, int, int, int], str | None]:
    """Draw the series badge pill anchored at ``(BADGE_X, BADGE_Y)``.

    Pre-conditions: ``draw`` targets a canvas-sized RGBA image and
    ``brand_style.series_badge_label`` holds a non-blank label.
    Post-conditions: returns ``((x0, y0, x1, y1), font_path)`` for a pill no
    wider than ``SAFE_BOX_X_MAX - BADGE_X`` and at most ``BADGE_MAX_HEIGHT``
    tall, with the uppercased label centred inside it.
    """
    label = " ".join(brand_style.series_badge_label.split()).upper()
    max_width = SAFE_BOX_X_MAX - BADGE_X
    accent = parse_hex_rgb(brand_style.active_word_color) + (255,)

    size = BADGE_FONT_SIZE_START
    font, font_path = load_font(brand_style.font_file, size, fonts_dir=fonts_dir)
    text_w, text_h = _measure(draw, label, font, 0)
    while size > BADGE_FONT_SIZE_MIN and (
        text_w + 2 * BADGE_HORIZONTAL_PAD_PX > max_width
        or text_h + 2 * BADGE_VERTICAL_PAD_PX > BADGE_MAX_HEIGHT
    ):
        size -= BADGE_FONT_SIZE_STEP
        font, font_path = load_font(brand_style.font_file, size, fonts_dir=fonts_dir)
        text_w, text_h = _measure(draw, label, font, 0)

    x0, y0 = BADGE_X, BADGE_Y
    x1 = min(SAFE_BOX_X_MAX, x0 + text_w + 2 * BADGE_HORIZONTAL_PAD_PX)
    y1 = y0 + min(BADGE_MAX_HEIGHT, text_h + 2 * BADGE_VERTICAL_PAD_PX)
    draw.rounded_rectangle(
        (x0, y0, x1, y1),
        radius=BADGE_CORNER_RADIUS_PX,
        fill=BADGE_BG_RGBA,
        outline=accent,
        width=1,
    )
    draw.text(((x0 + x1 - text_w) / 2, (y0 + y1 - text_h) / 2), label, font=font, fill=accent)
    return (x0, y0, x1, y1), font_path


def _emphasis_tokens(text: str) -> list[tuple[str, str]]:
    """Split ``text`` into ``(token, separator)`` pairs that rebuild it exactly.

    Pre-conditions: ``text`` is a single headline line.
    Post-conditions: concatenating each ``token + separator`` reproduces ``text``
    character for character.
    """
    parts = [(raw, " ") for raw in text.split(" ")]
    if parts:
        parts[-1] = (parts[-1][0], "")
    return parts


def _normalize_word(word: str) -> str:
    """Lowercase ``word`` and strip outer emphasis punctuation.

    Pre-conditions: ``word`` is a single token.
    Post-conditions: returns a stripped, lowercased token suitable for set
    membership tests.
    """
    return word.strip().strip(_EMPHASIS_PUNCTUATION).lower()


def render_thumbnail(
    base_image: Image.Image,
    headline: str,
    brand_style: ThumbnailBrandStyle,
    fonts_dir: Path | None = None,
    emphasis_words: Sequence[str] | None = None,
) -> tuple[Image.Image, ThumbnailRenderReport]:
    """Composite the scrim, optional badge, and headline onto ``base_image``.

    Pre-conditions: ``base_image.size == (CANVAS_WIDTH, CANVAS_HEIGHT)`` and
    ``headline`` is non-blank.
    Post-conditions: returns ``(rgb_image, report)`` whose headline ink stays
    within ``[SAFE_BOX_X_MIN, SAFE_BOX_X_MAX] x [SAFE_BOX_Y_MIN, SAFE_BOX_Y_MAX]``.
    """
    expected = (CANVAS_WIDTH, CANVAS_HEIGHT)
    if base_image.size != expected:
        raise ValueError(f"base_image must be {expected}, got {base_image.size}")

    canvas = apply_dark_gradient_scrim(base_image)
    draw = ImageDraw.Draw(canvas)
    layout = layout_headline(headline, brand_style, fonts_dir=fonts_dir)
    font, font_path_used = load_font(brand_style.font_file, layout.font_size, fonts_dir=fonts_dir)

    badge_bbox: tuple[int, int, int, int] | None = None
    if brand_style.series_badge_label.strip():
        badge_bbox, _ = _draw_series_badge(draw, brand_style, fonts_dir=fonts_dir)

    primary_fill = parse_hex_rgb(brand_style.primary_color) + (255,)
    active_fill = parse_hex_rgb(brand_style.active_word_color) + (255,)
    stroke_fill = STROKE_RGB + (255,)
    wanted: frozenset[str] | None = None
    if emphasis_words is not None:
        wanted = frozenset(_normalize_word(word) for word in emphasis_words if word.strip())

    min_x, min_y = SAFE_BOX_X_MAX, SAFE_BOX_Y_MAX
    max_x, max_y = SAFE_BOX_X_MIN, SAFE_BOX_Y_MIN
    cursor_y = SAFE_BOX_Y_MIN
    for line, layout_height in zip(layout.lines, layout.line_heights, strict=True):
        bbox = draw.textbbox((0, 0), line, font=font, stroke_width=STROKE_WIDTH_PX)
        line_h = int(bbox[3] - bbox[1])
        draw_x = int(SAFE_BOX_X_MIN - bbox[0])
        draw_y = int(cursor_y - bbox[1])
        if wanted is None:
            draw.text(
                (draw_x, draw_y),
                line,
                font=font,
                fill=primary_fill,
                stroke_width=STROKE_WIDTH_PX,
                stroke_fill=stroke_fill,
            )
        else:
            token_x = float(draw_x)
            for token, separator in _emphasis_tokens(line):
                chunk = token + separator
                fill = active_fill if _normalize_word(token) in wanted else primary_fill
                draw.text(
                    (token_x, draw_y),
                    chunk,
                    font=font,
                    fill=fill,
                    stroke_width=STROKE_WIDTH_PX,
                    stroke_fill=stroke_fill,
                )
                token_x += draw.textlength(chunk, font=font)
        min_x = min(min_x, int(draw_x + bbox[0]))
        max_x = max(max_x, int(draw_x + bbox[2]))
        min_y = min(min_y, int(draw_y + bbox[1]))
        max_y = max(max_y, int(draw_y + bbox[3]))
        cursor_y += max(line_h, layout_height) + LINE_SPACING_PX

    report = ThumbnailRenderReport(
        width=CANVAS_WIDTH,
        height=CANVAS_HEIGHT,
        layout=layout,
        headline_bbox=(min_x, min_y, max_x, max_y),
        badge_bbox=badge_bbox,
        font_path_used=font_path_used,
    )
    return canvas.convert("RGB"), report


def render_thumbnail_bytes(
    base_image: Image.Image,
    headline: str,
    brand_style: ThumbnailBrandStyle,
    fonts_dir: Path | None = None,
    emphasis_words: Sequence[str] | None = None,
) -> tuple[bytes, ThumbnailRenderReport]:
    """Render the thumbnail and encode it as PNG bytes.

    Pre-conditions: identical to :func:`render_thumbnail`.
    Post-conditions: returns ``(png_bytes, report)`` where ``report`` matches the
    composition produced by :func:`render_thumbnail`.
    """
    image, report = render_thumbnail(
        base_image,
        headline,
        brand_style,
        fonts_dir=fonts_dir,
        emphasis_words=emphasis_words,
    )
    buf = io.BytesIO()
    image.save(buf, format="PNG")
    return buf.getvalue(), report
