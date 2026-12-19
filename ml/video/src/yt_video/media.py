"""Media preparation helpers for video generation.

This module owns the CPU-side media concerns of the animation pipeline:
keyframe image normalisation, raw-frame to mp4 encoding via ffmpeg, and the
Wan2.2 spatial modulus alignment calculations.

Responsibilities:
    - Resize and centre-crop keyframe PNG payloads to the target geometry.
    - Encode uint8 RGB frame sequences into an H.264 mp4 through ffmpeg.
    - Derive and apply the spatial alignment multiple required by the
      Wan2.2 VAE/transformer pair.

Pre-conditions:
    Callers supply raw PNG bytes, uint8 RGB frames of the canonical target
    geometry, and an optional pipeline-like object exposing Wan2.2 config
    attributes.

Post-conditions:
    Every public function either returns a fully materialised result
    (PIL image or mp4 bytes) or raises ``VideoDataError`` /
    ``VideoUnavailableError``. No partial state is observable.
"""

from __future__ import annotations

import io
import math
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Final

import numpy as np
import numpy.typing as npt
from PIL import Image

from yt_video.errors import (
    DEFAULT_FPS,
    TARGET_HEIGHT,
    TARGET_WIDTH,
    VideoDataError,
    VideoUnavailableError,
)

__all__ = [
    "encode_frames_to_mp4",
    "prepare_keyframe_image",
]

_FFMPEG_BASE_ARGS: Final[tuple[str, ...]] = (
    "-nostdin",
    "-hide_banner",
    "-loglevel",
    "error",
    "-y",
)
_FFMPEG_INPUT_ARGS: Final[tuple[str, ...]] = (
    "-f",
    "rawvideo",
    "-vcodec",
    "rawvideo",
    "-pix_fmt",
    "rgb24",
)
_FFMPEG_OUTPUT_ARGS: Final[tuple[str, ...]] = (
    "-an",
    "-c:v",
    "libx264",
    "-pix_fmt",
    "yuv420p",
    "-crf",
    "18",
    "-preset",
    "medium",
    "-movflags",
    "+faststart",
)


def prepare_keyframe_image(
    png_bytes: bytes,
    target_width: int = TARGET_WIDTH,
    target_height: int = TARGET_HEIGHT,
) -> Image.Image:
    """Decode PNG bytes and return an RGB image at the requested geometry.

    The image is upscaled so it covers the target box, then centre-cropped to
    exactly ``target_width`` x ``target_height``.

    Pre-conditions:
        ``png_bytes`` must be a non-empty decodable PNG payload. Both target
        dimensions must be strictly positive.

    Post-conditions:
        Returns an ``Image.Image`` in RGB mode whose size equals
        ``(target_width, target_height)``. Raises ``VideoDataError`` when the
        payload is empty, undecodable, or the dimensions are invalid.
    """
    if not png_bytes:
        raise VideoDataError("keyframe png bytes are empty")
    if target_width <= 0 or target_height <= 0:
        raise VideoDataError(
            f"keyframe target dimensions must be positive, got {target_width}x{target_height}"
        )

    try:
        image = Image.open(io.BytesIO(png_bytes))
        image.load()
        rgb = image.convert("RGB")
        src_w, src_h = rgb.size
        if src_w <= 0 or src_h <= 0:
            raise VideoDataError("invalid keyframe image bytes")
        scale = max(target_width / src_w, target_height / src_h)
        resized = rgb.resize(
            (
                max(target_width, round(src_w * scale)),
                max(target_height, round(src_h * scale)),
            ),
            Image.Resampling.LANCZOS,
        )
        left = (resized.width - target_width) // 2
        top = (resized.height - target_height) // 2
        return resized.crop((left, top, left + target_width, top + target_height))
    except VideoDataError:
        raise
    except Exception:
        raise VideoDataError("invalid keyframe image bytes") from None


def encode_frames_to_mp4(
    frames: Sequence[npt.NDArray[np.uint8]],
    output_path: Path,
    fps: int = DEFAULT_FPS,
    ffmpeg_bin: str = "ffmpeg",
) -> bytes:
    """Encode uint8 RGB frames into an H.264 mp4 written to ``output_path``.

    Frames are serialised as contiguous raw RGB24 buffers and piped into an
    ffmpeg invocation using the canonical target geometry.

    Pre-conditions:
        ``frames`` must be a non-empty sequence of uint8 arrays shaped
        ``(TARGET_HEIGHT, TARGET_WIDTH, 3)``. ``fps`` must be positive and
        ``ffmpeg_bin`` must resolve to a runnable ffmpeg binary.

    Post-conditions:
        Returns the complete mp4 payload as ``bytes`` and leaves a non-empty
        mp4 file at ``output_path``. Raises ``VideoDataError`` for invalid
        inputs or encoding failure, and ``VideoUnavailableError`` when ffmpeg
        is missing or cannot be executed.
    """
    if not frames:
        raise VideoDataError("cannot encode mp4 from an empty frame sequence")
    if fps <= 0:
        raise VideoDataError(f"fps must be positive, got {fps}")

    expected_shape = (TARGET_HEIGHT, TARGET_WIDTH, 3)
    raw_chunks: list[bytes] = []
    for index, frame in enumerate(frames):
        if (
            not isinstance(frame, np.ndarray)
            or frame.ndim != 3
            or tuple(frame.shape) != expected_shape
            or frame.dtype != np.uint8
        ):
            raise VideoDataError(
                f"frame {index} must be a uint8 ndarray of shape {expected_shape}"
            )
        raw_chunks.append(np.ascontiguousarray(frame, dtype=np.uint8).tobytes())

    output_path.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        ffmpeg_bin,
        *_FFMPEG_BASE_ARGS,
        *_FFMPEG_INPUT_ARGS,
        "-s",
        f"{TARGET_WIDTH}x{TARGET_HEIGHT}",
        "-r",
        str(fps),
        "-i",
        "pipe:0",
        *_FFMPEG_OUTPUT_ARGS,
        str(output_path),
    ]

    try:
        proc = subprocess.run(
            cmd,
            input=b"".join(raw_chunks),
            capture_output=True,
            check=False,
        )
    except FileNotFoundError:
        raise VideoUnavailableError(f"ffmpeg binary not found: {ffmpeg_bin!r}") from None
    except OSError as exc:
        raise VideoUnavailableError(f"ffmpeg execution error: {exc}") from None

    if proc.returncode != 0 or not output_path.is_file() or output_path.stat().st_size == 0:
        stderr = proc.stderr.decode("utf-8", errors="replace").strip()
        raise VideoDataError(
            f"ffmpeg failed to encode mp4 to {str(output_path)!r} "
            f"(returncode={proc.returncode}): {stderr}"
        )

    return output_path.read_bytes()


def _align_up_to_multiple(value: int, multiple: int) -> int:
    """Round ``value`` up to the nearest inclusive multiple of ``multiple``.

    Pre-conditions:
        ``value`` and ``multiple`` must both be greater than or equal to 1.

    Post-conditions:
        Returns the smallest integer ``>= value`` divisible by ``multiple``.
        Raises ``VideoDataError`` when either input is below 1.
    """
    if value < 1 or multiple < 1:
        raise VideoDataError(
            f"alignment inputs must be >= 1, got value={value}, multiple={multiple}"
        )
    return ((value + multiple - 1) // multiple) * multiple


def _resolve_spatial_multiple(pipeline: Any) -> int:
    """Derive the spatial alignment multiple required by a Wan2.2 pipeline.

    The result combines the VAE spatial down-sampling factor with the
    transformer patch size (least common multiple over the spatial axes when
    the patch size is expressed per-axis).

    Pre-conditions:
        ``pipeline`` is an object optionally exposing
        ``vae_scale_factor_spatial`` and ``transformer.config.patch_size``;
        missing or malformed attributes fall back to conservative defaults.

    Post-conditions:
        Returns a positive int equal to ``vae_factor * patch_spatial``.
        Never raises for non-conforming pipeline objects.
    """
    raw_vae = getattr(pipeline, "vae_scale_factor_spatial", None)
    vae_factor = (
        raw_vae
        if isinstance(raw_vae, int) and not isinstance(raw_vae, bool) and raw_vae >= 1
        else 16
    )

    transformer = getattr(pipeline, "transformer", None)
    cfg = getattr(transformer, "config", None)
    patch_size = getattr(cfg, "patch_size", None)

    patch_spatial = 1
    if isinstance(patch_size, int) and not isinstance(patch_size, bool) and patch_size >= 1:
        patch_spatial = patch_size
    elif isinstance(patch_size, Sequence) and not isinstance(patch_size, str | bytes):
        spatial_axes = patch_size[1:] if len(patch_size) >= 3 else patch_size
        valid = [
            x for x in spatial_axes if isinstance(x, int) and not isinstance(x, bool) and x >= 1
        ]
        if valid:
            patch_spatial = math.lcm(*valid)

    return vae_factor * patch_spatial
