"""Unit tests for dynamic scene clip duration to Wan2.2 frame alignment."""

from __future__ import annotations

import math
from typing import Any

import pytest
from pydantic import ValidationError

from yt_video import animator, errors, models
from yt_video.errors import (
    DEFAULT_FPS,
    DEFAULT_NUM_FRAMES,
    MAX_NUM_FRAMES,
    MIN_NUM_FRAMES,
    NUM_FRAMES_MODULUS,
    ConfigValidationError,
)
from yt_video.models import VideoStageSpec, resolve_num_frames


def _spec_payload(**overrides: Any) -> dict[str, Any]:
    """Construct a minimal valid VideoStageSpec payload with optional overrides.

    Pre-conditions: overrides contains fields valid for VideoStageSpec.
    Post-conditions: returns a fresh mutable dict without mutating caller state.
    """
    payload: dict[str, Any] = {
        "run_id": "run-duration-1",
        "scene_number": 1,
        "prompt": "Slow dolly forward over misty alpine ridge",
        "inputs": {"keyframe_s3_key": "runs/run-duration-1/keyframes/scene_01.png"},
        "outputs": {"clip_s3_key": "runs/run-duration-1/clips/scene_01.mp4"},
    }
    payload.update(overrides)
    return payload


@pytest.mark.parametrize(
    ("duration_sec", "fps", "expected"),
    [
        # Exact 4*k + 1 frame counts at 16 fps.
        (17 / 16, 16, 17),
        (33 / 16, 16, 33),
        (49 / 16, 16, 49),
        (81 / 16, 16, 81),
        (121 / 16, 16, 121),
        # Nearest 4*k + 1 rounding (1 below, 1 above, exact midpoint snaps up).
        (48 / 16, 16, 49),
        (50 / 16, 16, 49),
        (51 / 16, 16, 53),
        (52 / 16, 16, 53),
        (5.0, 16, 81),
        # Non-default fps values.
        (3.0, 24, 73),
        (2.0, 8, 17),
        (4.0, 30, 121),
    ],
)
def test_resolve_num_frames_exact_and_nearest_snapping(
    duration_sec: float,
    fps: int,
    expected: int,
) -> None:
    """resolve_num_frames maps durations to the nearest Wan2.2 4*k+1 frame count.

    Pre-conditions: duration_sec > 0 and fps within [MIN_FPS, MAX_FPS].
    Post-conditions: result equals expected and satisfies the 4*k+1 invariant.
    """
    got = resolve_num_frames(duration_sec, fps=fps)
    assert got == expected
    assert MIN_NUM_FRAMES <= got <= MAX_NUM_FRAMES
    assert (got - 1) % NUM_FRAMES_MODULUS == 0


@pytest.mark.parametrize(
    ("duration_sec", "fps", "expected"),
    [
        (0.05, 16, MIN_NUM_FRAMES),
        (0.5, 16, MIN_NUM_FRAMES),
        (1.0, 16, MIN_NUM_FRAMES),
        (7.5, 16, 121),
        (10.5, 16, MAX_NUM_FRAMES),
        (12.0, 16, 121),
        (15.0, 16, MAX_NUM_FRAMES),
        (60.0, 24, MAX_NUM_FRAMES),
    ],
)
def test_resolve_num_frames_clamping(duration_sec: float, fps: int, expected: int) -> None:
    """Short and long durations clamp cleanly to [MIN_NUM_FRAMES, MAX_NUM_FRAMES].

    Pre-conditions: duration_sec produces raw frame counts outside bounds or at
    the native Wan2.2 121-frame cap.
    Post-conditions: result equals MIN_NUM_FRAMES or MAX_NUM_FRAMES (121) and
    obeys 4*k+1.
    """
    assert MAX_NUM_FRAMES == 121
    got = resolve_num_frames(duration_sec, fps=fps)
    assert got == expected
    assert (got - 1) % NUM_FRAMES_MODULUS == 0


def test_resolve_num_frames_override_and_backward_compatibility() -> None:
    """Explicit num_frames takes precedence and None duration keeps DEFAULT_NUM_FRAMES.

    Pre-conditions: DEFAULT_NUM_FRAMES and DEFAULT_FPS are package constants.
    Post-conditions: omitted duration yields DEFAULT_NUM_FRAMES and explicit
    overrides are preserved verbatim.
    """
    assert resolve_num_frames(None) == DEFAULT_NUM_FRAMES
    assert resolve_num_frames(None, fps=DEFAULT_FPS, explicit_num_frames=None) == DEFAULT_NUM_FRAMES
    assert resolve_num_frames(3.0, fps=16, explicit_num_frames=81) == 81
    assert resolve_num_frames(10.0, fps=16, explicit_num_frames=33) == 33
    assert resolve_num_frames(None, fps=16, explicit_num_frames=49) == 49


@pytest.mark.parametrize("bad_duration", [0.0, -0.001, -5.0, math.nan, math.inf, -math.inf])
def test_resolve_num_frames_rejects_invalid_duration(bad_duration: float) -> None:
    """Zero, negative, NaN, and Inf durations raise ConfigValidationError.

    Pre-conditions: bad_duration is non-positive or non-finite.
    Post-conditions: ConfigValidationError is raised without returning a count.
    """
    with pytest.raises(ConfigValidationError):
        resolve_num_frames(bad_duration)


def test_resolve_num_frames_rejects_invalid_fps_and_explicit_frames() -> None:
    """Invalid fps or non-4*k+1 explicit_num_frames raise ConfigValidationError.

    Pre-conditions: inputs violate fps or Wan2.2 modulus bounds.
    Post-conditions: ConfigValidationError is raised for each violation.
    """
    with pytest.raises(ConfigValidationError):
        resolve_num_frames(3.0, fps=0)
    with pytest.raises(ConfigValidationError):
        resolve_num_frames(3.0, fps=61)
    with pytest.raises(ConfigValidationError):
        resolve_num_frames(3.0, explicit_num_frames=80)
    with pytest.raises(ConfigValidationError):
        resolve_num_frames(3.0, explicit_num_frames=13)


def test_video_stage_spec_applies_duration_alignment_and_preserves_overrides() -> None:
    """VideoStageSpec derives num_frames from duration_sec unless explicitly overridden.

    Pre-conditions: VideoStageSpec accepts optional duration_sec and num_frames.
    Post-conditions:
        - Omitting both yields DEFAULT_NUM_FRAMES and duration_sec is None.
        - Supplying duration_sec without num_frames resolves num_frames using spec.fps.
        - Explicitly supplying num_frames (even equal to DEFAULT_NUM_FRAMES) wins.
        - Invalid duration_sec (zero, negative, NaN, Inf) fails validation.
    """
    legacy = VideoStageSpec.model_validate(_spec_payload())
    assert legacy.duration_sec is None
    assert legacy.num_frames == DEFAULT_NUM_FRAMES

    aligned = VideoStageSpec.model_validate(_spec_payload(duration_sec=3.0))
    assert aligned.duration_sec == 3.0
    assert aligned.num_frames == 49

    aligned_fps = VideoStageSpec.model_validate(_spec_payload(duration_sec=3.0, fps=24))
    assert aligned_fps.num_frames == 73

    clamped_low = VideoStageSpec.model_validate(_spec_payload(duration_sec=0.25))
    assert clamped_low.num_frames == MIN_NUM_FRAMES

    clamped_high = VideoStageSpec.model_validate(_spec_payload(duration_sec=20.0))
    assert clamped_high.num_frames == MAX_NUM_FRAMES

    override_default = VideoStageSpec.model_validate(
        _spec_payload(duration_sec=3.0, num_frames=DEFAULT_NUM_FRAMES),
    )
    assert override_default.num_frames == DEFAULT_NUM_FRAMES

    override_custom = VideoStageSpec.model_validate(
        _spec_payload(duration_sec=3.0, num_frames=33),
    )
    assert override_custom.num_frames == 33

    for bad in (0.0, -1.5, math.nan, math.inf, -math.inf):
        with pytest.raises(ValidationError):
            VideoStageSpec.model_validate(_spec_payload(duration_sec=bad))


def test_new_exports_reexported_by_animator() -> None:
    """MAX_NUM_FRAMES and resolve_num_frames are re-exported identically by animator.

    Pre-conditions: animator facade re-exports all split-module symbols.
    Post-conditions: identity checks match errors.MAX_NUM_FRAMES and models.resolve_num_frames.
    """
    assert animator.MAX_NUM_FRAMES is errors.MAX_NUM_FRAMES
    assert animator.resolve_num_frames is models.resolve_num_frames
