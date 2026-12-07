"""Tests for container env config, stage spec validation, and media helpers."""

from __future__ import annotations

import json
import subprocess
from io import BytesIO
from pathlib import Path
from typing import Any

import numpy as np
import numpy.typing as npt
import pytest
from PIL import Image
from pydantic import ValidationError

from yt_video.animator import (
    DEFAULT_MODEL_WAN22_A14B,
    DEFAULT_MODEL_WAN22_TI2V_5B,
    ConfigValidationError,
    ContainerEnvConfig,
    VideoDataError,
    VideoModelTier,
    VideoStageSpec,
    VideoUnavailableError,
    encode_frames_to_mp4,
    prepare_keyframe_image,
)

_SECRET_ACCESS_KEY = "TOP_SECRET_AK"
_SECRET_SECRET_KEY = "TOP_SECRET_SK"


def _make_png_bytes(width: int = 1080, height: int = 1920) -> bytes:
    """Build an in-memory PNG of the requested size.

    Pre-conditions: width and height are positive pixel counts.
    Post-conditions: returns PNG-encoded bytes decodable by Pillow.
    """
    buffer = BytesIO()
    Image.new("RGB", (width, height), (120, 60, 200)).save(buffer, format="PNG")
    return buffer.getvalue()


def _valid_spec_dict(**overrides: Any) -> dict[str, Any]:
    """Return a minimal valid stage-spec payload with optional overrides.

    Pre-conditions: overrides must be keyword values assignable to spec fields.
    Post-conditions: returns a fresh mutable dict suitable for model validation.
    """
    payload: dict[str, Any] = {
        "run_id": "run-1",
        "scene_number": 1,
        "prompt": "A dramatic drone sweep over mountain peaks",
        "inputs": {"keyframe_s3_key": "runs/run-1/keyframes/scene_01.png"},
        "outputs": {"clip_s3_key": "runs/run-1/clips/scene_01.mp4"},
    }
    payload.update(overrides)
    return payload


def _error_messages(exc: BaseException) -> list[str]:
    """Return the validator messages of an error without pydantic's raw input echo.

    Pre-conditions: exc was raised while validating a spec or container config.
    Post-conditions: returns only human-readable messages, excluding echoed input values.
    """
    if isinstance(exc, ValidationError):
        return [str(err["msg"]) for err in exc.errors()]
    return [str(exc)]


def _apply_env(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> None:
    """Populate the environment for container config tests.

    Pre-conditions: monkeypatch is an active pytest fixture; env maps names to values.
    Post-conditions: each key is set and unrelated stage/S3 vars are cleared first.
    """
    for name in (
        "STAGE_SPEC_S3_KEY",
        "STAGE_RESULT_S3_KEY",
        "S3_ENDPOINT",
        "S3_BUCKET",
        "S3_ACCESS_KEY",
        "S3_SECRET_KEY",
        "HF_HUB_OFFLINE",
    ):
        monkeypatch.delenv(name, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)


def test_container_env_config_and_secret_hygiene(monkeypatch: pytest.MonkeyPatch) -> None:
    """Container config parses env and never exposes credentials in output.

    Pre-conditions: environment variables are controllable via monkeypatch.
    Post-conditions: config values are normalised and secrets stay hidden.
    """
    _apply_env(
        monkeypatch,
        {
            "STAGE_SPEC_S3_KEY": "runs/r1/spec.json",
            "STAGE_RESULT_S3_KEY": "runs/r1/result.json",
            "S3_ENDPOINT": "http://seaweedfs-s3:8333/",
            "S3_BUCKET": "youtube-factory",
            "S3_ACCESS_KEY": _SECRET_ACCESS_KEY,
            "S3_SECRET_KEY": _SECRET_SECRET_KEY,
        },
    )

    cfg = ContainerEnvConfig.from_env()

    assert cfg.s3_endpoint == "http://seaweedfs-s3:8333"
    assert cfg.hf_hub_offline is True

    for rendered in (repr(cfg), str(cfg), cfg.model_dump_json()):
        assert _SECRET_ACCESS_KEY not in rendered
        assert _SECRET_SECRET_KEY not in rendered

    monkeypatch.delenv("S3_SECRET_KEY")
    with pytest.raises(ConfigValidationError) as exc_info:
        ContainerEnvConfig.from_env()
    first_messages = _error_messages(exc_info.value)
    assert all(_SECRET_ACCESS_KEY not in msg for msg in first_messages)
    assert all(_SECRET_SECRET_KEY not in msg for msg in first_messages)

    _apply_env(
        monkeypatch,
        {
            "STAGE_SPEC_S3_KEY": "/bad/key",
            "STAGE_RESULT_S3_KEY": "runs/r1/result.json",
            "S3_ENDPOINT": "http://seaweedfs-s3:8333/",
            "S3_BUCKET": "youtube-factory",
            "S3_ACCESS_KEY": _SECRET_ACCESS_KEY,
            "S3_SECRET_KEY": _SECRET_SECRET_KEY,
        },
    )
    with pytest.raises(ConfigValidationError) as exc_info:
        ContainerEnvConfig.from_env()
    bad_key_messages = _error_messages(exc_info.value)
    assert all(_SECRET_ACCESS_KEY not in msg for msg in bad_key_messages)
    assert all(_SECRET_SECRET_KEY not in msg for msg in bad_key_messages)


def test_video_stage_spec_validation_and_tiers() -> None:
    """Stage spec resolves tiers and rejects invalid generation parameters.

    Pre-conditions: model tier aliases map to the documented defaults.
    Post-conditions: valid specs resolve models and invalid ones raise validation errors.
    """
    primary = VideoStageSpec.model_validate(
        _valid_spec_dict(model_tier="wan2.2-a14b", model="primary"),
    )
    assert primary.model_tier is VideoModelTier.WAN22_A14B
    assert primary.resolved_model_id() == DEFAULT_MODEL_WAN22_A14B

    fallback = VideoStageSpec.model_validate(
        _valid_spec_dict(model_tier="wan2.2-ti2v-5b", model="fallback"),
    )
    assert fallback.model_tier is VideoModelTier.WAN22_TI2V_5B
    assert fallback.resolved_model_id() == DEFAULT_MODEL_WAN22_TI2V_5B

    alias = VideoStageSpec.model_validate(_valid_spec_dict(model_tier="5b"))
    assert alias.model_tier is VideoModelTier.WAN22_TI2V_5B
    assert alias.resolved_model_id() == DEFAULT_MODEL_WAN22_TI2V_5B

    for steps in (30, 50):
        VideoStageSpec.model_validate(_valid_spec_dict(num_inference_steps=steps))
    for steps in (29, 51):
        with pytest.raises(ValidationError):
            VideoStageSpec.model_validate(_valid_spec_dict(num_inference_steps=steps))

    with pytest.raises(ValidationError):
        VideoStageSpec.model_validate(_valid_spec_dict(width=1080))
    with pytest.raises(ValidationError):
        VideoStageSpec.model_validate(_valid_spec_dict(height=1920))

    VideoStageSpec.model_validate(_valid_spec_dict(num_frames=81))
    with pytest.raises(ValidationError):
        VideoStageSpec.model_validate(_valid_spec_dict(num_frames=80))

    with pytest.raises(ValidationError):
        VideoStageSpec.model_validate(_valid_spec_dict(lora_weights="lightx2v.safetensors"))

    with pytest.raises((ValidationError, ConfigValidationError)) as exc_info:
        VideoStageSpec.model_validate(_valid_spec_dict(brand_tokens={"s3_secret_key": "LEAK"}))
    leaked = [msg for msg in _error_messages(exc_info.value) if "LEAK" in msg]
    assert not leaked


def test_prepare_keyframe_image_and_corrupt_bytes() -> None:
    """Keyframe preparation normalises images and rejects corrupt payloads.

    Pre-conditions: input bytes are PNG encoded or intentionally invalid.
    Post-conditions: output is an RGB image at the target size or a data error.
    """
    img = prepare_keyframe_image(_make_png_bytes(1080, 1920))
    assert img.mode == "RGB"
    assert img.size == (720, 1280)

    with pytest.raises(VideoDataError) as exc_info:
        prepare_keyframe_image(b"not-a-png")
    assert exc_info.value.exit_code == 65


def test_encode_frames_to_mp4_real_ffmpeg_and_missing_binary(tmp_path: Path) -> None:
    """Encoding uses real ffmpeg and reports a missing binary as unavailable.

    Pre-conditions: ffmpeg and ffprobe are installed and available on PATH.
    Post-conditions: a decodable h264 720x1280 clip is produced or the error is raised.
    """
    frames: list[npt.NDArray[np.uint8]] = []
    for i in range(8):
        frame = np.zeros((1280, 720, 3), dtype=np.uint8)
        frame[i * 10 : i * 10 + 10, :, 0] = 200
        frames.append(frame)

    out_path = tmp_path / "out.mp4"
    raw = encode_frames_to_mp4(frames, out_path, fps=16)

    assert len(raw) > 0
    assert out_path.exists()

    probe = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=width,height,codec_name",
            "-of",
            "json",
            str(out_path),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    streams = json.loads(probe.stdout)["streams"]
    assert streams[0]["width"] == 720
    assert streams[0]["height"] == 1280
    assert streams[0]["codec_name"] == "h264"

    with pytest.raises(VideoUnavailableError) as exc_info:
        encode_frames_to_mp4(
            frames,
            tmp_path / "missing.mp4",
            ffmpeg_bin="/nonexistent/ffmpeg-missing",
        )
    assert exc_info.value.exit_code == 69
