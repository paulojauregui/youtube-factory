"""Static guardrails and behavioural tests for yt_video.animator and progress."""

from __future__ import annotations

import ast
import io
import json
import sys
import time
from pathlib import Path
from typing import Any, cast

import pytest

import yt_video
from yt_video import animator
from yt_video.progress import MAX_PROGRESS_INTERVAL_SEC, ProgressEvent, ProgressReporter

VIDEO_ROOT: Path = Path(__file__).resolve().parents[1]
SRC_DIR: Path = VIDEO_ROOT / "src" / "yt_video"
TEST_FILE: Path = Path(__file__).resolve()
DOCKERFILE: Path = VIDEO_ROOT / "Dockerfile.arm64"

HEAVY_IMPORTS: frozenset[str] = frozenset(
    {
        "torch",
        "diffusers",
        "transformers",
        "accelerate",
        "safetensors",
        "einops",
        "ftfy",
        "imageio",
        "imageio_ffmpeg",
    }
)

PROGRESS_KEYS: frozenset[str] = frozenset(
    {
        "type",
        "stage",
        "scene",
        "step",
        "total_steps",
        "mem_gib",
        "elapsed_sec",
        "message",
    }
)

DOCKERFILE_MARKERS: tuple[str, ...] = (
    "FROM ghcr.io/paulojauregui/youtube-factory-ml-base:cuda13.0-arm64",
    "USER 10001:10001",
    "HF_HUB_OFFLINE=1",
    "COPY ml/video/",
    'ENTRYPOINT ["python3", "-m", "yt_video.animator"]',
)


def _source_files() -> list[Path]:
    """Return every package source file plus this test file.

    Pre-conditions: the src layout exists next to the tests directory.
    Post-conditions: Returns a list of ``*.py`` paths including this file.
    """
    files: list[Path] = sorted(SRC_DIR.rglob("*.py"))
    files.append(TEST_FILE)
    return files


def _top_level_imports(tree: ast.Module) -> set[str]:
    """Return the root module names imported at module top level.

    Pre-conditions: ``tree`` is a parsed Python module.
    Post-conditions: Only ``tree.body`` children are inspected; nested imports are ignored.
    """
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            names.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.add(node.module.split(".")[0])
    return names


def _emoji_chars(text: str) -> list[str]:
    """Return pictographic and dingbat characters found in ``text``.

    Pre-conditions: ``text`` is decoded source or configuration content.
    Post-conditions: Returns the offending characters, empty when the text is clean.
    """
    return [char for char in text if ord(char) >= 0x1F300 or 0x2600 <= ord(char) <= 0x27BF]


def _json_lines(buf: io.StringIO) -> list[dict[str, Any]]:
    """Parse every newline-delimited JSON record written to ``buf``.

    Pre-conditions: ``buf`` holds zero or more JSON objects, one per line.
    Post-conditions: Returns one dict per non-blank line, in write order.
    """
    return [json.loads(raw) for raw in buf.getvalue().splitlines() if raw.strip()]


def test_static_zero_relative_or_gpu_imports() -> None:
    """Enforce absolute imports and the absence of heavyweight ML dependencies.

    Pre-conditions: the package sources and this test file are parseable Python.
    Post-conditions: no relative imports, no top-level heavy imports, torch unloaded.
    """
    sources: list[Path] = _source_files()
    assert sources, f"no sources found under {SRC_DIR}"
    assert animator.__name__ == f"{yt_video.__name__}.animator"
    assert animator.__file__ is not None
    for path in sources:
        tree: ast.Module = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert node.level == 0, f"relative import in {path}"
        offenders: set[str] = _top_level_imports(tree) & HEAVY_IMPORTS
        assert not offenders, f"top-level heavy import {sorted(offenders)} in {path}"
    assert "torch" not in sys.modules


def test_static_zero_emojis_and_dockerfile() -> None:
    """Enforce emoji-free sources and the pinned arm64 CUDA image contract.

    Pre-conditions: sources and ``Dockerfile.arm64`` exist under the video project root.
    Post-conditions: no pictographs in Python sources and all image markers are present.
    """
    for path in _source_files():
        offenders: list[str] = _emoji_chars(path.read_text(encoding="utf-8"))
        assert not offenders, f"emoji characters {offenders} in {path}"
    dockerfile: str = DOCKERFILE.read_text(encoding="utf-8")
    for marker in DOCKERFILE_MARKERS:
        assert marker in dockerfile, f"missing {marker!r} in {DOCKERFILE.name}"


def test_progress_event_and_interval_validation() -> None:
    """Verify the single-line JSON payload shape and constructor validation.

    Pre-conditions: ``ProgressEvent`` and ``ProgressReporter`` expose the public API.
    Post-conditions: sanitised payload keys match and illegal arguments raise.
    """
    event: ProgressEvent = ProgressEvent(
        scene=2,
        step=3,
        total_steps=30,
        mem_gib=12.5,
        elapsed_sec=4.2,
        message="a\nb\tc",
    )
    line: str = event.to_json_line()
    assert "\n" not in line
    payload: dict[str, Any] = json.loads(line)
    assert set(payload) == set(PROGRESS_KEYS)
    assert payload["type"] == "progress"
    assert payload["scene"] == 2
    assert payload["step"] == 3
    assert payload["total_steps"] == 30
    assert payload["message"] == "a b c"

    with pytest.raises(ValueError):
        ProgressReporter(scene=1, interval_sec=MAX_PROGRESS_INTERVAL_SEC + 0.1)
    with pytest.raises(ValueError):
        ProgressReporter(scene=1, interval_sec=0.0)
    with pytest.raises(ValueError):
        ProgressReporter(scene=-1)


def test_progress_throttling_and_diffusers_callback() -> None:
    """Verify interval throttling, forced final emit and diffusers kwargs pass-through.

    Pre-conditions: the reporter accepts injected clock, stream and memory probe.
    Post-conditions: only the first, interval-crossing and last steps emit to the stream.
    """
    now: list[float] = [0.0]
    buf: io.StringIO = io.StringIO()
    reporter: ProgressReporter = ProgressReporter(
        scene=1,
        interval_sec=10.0,
        stream=cast(Any, buf),
        clock=lambda: now[0],
        memory_probe=lambda: 8.5,
    )
    total_steps: int = 30
    callback = reporter.make_diffusers_callback(total_steps)
    base_emits: int = reporter.emit_count
    base_lines: int = len(_json_lines(buf))

    cases: tuple[tuple[float, int, bool], ...] = (
        (0.0, 0, True),
        (2.0, 1, False),
        (11.0, 10, True),
        (12.0, total_steps - 1, True),
    )
    emitted: int = 0
    for stamp, step_index, should_emit in cases:
        now[0] = stamp
        kwargs: dict[str, str] = {"latents": "ok"}
        assert callback(None, step_index, step_index, kwargs) == kwargs
        if should_emit:
            emitted += 1
        assert reporter.emit_count == base_emits + emitted
        assert len(_json_lines(buf)) == base_lines + emitted

    records: list[dict[str, Any]] = _json_lines(buf)[base_lines:]
    assert len(records) == 3
    for record in records:
        assert record["type"] == "progress"
        assert record["scene"] == 1
        assert record["total_steps"] == total_steps
        assert record["mem_gib"] == 8.5


def test_progress_background_heartbeat() -> None:
    """Verify the background heartbeat keeps emitting while a block executes.

    Pre-conditions: the reporter supports use as a context manager with a worker thread.
    Post-conditions: the stream holds only valid progress records and emits exceed the forced one.
    """
    buf: io.StringIO = io.StringIO()
    reporter: ProgressReporter = ProgressReporter(
        scene=3,
        interval_sec=0.05,
        stream=cast(Any, buf),
        memory_probe=lambda: 1.0,
    )
    with reporter:
        reporter.emit(0, 30, "loading", force=True)
        time.sleep(0.18)

    records: list[dict[str, Any]] = _json_lines(buf)
    assert reporter.emit_count >= 3
    assert len(records) >= 3
    for record in records:
        assert record["type"] == "progress"
        assert record["scene"] == 3
        assert isinstance(record["mem_gib"], float)



def test_resolve_hf_cache_dir_prefers_hub_subdir(tmp_path: Path) -> None:
    """Verify resolve_hf_cache_dir returns <hf_home>/hub when present.

    Pre-conditions: tmp_path exists as a directory.
    Post-conditions: falls back to tmp_path without hub/ and returns hub/ once created.
    """
    assert animator.resolve_hf_cache_dir(str(tmp_path)) == str(tmp_path)
    hub_dir = tmp_path / "hub"
    hub_dir.mkdir()
    assert animator.resolve_hf_cache_dir(str(tmp_path)) == str(hub_dir)


def test_spatial_modulus_alignment_and_wan22_backend_animate(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify Wan2.2 32px spatial alignment and VideoDataError propagation.

    Pre-conditions: fake torch and diffusers modules are injected into
    ``sys.modules`` with ``vae_scale_factor_spatial=16`` and
    ``patch_size=[1, 2, 2]`` (32px spatial modulus).
    Post-conditions: ``720x1280`` is aligned up to ``736x1280`` for inference,
    output frames are fitted back to ``(1280, 720, 3)`` uint8, and invalid
    frame shapes raise ``VideoDataError`` rather than ``VideoUnavailableError``.
    """
    import types

    import numpy as np
    from PIL import Image

    assert animator._align_up_to_multiple(720, 32) == 736
    assert animator._align_up_to_multiple(1280, 32) == 1280
    with pytest.raises(animator.VideoDataError):
        animator._align_up_to_multiple(0, 32)

    recorded: dict[str, Any] = {}
    emit_bad_shape = [False]

    class _FakeGenerator:
        def __init__(self, device: str = "cpu") -> None:
            self.device = device

        def manual_seed(self, seed: int) -> _FakeGenerator:
            self.seed = seed
            return self

    fake_torch = types.ModuleType("torch")
    fake_torch.bfloat16 = "bf16"  # type: ignore[attr-defined]
    fake_torch.cuda = types.SimpleNamespace(  # type: ignore[attr-defined]
        is_available=lambda: False,
        max_memory_allocated=lambda: 0,
        empty_cache=lambda: None,
    )
    fake_torch.Generator = _FakeGenerator  # type: ignore[attr-defined]

    class _FakeVAE:
        @classmethod
        def from_pretrained(cls, *_args: Any, **_kwargs: Any) -> _FakeVAE:
            return cls()

    class _FakePipeline:
        vae_scale_factor_spatial = 16
        transformer = types.SimpleNamespace(
            config=types.SimpleNamespace(patch_size=[1, 2, 2]),
        )

        @classmethod
        def from_pretrained(cls, *_args: Any, **_kwargs: Any) -> _FakePipeline:
            return cls()

        def to(self, _device: str) -> _FakePipeline:
            return self

        def __call__(self, **kwargs: Any) -> Any:
            recorded["image_size"] = kwargs["image"].size
            recorded["width"] = kwargs["width"]
            recorded["height"] = kwargs["height"]
            if emit_bad_shape[0]:
                frame = np.zeros((100, 100, 3), dtype=np.float32)
            else:
                frame = np.full((kwargs["height"], kwargs["width"], 3), 0.5, dtype=np.float32)
            return types.SimpleNamespace(frames=[[frame] * kwargs["num_frames"]])

    assert animator._resolve_spatial_multiple(_FakePipeline()) == 32
    assert animator._resolve_spatial_multiple(types.SimpleNamespace()) == 16

    fake_diffusers = types.ModuleType("diffusers")
    fake_diffusers.AutoencoderKLWan = _FakeVAE  # type: ignore[attr-defined]
    fake_diffusers.WanImageToVideoPipeline = _FakePipeline  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "torch", fake_torch)
    monkeypatch.setitem(sys.modules, "diffusers", fake_diffusers)

    env_cfg = animator.ContainerEnvConfig.from_env(
        {
            "STAGE_SPEC_S3_KEY": "runs/r1/spec.json",
            "STAGE_RESULT_S3_KEY": "runs/r1/result.json",
            "S3_ENDPOINT": "http://seaweedfs-s3:8333",
            "S3_BUCKET": "youtube-factory",
            "S3_ACCESS_KEY": "AK",
            "S3_SECRET_KEY": "SK",
            "HF_HOME": str(tmp_path),
        }
    )
    spec = animator.VideoStageSpec(
        run_id="r1",
        scene_number=1,
        model_tier=animator.VideoModelTier.WAN22_TI2V_5B,
        prompt="slow pan",
        width=720,
        height=1280,
        num_inference_steps=30,
        num_frames=17,
        fps=16,
        inputs=animator.VideoInputs(keyframe_s3_key="runs/r1/keyframes/scene_001.png"),
        outputs=animator.VideoOutputs(clip_s3_key="runs/r1/clips/scene_001.mp4"),
    )
    reporter = ProgressReporter(
        scene=1,
        interval_sec=10.0,
        stream=cast(Any, io.StringIO()),
        memory_probe=lambda: 1.0,
    )
    backend = animator.Wan22DiffusersBackend("Wan-AI/Wan2.2-TI2V-5B-Diffusers", env_cfg)
    keyframe = Image.new("RGB", (720, 1280), (10, 20, 30))

    frames = backend.animate(keyframe, spec, reporter)
    assert recorded["width"] == 736
    assert recorded["height"] == 1280
    assert recorded["image_size"] == (736, 1280)
    assert len(frames) == 17
    assert all(frame.shape == (1280, 720, 3) and frame.dtype == np.uint8 for frame in frames)

    emit_bad_shape[0] = True
    with pytest.raises(animator.VideoDataError):
        backend.animate(keyframe, spec, reporter)
