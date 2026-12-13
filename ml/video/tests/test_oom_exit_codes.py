"""Exit-code contract tests for the video stage container entrypoint."""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Mapping
from typing import Any, cast

import numpy as np
import numpy.typing as npt
from PIL import Image

from yt_video.animator import (
    EXIT_DATA_ERROR,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    ContainerEnvConfig,
    OutputArtifactMeta,
    VideoDataError,
    VideoStageSpec,
    VideoUnavailableError,
    run_from_env,
)
from yt_video.progress import ProgressReporter

ENV: dict[str, str] = {
    "STAGE_SPEC_S3_KEY": "runs/r1/spec.json",
    "STAGE_RESULT_S3_KEY": "runs/r1/result.json",
    "S3_ENDPOINT": "http://seaweedfs-s3:8333",
    "S3_BUCKET": "youtube-factory",
    "S3_ACCESS_KEY": "TOP_SECRET_AK",
    "S3_SECRET_KEY": "TOP_SECRET_SK",
}
KF_KEY: str = "runs/r1/kf.png"
RESULT_KEY: str = "runs/r1/result.json"
_BASE_SPEC: dict[str, Any] = {
    "run_id": "r1",
    "scene_number": 1,
    "prompt": "drone shot",
    "inputs": {"keyframe_s3_key": KF_KEY},
    "outputs": {"clip_s3_key": "runs/r1/clip.mp4"},
}


class FakeStore:
    """In-memory ObjectStore double with an injectable read fault.
    Pre-conditions: built empty; fail_on_get is None or a typed stage error.
    Post-conditions: every put_bytes payload stays readable via get_bytes."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail_on_get: Exception | None = None

    def head_object(self, key: str) -> OutputArtifactMeta | None:
        """Describe one object.
        Pre-conditions: key is a non-empty object key.
        Post-conditions: None when absent, else meta matching the stored bytes."""
        payload: bytes | None = self.objects.get(key)
        if payload is None:
            return None
        return self._meta(key, payload)

    def get_bytes(self, key: str) -> bytes:
        """Read one object.
        Pre-conditions: fail_on_get is None and key exists.
        Post-conditions: the exact stored bytes, else a raised stage error."""
        if self.fail_on_get is not None:
            raise self.fail_on_get
        if key not in self.objects:
            raise VideoDataError(f"missing {key}")
        return self.objects[key]

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Write one object.
        Pre-conditions: key is non-empty and data is the full payload.
        Post-conditions: key is readable and the returned meta describes it."""
        self.objects[key] = bytes(data)
        return self._meta(key, self.objects[key])

    @staticmethod
    def _meta(key: str, payload: bytes) -> OutputArtifactMeta:
        """Build integrity metadata for a stored payload.
        Pre-conditions: payload is the bytes held at key.
        Post-conditions: sha256 and size_bytes match payload exactly."""
        return OutputArtifactMeta(
            key=key, sha256=hashlib.sha256(payload).hexdigest(), size_bytes=len(payload),
        )


class FailingBackend:
    """Diffusion backend double that always raises the injected exception.
    Pre-conditions: exc is a BaseException instance.
    Post-conditions: animate raises it; no frame is ever produced."""

    def __init__(self, exc: BaseException) -> None:
        self._exc: BaseException = exc

    @property
    def model_id(self) -> str:
        return "Wan-AI/Wan2.2-I2V-A14B-Diffusers"

    def peak_memory_gib(self) -> float:
        return 0.0

    def animate(
        self,
        keyframe: Image.Image,
        spec: VideoStageSpec,
        reporter: ProgressReporter,
    ) -> list[npt.NDArray[np.uint8]]:
        """Fail the animation.
        Pre-conditions: none.
        Post-conditions: self._exc propagates before any frame is returned."""
        raise self._exc


def _seed(
    store: FakeStore,
    spec_overrides: dict[str, Any] | None = None,
    kf_bytes: bytes | None = None,
) -> None:
    """Seed the spec and keyframe objects referenced by ENV.
    Pre-conditions: spec_overrides keys are valid stage-spec fields.
    Post-conditions: the spec key and KF_KEY hold readable payloads."""
    spec: dict[str, Any] = {**_BASE_SPEC, **(spec_overrides or {})}
    store.put_bytes("runs/r1/spec.json", json.dumps(spec).encode("utf-8"), "application/json")
    if kf_bytes is None:
        buf = io.BytesIO()
        Image.new("RGB", (720, 1280), (8, 16, 24)).save(buf, format="PNG")
        kf_bytes = buf.getvalue()
    store.put_bytes(KF_KEY, kf_bytes, "image/png")


def _run(store: FakeStore, out: io.StringIO, err: io.StringIO, exc: BaseException) -> int:
    """Run one container attempt against the fakes.
    Pre-conditions: the store payloads are seeded and out/err are writable.
    Post-conditions: the standardized exit code is returned, never raised."""
    return run_from_env(
        ENV, store=store, backend_factory=lambda *_args: FailingBackend(exc),
        stdout=cast(Any, out), stderr=cast(Any, err), clock=lambda: 100.0,
    )


def test_run_from_env_oom_exit_75() -> None:
    """Out-of-memory faults must exit 75 and never publish a result manifest."""
    class OutOfMemoryError(RuntimeError):
        pass

    out, err, store = io.StringIO(), io.StringIO(), FakeStore()
    _seed(store)

    assert _run(store, out, err, OutOfMemoryError("CUDA out of memory")) == EXIT_OOM == 75
    assert RESULT_KEY not in store.objects

    chained: RuntimeError = RuntimeError("CUDA out of memory")
    chained.__cause__ = ValueError("inner")
    assert _run(store, out, err, chained) == EXIT_OOM == 75
    assert RESULT_KEY not in store.objects


def test_run_from_env_data_65_unavailable_69_and_secrets() -> None:
    """Bad specs and payloads exit 65, transport faults 69, secrets stay redacted."""
    out, err, store = io.StringIO(), io.StringIO(), FakeStore()
    cases: list[tuple[dict[str, Any] | None, bytes | None]] = [
        ({"num_inference_steps": 20}, None),
        ({"lora_weights": "distill.safetensors"}, None),
        (None, b"bad-png"),
    ]
    for overrides, kf_bytes in cases:
        _seed(store, overrides, kf_bytes)
        assert _run(store, out, err, RuntimeError("unused")) == EXIT_DATA_ERROR == 65
        assert RESULT_KEY not in store.objects

    _seed(store)
    store.fail_on_get = VideoUnavailableError("down TOP_SECRET_AK TOP_SECRET_SK")
    assert _run(store, out, err, RuntimeError("unused")) == EXIT_UNAVAILABLE == 69

    assert set(ContainerEnvConfig.from_env(ENV).plaintext_secrets()) == {
        "TOP_SECRET_AK", "TOP_SECRET_SK",
    }
    blob: str = out.getvalue() + err.getvalue()
    assert "TOP_SECRET_AK" not in blob and "TOP_SECRET_SK" not in blob
    for payload in store.objects.values():
        assert b"TOP_SECRET_AK" not in payload and b"TOP_SECRET_SK" not in payload
