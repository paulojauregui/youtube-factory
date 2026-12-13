"""GPU-free contract tests for the Wan2.2 animator checkpoint and OOM paths."""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import numpy as np
import numpy.typing as npt
from PIL import Image

from yt_video.animator import (
    EXIT_OK,
    ContainerEnvConfig,
    OutputArtifactMeta,
    VideoAnimatorPipeline,
    VideoDataError,
    VideoInputs,
    VideoModelTier,
    VideoOutputs,
    VideoStageSpec,
)
from yt_video.progress import ProgressReporter

KF = "runs/r1/keyframes/scene_001.png"
CLIP = "runs/r1/clips/scene_001.mp4"
RESULT = "runs/r1/result.json"
ENV = ContainerEnvConfig.from_env(
    {"STAGE_SPEC_S3_KEY": "runs/r1/spec.json", "STAGE_RESULT_S3_KEY": RESULT,
     "S3_ENDPOINT": "http://seaweedfs-s3:8333", "S3_BUCKET": "youtube-factory",
     "S3_ACCESS_KEY": "AK", "S3_SECRET_KEY": "SK"})


class FakeStore:
    """In-memory object store double recording writes and sha256 metadata.
    Pre-conditions: constructed with no arguments.
    Post-conditions: objects, metadata and put_order all start empty."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.metadata: dict[str, dict[str, str]] = {}
        self.put_order: list[str] = []

    def head_object(self, key: str) -> OutputArtifactMeta | None:
        """Describe an object without downloading it.
        Pre-conditions: key is a non-empty object key.
        Post-conditions: None when absent, else a meta over the stored bytes."""
        if key not in self.objects:
            return None
        digest = self.metadata.get(key, {}).get("sha256", "")
        return OutputArtifactMeta(key=key, sha256=digest, size_bytes=len(self.objects[key]))

    def get_bytes(self, key: str) -> bytes:
        """Fetch raw object bytes.
        Pre-conditions: key is a non-empty object key.
        Post-conditions: stored bytes, or VideoDataError when the key is missing."""
        if key not in self.objects:
            raise VideoDataError(f"missing {key}")
        return self.objects[key]

    def put_bytes(self, key: str, data: bytes,
                  content_type: str = "application/octet-stream",
                  metadata: Mapping[str, str] | None = None) -> OutputArtifactMeta:
        """Store bytes and record their digest.
        Pre-conditions: key is non-empty and data is a bytes-like payload.
        Post-conditions: key appended to put_order with a sha256 in metadata."""
        payload = bytes(data)
        digest = hashlib.sha256(payload).hexdigest()
        merged: dict[str, str] = dict(metadata or {})
        merged["sha256"] = digest
        self.objects[key] = payload
        self.metadata[key] = merged
        self.put_order.append(key)
        return OutputArtifactMeta(key=key, sha256=digest, size_bytes=len(payload))


class FakeBackend:
    """Deterministic diffusion backend double that never touches CUDA.
    Pre-conditions: constructed with a non-empty model identifier.
    Post-conditions: calls counts animate runs and memory reporting is constant."""

    def __init__(self, model_id: str = "wan2.2-fake") -> None:
        self._model_id = model_id
        self.calls = 0

    @property
    def model_id(self) -> str:
        """Loaded model id. Pre: none. Post: equals the constructor value."""
        return self._model_id

    def peak_memory_gib(self) -> float:
        """Peak device memory. Pre: none. Post: the constant 42.5 GiB."""
        return 42.5

    def animate(self, keyframe: Image.Image, spec: VideoStageSpec,
                reporter: ProgressReporter) -> list[npt.NDArray[np.uint8]]:
        """Emit fake frames while exercising the diffusers progress callback.
        Pre-conditions: keyframe matches spec size and reporter is live.
        Post-conditions: calls incremented and four uint8 RGB frames returned."""
        self.calls += 1
        cb = reporter.make_diffusers_callback(spec.num_inference_steps)
        cb(None, 0, 0, {})
        cb(None, spec.num_inference_steps - 1, 0, {})
        return [np.zeros((1280, 720, 3), dtype=np.uint8) for _ in range(4)]


def spec_for(tier: VideoModelTier, force: bool = False) -> VideoStageSpec:
    """Build a fully populated per-scene video stage spec.
    Pre-conditions: tier is a VideoModelTier member.
    Post-conditions: spec reads KF and writes CLIP with the given force flag."""
    return VideoStageSpec(
        run_id="r1", scene_number=1, model_tier=tier, prompt="dramatic drone shot",
        width=720, height=1280, num_inference_steps=30, num_frames=17, fps=16,
        guidance_scale=5.0, seed=7, force_regenerate=force,
        inputs=VideoInputs(keyframe_s3_key=KF), outputs=VideoOutputs(clip_s3_key=CLIP))


def seed_keyframe(store: FakeStore) -> None:
    """Upload a deterministic keyframe PNG.
    Pre-conditions: store is a FakeStore.
    Post-conditions: KF holds a decodable PNG payload and put_order is empty."""
    buf = io.BytesIO()
    Image.new("RGB", (720, 1280), (20, 40, 60)).save(buf, format="PNG")
    store.put_bytes(KF, buf.getvalue(), content_type="image/png")
    store.put_order.clear()


def pipeline_for(store: FakeStore, backend: FakeBackend,
                 buf: io.StringIO) -> VideoAnimatorPipeline:
    """Wire a pipeline around the fakes, writing progress lines into buf.
    Pre-conditions: store, backend and buf are fresh objects.
    Post-conditions: pipeline uses that backend and a clock frozen at 100.0."""
    return VideoAnimatorPipeline(store=store, backend_factory=lambda *_a: backend,
                                 stream=cast(Any, buf), clock=lambda: 100.0)


def test_pipeline_checkpoint_miss_a14b_and_5b(tmp_path: Path) -> None:
    """Miss the checkpoint on both tiers, generating and uploading a clip.
    Pre-conditions: tmp_path is writable and only the keyframe exists.
    Post-conditions: exit OK, no hit, and the clip digest matches stored bytes."""
    for tier in (VideoModelTier.WAN22_A14B, VideoModelTier.WAN22_TI2V_5B):
        store, backend, buf = FakeStore(), FakeBackend(), io.StringIO()
        seed_keyframe(store)
        manifest = pipeline_for(store, backend, buf).run(
            ENV, spec_for(tier), tmp_path / tier.value)
        assert store.put_order == [CLIP, RESULT]
        assert manifest.exit_code == EXIT_OK
        assert manifest.checkpoint_hit is False
        clip = store.objects[CLIP]
        assert manifest.outputs["clip"].sha256 == hashlib.sha256(clip).hexdigest()
        assert manifest.outputs["clip"].size_bytes == len(clip) > 0
        lines = [ln for ln in buf.getvalue().splitlines() if ln.strip()]
        assert lines
        assert all(json.loads(ln)["type"] == "progress" for ln in lines)
        assert all(json.loads(ln)["stage"] == "video" for ln in lines)


def test_pipeline_checkpoint_hit_and_force_regenerate(tmp_path: Path) -> None:
    """A cached clip short-circuits generation unless regeneration is forced.
    Pre-conditions: tmp_path is writable and CLIP exists with a matching digest.
    Post-conditions: the first run reuses the cache, the forced run animates once."""
    store, backend = FakeStore(), FakeBackend()
    seed_keyframe(store)
    cached = b"cached-mp4"
    store.objects[CLIP] = cached
    store.metadata[CLIP] = {"sha256": hashlib.sha256(cached).hexdigest()}
    pipe = pipeline_for(store, backend, io.StringIO())
    work = tmp_path / VideoModelTier.WAN22_A14B.value
    manifest = pipe.run(ENV, spec_for(VideoModelTier.WAN22_A14B), work)
    assert backend.calls == 0
    assert manifest.checkpoint_hit is True
    assert manifest.outputs["clip"].sha256 == hashlib.sha256(cached).hexdigest()
    assert RESULT in store.objects
    forced = pipe.run(ENV, spec_for(VideoModelTier.WAN22_A14B, True), work)
    assert backend.calls == 1
    assert forced.checkpoint_hit is False
