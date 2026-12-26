"""Wan2.2 per-scene image-to-video ML stage for the YouTube Shorts Factory.

This module is the single entrypoint of the ``video`` stage
(``python3 -m yt_video.animator``, console script ``yt-video``). It owns only two
responsibilities: the :class:`VideoAnimatorPipeline` orchestrator that turns one
stage spec into an uploaded clip plus result manifest, and the headless container
CLI (:func:`run_from_env` / :func:`main`) that wires the environment, the object
store, and standardized exit codes together.

Everything else lives in focused submodules that this module re-exports for
backwards compatibility: :mod:`yt_video.errors` (exit codes, constants, typed
stage errors), :mod:`yt_video.models` (Pydantic contracts and validation
helpers), :mod:`yt_video.storage` (object-store protocol and S3 adapter),
:mod:`yt_video.media` (keyframe preparation and ffmpeg encoding) and
:mod:`yt_video.backend` (the Wan2.2 Diffusers backend).

Heavy ML/CUDA libraries (``torch``, ``diffusers``, ``transformers``,
``accelerate``, ``safetensors``, ``einops``, ``ftfy``, ``imageio``,
``imageio_ffmpeg``) are NEVER imported at module top level; they are imported
lazily inside :meth:`yt_video.backend.Wan22DiffusersBackend.animate` only, so the
CPU-only unit test suite imports and runs fast without CUDA wheels installed.

Pre-conditions:
    - Python 3.12+ with ``pydantic``, ``boto3``, ``numpy`` and ``pillow``
      installed (the CPU-only runtime dependency set).
    - Container environment provides ``STAGE_SPEC_S3_KEY``,
      ``STAGE_RESULT_S3_KEY``, ``S3_ENDPOINT``, ``S3_BUCKET``, ``S3_ACCESS_KEY``
      and ``S3_SECRET_KEY`` (see :meth:`ContainerEnvConfig.from_env`).
    - ``ffmpeg`` is available on ``PATH`` for clip encoding.

Post-conditions:
    - Importing this module has zero GPU side effects and performs zero network
      calls; it only re-exports submodule contracts and defines the orchestrator
      plus the CLI entrypoint.
    - :func:`main` never raises for expected failures; it returns one of
      :data:`EXIT_OK`, :data:`EXIT_INVALID_ARGS`, :data:`EXIT_DATA_ERROR`,
      :data:`EXIT_UNAVAILABLE` or :data:`EXIT_OOM`.
    - ``stdout`` carries only single-line JSON progress records; every
      diagnostic is secret-free and written to ``stderr``.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Final, TextIO

import numpy as np
import numpy.typing as npt
from PIL import Image
from pydantic import ValidationError

from yt_video.backend import (
    VideoBackend,
    Wan22DiffusersBackend,
    default_backend_factory,
)
from yt_video.errors import (
    _BYTES_PER_GIB as _BYTES_PER_GIB,
)
from yt_video.errors import (
    DEFAULT_FPS,
    DEFAULT_GUIDANCE_SCALE,
    DEFAULT_HF_HOME,
    DEFAULT_INFERENCE_STEPS,
    DEFAULT_MODEL_WAN22_A14B,
    DEFAULT_MODEL_WAN22_TI2V_5B,
    DEFAULT_NEGATIVE_PROMPT,
    DEFAULT_NUM_FRAMES,
    DEFAULT_S3_REGION,
    DEFAULT_SEED,
    EXIT_DATA_ERROR,
    EXIT_INVALID_ARGS,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    FORBIDDEN_SPEC_KEYS,
    MAX_FPS,
    MAX_INFERENCE_STEPS,
    MAX_NUM_FRAMES,
    MIN_FPS,
    MIN_INFERENCE_STEPS,
    MIN_NUM_FRAMES,
    NUM_FRAMES_MODULUS,
    TARGET_HEIGHT,
    TARGET_WIDTH,
    ConfigValidationError,
    VideoDataError,
    VideoModelTier,
    VideoOOMError,
    VideoStageError,
    VideoUnavailableError,
    default_model_id_for_tier,
    is_oom_error,
    resolve_hf_cache_dir,
    resolve_model_tier,
)
from yt_video.errors import (
    _is_oom_exception as _is_oom_exception,
)
from yt_video.media import (
    _align_up_to_multiple as _align_up_to_multiple,
)
from yt_video.media import (
    _resolve_spatial_multiple as _resolve_spatial_multiple,
)
from yt_video.media import (
    encode_frames_to_mp4,
    prepare_keyframe_image,
)
from yt_video.models import (
    ContainerEnvConfig,
    OutputArtifactMeta,
    StageResultManifest,
    VideoInputs,
    VideoOutputs,
    VideoStageSpec,
    resolve_num_frames,
    validate_s3_key,
)
from yt_video.models import (
    _is_sha256_hex as _is_sha256_hex,
)
from yt_video.models import (
    _parse_bool as _parse_bool,
)
from yt_video.models import (
    _redact as _redact,
)
from yt_video.models import (
    _reject_forbidden_keys as _reject_forbidden_keys,
)
from yt_video.models import (
    _sha256_hex as _sha256_hex,
)
from yt_video.progress import STAGE_NAME, ProgressReporter
from yt_video.storage import Boto3ObjectStore, ObjectStore

__all__ = [
    "DEFAULT_FPS",
    "DEFAULT_GUIDANCE_SCALE",
    "DEFAULT_HF_HOME",
    "DEFAULT_INFERENCE_STEPS",
    "DEFAULT_MODEL_WAN22_A14B",
    "DEFAULT_MODEL_WAN22_TI2V_5B",
    "DEFAULT_NEGATIVE_PROMPT",
    "DEFAULT_NUM_FRAMES",
    "DEFAULT_S3_REGION",
    "DEFAULT_SEED",
    "EXIT_DATA_ERROR",
    "EXIT_INVALID_ARGS",
    "EXIT_OK",
    "EXIT_OOM",
    "EXIT_UNAVAILABLE",
    "FORBIDDEN_SPEC_KEYS",
    "MAX_FPS",
    "MAX_INFERENCE_STEPS",
    "MAX_NUM_FRAMES",
    "MIN_FPS",
    "MIN_INFERENCE_STEPS",
    "MIN_NUM_FRAMES",
    "NUM_FRAMES_MODULUS",
    "TARGET_HEIGHT",
    "TARGET_WIDTH",
    "Boto3ObjectStore",
    "ConfigValidationError",
    "ContainerEnvConfig",
    "ObjectStore",
    "OutputArtifactMeta",
    "StageResultManifest",
    "VideoAnimatorPipeline",
    "VideoBackend",
    "VideoDataError",
    "VideoInputs",
    "VideoModelTier",
    "VideoOOMError",
    "VideoOutputs",
    "VideoStageError",
    "VideoStageSpec",
    "VideoUnavailableError",
    "Wan22DiffusersBackend",
    "default_backend_factory",
    "default_model_id_for_tier",
    "encode_frames_to_mp4",
    "is_oom_error",
    "main",
    "prepare_keyframe_image",
    "resolve_hf_cache_dir",
    "resolve_model_tier",
    "resolve_num_frames",
    "run_from_env",
    "validate_s3_key",
]

_CHECKPOINT_MESSAGE: Final[str] = "scene checkpoint hit"
_KEYFRAME_MESSAGE: Final[str] = "keyframe prepared"
_COMPLETE_MESSAGE: Final[str] = "scene video complete"


class VideoAnimatorPipeline:
    """Orchestrate one scene video run from object-store inputs to outputs.

    Pre-conditions:
        - ``store`` satisfies :class:`ObjectStore`; ``backend_factory`` builds a
          :class:`VideoBackend` for any validated spec/environment pair;
          ``ffmpeg_bin`` is an executable ffmpeg binary name or path; ``stream``
          (when given) accepts ``write``/``flush`` and ``clock`` (when given) is
          a monotonic seconds source.

    Post-conditions:
        - :meth:`run` writes only JSON progress to ``stream``, uploads the clip
          strictly before its manifest, and returns a validated
          :class:`StageResultManifest`.
        - A checkpoint hit returns without constructing or invoking a backend,
          so a cached scene never loads model weights.
    """

    def __init__(
        self,
        store: ObjectStore,
        backend_factory: Callable[[VideoStageSpec, ContainerEnvConfig], VideoBackend] = (
            default_backend_factory
        ),
        ffmpeg_bin: str = "ffmpeg",
        stream: TextIO | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Bind the pipeline to an object store and injection points.

        Pre-conditions:
            - ``store`` satisfies :class:`ObjectStore`; ``backend_factory`` is a
              two-argument callable returning a :class:`VideoBackend`;
              ``ffmpeg_bin`` is non-empty; ``stream`` and ``clock`` are ``None``
              or valid injection points.

        Post-conditions:
            - ``clock`` defaults to :func:`time.monotonic` and no heavy ML
              import happens until :meth:`run` reaches the backend factory.
        """

        self._store: ObjectStore = store
        self._backend_factory: Callable[[VideoStageSpec, ContainerEnvConfig], VideoBackend] = (
            backend_factory
        )
        self._ffmpeg_bin: str = ffmpeg_bin
        self._stream: TextIO | None = stream
        self._clock: Callable[[], float] = time.monotonic if clock is None else clock

    def run(
        self,
        env_cfg: ContainerEnvConfig,
        spec: VideoStageSpec,
        work_dir: Path,
    ) -> StageResultManifest:
        """Animate one scene and persist the clip plus its result manifest.

        Pre-conditions:
            - ``env_cfg`` and ``spec`` are validated and mutually consistent, and
              ``work_dir`` is a writable directory for the temporary mp4.

        Post-conditions:
            - Emits JSON progress under the stage heartbeat for the whole run.
            - When ``spec.force_regenerate`` is ``False`` and the clip key already
              holds a non-empty object, returns a ``checkpoint_hit`` manifest
              without calling ``backend_factory`` or ``animate``.
            - Otherwise the clip is uploaded before the manifest, so the
              orchestrator never observes a manifest naming a missing clip.
            - ``peak_memory_gib`` is the maximum of the reporter and backend
              readings and ``duration_seconds`` is never negative.
            - Failures propagate as typed stage errors; no partial manifest is
              ever uploaded.
        """

        started: float = self._clock()
        with ProgressReporter(
            scene=spec.scene_number,
            stage=STAGE_NAME,
            interval_sec=spec.progress_interval_sec,
            stream=self._stream,
            clock=self._clock,
        ) as reporter:
            if not spec.force_regenerate:
                existing: OutputArtifactMeta | None = self._store.head_object(
                    spec.outputs.clip_s3_key,
                )
                if existing is not None and existing.size_bytes > 0:
                    if not _is_sha256_hex(existing.sha256):
                        payload: bytes = self._store.get_bytes(spec.outputs.clip_s3_key)
                        existing = OutputArtifactMeta(
                            key=spec.outputs.clip_s3_key,
                            sha256=_sha256_hex(payload),
                            size_bytes=len(payload),
                        )
                    reporter.emit(
                        step=spec.num_inference_steps,
                        total_steps=spec.num_inference_steps,
                        message=_CHECKPOINT_MESSAGE,
                        force=True,
                    )
                    checkpoint_manifest: StageResultManifest = StageResultManifest(
                        exit_code=EXIT_OK,
                        duration_seconds=round(max(0.0, self._clock() - started), 3),
                        peak_memory_gib=reporter.peak_memory_gib,
                        model_used=spec.resolved_model_id(),
                        checkpoint_hit=True,
                        outputs={"clip": existing},
                    )
                    self._store.put_bytes(
                        env_cfg.stage_result_s3_key,
                        checkpoint_manifest.model_dump_json().encode("utf-8"),
                        "application/json",
                    )
                    return checkpoint_manifest

            png_bytes: bytes = self._store.get_bytes(spec.inputs.keyframe_s3_key)
            keyframe: Image.Image = prepare_keyframe_image(
                png_bytes,
                target_width=spec.width,
                target_height=spec.height,
            )
            reporter.emit(
                step=0,
                total_steps=spec.num_inference_steps,
                message=_KEYFRAME_MESSAGE,
                force=True,
            )

            backend: VideoBackend = self._backend_factory(spec, env_cfg)
            try:
                frames: list[npt.NDArray[np.uint8]] = backend.animate(keyframe, spec, reporter)
            except Exception as exc:
                if is_oom_error(exc):
                    raise VideoOOMError(
                        f"out of memory animating scene {spec.scene_number}",
                    ) from exc
                if isinstance(exc, VideoStageError):
                    raise
                raise VideoUnavailableError(
                    f"video backend failed for scene {spec.scene_number}: {exc}",
                ) from exc

            mp4_bytes: bytes = encode_frames_to_mp4(
                frames,
                work_dir / f"scene_{spec.scene_number:02d}.mp4",
                fps=spec.fps,
                ffmpeg_bin=self._ffmpeg_bin,
            )
            clip_meta: OutputArtifactMeta = self._store.put_bytes(
                spec.outputs.clip_s3_key,
                mp4_bytes,
                "video/mp4",
                metadata={"sha256": _sha256_hex(mp4_bytes)},
            )
            manifest: StageResultManifest = StageResultManifest(
                exit_code=EXIT_OK,
                duration_seconds=round(max(0.0, self._clock() - started), 3),
                peak_memory_gib=round(
                    max(reporter.peak_memory_gib, backend.peak_memory_gib()),
                    3,
                ),
                model_used=backend.model_id,
                checkpoint_hit=False,
                outputs={"clip": clip_meta},
            )
            self._store.put_bytes(
                env_cfg.stage_result_s3_key,
                manifest.model_dump_json().encode("utf-8"),
                "application/json",
            )
            reporter.emit(
                step=spec.num_inference_steps,
                total_steps=spec.num_inference_steps,
                message=_COMPLETE_MESSAGE,
                force=True,
            )
            return manifest


# --- Headless container entry points ------------------------------------------


def run_from_env(
    environ: Mapping[str, str] | None = None,
    *,
    store: ObjectStore | None = None,
    backend_factory: Callable[[VideoStageSpec, ContainerEnvConfig], VideoBackend] = (
        default_backend_factory
    ),
    ffmpeg_bin: str = "ffmpeg",
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    clock: Callable[[], float] | None = None,
) -> int:
    """Run one scene video stage entirely from the container environment.

    Pre-conditions:
        - ``environ`` is ``None`` (use ``os.environ``) or a mapping carrying the
          variables required by :meth:`ContainerEnvConfig.from_env`; ``store`` and
          ``backend_factory`` are ``None``/default or valid test doubles;
          ``stdout``/``stderr`` expose ``write``.

    Post-conditions:
        - Returns :data:`EXIT_OK` after a clip and its manifest are stored.
        - Maps failures onto the standardized codes: :data:`EXIT_OOM` for
          out-of-memory, :data:`EXIT_DATA_ERROR` for configuration, payload, JSON
          and decoding faults, and :data:`EXIT_UNAVAILABLE` for transport,
          backend and unexpected errors.
        - Exactly one secret-redacted diagnostic line per failure reaches
          ``stderr``; progress stays on ``stdout``.
        - No exception escapes: the temporary work directory is always removed.
    """

    err_stream: TextIO = sys.stderr if stderr is None else stderr
    try:
        env_cfg: ContainerEnvConfig = ContainerEnvConfig.from_env(environ)
    except (ConfigValidationError, ValidationError) as exc:
        err_stream.write(f"{_redact(str(exc))}\n")
        return EXIT_DATA_ERROR

    secrets: tuple[str, ...] = env_cfg.plaintext_secrets()
    try:
        active_store: ObjectStore = store if store is not None else Boto3ObjectStore(env_cfg)
        raw_spec: bytes = active_store.get_bytes(env_cfg.stage_spec_s3_key)
        spec: VideoStageSpec = VideoStageSpec.model_validate(
            json.loads(raw_spec.decode("utf-8")),
        )
        with tempfile.TemporaryDirectory(prefix="yt-video-") as tmp_dir:
            pipeline: VideoAnimatorPipeline = VideoAnimatorPipeline(
                store=active_store,
                backend_factory=backend_factory,
                ffmpeg_bin=ffmpeg_bin,
                stream=stdout,
                clock=clock,
            )
            pipeline.run(env_cfg, spec, Path(tmp_dir))
    except Exception as exc:  # broad boundary: mapped to standardized exit codes below
        err_stream.write(f"{_redact(str(exc), secrets)}\n")
        if isinstance(exc, VideoOOMError) or is_oom_error(exc):
            return EXIT_OOM
        if isinstance(
            exc,
            VideoDataError
            | ConfigValidationError
            | ValidationError
            | json.JSONDecodeError
            | UnicodeDecodeError,
        ):
            return EXIT_DATA_ERROR
        return EXIT_UNAVAILABLE
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Console-script entry point for the ``yt-video`` command.

    Pre-conditions:
        - ``argv`` is ``None`` (use ``sys.argv[1:]``) or a sequence of CLI
          argument strings; the container environment satisfies
          :meth:`ContainerEnvConfig.from_env`.

    Post-conditions:
        - Returns :data:`EXIT_OK` for a help/usage request that argparse exits
          with code ``0``, :data:`EXIT_INVALID_ARGS` for malformed arguments, and
          otherwise the code produced by :func:`run_from_env`.
        - No traceback is printed; diagnostics stay single-line and redacted.
    """

    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        prog="yt-video",
        description=(
            "Render one YouTube Shorts scene video with Wan2.2 image-to-video, "
            "emitting JSON progress on stdout and standardized exit codes."
        ),
    )
    try:
        parser.parse_args(list(argv) if argv is not None else None)
    except SystemExit as exc:
        return EXIT_OK if exc.code == 0 else EXIT_INVALID_ARGS

    return run_from_env()


if __name__ == "__main__":
    raise SystemExit(main())
