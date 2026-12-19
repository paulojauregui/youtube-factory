"""Video generation backends for the ``yt_video`` pipeline.

This module owns the inference-facing layer only: the structural protocol the
pipeline depends on (:class:`VideoBackend`), the single production
implementation built on Wan 2.2 through ``diffusers``
(:class:`Wan22DiffusersBackend`) and :func:`default_backend_factory`.

Heavy machine-learning dependencies (``torch``, ``diffusers`` and their
transitive stack) are imported lazily inside
:meth:`Wan22DiffusersBackend.animate` and never at module import time, so
importing this module stays cheap and CPU-only test collection never loads
CUDA-bound libraries.

Pre-conditions:
    Callers supply already-validated :class:`yt_video.models.VideoStageSpec`
    and :class:`yt_video.models.ContainerEnvConfig` values and do not assume a
    CUDA device is present.
Post-conditions:
    Successful calls yield contiguous ``uint8`` RGB frames at the exact scene
    resolution; every failure surfaces as a typed error from
    :mod:`yt_video.errors` rather than a raw third-party exception.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

import numpy as np
import numpy.typing as npt
from PIL import Image, ImageOps

from yt_video.errors import (
    _BYTES_PER_GIB,
    VideoDataError,
    VideoOOMError,
    VideoUnavailableError,
    is_oom_error,
    resolve_hf_cache_dir,
)
from yt_video.media import _align_up_to_multiple, _resolve_spatial_multiple
from yt_video.models import ContainerEnvConfig, VideoStageSpec
from yt_video.progress import ProgressReporter, read_peak_memory_gib

__all__ = [
    "VideoBackend",
    "Wan22DiffusersBackend",
    "default_backend_factory",
]


@runtime_checkable
class VideoBackend(Protocol):
    """Structural contract every video generation backend must satisfy.

    Pre-conditions:
        Implementations are constructible on hosts without GPUs and never
        import CUDA-bound libraries at module import time.
    Post-conditions:
        Conforming implementations expose a stable ``model_id``, return
        contiguous ``uint8`` RGB frame lists from :meth:`animate`, and report
        a non-negative peak memory reading in GiB.
    """

    @property
    def model_id(self) -> str:
        """Return the resolved model identifier backing this backend.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a stable, non-empty string safe to use as an artifact
            label and cache key.
        """
        ...

    def animate(
        self,
        keyframe: Image.Image,
        spec: VideoStageSpec,
        reporter: ProgressReporter,
    ) -> list[npt.NDArray[np.uint8]]:
        """Synthesise a clip by animating a single keyframe.

        Pre-conditions:
            - ``keyframe`` is a valid PIL image convertible to RGB.
            - ``spec`` is fully validated and internally consistent.
            - ``reporter`` accepts diffusers step-end callbacks.
        Post-conditions:
            - Returns one contiguous ``uint8`` array per generated frame, each
              of shape ``(spec.height, spec.width, 3)``.
            - Progress is reported through ``reporter`` as inference advances.
            - Failures raise :class:`yt_video.errors.VideoDataError`,
              :class:`yt_video.errors.VideoOOMError` or
              :class:`yt_video.errors.VideoUnavailableError`.
        """
        ...

    def peak_memory_gib(self) -> float:
        """Return the highest memory usage observed by this instance.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a value in GiB that is ``0.0`` before any inference and
            never decreases afterwards.
        """
        ...


class Wan22DiffusersBackend:
    """Wan 2.2 image-to-video backend driven by ``diffusers``.

    Pre-conditions:
        - ``model_id`` resolves to a Wan 2.2 checkpoint reachable under the
          Hugging Face cache described by ``env_cfg``.
        - ``env_cfg`` carries the container's HF cache/offline configuration.
    Post-conditions:
        Instances are cheap to build (no model loading until :meth:`animate`),
        satisfy :class:`VideoBackend`, and accumulate peak memory across calls.
    """

    def __init__(self, model_id: str, env_cfg: ContainerEnvConfig) -> None:
        """Record the model identity and environment configuration.

        Pre-conditions:
            ``model_id`` is non-empty and ``env_cfg`` is a validated
            :class:`ContainerEnvConfig`.
        Post-conditions:
            No ML library is imported and no weights are loaded; peak memory
            reads ``0.0`` until the first successful :meth:`animate` call.
        """
        self._model_id: str = model_id
        self._env_cfg: ContainerEnvConfig = env_cfg
        self._peak_mem_gib: float = 0.0

    @property
    def model_id(self) -> str:
        """Return the resolved model identifier backing this backend.

        Pre-conditions:
            None.
        Post-conditions:
            Returns the identifier supplied at construction time, unchanged.
        """
        return self._model_id

    def peak_memory_gib(self) -> float:
        """Return the highest memory usage observed across all animations.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a non-negative GiB value, monotonic across calls.
        """
        return self._peak_mem_gib

    def animate(
        self,
        keyframe: Image.Image,
        spec: VideoStageSpec,
        reporter: ProgressReporter,
    ) -> list[npt.NDArray[np.uint8]]:
        """Generate a clip from ``keyframe`` according to ``spec``.

        Pre-conditions:
            - ``keyframe`` is a valid PIL image convertible to RGB.
            - ``spec`` is validated; ``spec.width``/``spec.height`` are the
              authoritative output dimensions.
            - ``reporter`` provides diffusers-compatible step-end callbacks.
        Post-conditions:
            - Frames are contiguous ``uint8`` arrays of shape
              ``(spec.height, spec.width, 3)``, derived from the raw model
              output without altering its pixel semantics beyond resizing.
            - Peak GPU/host memory observed during the call is folded into
              :meth:`peak_memory_gib`.
            - ``torch`` and ``diffusers`` are imported only by this call.
        """
        import torch
        from diffusers import AutoencoderKLWan, WanImageToVideoPipeline

        try:
            vae = AutoencoderKLWan.from_pretrained(
                self._model_id,
                subfolder="vae",
                torch_dtype=torch.bfloat16,
                cache_dir=resolve_hf_cache_dir(self._env_cfg.hf_home),
                local_files_only=self._env_cfg.hf_hub_offline,
            )
            pipeline = WanImageToVideoPipeline.from_pretrained(
                self._model_id,
                vae=vae,
                torch_dtype=torch.bfloat16,
                cache_dir=resolve_hf_cache_dir(self._env_cfg.hf_home),
                local_files_only=self._env_cfg.hf_hub_offline,
            )
            device = "cuda" if torch.cuda.is_available() else "cpu"
            pipeline.to(device)

            spatial_multiple = _resolve_spatial_multiple(pipeline)
            infer_w = _align_up_to_multiple(spec.width, spatial_multiple)
            infer_h = _align_up_to_multiple(spec.height, spatial_multiple)
            cond_image = (
                keyframe
                if (infer_w, infer_h) == keyframe.size
                else ImageOps.fit(
                    keyframe, (infer_w, infer_h), method=Image.Resampling.LANCZOS
                )
            )

            result = pipeline(
                image=cond_image,
                prompt=spec.prompt,
                negative_prompt=spec.negative_prompt,
                height=infer_h,
                width=infer_w,
                num_frames=spec.num_frames,
                num_inference_steps=spec.num_inference_steps,
                guidance_scale=spec.guidance_scale,
                generator=torch.Generator(device=device).manual_seed(spec.seed),
                callback_on_step_end=reporter.make_diffusers_callback(
                    spec.num_inference_steps
                ),
                output_type="np",
            )
            raw_frames = result.frames[0]

            frames: list[npt.NDArray[np.uint8]] = []
            expected_hwc = (spec.height, spec.width, 3)
            infer_hwc = (infer_h, infer_w, 3)
            for raw in raw_frames:
                source = np.asarray(raw)
                if source.dtype != np.uint8:
                    source = np.clip(source.astype(np.float32) * 255.0, 0.0, 255.0)
                arr = np.ascontiguousarray(source, dtype=np.uint8)
                if arr.ndim != 3 or tuple(arr.shape) not in {expected_hwc, infer_hwc}:
                    raise VideoDataError(
                        f"unexpected generated frame shape {arr.shape!r} "
                        f"for scene {spec.scene_number}"
                    )
                if (arr.shape[1], arr.shape[0]) != (spec.width, spec.height):
                    fitted = ImageOps.fit(
                        Image.fromarray(arr),
                        (spec.width, spec.height),
                        method=Image.Resampling.LANCZOS,
                    )
                    arr = np.ascontiguousarray(np.asarray(fitted), dtype=np.uint8)
                frames.append(arr)

            try:
                observed = read_peak_memory_gib()
            except Exception:
                observed = 0.0
            if torch.cuda.is_available():
                observed = max(
                    observed, float(torch.cuda.max_memory_allocated()) / _BYTES_PER_GIB
                )
            self._peak_mem_gib = max(self._peak_mem_gib, float(observed))
            return frames
        except VideoDataError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                if torch.cuda.is_available():
                    torch.cuda.empty_cache()
                raise VideoOOMError(
                    f"CUDA/host OOM during {self._model_id}: {exc}"
                ) from exc
            raise VideoUnavailableError(
                f"Wan2.2 inference failed for {self._model_id}: {exc}"
            ) from exc


def default_backend_factory(
    spec: VideoStageSpec, env_cfg: ContainerEnvConfig
) -> VideoBackend:
    """Build the backend used by the pipeline for ``spec``.

    Pre-conditions:
        ``spec`` is validated and exposes a resolvable model identifier;
        ``env_cfg`` describes the container's HF cache/offline configuration.
    Post-conditions:
        Returns a :class:`Wan22DiffusersBackend` bound to
        ``spec.resolved_model_id()`` and ``env_cfg`` without loading weights.
    """
    return Wan22DiffusersBackend(spec.resolved_model_id(), env_cfg)
