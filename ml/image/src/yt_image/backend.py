"""Image generation backend protocol, FLUX diffusers backend, and PNG encoder.

Pre-conditions:
    Callers supply validated ``ImageStageSpec`` and ``ContainerEnvConfig``
    values; heavy ML dependencies are resolved at runtime, not import time.
Post-conditions:
    Backends return PIL RGB images or raise ``ImageStageError`` subclasses.
    Torch and diffusers are imported lazily so this module stays importable
    in runtimes without ML dependencies.
"""

from __future__ import annotations

import io
import os
from collections.abc import Mapping
from typing import Any, Protocol

from PIL import Image, ImageOps

from yt_image.errors import (
    ImageOutOfMemoryError,
    ImageStageError,
    ImageTransientError,
    is_oom_error,
    resolve_hf_cache_dir,
)
from yt_image.models import ContainerEnvConfig, ImageBackendKind, ImageStageSpec

_GIB: int = 1024**3
STATM_PATH: str = "/proc/self/statm"


class ImageBackend(Protocol):
    """Contract for image generation backends.

    Pre-conditions:
        Implementations load their model lazily and never raise on ``__init__``.
    Post-conditions:
        ``generate_image`` returns an RGB PIL image at the requested size;
        memory probes return non-negative GiB values.
    """

    @property
    def model_id(self) -> str:
        """Return the resolved model identifier.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a non-empty model id string.
        """
        ...

    def generate_image(
        self,
        prompt: str,
        width: int,
        height: int,
        seed: int,
        num_inference_steps: int,
        guidance_scale: float,
    ) -> Image.Image:
        """Render a single image for the given prompt and geometry.

        Pre-conditions:
            ``width`` and ``height`` are positive pixels; steps and guidance are sane.
        Post-conditions:
            Returns an RGB image sized exactly ``(width, height)``.
        """
        ...

    def peak_memory_gib(self) -> float:
        """Return the peak device memory usage in GiB.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a value >= 0.0.
        """
        ...

    def current_memory_gib(self) -> float:
        """Return the current device memory usage in GiB.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a value >= 0.0.
        """
        ...


def _host_memory_gib() -> float:
    """Read resident set size for this process from ``/proc/self/statm``.

    Pre-conditions:
        Linux procfs is available; otherwise the probe degrades gracefully.
    Post-conditions:
        Returns resident GiB, or 0.0 when the probe is unavailable.
    """
    try:
        with open(STATM_PATH, encoding="utf-8") as handle:
            resident_pages = int(handle.read().split()[1])
        page_size = int(os.sysconf("SC_PAGE_SIZE"))
        return float(resident_pages * page_size) / float(_GIB)
    except (OSError, ValueError, IndexError):
        return 0.0


def _align_up_to_multiple(value: int, multiple: int = 16) -> int:
    """Round ``value`` up to the next multiple of ``multiple``.

    Pre-conditions:
        ``value`` and ``multiple`` are positive integers.
    Post-conditions:
        Returns the smallest integer >= ``value`` divisible by ``multiple``.
    Raises:
        ValueError: If either argument is not a positive integer.
    """
    if value < 1 or multiple < 1:
        raise ValueError("dimension and alignment multiple must be positive integers")
    remainder = value % multiple
    return value if remainder == 0 else value + (multiple - remainder)


class FluxDiffusersBackend:
    """FLUX backend backed by diffusers pipelines with lazy model loading.

    Pre-conditions:
        ``spec.resolved_model_id`` is a loadable HF repo id and ``env_cfg``
        describes the container HF cache/offline configuration.
    Post-conditions:
        Model weights load on first use; failures surface as
        ``ImageOutOfMemoryError`` or ``ImageTransientError``.
    """

    def __init__(self, spec: ImageStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration without loading any model.

        Pre-conditions:
            ``spec`` and ``env_cfg`` are populated.
        Post-conditions:
            Instance is ready but unloaded (``model_id`` available).
        """
        self._spec = spec
        self._env_cfg = env_cfg
        self._pipeline: Any = None
        self._device: str = "cpu"

    @property
    def model_id(self) -> str:
        """Return the resolved model identifier from the stage spec.

        Pre-conditions:
            None.
        Post-conditions:
            Returns ``spec.resolved_model_id`` unchanged.
        """
        return self._spec.resolved_model_id

    @staticmethod
    def _torch() -> Any:
        """Import torch lazily.

        Pre-conditions:
            None.
        Post-conditions:
            Returns the ``torch`` module.
        Raises:
            ImageTransientError: If torch is not installed.
        """
        try:
            import torch
        except ImportError as exc:
            raise ImageTransientError("torch is not installed in this runtime") from exc
        return torch

    def _pipeline_class(self, diffusers: Any) -> Any:
        """Select the best available diffusers FLUX pipeline class.

        Pre-conditions:
            ``diffusers`` is an imported diffusers module.
        Post-conditions:
            Returns a pipeline class compatible with the stage model tier.
        Raises:
            ImageTransientError: If no compatible pipeline exists.
        """
        if self._spec.model_tier is ImageBackendKind.FLUX2_KLEIN:
            candidates: tuple[str, ...] = (
                "Flux2KleinPipeline",
                "Flux2Pipeline",
                "FluxPipeline",
                "DiffusionPipeline",
            )
        else:
            candidates = ("FluxPipeline", "DiffusionPipeline")
        for name in candidates:
            candidate = getattr(diffusers, name, None)
            if candidate is not None:
                return candidate
        raise ImageTransientError("no compatible diffusers FLUX pipeline is available")

    def _empty_cache(self) -> None:
        """Release cached CUDA memory when torch and CUDA are available.

        Pre-conditions:
            None.
        Post-conditions:
            CUDA cache is emptied on GPU runtimes; no-op otherwise.
        """
        try:
            torch = self._torch()
        except ImageTransientError:
            return
        if torch.cuda.is_available():
            torch.cuda.empty_cache()

    def _ensure_loaded(self) -> None:
        """Load the diffusers pipeline once, on first use.

        Pre-conditions:
            HF cache directory and offline flag are configured in ``env_cfg``.
        Post-conditions:
            ``self._pipeline`` is set and ``self._device`` is ``cuda`` or ``cpu``.
        Raises:
            ImageOutOfMemoryError: If loading exhausted device memory.
            ImageTransientError: If loading failed for another reason.
        """
        if self._pipeline is not None:
            return
        torch = self._torch()
        try:
            import diffusers
        except ImportError as exc:
            raise ImageTransientError("diffusers is not installed in this runtime") from exc
        pipeline_class = self._pipeline_class(diffusers)
        try:
            pipeline: Any = pipeline_class.from_pretrained(
                self.model_id,
                torch_dtype=torch.bfloat16,
                local_files_only=self._env_cfg.hf_hub_offline,
                cache_dir=resolve_hf_cache_dir(self._env_cfg.hf_home),
            )
            if torch.cuda.is_available():
                pipeline = pipeline.to("cuda")
                self._device = "cuda"
            else:
                self._device = "cpu"
            self._pipeline = pipeline
        except Exception as exc:
            self._pipeline = None
            if is_oom_error(exc):
                self._empty_cache()
                raise ImageOutOfMemoryError(
                    f"model load exhausted memory for '{self.model_id}'"
                ) from exc
            raise ImageTransientError(f"model load failed for '{self.model_id}'") from exc

    def generate_image(
        self,
        prompt: str,
        width: int,
        height: int,
        seed: int,
        num_inference_steps: int,
        guidance_scale: float,
    ) -> Image.Image:
        """Generate an image, aligning inference size then fitting the target.

        Pre-conditions:
            Prompt is non-empty; width, height, and steps are positive.
        Post-conditions:
            Returns an RGB image of exactly ``(width, height)`` pixels.
        Raises:
            ImageOutOfMemoryError: If generation exhausted device memory.
            ImageTransientError: If the backend is unavailable or returned nothing.
        """
        self._ensure_loaded()
        if self._pipeline is None:
            raise ImageTransientError(f"image backend '{self.model_id}' is not loaded")
        pipeline: Any = self._pipeline
        torch = self._torch()
        target_w = int(width)
        target_h = int(height)
        infer_w = _align_up_to_multiple(target_w, 16)
        infer_h = _align_up_to_multiple(target_h, 16)
        try:
            generator = torch.Generator(device=self._device).manual_seed(int(seed))
            with torch.no_grad():
                result: Any = pipeline(
                    prompt=prompt,
                    width=infer_w,
                    height=infer_h,
                    num_inference_steps=int(num_inference_steps),
                    guidance_scale=float(guidance_scale),
                    generator=generator,
                )
            images: Any = getattr(result, "images", None)
            if images is None and isinstance(result, Mapping):
                images = result.get("images")
            if images is None or len(images) == 0:
                raise ImageTransientError("image backend returned no images")
            converted: Image.Image = images[0].convert("RGB")
            if converted.size != (target_w, target_h):
                converted = ImageOps.fit(
                    converted, (target_w, target_h), method=Image.Resampling.LANCZOS
                )
        except ImageStageError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                self._empty_cache()
                raise ImageOutOfMemoryError("image generation exhausted memory") from exc
            raise ImageTransientError("image generation failed") from exc
        return converted

    def _device_memory_gib(self, peak: bool) -> float:
        """Probe CUDA device memory, falling back to process resident memory.

        Pre-conditions:
            None.
        Post-conditions:
            Returns GiB from CUDA counters, or host RSS when CUDA is absent.
        """
        try:
            torch = self._torch()
        except ImageTransientError:
            return _host_memory_gib()
        if not torch.cuda.is_available():
            return _host_memory_gib()
        allocated: Any = (
            torch.cuda.max_memory_allocated() if peak else torch.cuda.memory_allocated()
        )
        return float(allocated) / float(_GIB)

    def peak_memory_gib(self) -> float:
        """Return peak device memory usage in GiB.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a value >= 0.0.
        """
        return max(0.0, self._device_memory_gib(peak=True))

    def current_memory_gib(self) -> float:
        """Return current device memory usage in GiB.

        Pre-conditions:
            None.
        Post-conditions:
            Returns a value >= 0.0.
        """
        return max(0.0, self._device_memory_gib(peak=False))


def create_backend(spec: ImageStageSpec, env_cfg: ContainerEnvConfig) -> ImageBackend:
    """Build the image backend for a stage spec.

    Pre-conditions:
        ``spec`` and ``env_cfg`` are populated.
    Post-conditions:
        Returns an unloaded backend instance (no model weights read yet).
    """
    return FluxDiffusersBackend(spec, env_cfg)


def _encode_png_bytes(image: Image.Image) -> bytes:
    """Encode a PIL image as PNG bytes.

    Pre-conditions:
        ``image`` is a valid PIL image.
    Post-conditions:
        Returns PNG-encoded bytes for an RGB rendition of ``image``.
    """
    rgb = image if image.mode == "RGB" else image.convert("RGB")
    buffer = io.BytesIO()
    rgb.save(buffer, format="PNG")
    return buffer.getvalue()


__all__ = [
    "STATM_PATH",
    "FluxDiffusersBackend",
    "ImageBackend",
    "_GIB",
    "_align_up_to_multiple",
    "_encode_png_bytes",
    "_host_memory_gib",
    "create_backend",
]
