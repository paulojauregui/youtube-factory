"""Shared contracts for the YouTube video generation pipeline.

This module is the single source of truth for process exit codes, video and
Wan2.2 model constants, the model tier vocabulary, the Hugging Face cache
resolver, the typed stage exceptions raised by every pipeline stage, and the
cycle-safe OOM classifier used by the CLI error handler.

It is intentionally dependency free: only the standard library is imported so
that schema validators, progress reporters, and test harnesses can depend on
these contracts without pulling in ``torch``/``diffusers``.

Design by Contract:
    Pre-conditions:
        Callers must not mutate module level constants; they are frozen
        process-wide configuration values.
    Post-conditions:
        Every public helper is pure and deterministic for a given input and
        the observable filesystem state (``resolve_hf_cache_dir`` only).
"""

from __future__ import annotations

import os
from enum import StrEnum
from typing import Final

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
    "EXIT_OOM",
    "EXIT_OK",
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
    "ConfigValidationError",
    "VideoDataError",
    "VideoModelTier",
    "VideoOOMError",
    "VideoStageError",
    "VideoUnavailableError",
    "default_model_id_for_tier",
    "is_oom_error",
    "resolve_hf_cache_dir",
    "resolve_model_tier",
]

# --------------------------------------------------------------------------
# Process exit codes (sysexits-compatible where an equivalent exists).
# --------------------------------------------------------------------------
EXIT_OK: int = 0
EXIT_INVALID_ARGS: int = 2
EXIT_DATA_ERROR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75

# --------------------------------------------------------------------------
# Video geometry, sampling, and Wan2.2 model defaults.
# --------------------------------------------------------------------------
TARGET_WIDTH: int = 720
TARGET_HEIGHT: int = 1280
MIN_INFERENCE_STEPS: int = 30
MAX_INFERENCE_STEPS: int = 50
DEFAULT_INFERENCE_STEPS: int = 35
DEFAULT_NUM_FRAMES: int = 81
DEFAULT_FPS: int = 16
DEFAULT_GUIDANCE_SCALE: float = 5.0
DEFAULT_MODEL_WAN22_A14B: str = "Wan-AI/Wan2.2-I2V-A14B-Diffusers"
DEFAULT_MODEL_WAN22_TI2V_5B: str = "Wan-AI/Wan2.2-TI2V-5B-Diffusers"
FORBIDDEN_SPEC_KEYS: frozenset[str] = frozenset(
    {"s3_access_key", "s3_secret_key", "access_key", "secret_key"},
)

DEFAULT_NEGATIVE_PROMPT: Final[str] = (
    "blurry, distorted, low quality, text overlay, watermark, static frame"
)
DEFAULT_S3_REGION: Final[str] = "us-east-1"
DEFAULT_HF_HOME: Final[str] = "/models"
DEFAULT_SEED: Final[int] = 42
MIN_NUM_FRAMES: Final[int] = 17
# 7.56s at 16fps: native Wan2.2 temporal coherence window (4*30 + 1).
MAX_NUM_FRAMES: Final[int] = 121
MIN_FPS: Final[int] = 8
MAX_FPS: Final[int] = 60
NUM_FRAMES_MODULUS: Final[int] = 4

_BYTES_PER_GIB: Final[float] = float(1024**3)
_OOM_MESSAGE_MARKERS: Final[tuple[str, ...]] = (
    "out of memory",
    "cudnn_status_alloc_failed",
    "cublas_status_alloc_failed",
)


def resolve_hf_cache_dir(hf_home: str) -> str:
    """Resolve the effective Hugging Face snapshot cache directory.

    Pre-conditions:
        ``hf_home`` is a non-empty filesystem path string without a trailing
        wildcard or protocol prefix.
    Post-conditions:
        Returns ``<hf_home>/hub`` when that directory exists, otherwise
        ``hf_home`` unchanged. The filesystem is never created or modified.
    """
    hub_dir = os.path.join(hf_home, "hub")
    if os.path.isdir(hub_dir):
        return hub_dir
    return hf_home


class VideoModelTier(StrEnum):
    """Supported Wan2.2 model tiers.

    Pre-conditions:
        Values are constructed only from the canonical literals below or from
        strings accepted by :func:`resolve_model_tier`.
    Post-conditions:
        Members compare equal to their string value, so tiers can be stored
        in JSON specs and compared against plain ``str`` instances.
    """

    WAN22_A14B = "wan2.2-a14b"
    WAN22_TI2V_5B = "wan2.2-ti2v-5b"


_TIER_ALIASES: Final[dict[str, VideoModelTier]] = {
    "wan2.2-a14b": VideoModelTier.WAN22_A14B,
    "wan22-a14b": VideoModelTier.WAN22_A14B,
    "wan22_a14b": VideoModelTier.WAN22_A14B,
    "a14b": VideoModelTier.WAN22_A14B,
    "primary": VideoModelTier.WAN22_A14B,
    "wan2.2-ti2v-5b": VideoModelTier.WAN22_TI2V_5B,
    "wan22-ti2v-5b": VideoModelTier.WAN22_TI2V_5B,
    "wan22_ti2v_5b": VideoModelTier.WAN22_TI2V_5B,
    "wan22-5b": VideoModelTier.WAN22_TI2V_5B,
    "wan22_5b": VideoModelTier.WAN22_TI2V_5B,
    "ti2v-5b": VideoModelTier.WAN22_TI2V_5B,
    "5b": VideoModelTier.WAN22_TI2V_5B,
    "fallback": VideoModelTier.WAN22_TI2V_5B,
}


def resolve_model_tier(raw: str) -> VideoModelTier:
    """Map a user supplied tier token onto a :class:`VideoModelTier`.

    Pre-conditions:
        ``raw`` is expected to be a human authored tier token; surrounding
        whitespace and casing are tolerated.
    Post-conditions:
        Returns the matching tier. Raises :class:`VideoDataError` when ``raw``
        is not a string or is not a known alias; the offending text is
        truncated to 64 characters in the message.
    """
    if not isinstance(raw, str):
        raise VideoDataError("model_tier must be a string")
    tier = _TIER_ALIASES.get(raw.strip().lower())
    if tier is None:
        raise VideoDataError(f"unknown model tier: {raw.strip()[:64]!r}")
    return tier


def default_model_id_for_tier(tier: VideoModelTier) -> str:
    """Return the default Hugging Face model id for ``tier``.

    Pre-conditions:
        ``tier`` is a :class:`VideoModelTier` member.
    Post-conditions:
        Returns :data:`DEFAULT_MODEL_WAN22_TI2V_5B` for the 5B fallback tier
        and :data:`DEFAULT_MODEL_WAN22_A14B` for every other tier.
    """
    if tier is VideoModelTier.WAN22_TI2V_5B:
        return DEFAULT_MODEL_WAN22_TI2V_5B
    return DEFAULT_MODEL_WAN22_A14B


class VideoStageError(Exception):
    """Base class for failures raised by a single pipeline stage.

    Pre-conditions:
        ``message`` is a human readable, secret free description and
        ``exit_code`` is a process exit code from this module.
    Post-conditions:
        ``str(exc)`` equals ``message`` and ``exc.exit_code`` is an ``int``
        ready to hand to ``sys.exit``.
    """

    def __init__(self, message: str, exit_code: int = EXIT_UNAVAILABLE) -> None:
        """Store the message and the process exit code for the failure.

        Pre-conditions:
            ``message`` is a human readable, secret free ``str`` and
            ``exit_code`` is an ``int`` process exit code from this module,
            defaulting to :data:`EXIT_UNAVAILABLE`.
        Post-conditions:
            ``self.message`` is the ``str`` passed in as ``message``,
            ``self.exit_code`` is the ``int`` coercion of ``exit_code``, and
            ``str(exc)`` equals ``message``. No other state is mutated.
        """
        super().__init__(message)
        self.message: str = message
        self.exit_code: int = int(exit_code)


class VideoDataError(VideoStageError):
    """Invalid or unusable input data (spec, prompt, media asset).

    Pre-conditions:
        ``message`` describes the rejected input without embedding secrets.
    Post-conditions:
        ``exit_code`` is :data:`EXIT_DATA_ERROR`.
    """

    def __init__(self, message: str) -> None:
        """Initialise with :data:`EXIT_DATA_ERROR` as the exit code.

        Pre-conditions:
            ``message`` is a human readable, secret free ``str`` describing the
            rejected input data.
        Post-conditions:
            ``self.message`` is the ``str`` passed in as ``message`` and
            ``self.exit_code`` is :data:`EXIT_DATA_ERROR`.
        """
        super().__init__(message, EXIT_DATA_ERROR)


class VideoUnavailableError(VideoStageError):
    """A required resource is unavailable (model, weights, download).

    Pre-conditions:
        ``message`` identifies the missing or unreachable resource.
    Post-conditions:
        ``exit_code`` is :data:`EXIT_UNAVAILABLE`.
    """

    def __init__(self, message: str) -> None:
        """Initialise with :data:`EXIT_UNAVAILABLE` as the exit code.

        Pre-conditions:
            ``message`` is a human readable, secret free ``str`` identifying the
            missing or unreachable resource.
        Post-conditions:
            ``self.message`` is the ``str`` passed in as ``message`` and
            ``self.exit_code`` is :data:`EXIT_UNAVAILABLE`.
        """
        super().__init__(message, EXIT_UNAVAILABLE)


class VideoOOMError(VideoStageError):
    """GPU or host memory exhaustion during inference.

    Pre-conditions:
        ``message`` describes the allocation that failed, ideally including
        the requested size in GiB.
    Post-conditions:
        ``exit_code`` is :data:`EXIT_OOM`.
    """

    def __init__(self, message: str) -> None:
        """Initialise with :data:`EXIT_OOM` as the exit code.

        Pre-conditions:
            ``message`` is a human readable, secret free ``str`` describing the
            allocation that failed.
        Post-conditions:
            ``self.message`` is the ``str`` passed in as ``message`` and
            ``self.exit_code`` is :data:`EXIT_OOM`.
        """
        super().__init__(message, EXIT_OOM)


def _is_oom_exception(candidate: BaseException) -> bool:
    """Classify a single exception object as an out-of-memory failure.

    Pre-conditions:
        ``candidate`` is a live exception instance; no traversal of its
        ``__cause__``/``__context__`` chain is performed here.
    Post-conditions:
        Returns ``True`` for :class:`VideoOOMError`, :class:`MemoryError`, any
        type named ``OutOfMemoryError`` (torch raises that without requiring a
        torch import), and :class:`RuntimeError` instances whose message
        contains one of :data:`_OOM_MESSAGE_MARKERS`. Pure: no state changes.
    """
    if isinstance(candidate, VideoOOMError | MemoryError):
        return True
    if type(candidate).__name__ == "OutOfMemoryError":
        return True
    if isinstance(candidate, RuntimeError):
        text = str(candidate).lower()
        return any(marker in text for marker in _OOM_MESSAGE_MARKERS)
    return False


def is_oom_error(exc: BaseException) -> bool:
    """Report whether ``exc`` or any linked exception indicates OOM.

    Pre-conditions:
        ``exc`` is a caught exception. Exception chains may contain reference
        cycles; the caller must not rely on ``raise ... from`` hygiene.
    Post-conditions:
        Returns ``True`` when :func:`_is_oom_exception` matches any node of the
        ``__cause__``/``__context__`` graph. The walk is iterative and visits
        each exception at most once, so cyclic chains terminate.
    """
    pending: list[BaseException] = [exc]
    visited: set[int] = set()
    while pending:
        current = pending.pop()
        marker = id(current)
        if marker in visited:
            continue
        visited.add(marker)
        if _is_oom_exception(current):
            return True
        for linked in (current.__cause__, current.__context__):
            if isinstance(linked, BaseException):
                pending.append(linked)
    return False


class ConfigValidationError(ValueError):
    """Raised when a video specification violates its schema.

    Pre-conditions:
        ``message`` names the offending field or violated constraint.
    Post-conditions:
        The error behaves as a :class:`ValueError`, so argument validation
        failures keep their conventional catch semantics while remaining
        distinguishable by type.
    """
