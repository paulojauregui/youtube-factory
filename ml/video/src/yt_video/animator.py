"""Wan2.2 per-scene image-to-video ML stage for the YouTube Shorts Factory.

This module is the single entrypoint of the ``video`` stage
(``python3 -m yt_video.animator``). It downloads a per-scene stage spec from S3,
prepares the keyframe, renders one ``720x1280`` clip with a Wan2.2 Diffusers
pipeline, encodes it to ``mp4`` with ``ffmpeg``, uploads the clip BEFORE the
result manifest (S3 scene checkpointing) and emits wire-compatible JSON progress
records through :mod:`yt_video.progress`.

Heavy ML/CUDA libraries (``torch``, ``diffusers``, ``transformers``,
``accelerate``, ``safetensors``, ``einops``, ``ftfy``, ``imageio``,
``imageio_ffmpeg``) are NEVER imported at module top level; they are imported
lazily inside :meth:`Wan22DiffusersBackend.animate` only, so the CPU-only unit
test suite imports and runs fast without CUDA wheels installed.

Pre-conditions:
    - Python 3.12+ with ``pydantic``, ``boto3``, ``numpy`` and ``pillow``
      installed (the CPU-only runtime dependency set).
    - Container environment provides ``STAGE_SPEC_S3_KEY``,
      ``STAGE_RESULT_S3_KEY``, ``S3_ENDPOINT``, ``S3_BUCKET``, ``S3_ACCESS_KEY``
      and ``S3_SECRET_KEY`` (see :meth:`ContainerEnvConfig.from_env`).
    - ``ffmpeg`` is available on ``PATH`` for clip encoding.

Post-conditions:
    - Importing this module has zero GPU side effects and performs zero network
      calls; it only defines constants, models, helpers and the CLI entrypoint.
    - :func:`main` never raises for expected failures; it returns one of
      :data:`EXIT_OK`, :data:`EXIT_INVALID_ARGS`, :data:`EXIT_DATA_ERROR`,
      :data:`EXIT_UNAVAILABLE` or :data:`EXIT_OOM`.
    - ``stdout`` carries only single-line JSON progress records; every
      diagnostic is secret-free and written to ``stderr``.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, Literal, Protocol, TextIO, runtime_checkable
from urllib.parse import urlsplit

import boto3
import numpy as np
import numpy.typing as npt
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from PIL import Image, ImageOps
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)

from yt_video.progress import (
    DEFAULT_PROGRESS_INTERVAL_SEC,
    MAX_PROGRESS_INTERVAL_SEC,
    STAGE_NAME,
    ProgressReporter,
    read_peak_memory_gib,
)

__all__ = [
    "DEFAULT_FPS",
    "DEFAULT_GUIDANCE_SCALE",
    "DEFAULT_INFERENCE_STEPS",
    "DEFAULT_MODEL_WAN22_A14B",
    "DEFAULT_MODEL_WAN22_TI2V_5B",
    "DEFAULT_NUM_FRAMES",
    "EXIT_DATA_ERROR",
    "EXIT_INVALID_ARGS",
    "EXIT_OOM",
    "EXIT_OK",
    "EXIT_UNAVAILABLE",
    "FORBIDDEN_SPEC_KEYS",
    "MAX_INFERENCE_STEPS",
    "MIN_INFERENCE_STEPS",
    "TARGET_HEIGHT",
    "TARGET_WIDTH",
    "Boto3ObjectStore",
    "ConfigValidationError",
    "ContainerEnvConfig",
    "OutputArtifactMeta",
    "ObjectStore",
    "StageResultManifest",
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
    "VideoAnimatorPipeline",
    "default_backend_factory",
    "default_model_id_for_tier",
    "encode_frames_to_mp4",
    "is_oom_error",
    "main",
    "prepare_keyframe_image",
    "resolve_model_tier",
    "run_from_env",
    "validate_s3_key",
]

# --- Standardized exit codes (IMPLEMENTATION_PLAN_V2.md Section 1.3) ----------

EXIT_OK: int = 0
EXIT_INVALID_ARGS: int = 2
EXIT_DATA_ERROR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75

# --- Video / Wan2.2 constants ------------------------------------------------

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
def resolve_hf_cache_dir(hf_home: str) -> str:
    """Resolve the Hugging Face Hub cache directory inside ``hf_home``.

    Pre-conditions: ``hf_home`` is a non-empty filesystem path.
    Post-conditions: returns ``<hf_home>/hub`` when that subdirectory exists,
        otherwise returns ``hf_home`` verbatim.
    """
    hub_dir = os.path.join(hf_home, "hub")
    if os.path.isdir(hub_dir):
        return hub_dir
    return hf_home


DEFAULT_HF_HOME: Final[str] = "/models"
DEFAULT_SEED: Final[int] = 42
MIN_NUM_FRAMES: Final[int] = 17
MIN_FPS: Final[int] = 8
MAX_FPS: Final[int] = 60
NUM_FRAMES_MODULUS: Final[int] = 4

_BYTES_PER_GIB: Final[float] = float(1024**3)
_SHA256_HEX_RE: Final[re.Pattern[str]] = re.compile(r"\A[0-9a-fA-F]{64}\Z")
_TRUE_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "y", "on"})
_FALSE_VALUES: Final[frozenset[str]] = frozenset({"0", "false", "no", "n", "off"})
_MISSING_ERROR_CODES: Final[frozenset[str]] = frozenset({"nosuchkey", "404", "notfound"})
_MAX_DIAGNOSTIC_CHARS: Final[int] = 400
_REDACTED: Final[str] = "***"

_CHECKPOINT_MESSAGE: Final[str] = "scene checkpoint hit"
_KEYFRAME_MESSAGE: Final[str] = "keyframe prepared"
_COMPLETE_MESSAGE: Final[str] = "scene video complete"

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


# --- Model tiers -------------------------------------------------------------


class VideoModelTier(StrEnum):
    """Supported Wan2.2 model tiers with their canonical identifiers.

    Pre-conditions:
        - None; the enum values are compile-time constants.

    Post-conditions:
        - :attr:`WAN22_A14B` is ``"wan2.2-a14b"`` and :attr:`WAN22_TI2V_5B` is
          ``"wan2.2-ti2v-5b"``; both are ``str`` subclasses so they serialize
          directly into JSON manifests.
    """

    WAN22_A14B = "wan2.2-a14b"
    WAN22_TI2V_5B = "wan2.2-ti2v-5b"


_TIER_ALIASES = {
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
    """Map a tier identifier or known alias onto a :class:`VideoModelTier`.

    Pre-conditions:
        - ``raw`` is a tier identifier or one of the documented alias strings
          (case and separator insensitive).

    Post-conditions:
        - Returns :attr:`VideoModelTier.WAN22_A14B` for ``wan2.2-a14b``,
          ``wan22-a14b``, ``wan22_a14b``, ``a14b`` and ``primary``.
        - Returns :attr:`VideoModelTier.WAN22_TI2V_5B` for ``wan2.2-ti2v-5b``,
          ``wan22-ti2v-5b``, ``wan22_ti2v_5b``, ``wan22-5b``, ``wan22_5b``,
          ``ti2v-5b``, ``5b`` and ``fallback``.
        - Raises :class:`VideoDataError` (exit 65) for unknown values; the
          raised message is trimmed and never contains more than 64 characters
          of the offending input.
    """

    if not isinstance(raw, str):
        raise VideoDataError("model_tier must be a string")
    key = raw.strip().lower()
    tier = _TIER_ALIASES.get(key)
    if tier is None:
        raise VideoDataError(f"unknown model tier: {raw.strip()[:64]!r}")
    return tier


def default_model_id_for_tier(tier: VideoModelTier) -> str:
    """Return the canonical Hugging Face repository id for ``tier``.

    Pre-conditions:
        - ``tier`` is a :class:`VideoModelTier`.

    Post-conditions:
        - Returns :data:`DEFAULT_MODEL_WAN22_A14B` for
          :attr:`VideoModelTier.WAN22_A14B` and
          :data:`DEFAULT_MODEL_WAN22_TI2V_5B` for
          :attr:`VideoModelTier.WAN22_TI2V_5B`.
    """

    if tier is VideoModelTier.WAN22_TI2V_5B:
        return DEFAULT_MODEL_WAN22_TI2V_5B
    return DEFAULT_MODEL_WAN22_A14B


# --- Exceptions and OOM classification --------------------------------------


class VideoStageError(Exception):
    """Base class for stage failures carrying a standardized process exit code.

    Pre-conditions:
        - ``message`` is a secret-free diagnostic string; ``exit_code`` is the
          exit code the CLI must return.

    Post-conditions:
        - ``self.message`` and ``self.exit_code`` are stored verbatim and
          ``str(self) == self.message``.
    """

    def __init__(self, message: str, exit_code: int = EXIT_UNAVAILABLE) -> None:
        """Store a secret-free message and its exit code.

        Pre-conditions:
            - ``message`` is a ``str`` (control characters are tolerated; they
              are sanitized by callers that print it).

        Post-conditions:
            - ``self.message`` and ``self.exit_code`` are set; no I/O occurs.
        """

        super().__init__(message)
        self.message: str = message
        self.exit_code: int = int(exit_code)


class VideoDataError(VideoStageError):
    """Invalid input data (corrupt image, bad spec, unusable frames), exit 65.

    Pre-conditions:
        - ``message`` describes the offending data without embedding credentials.

    Post-conditions:
        - ``self.exit_code == EXIT_DATA_ERROR`` (``65``).
    """

    def __init__(self, message: str) -> None:
        """Initialize with :data:`EXIT_DATA_ERROR`.

        Pre-conditions:
            - ``message`` is a ``str``.

        Post-conditions:
            - ``self.exit_code == 65``.
        """

        super().__init__(message, EXIT_DATA_ERROR)


class VideoUnavailableError(VideoStageError):
    """Missing dependency or unreachable service (S3, ffmpeg, weights), exit 69.

    Pre-conditions:
        - ``message`` describes the unavailable dependency or endpoint.

    Post-conditions:
        - ``self.exit_code == EXIT_UNAVAILABLE`` (``69``).
    """

    def __init__(self, message: str) -> None:
        """Initialize with :data:`EXIT_UNAVAILABLE`.

        Pre-conditions:
            - ``message`` is a ``str``.

        Post-conditions:
            - ``self.exit_code == 69``.
        """

        super().__init__(message, EXIT_UNAVAILABLE)


class VideoOOMError(VideoStageError):
    """CUDA/host out-of-memory condition, exit 75.

    Pre-conditions:
        - ``message`` describes the allocation failure (no tensor payloads).

    Post-conditions:
        - ``self.exit_code == EXIT_OOM`` (``75``); the orchestrator may retry
          the scene on a smaller tier or with fewer frames.
    """

    def __init__(self, message: str) -> None:
        """Initialize with :data:`EXIT_OOM`.

        Pre-conditions:
            - ``message`` is a ``str``.

        Post-conditions:
            - ``self.exit_code == 75``.
        """

        super().__init__(message, EXIT_OOM)


_OOM_MESSAGE_MARKERS: Final[tuple[str, ...]] = (
    "out of memory",
    "cudnn_status_alloc_failed",
    "cublas_status_alloc_failed",
)


def _is_oom_exception(candidate: BaseException) -> bool:
    """Classify a single exception object as an out-of-memory signal.

    Pre-conditions:
        - ``candidate`` is a ``BaseException``.

    Post-conditions:
        - Returns ``True`` when it is a :class:`VideoOOMError`, a ``MemoryError``,
          any type literally named ``OutOfMemoryError`` (covers
          ``torch.cuda.OutOfMemoryError`` without importing ``torch``), or a
          ``RuntimeError`` whose lowercased message contains an OOM marker.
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
    """Cycle-safe walk over ``__cause__`` / ``__context__`` looking for OOM.

    Pre-conditions:
        - ``exc`` is any exception, possibly containing cyclic ``__cause__`` or
          ``__context__`` references.

    Post-conditions:
        - Returns ``True`` iff any exception reachable through the cause and
          context graph satisfies :func:`_is_oom_exception`.
        - Terminates for cyclic graphs because every visited object identity is
          recorded; no exception is raised and no ``torch`` import happens.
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
    """Secret-free configuration/validation error (mapped to exit 65).

    Pre-conditions:
        - ``message`` must never interpolate credential values.

    Post-conditions:
        - Behaves like ``ValueError`` so Pydantic wraps it into a
          ``ValidationError`` when raised inside a validator, and
          :func:`main` maps it to :data:`EXIT_DATA_ERROR`.
    """


# --- Key / payload validation helpers ---------------------------------------


def validate_s3_key(value: str, field_name: str = "s3_key") -> str:
    """Validate and normalize an object key, rejecting traversal and controls.

    Pre-conditions:
        - ``value`` is the candidate key; ``field_name`` names the field in
          error messages.

    Post-conditions:
        - Returns the stripped key.
        - Raises :class:`ConfigValidationError` when the key is empty, starts or
          ends with ``"/"``, contains a ``".."`` segment, a backslash, or any
          control character (``ord(c) < 32 or ord(c) == 127``).
    """

    if not isinstance(value, str):
        raise ConfigValidationError(f"{field_name} must be a string")
    stripped = value.strip()
    if not stripped:
        raise ConfigValidationError(f"{field_name} must be a non-empty S3 key")
    if stripped.startswith("/"):
        raise ConfigValidationError(f"{field_name} must not start with '/'")
    if stripped.endswith("/"):
        raise ConfigValidationError(f"{field_name} must not end with '/'")
    if "\\" in stripped:
        raise ConfigValidationError(f"{field_name} must not contain a backslash")
    if any(ord(character) < 32 or ord(character) == 127 for character in stripped):
        raise ConfigValidationError(f"{field_name} must not contain control characters")
    if any(segment == ".." for segment in stripped.split("/")):
        raise ConfigValidationError(f"{field_name} must not contain '..' segments")
    return stripped


def _sha256_hex(data: bytes) -> str:
    """Return the lowercase hex SHA-256 digest of ``data``.

    Pre-conditions:
        - ``data`` is ``bytes`` (possibly empty).

    Post-conditions:
        - Returns a 64-character lowercase hex digest.
    """

    return hashlib.sha256(data).hexdigest()


def _is_sha256_hex(value: str) -> bool:
    """Return whether ``value`` is a 64-character hex digest.

    Pre-conditions:
        - ``value`` is a ``str``.

    Post-conditions:
        - Returns ``True`` only for a 64 character hex string (either case).
    """

    return isinstance(value, str) and _SHA256_HEX_RE.match(value) is not None


def _reject_forbidden_keys(payload: Any, trail: str = "$") -> None:
    """Recursively reject credential-shaped keys anywhere in ``payload``.

    Pre-conditions:
        - ``payload`` is an arbitrary decoded JSON value.

    Post-conditions:
        - Returns ``None`` when no key (case-insensitive) is in
          :data:`FORBIDDEN_SPEC_KEYS`.
        - Raises :class:`ConfigValidationError` naming only the offending key
          path; the value is never interpolated, so secrets cannot leak.
    """

    if isinstance(payload, Mapping):
        for raw_key, value in payload.items():
            key = str(raw_key)
            if key.strip().lower() in FORBIDDEN_SPEC_KEYS:
                raise ConfigValidationError(
                    f"forbidden credential key in stage spec: {trail}.{key}",
                )
            _reject_forbidden_keys(value, f"{trail}.{key}")
        return
    if isinstance(payload, list | tuple):
        for index, item in enumerate(payload):
            _reject_forbidden_keys(item, f"{trail}[{index}]")


def _redact(text: str, secrets: Sequence[str] = ()) -> str:
    """Return ``text`` with control characters flattened and secrets redacted.

    Pre-conditions:
        - ``text`` is arbitrary diagnostic text; ``secrets`` holds credential
          plaintexts that must never reach a stream.

    Post-conditions:
        - Every non-empty secret occurrence is replaced by ``"***"``, ``"\r"``,
          ``"\n"`` and ``"\t"`` become spaces, and the result is truncated to
          :data:`_MAX_DIAGNOSTIC_CHARS` characters.
    """

    sanitized = text
    for secret in secrets:
        if secret:
            sanitized = sanitized.replace(secret, _REDACTED)
    sanitized = sanitized.replace("\r", " ").replace("\n", " ").replace("\t", " ")
    if len(sanitized) > _MAX_DIAGNOSTIC_CHARS:
        sanitized = sanitized[:_MAX_DIAGNOSTIC_CHARS] + "..."
    return sanitized


def _parse_bool(raw: str, field_name: str) -> bool:
    """Parse a permissive boolean environment value.

    Pre-conditions:
        - ``raw`` is a non-empty string such as ``"1"``, ``"true"`` or ``"off"``.

    Post-conditions:
        - Returns ``True`` for truthy spellings and ``False`` for falsy ones.
        - Raises :class:`ConfigValidationError` for unrecognized spellings.
    """

    lowered = raw.strip().lower()
    if lowered in _TRUE_VALUES:
        return True
    if lowered in _FALSE_VALUES:
        return False
    raise ConfigValidationError(f"{field_name} must be a boolean value, got {lowered!r}")


# --- Container environment configuration ------------------------------------


class ContainerEnvConfig(BaseModel):
    """Immutable container environment (S3 coordinates + HF cache) config.

    Pre-conditions:
        - Endpoints use ``http://`` or ``https://`` with a non-empty host; keys
          are valid S3 object keys; credentials are non-empty.

    Post-conditions:
        - The model is frozen, forbids extra fields, strips surrounding
          whitespace and hides field values in validation errors
          (``hide_input_in_errors=True``).
        - ``s3_access_key`` / ``s3_secret_key`` are ``SecretStr`` instances and
          therefore never appear in ``repr()``, ``str()`` or JSON dumps.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    stage_spec_s3_key: str
    stage_result_s3_key: str
    s3_endpoint: str
    s3_bucket: str
    s3_access_key: SecretStr
    s3_secret_key: SecretStr
    s3_region: str = DEFAULT_S3_REGION
    hf_home: str = DEFAULT_HF_HOME
    hf_hub_offline: bool = True

    @field_validator("stage_spec_s3_key", "stage_result_s3_key", "s3_bucket")
    @classmethod
    def _validate_keys(cls, value: str) -> str:
        """Validate an S3 key or bucket name.

        Pre-conditions:
            - ``value`` is the raw candidate string.

        Post-conditions:
            - Returns the normalized value from :func:`validate_s3_key`.
        """

        return validate_s3_key(value)

    @field_validator("s3_endpoint")
    @classmethod
    def _validate_endpoint(cls, value: str) -> str:
        """Validate and normalize the S3 endpoint URL.

        Pre-conditions:
            - ``value`` is a candidate endpoint string.

        Post-conditions:
            - Returns the endpoint stripped of trailing ``"/"`` characters.
            - Raises :class:`ConfigValidationError` unless the scheme is
              ``http``/``https`` and the netloc host is non-empty.
        """

        endpoint = value.strip().rstrip("/")
        if not endpoint:
            raise ConfigValidationError("s3_endpoint must be non-empty")
        parts = urlsplit(endpoint)
        if parts.scheme not in {"http", "https"}:
            raise ConfigValidationError("s3_endpoint must use http:// or https://")
        if not parts.hostname:
            raise ConfigValidationError("s3_endpoint must contain a host")
        return endpoint

    @field_validator("s3_access_key", "s3_secret_key")
    @classmethod
    def _validate_secret(cls, value: SecretStr) -> SecretStr:
        """Reject blank credentials.

        Pre-conditions:
            - ``value`` is a ``SecretStr``.

        Post-conditions:
            - Returns ``value`` unchanged when its plaintext is non-empty; the
              plaintext is never interpolated into the raised message.
        """

        if not value.get_secret_value().strip():
            raise ConfigValidationError("credential must be non-empty")
        return value

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig:
        """Build the configuration from container environment variables.

        Pre-conditions:
            - ``env`` is ``None`` (use ``os.environ``) or a mapping of variable
              names to values.
            - Required variables: ``STAGE_SPEC_S3_KEY``, ``STAGE_RESULT_S3_KEY``,
              ``S3_ENDPOINT``, ``S3_BUCKET``, ``S3_ACCESS_KEY``,
              ``S3_SECRET_KEY``. Optional: ``S3_REGION``, ``HF_HOME``,
              ``HF_HUB_OFFLINE``.

        Post-conditions:
            - Returns a validated, frozen instance honouring the optionals.
            - Raises :class:`ConfigValidationError` naming only the offending
              variable/field names; credential values are never interpolated and
              the original Pydantic error is not chained.
        """

        source: Mapping[str, str] = os.environ if env is None else env
        required = {
            "STAGE_SPEC_S3_KEY": "stage_spec_s3_key",
            "STAGE_RESULT_S3_KEY": "stage_result_s3_key",
            "S3_ENDPOINT": "s3_endpoint",
            "S3_BUCKET": "s3_bucket",
            "S3_ACCESS_KEY": "s3_access_key",
            "S3_SECRET_KEY": "s3_secret_key",
        }
        missing = [name for name in required if not str(source.get(name, "")).strip()]
        if missing:
            raise ConfigValidationError(
                "missing required environment variables: " + ", ".join(sorted(missing)),
            )

        kwargs: dict[str, Any] = {
            field_name: str(source[env_name]) for env_name, field_name in required.items()
        }
        region = str(source.get("S3_REGION", "")).strip()
        if region:
            kwargs["s3_region"] = region
        hf_home = str(source.get("HF_HOME", "")).strip()
        if hf_home:
            kwargs["hf_home"] = hf_home
        hf_offline = str(source.get("HF_HUB_OFFLINE", "")).strip()
        if hf_offline:
            kwargs["hf_hub_offline"] = _parse_bool(hf_offline, "HF_HUB_OFFLINE")

        try:
            return cls(**kwargs)
        except ValidationError as exc:  # pragma: no cover - defensive
            fields = sorted(
                {str(item.get("loc", ("",))[0]) for item in exc.errors() if item.get("loc")},
            )
            raise ConfigValidationError(
                "invalid container environment configuration: " + ", ".join(fields),
            ) from None

    def plaintext_secrets(self) -> tuple[str, ...]:
        """Return credential plaintexts for caller-side log redaction.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns exactly the ``(access_key, secret_key)`` plaintext pair;
              callers MUST use it only for redaction and never print it.
        """

        return (
            self.s3_access_key.get_secret_value(),
            self.s3_secret_key.get_secret_value(),
        )


# --- Stage spec models --------------------------------------------------------


class VideoInputs(BaseModel):
    """Validated input coordinates for one scene video run.

    Pre-conditions:
        - ``keyframe_s3_key`` is a non-empty object key without traversal.

    Post-conditions:
        - Extra fields are ignored and surrounding whitespace is stripped.
    """

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    keyframe_s3_key: str

    @field_validator("keyframe_s3_key")
    @classmethod
    def _validate_keyframe_s3_key(cls, value: str) -> str:
        """Normalize and validate ``keyframe_s3_key``.

        Pre-conditions:
            - ``value`` is the raw candidate key.

        Post-conditions:
            - Returns the normalized key from :func:`validate_s3_key`.
        """

        return validate_s3_key(value, "keyframe_s3_key")


class VideoOutputs(BaseModel):
    """Validated output coordinates for one scene video run.

    Pre-conditions:
        - ``clip_s3_key`` is a non-empty object key without traversal.

    Post-conditions:
        - Extra fields are ignored and surrounding whitespace is stripped.
    """

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    clip_s3_key: str

    @field_validator("clip_s3_key")
    @classmethod
    def _validate_clip_s3_key(cls, value: str) -> str:
        """Normalize and validate ``clip_s3_key``.

        Pre-conditions:
            - ``value`` is the raw candidate key.

        Post-conditions:
            - Returns the normalized key from :func:`validate_s3_key`.
        """

        return validate_s3_key(value, "clip_s3_key")


class VideoStageSpec(BaseModel):
    """Declarative contract for a single scene video generation attempt.

    Pre-conditions:
        - The payload carries no credential-shaped keys and every numeric knob
          stays inside its documented bounds.

    Post-conditions:
        - All fields are normalized, the tier is canonical, and
          :meth:`resolved_model_id` always yields a non-empty repository id.
    """

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    run_id: str
    stage: Literal["video"] = "video"
    attempt: int = Field(default=1, ge=1)
    scene_number: int = Field(..., ge=1)
    model_tier: VideoModelTier = VideoModelTier.WAN22_A14B
    model_id: str | None = None
    prompt: str
    negative_prompt: str = DEFAULT_NEGATIVE_PROMPT
    width: int = TARGET_WIDTH
    height: int = TARGET_HEIGHT
    num_inference_steps: int = DEFAULT_INFERENCE_STEPS
    num_frames: int = DEFAULT_NUM_FRAMES
    fps: int = DEFAULT_FPS
    guidance_scale: float = DEFAULT_GUIDANCE_SCALE
    seed: int = Field(default=DEFAULT_SEED, ge=0)
    precision: Literal["bf16", "fp8"] = "bf16"
    force_regenerate: bool = False
    lora_weights: str | None = None
    progress_interval_sec: float = DEFAULT_PROGRESS_INTERVAL_SEC
    inputs: VideoInputs
    outputs: VideoOutputs
    brand_tokens: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _reject_credentials(cls, data: Any) -> Any:
        """Reject credential-shaped keys anywhere in the raw payload.

        Pre-conditions:
            - ``data`` is the untrusted decoded payload.

        Post-conditions:
            - Returns ``data`` untouched, or raises
              :class:`ConfigValidationError` naming only the offending path.
        """

        _reject_forbidden_keys(data)
        return data

    @field_validator("run_id", "prompt")
    @classmethod
    def _validate_non_empty(cls, value: str, info: Any) -> str:
        """Require a non-empty identifier or prompt.

        Pre-conditions:
            - ``value`` is the stripped candidate string; ``info.field_name``
              names the field under validation.

        Post-conditions:
            - Returns ``value``; raises :class:`ConfigValidationError` when it
              is blank.
        """

        if not value.strip():
            raise ConfigValidationError(f"{info.field_name} must be non-empty")
        return value

    @field_validator("model_tier", mode="before")
    @classmethod
    def _resolve_tier(cls, value: Any) -> Any:
        """Map tier aliases onto :class:`VideoModelTier` before coercion.

        Pre-conditions:
            - ``value`` is any candidate tier representation.

        Post-conditions:
            - Returns the canonical tier for strings via
              :func:`resolve_model_tier`, otherwise ``value`` unchanged.
        """

        if isinstance(value, str):
            return resolve_model_tier(value)
        return value

    @field_validator("width", "height")
    @classmethod
    def _validate_resolution(cls, value: int, info: Any) -> int:
        """Pin the resolution to the portrait delivery target.

        Pre-conditions:
            - ``value`` is the candidate pixel count.

        Post-conditions:
            - Returns ``value`` when it equals :data:`TARGET_WIDTH` (width) or
              :data:`TARGET_HEIGHT` (height); otherwise raises
              :class:`ConfigValidationError`.
        """

        expected = TARGET_WIDTH if info.field_name == "width" else TARGET_HEIGHT
        if value != expected:
            raise ConfigValidationError(
                f"{info.field_name} must equal {expected}, got {value}",
            )
        return value

    @field_validator("num_inference_steps")
    @classmethod
    def _validate_inference_steps(cls, value: int) -> int:
        """Bound the denoising step count.

        Pre-conditions:
            - ``value`` is the candidate step count.

        Post-conditions:
            - Returns ``value`` when ``MIN_INFERENCE_STEPS <= value <=
              MAX_INFERENCE_STEPS``; otherwise raises
              :class:`ConfigValidationError`.
        """

        if not MIN_INFERENCE_STEPS <= value <= MAX_INFERENCE_STEPS:
            raise ConfigValidationError(
                "num_inference_steps must be in "
                f"[{MIN_INFERENCE_STEPS}, {MAX_INFERENCE_STEPS}], got {value}",
            )
        return value

    @field_validator("num_frames")
    @classmethod
    def _validate_num_frames(cls, value: int) -> int:
        """Enforce the Wan2.2 temporal frame lattice.

        Pre-conditions:
            - ``value`` is the candidate frame count.

        Post-conditions:
            - Returns ``value`` when ``value >= MIN_NUM_FRAMES`` and
              ``(value - 1) % NUM_FRAMES_MODULUS == 0``; otherwise raises
              :class:`ConfigValidationError`.
        """

        if value < MIN_NUM_FRAMES:
            raise ConfigValidationError(
                f"num_frames must be >= {MIN_NUM_FRAMES}, got {value}",
            )
        if (value - 1) % NUM_FRAMES_MODULUS != 0:
            raise ConfigValidationError(
                "num_frames must satisfy (n - 1) % "
                f"{NUM_FRAMES_MODULUS} == 0, got {value}",
            )
        return value

    @field_validator("fps")
    @classmethod
    def _validate_fps(cls, value: int) -> int:
        """Bound the output frame rate.

        Pre-conditions:
            - ``value`` is the candidate frames-per-second.

        Post-conditions:
            - Returns ``value`` when ``MIN_FPS <= value <= MAX_FPS``;
              otherwise raises :class:`ConfigValidationError`.
        """

        if not MIN_FPS <= value <= MAX_FPS:
            raise ConfigValidationError(
                f"fps must be in [{MIN_FPS}, {MAX_FPS}], got {value}",
            )
        return value

    @field_validator("guidance_scale")
    @classmethod
    def _validate_guidance_scale(cls, value: float) -> float:
        """Require a finite positive guidance scale.

        Pre-conditions:
            - ``value`` is the candidate guidance scale.

        Post-conditions:
            - Returns ``value`` when finite and ``> 0.0``; otherwise raises
              :class:`ConfigValidationError`.
        """

        if not math.isfinite(value) or value <= 0.0:
            raise ConfigValidationError("guidance_scale must be finite and > 0.0")
        return value

    @field_validator("lora_weights")
    @classmethod
    def _reject_lora_weights(cls, value: str | None) -> str | None:
        """Prohibit step-distillation LoRAs.

        Pre-conditions:
            - ``value`` is ``None`` or a candidate LoRA reference.

        Post-conditions:
            - Returns ``None`` for ``None``/blank values; raises ``ValueError``
              for any other value so distillation tricks cannot be smuggled in.
        """

        if value is None or not value.strip():
            return None
        raise ValueError("step-distillation lora_weights are prohibited")

    @field_validator("progress_interval_sec")
    @classmethod
    def _validate_progress_interval(cls, value: float) -> float:
        """Bound the progress heartbeat interval.

        Pre-conditions:
            - ``value`` is the candidate interval in seconds.

        Post-conditions:
            - Returns ``value`` when finite and ``0.0 < value <=
              MAX_PROGRESS_INTERVAL_SEC``; otherwise raises
              :class:`ConfigValidationError`.
        """

        if not math.isfinite(value) or not 0.0 < value <= MAX_PROGRESS_INTERVAL_SEC:
            raise ConfigValidationError(
                "progress_interval_sec must be finite and in (0.0, "
                f"{MAX_PROGRESS_INTERVAL_SEC}], got {value}",
            )
        return value

    def resolved_model_id(self) -> str:
        """Return the effective Hugging Face repository id for this run.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns the stripped explicit ``model_id`` when non-empty, else
              :func:`default_model_id_for_tier` for :attr:`model_tier`.
        """

        if self.model_id and self.model_id.strip():
            return self.model_id.strip()
        return default_model_id_for_tier(self.model_tier)


class OutputArtifactMeta(BaseModel):
    """Integrity descriptor for one stored artifact.

    Pre-conditions:
        - ``key`` is the object key, ``sha256`` the hex digest and
          ``size_bytes`` the exact payload length.

    Post-conditions:
        - Fields are stored verbatim for manifest serialization.
    """

    key: str
    sha256: str
    size_bytes: int = Field(ge=0)


class StageResultManifest(BaseModel):
    """Machine-readable result manifest uploaded by the stage.

    Pre-conditions:
        - Durations and memory figures are non-negative and secret-free.

    Post-conditions:
        - Provides the exit code, timings, model identity, checkpoint flag and
          per-artifact metadata consumed by the orchestrator.
    """

    exit_code: int
    duration_seconds: float = Field(ge=0.0)
    peak_memory_gib: float = Field(ge=0.0)
    model_used: str
    checkpoint_hit: bool = False
    outputs: dict[str, OutputArtifactMeta] = Field(default_factory=dict)


# --- Object storage contracts -------------------------------------------------


@runtime_checkable
class ObjectStore(Protocol):
    """Minimal object-storage contract: real S3 in production, fakes in tests.

    Pre-conditions:
        - Implementations accept only validated keys and never expose
          credentials.

    Post-conditions:
        - Missing objects report ``None`` from :meth:`head_object` and raise
          typed stage errors from the byte accessors.
    """

    def head_object(self, key: str) -> OutputArtifactMeta | None:
        """Return metadata for ``key`` or ``None`` when it is absent.

        Pre-conditions:
            - ``key`` is a validated object key.

        Post-conditions:
            - Returns metadata for an existing object and ``None`` for a
              missing one; other failures raise a typed stage error.
        """
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the full object bytes for ``key``.

        Pre-conditions:
            - ``key`` is a validated object key and the caller holds read
              access.

        Post-conditions:
            - Returns complete bytes; missing objects raise
              :class:`VideoDataError` and transport failures
              :class:`VideoUnavailableError`.
        """
        ...

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Store ``data`` at ``key`` and return its integrity metadata.

        Pre-conditions:
            - ``key`` is validated, ``data`` is the complete payload and
              ``metadata`` is secret-free.

        Post-conditions:
            - The object is durably readable with a ``sha256`` user metadata
              entry and the returned meta matches the written payload.
        """
        ...


class Boto3ObjectStore:
    """ObjectStore implementation backed by a path-style s3v4 boto3 client.

    Pre-conditions:
        - ``env_cfg`` is a validated :class:`ContainerEnvConfig`, or ``client``
          is injected for tests.

    Post-conditions:
        - Satisfies :class:`ObjectStore`, maps boto3 failures onto typed stage
          errors, and keeps credential plaintexts out of every message.
    """

    def __init__(self, env_cfg: ContainerEnvConfig, client: Any = None) -> None:
        """Build or accept an S3 client bound to the container environment.

        Pre-conditions:
            - ``env_cfg`` is validated; ``client`` may be a fake for tests.

        Post-conditions:
            - Stores the bucket, the client and the credential plaintexts used
              solely for message redaction.
        """

        self._env_cfg: ContainerEnvConfig = env_cfg
        self._bucket: str = env_cfg.s3_bucket
        self._secrets: tuple[str, ...] = env_cfg.plaintext_secrets()
        self._client: Any = client if client is not None else self._build_client(env_cfg)

    @staticmethod
    def _build_client(env_cfg: ContainerEnvConfig) -> Any:
        """Create a path-style s3v4 boto3 S3 client.

        Pre-conditions:
            - ``env_cfg`` carries a reachable endpoint and non-empty
              credentials.

        Post-conditions:
            - Returns a boto3 client configured for path addressing and
              signature version ``s3v4``; credentials are never logged.
        """

        return boto3.client(
            "s3",
            endpoint_url=env_cfg.s3_endpoint,
            aws_access_key_id=env_cfg.s3_access_key.get_secret_value(),
            aws_secret_access_key=env_cfg.s3_secret_key.get_secret_value(),
            region_name=env_cfg.s3_region,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    @staticmethod
    def _error_code(exc: ClientError) -> str:
        """Extract the lowercase error code from a ``ClientError``.

        Pre-conditions:
            - ``exc`` is a ``botocore`` ``ClientError``.

        Post-conditions:
            - Returns the lowercased ``Error.Code`` or ``""`` when absent.
        """

        response: Mapping[str, Any] = getattr(exc, "response", None) or {}
        error: Mapping[str, Any] = response.get("Error") or {}
        return str(error.get("Code", "")).lower()

    def head_object(self, key: str) -> OutputArtifactMeta | None:
        """Head ``key`` and translate S3 responses into artifact metadata.

        Pre-conditions:
            - ``key`` is a validated object key.

        Post-conditions:
            - Returns :class:`OutputArtifactMeta` built from the ``sha256``
              metadata and ``ContentLength``; ``None`` for missing-object codes;
              other failures raise :class:`VideoUnavailableError`.
        """

        try:
            resp: Mapping[str, Any] = self._client.head_object(Bucket=self._bucket, Key=key)
        except ClientError as exc:
            code = self._error_code(exc)
            if code in _MISSING_ERROR_CODES:
                return None
            raise VideoUnavailableError(
                f"object store head failed for {key!r}: {_redact(str(exc), self._secrets)}",
            ) from None
        except BotoCoreError as exc:
            raise VideoUnavailableError(
                f"object store transport failed for {key!r}: "
                f"{_redact(str(exc), self._secrets)}",
            ) from None
        metadata: Mapping[str, Any] = resp.get("Metadata", {}) or {}
        return OutputArtifactMeta(
            key=key,
            sha256=str(metadata.get("sha256", "")),
            size_bytes=int(resp.get("ContentLength", 0)),
        )

    def get_bytes(self, key: str) -> bytes:
        """Download and return the full bytes stored at ``key``.

        Pre-conditions:
            - ``key`` is a validated object key.

        Post-conditions:
            - Returns complete object bytes; missing objects raise
              :class:`VideoDataError` and transport failures
              :class:`VideoUnavailableError`, both redacted.
        """

        try:
            resp: Mapping[str, Any] = self._client.get_object(Bucket=self._bucket, Key=key)
            body: Any = resp["Body"]
            data: bytes = body.read()
        except ClientError as exc:
            code = self._error_code(exc)
            detail = _redact(str(exc), self._secrets)
            if code in _MISSING_ERROR_CODES:
                raise VideoDataError(
                    f"object not found in bucket {self._bucket!r}: {key!r}: {detail}",
                ) from None
            raise VideoUnavailableError(
                f"object store read failed for {key!r}: {detail}",
            ) from None
        except BotoCoreError as exc:
            raise VideoUnavailableError(
                f"object store transport failed for {key!r}: "
                f"{_redact(str(exc), self._secrets)}",
            ) from None
        return data

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Upload ``data`` to ``key`` with a ``sha256`` metadata entry.

        Pre-conditions:
            - ``key`` is validated, ``data`` is the complete payload and
              ``metadata`` values are secret-free strings.

        Post-conditions:
            - Returns :class:`OutputArtifactMeta` carrying the computed digest
              and ``len(data)``; failures raise :class:`VideoUnavailableError`.
        """

        digest: str = _sha256_hex(data)
        object_metadata: dict[str, str] = {str(k): str(v) for k, v in (metadata or {}).items()}
        object_metadata["sha256"] = digest
        try:
            self._client.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
                Metadata=object_metadata,
            )
        except ClientError as exc:
            raise VideoUnavailableError(
                f"object store write failed for {key!r}: {_redact(str(exc), self._secrets)}",
            ) from None
        except BotoCoreError as exc:
            raise VideoUnavailableError(
                f"object store transport failed for {key!r}: "
                f"{_redact(str(exc), self._secrets)}",
            ) from None
        return OutputArtifactMeta(key=key, sha256=digest, size_bytes=len(data))


def prepare_keyframe_image(
    png_bytes: bytes,
    target_width: int = TARGET_WIDTH,
    target_height: int = TARGET_HEIGHT,
) -> Image.Image:
    """Decode PNG bytes and return a cover-resized, center-cropped RGB keyframe.

    Pre-conditions: ``png_bytes`` holds non-empty encoded image data and both
    target dimensions are strictly positive.
    Post-conditions: returns an ``RGB`` :class:`PIL.Image.Image` of exactly
    ``(target_width, target_height)``; invalid input raises :class:`VideoDataError`.
    """

    if not png_bytes:
        raise VideoDataError("keyframe png bytes are empty")
    if target_width <= 0 or target_height <= 0:
        raise VideoDataError(
            f"keyframe target dimensions must be positive, got {target_width}x{target_height}",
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
    """Pipe raw RGB24 frames through ffmpeg and return the encoded mp4 bytes.

    Pre-conditions: ``frames`` is non-empty, ``fps`` is positive, and every frame
    is a ``uint8`` array of shape ``(TARGET_HEIGHT, TARGET_WIDTH, 3)``.
    Post-conditions: returns the non-empty mp4 payload written to ``output_path``;
    contract or ffmpeg failures raise :class:`VideoDataError` or
    :class:`VideoUnavailableError`.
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
                f"frame {index} must be a uint8 ndarray of shape {expected_shape}",
            )
        raw_chunks.append(np.ascontiguousarray(frame, dtype=np.uint8).tobytes())

    output_path.parent.mkdir(parents=True, exist_ok=True)
    cmd: list[str] = [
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
            f"(returncode={proc.returncode}): {stderr}",
        )

    return output_path.read_bytes()


def _align_up_to_multiple(value: int, multiple: int) -> int:
    """Round a positive integer pixel dimension up to the nearest ``multiple``.

    Pre-conditions: ``value >= 1`` and ``multiple >= 1``.
    Post-conditions: returns the smallest integer ``>= value`` divisible by
    ``multiple``; invalid arguments raise :class:`VideoDataError`.
    """

    if value < 1 or multiple < 1:
        raise VideoDataError(
            f"alignment inputs must be >= 1, got value={value}, multiple={multiple}",
        )
    return ((value + multiple - 1) // multiple) * multiple


def _resolve_spatial_multiple(pipeline: Any) -> int:
    """Resolve the required spatial pixel modulus for ``pipeline``.

    Pre-conditions: ``pipeline`` is an initialized diffusers pipeline instance.
    Post-conditions: returns ``vae_scale_factor_spatial * spatial_patch`` when
    positive integer configuration values are available, defaulting to ``16``
    when absent (resolving to ``32`` for Wan2.2-TI2V-5B with spatial scale 16
    and ``patch_size=[1, 2, 2]``).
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
            x
            for x in spatial_axes
            if isinstance(x, int) and not isinstance(x, bool) and x >= 1
        ]
        if valid:
            patch_spatial = math.lcm(*valid)
    return vae_factor * patch_spatial


@runtime_checkable
class VideoBackend(Protocol):
    """Protocol describing a pluggable video generation backend.

    Pre-conditions: implementations expose a stable ``model_id``, an ``animate``
    entry point taking a decoded keyframe plus a :class:`VideoStageSpec`, and a
    ``peak_memory_gib`` reading.
    Post-conditions: ``animate`` returns one ``uint8`` RGB frame per generated
    video frame, sized to the stage's height and width.
    """

    @property
    def model_id(self) -> str:
        """Return the identifier of the model backing this backend."""

        ...

    def animate(
        self,
        keyframe: Image.Image,
        spec: VideoStageSpec,
        reporter: ProgressReporter,
    ) -> list[npt.NDArray[np.uint8]]:
        """Animate ``keyframe`` for ``spec``, reporting progress via ``reporter``."""

        ...

    def peak_memory_gib(self) -> float:
        """Return the peak host/device memory usage observed in GiB."""

        ...


class Wan22DiffusersBackend:
    """Wan2.2 image-to-video backend driven by the diffusers pipeline."""

    def __init__(self, model_id: str, env_cfg: ContainerEnvConfig) -> None:
        """Store the model identifier and container environment configuration.

        Pre-conditions: ``model_id`` is a non-empty HF repo id and ``env_cfg``
        carries the cache/offline settings for the container.
        Post-conditions: the backend is uninitialised (heavy imports deferred) and
        :meth:`peak_memory_gib` reports ``0.0`` until :meth:`animate` runs.
        """

        self._model_id: str = model_id
        self._env_cfg: ContainerEnvConfig = env_cfg
        self._peak_mem_gib: float = 0.0

    @property
    def model_id(self) -> str:
        """Return the Wan2.2 model identifier used by this backend."""

        return self._model_id

    def peak_memory_gib(self) -> float:
        """Return the peak host/device memory usage observed in GiB."""

        return self._peak_mem_gib

    def animate(
        self,
        keyframe: Image.Image,
        spec: VideoStageSpec,
        reporter: ProgressReporter,
    ) -> list[npt.NDArray[np.uint8]]:
        """Generate frames from ``keyframe`` with the Wan2.2 image-to-video model.

        Pre-conditions: ``keyframe`` is a decoded RGB image, ``spec`` is validated,
        and ``reporter`` accepts diffusers step callbacks.
        Post-conditions: returns ``spec.num_frames`` ``uint8`` RGB arrays of shape
        ``(spec.height, spec.width, 3)`` and refreshes :meth:`peak_memory_gib`;
        OOM raises :class:`VideoOOMError`, other failures raise
        :class:`VideoUnavailableError`.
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
                else ImageOps.fit(keyframe, (infer_w, infer_h), method=Image.Resampling.LANCZOS)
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
                callback_on_step_end=reporter.make_diffusers_callback(spec.num_inference_steps),
                output_type="np",
            )

            raw_frames = result.frames[0]
            frames: list[npt.NDArray[np.uint8]] = []
            expected_hwc = (spec.height, spec.width, 3)
            infer_hwc = (infer_h, infer_w, 3)
            for raw in raw_frames:
                arr = np.asarray(raw)
                if arr.dtype != np.uint8:
                    arr = np.clip(arr.astype(np.float32) * 255.0, 0.0, 255.0)
                arr = np.ascontiguousarray(arr, dtype=np.uint8)
                if arr.ndim != 3 or tuple(arr.shape) not in {expected_hwc, infer_hwc}:
                    raise VideoDataError(
                        f"unexpected generated frame shape {arr.shape!r} "
                        f"for scene {spec.scene_number}",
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
                observed = max(observed, float(torch.cuda.max_memory_allocated()) / _BYTES_PER_GIB)
            self._peak_mem_gib = max(self._peak_mem_gib, float(observed))
            return frames
        except VideoDataError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                if torch.cuda.is_available():
                    torch.cuda.empty_cache()
                raise VideoOOMError(f"CUDA/host OOM during {self._model_id}: {exc}") from exc
            raise VideoUnavailableError(
                f"Wan2.2 inference failed for {self._model_id}: {exc}",
            ) from exc


def default_backend_factory(spec: VideoStageSpec, env_cfg: ContainerEnvConfig) -> VideoBackend:
    """Build the default Wan2.2 backend for ``spec`` inside ``env_cfg``.

    Pre-conditions: ``spec`` is a validated stage carrying a resolvable model id
    and ``env_cfg`` is a parsed container environment configuration.
    Post-conditions: returns a :class:`VideoBackend` bound to
    ``spec.resolved_model_id()`` with heavy imports still deferred.
    """

    return Wan22DiffusersBackend(spec.resolved_model_id(), env_cfg)


# --- Pipeline orchestrator ----------------------------------------------------


class VideoAnimatorPipeline:
    """Orchestrate one scene video run from S3 inputs to S3 outputs.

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
