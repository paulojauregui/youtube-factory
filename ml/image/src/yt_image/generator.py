"""Image stage contract: configuration, spec models and typed errors.

Part 1 of the headless keyframe/thumbnail stage. Model loading and rendering
live in the pipeline modules; this module is import-safe (no torch/diffusers).

Pre-conditions: importable with only pydantic, boto3, Pillow and numpy present;
    the container environment and object store are validated by callers rather
    than at import time.
Post-conditions: importing exposes the typed stage contract (configuration,
    spec models, typed errors with exit codes, runner and CLI entry point) and
    mutates no global state.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import sys
import time
from collections import deque
from collections.abc import Callable, Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal, Protocol, TextIO, cast
from urllib.parse import urlsplit

import boto3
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

from yt_image.thumbnail import (
    CANVAS_HEIGHT,
    CANVAS_WIDTH,
    ThumbnailBrandStyle,
    render_thumbnail_bytes,
)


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


EXIT_OK: int = 0
EXIT_DATA_ERROR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75

DEFAULT_MODEL_FLUX2_KLEIN: str = "black-forest-labs/FLUX.2-klein-4B"
DEFAULT_MODEL_FLUX1_SCHNELL: str = "black-forest-labs/FLUX.1-schnell"
DEFAULT_NUM_INFERENCE_STEPS: int = 28
DEFAULT_GUIDANCE_SCALE: float = 3.5

FORBIDDEN_SPEC_KEYS: frozenset[str] = frozenset(
    {"s3_access_key", "s3_secret_key", "access_key", "secret_key"}
)

_OOM_MESSAGE_MARKERS: tuple[str, ...] = ("out of memory", "cudnn_status_alloc_failed")
_FLUX_ASPECT_SUFFIX: str = "9:16 vertical composition, unobstructed center frame"
_TRUE_LITERALS: frozenset[str] = frozenset({"1", "true", "yes", "y", "on"})
_FALSE_LITERALS: frozenset[str] = frozenset({"0", "false", "no", "n", "off"})


class ConfigValidationError(ValueError):
    """Invalid stage configuration or spec payload.

    Pre-conditions: raised by validators only.
    Post-conditions: message contains field/variable names, never secret values.
    """


class ImageStageError(Exception):
    """Base failure for the image stage carrying a process exit code.

    Pre-conditions: `message` is safe to log (no credentials).
    Post-conditions: `exit_code` is set, `message` retained verbatim.
    """

    exit_code: int = EXIT_UNAVAILABLE

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class ImageDataError(ImageStageError):
    """Unusable input payload or artifact contract violation.

    Pre-conditions: raised on bad spec/script/prompt data.
    Post-conditions: `exit_code` == EXIT_DATA_ERROR.
    """

    exit_code: int = EXIT_DATA_ERROR


class ImageTransientError(ImageStageError):
    """Retryable infrastructure fault (network, S3, unavailable backend).

    Pre-conditions: raised on transient I/O or service errors.
    Post-conditions: `exit_code` == EXIT_UNAVAILABLE.
    """

    exit_code: int = EXIT_UNAVAILABLE


class ImageOutOfMemoryError(ImageStageError):
    """GPU/CPU memory exhaustion during model load or denoising.

    Pre-conditions: raised only for genuine allocation failures.
    Post-conditions: `exit_code` == EXIT_OOM.
    """

    exit_code: int = EXIT_OOM


def _is_oom_exception(exc: BaseException) -> bool:
    """Classify a single exception as an out-of-memory failure.

    Pre-conditions: none.
    Post-conditions: returns True for OOM typed errors, MemoryError, and
        RuntimeError messages that mention CUDA allocation failure.
    """
    if isinstance(exc, ImageOutOfMemoryError | MemoryError):
        return True
    if type(exc).__name__ == "OutOfMemoryError":
        return True
    if isinstance(exc, RuntimeError):
        text = str(exc).lower()
        return any(marker in text for marker in _OOM_MESSAGE_MARKERS)
    return False


def is_oom_error(exc: BaseException) -> bool:
    """Detect OOM anywhere in an exception chain.

    Pre-conditions: `exc` is a raised exception; chains may be cyclic.
    Post-conditions: returns True if any cause/context node is OOM-like; the
        exception graph is never mutated.
    """
    pending: deque[BaseException] = deque([exc])
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if _is_oom_exception(current):
            return True
        for linked in (current.__cause__, current.__context__):
            if linked is not None and id(linked) not in seen:
                pending.append(linked)
    return False


def validate_s3_key(value: str, field_name: str = "s3_key") -> str:
    """Normalise and harden a relative S3 object key.

    Pre-conditions: `field_name` is a printable identifier.
    Post-conditions: returns the stripped key; raises ConfigValidationError for
        empty keys, absolute/empty segments, `..` traversal, backslashes and
        control characters.
    """
    stripped = value.strip()
    if not stripped:
        raise ConfigValidationError(f"{field_name} must be a non-empty S3 key")
    if stripped.startswith("/"):
        raise ConfigValidationError(f"{field_name} must not start with '/'")
    if stripped.endswith("/"):
        raise ConfigValidationError(f"{field_name} must not end with '/'")
    if "\\" in stripped:
        raise ConfigValidationError(f"{field_name} must not contain backslashes")
    if any(ord(char) < 32 or ord(char) == 127 for char in stripped):
        raise ConfigValidationError(f"{field_name} must not contain control characters")
    if any(segment == ".." for segment in stripped.split("/")):
        raise ConfigValidationError(f"{field_name} must not contain '..' segments")
    return stripped


def _assert_no_forbidden_keys(obj: object, path: str = "spec") -> None:
    """Reject spec payloads that smuggle credential-bearing keys.

    Pre-conditions: `obj` is a JSON-like value; `path` is its dotted location.
    Post-conditions: returns None, or raises ConfigValidationError naming only
        the path and offending key (never the value).
    """
    if isinstance(obj, Mapping):
        for key, value in obj.items():
            key_text = key if isinstance(key, str) else str(key)
            if key_text.lower() in FORBIDDEN_SPEC_KEYS:
                raise ConfigValidationError(f"forbidden key '{key_text}' at {path}")
            _assert_no_forbidden_keys(value, f"{path}.{key_text}")
    elif isinstance(obj, list | tuple):
        for index, item in enumerate(obj):
            _assert_no_forbidden_keys(item, f"{path}[{index}]")


class ImageBackendKind(StrEnum):
    """Supported FLUX backend families.

    Pre-conditions: used only as a closed enumeration of model tiers; arbitrary
        strings are normalized to a member by the spec validator, never here.
    Post-conditions: each member's value is the canonical lowercase tier id
        accepted by _MODEL_TIER_ALIASES and stable across releases.
    """

    FLUX2_KLEIN = "flux2_klein"
    FLUX1_SCHNELL = "flux1_schnell"


_MODEL_TIER_ALIASES: dict[str, ImageBackendKind] = {
    "flux2": ImageBackendKind.FLUX2_KLEIN,
    "flux.2": ImageBackendKind.FLUX2_KLEIN,
    "flux2_klein": ImageBackendKind.FLUX2_KLEIN,
    "flux2-klein": ImageBackendKind.FLUX2_KLEIN,
    "flux2-klein-4b": ImageBackendKind.FLUX2_KLEIN,
    "flux.2-klein-4b": ImageBackendKind.FLUX2_KLEIN,
    "black-forest-labs/flux.2-klein-4b": ImageBackendKind.FLUX2_KLEIN,
    "flux1": ImageBackendKind.FLUX1_SCHNELL,
    "flux1_schnell": ImageBackendKind.FLUX1_SCHNELL,
    "flux1-schnell": ImageBackendKind.FLUX1_SCHNELL,
    "flux.1-schnell": ImageBackendKind.FLUX1_SCHNELL,
    "black-forest-labs/flux.1-schnell": ImageBackendKind.FLUX1_SCHNELL,
}


class _StrictModel(BaseModel):
    """Shared hardened Pydantic base for stage payloads.

    Pre-conditions: subclasses declare only expected fields.
    Post-conditions: unknown keys rejected, instances frozen, whitespace
        stripped, inputs withheld from validation errors.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        str_strip_whitespace=True,
        hide_input_in_errors=True,
        validate_default=True,
    )


class ContainerEnvConfig(_StrictModel):
    """Container runtime configuration sourced from environment variables.

    Pre-conditions: populated via `from_env` in the container entrypoint.
    Post-conditions: keys/credentials present and validated; secrets held in
        SecretStr so reprs redact them.
    """

    stage_spec_s3_key: str
    stage_result_s3_key: str
    s3_endpoint: str
    s3_bucket: str
    s3_access_key: SecretStr
    s3_secret_key: SecretStr
    s3_region: str = "us-east-1"
    hf_home: str = "/models"
    hf_hub_offline: bool = True

    @field_validator("stage_spec_s3_key", "stage_result_s3_key")
    @classmethod
    def _validate_key(cls, value: str, info: Any) -> str:
        return validate_s3_key(value, field_name=info.field_name)

    @field_validator("s3_endpoint")
    @classmethod
    def _validate_endpoint(cls, value: str) -> str:
        endpoint = value.strip().rstrip("/")
        parts = urlsplit(endpoint)
        if parts.scheme not in {"http", "https"} or not parts.netloc:
            raise ConfigValidationError("s3_endpoint must be an absolute http(s) URL")
        return endpoint

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig:
        """Build the configuration from an environment mapping.

        Pre-conditions: `env` is None (use `os.environ`) or a string mapping.
        Post-conditions: returns a validated config, or raises
            ConfigValidationError listing offending names only.
        """
        source = os.environ if env is None else env
        required = {
            "stage_spec_s3_key": "STAGE_SPEC_S3_KEY",
            "stage_result_s3_key": "STAGE_RESULT_S3_KEY",
            "s3_endpoint": "S3_ENDPOINT",
            "s3_bucket": "S3_BUCKET",
            "s3_access_key": "S3_ACCESS_KEY",
            "s3_secret_key": "S3_SECRET_KEY",
        }
        values: dict[str, str] = {}
        missing: list[str] = []
        for field_name, var_name in required.items():
            raw = source.get(var_name)
            if raw is None or not raw.strip():
                missing.append(var_name)
                continue
            values[field_name] = raw
        if missing:
            names = ", ".join(sorted(missing))
            raise ConfigValidationError(f"missing required environment variables: {names}")

        optional = {
            "s3_region": ("S3_REGION", "us-east-1"),
            "hf_home": ("HF_HOME", "/models"),
            "hf_hub_offline": ("HF_HUB_OFFLINE", "1"),
        }
        for field_name, (var_name, fallback) in optional.items():
            raw = source.get(var_name)
            values[field_name] = fallback if raw is None or not raw.strip() else raw

        offline = values["hf_hub_offline"].strip().lower()
        if offline in _TRUE_LITERALS:
            hub_offline = True
        elif offline in _FALSE_LITERALS:
            hub_offline = False
        else:
            raise ConfigValidationError("HF_HUB_OFFLINE must be a boolean literal")

        try:
            return cls(
                stage_spec_s3_key=values["stage_spec_s3_key"],
                stage_result_s3_key=values["stage_result_s3_key"],
                s3_endpoint=values["s3_endpoint"],
                s3_bucket=values["s3_bucket"],
                s3_access_key=SecretStr(values["s3_access_key"]),
                s3_secret_key=SecretStr(values["s3_secret_key"]),
                s3_region=values["s3_region"],
                hf_home=values["hf_home"],
                hf_hub_offline=hub_offline,
            )
        except ValidationError as exc:
            fields = sorted({str(part) for error in exc.errors() for part in error["loc"]})
            detail = ", ".join(fields)
            raise ConfigValidationError(f"invalid container configuration for: {detail}") from None


class ImageStageInputs(_StrictModel):
    """Remote locations of the stage's upstream artifacts.

    Pre-conditions: script key refers to a published Short script payload.
    Post-conditions: `script_s3_key` is a normalised relative key.
    """

    script_s3_key: str

    @field_validator("script_s3_key")
    @classmethod
    def _validate_key(cls, value: str) -> str:
        return validate_s3_key(value, field_name="script_s3_key")


class ImageStageOutputs(_StrictModel):
    """Remote locations the stage is allowed to write.

    Pre-conditions: keys are relative and collision-free for the run.
    Post-conditions: `resolve_keyframe_key` maps scene numbers to PNG keys.
    """

    thumbnail_s3_key: str
    keyframes_prefix_s3_key: str | None = None
    keyframe_s3_keys: dict[int, str] = Field(default_factory=dict)
    keyframe_version: int = Field(default=1, ge=1)

    @field_validator("thumbnail_s3_key", "keyframes_prefix_s3_key")
    @classmethod
    def _validate_key(cls, value: str | None, info: Any) -> str | None:
        if value is None:
            return None
        return validate_s3_key(value, field_name=info.field_name)

    @field_validator("keyframe_s3_keys")
    @classmethod
    def _validate_keyframe_map(cls, value: dict[int, str]) -> dict[int, str]:
        resolved: dict[int, str] = {}
        for scene_number, key in value.items():
            field = f"keyframe_s3_keys[{scene_number}]"
            resolved[int(scene_number)] = validate_s3_key(key, field_name=field)
        return resolved

    def resolve_keyframe_key(self, scene_number: int) -> str:
        """Resolve the object key for one scene's keyframe.

        Pre-conditions: `scene_number` is a positive scene number.
        Post-conditions: returns the explicit map entry when present, otherwise
            the versioned prefix key; raises ImageDataError when unresolvable.
        """
        explicit = self.keyframe_s3_keys.get(scene_number)
        if explicit is not None:
            return explicit
        if self.keyframes_prefix_s3_key is not None:
            stem = f"scene_{scene_number:02d}_v{self.keyframe_version}.png"
            return f"{self.keyframes_prefix_s3_key}/{stem}"
        raise ImageDataError(f"no keyframe output key resolved for scene {scene_number}")


class ImageStageSpec(_StrictModel):
    """Runnable specification for a single image stage attempt.

    Pre-conditions: produced by the orchestrator and free of credentials.
    Post-conditions: geometry, steps and seed are validated; backend and brand
        style are resolvable.
    """

    run_id: str
    stage: Literal["image"] = "image"
    attempt: int = Field(default=1, ge=1)
    inputs: ImageStageInputs
    outputs: ImageStageOutputs
    model_tier: ImageBackendKind = ImageBackendKind.FLUX2_KLEIN
    model_id: str | None = None
    width: int = Field(default=CANVAS_WIDTH, ge=CANVAS_WIDTH, le=CANVAS_WIDTH)
    height: int = Field(default=CANVAS_HEIGHT, ge=CANVAS_HEIGHT, le=CANVAS_HEIGHT)
    num_inference_steps: int = Field(default=DEFAULT_NUM_INFERENCE_STEPS, ge=1, le=100)
    guidance_scale: float = Field(default=DEFAULT_GUIDANCE_SCALE, ge=0.0, le=20.0)
    seed: int = Field(default=42, ge=0)
    scene_numbers: list[int] | None = None
    thumbnail_scene_number: int | None = None
    render_thumbnail: bool = True
    brand_tokens: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _reject_credentials(cls, data: Any) -> Any:
        _assert_no_forbidden_keys(data)
        return data

    @field_validator("model_tier", mode="before")
    @classmethod
    def _normalize_model_tier(cls, value: object) -> object:
        if isinstance(value, str):
            alias = _MODEL_TIER_ALIASES.get(value.strip().lower())
            if alias is not None:
                return alias
        return value

    @property
    def resolved_model_id(self) -> str:
        """Return the explicit model id or the tier default.

        Pre-conditions: `model_tier` is a known backend.
        Post-conditions: returns a non-empty Hugging Face model identifier.
        """
        if self.model_id is not None and self.model_id.strip():
            return self.model_id.strip()
        if self.model_tier is ImageBackendKind.FLUX2_KLEIN:
            return DEFAULT_MODEL_FLUX2_KLEIN
        return DEFAULT_MODEL_FLUX1_SCHNELL

    def resolved_brand_style(self) -> ThumbnailBrandStyle:
        """Parse `brand_tokens` into the thumbnail brand style.

        Pre-conditions: `brand_tokens` is a JSON-like mapping.
        Post-conditions: returns a ThumbnailBrandStyle, or raises
            ImageDataError when the tokens are structurally invalid.
        """
        tokens = dict(self.brand_tokens)
        try:
            validator = getattr(ThumbnailBrandStyle, "model_validate", None)
            if callable(validator):
                return cast(ThumbnailBrandStyle, validator(tokens))
            return ThumbnailBrandStyle(**tokens)
        except (ValidationError, ValueError, TypeError) as exc:
            raise ImageDataError("brand_tokens are not valid thumbnail brand style tokens") from exc


class ScriptScene(_StrictModel):
    """One scene of the upstream short script.

    Pre-conditions: unknown upstream fields are tolerated and dropped.
    Post-conditions: scene number and visual prompt are usable.
    """

    model_config = ConfigDict(
        extra="ignore",
        frozen=True,
        str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    scene_number: int = Field(..., ge=1)
    visual_prompt: str = Field(..., min_length=1)
    narration: str = ""
    duration_sec: int = Field(default=0, ge=0)


class ShortScriptPayload(_StrictModel):
    """Upstream script document consumed by the image stage.

    Pre-conditions: `scenes` is non-empty.
    Post-conditions: scene numbers are unique; prompts are available.
    """

    model_config = ConfigDict(
        extra="ignore",
        frozen=True,
        str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    title: str = ""
    hook: str = ""
    thumbnail_prompt: str = ""
    scenes: list[ScriptScene] = Field(..., min_length=1)

    @model_validator(mode="after")
    def _reject_duplicate_scenes(self) -> ShortScriptPayload:
        seen: set[int] = set()
        for scene in self.scenes:
            if scene.scene_number in seen:
                raise ValueError(f"duplicate scene_number {scene.scene_number} in script payload")
            seen.add(scene.scene_number)
        return self


class OutputArtifactMeta(_StrictModel):
    """Integrity record for one uploaded image artifact.

    Pre-conditions: the object is durably stored before this record is emitted.
    Post-conditions: `key` is relative, `sha256` is the hex digest and
        `size_bytes` matches the stored payload.
    """

    key: str
    sha256: str
    size_bytes: int = Field(..., ge=0)

    @field_validator("key")
    @classmethod
    def _validate_key(cls, value: str) -> str:
        return validate_s3_key(value, field_name="key")


class StageResultPayload(_StrictModel):
    """Result document uploaded LAST to stage_result_s3_key for the orchestrator.

    Pre-conditions: every artifact in `outputs` was uploaded before this record.
    Post-conditions: `exit_code` matches the typed error class on failure and no
        secret values appear in any field.
    """

    exit_code: int
    duration_seconds: float = Field(..., ge=0.0)
    peak_memory_gib: float = Field(..., ge=0.0)
    model_used: str
    outputs: dict[str, OutputArtifactMeta] = Field(default_factory=dict)


class ProgressEvent(_StrictModel):
    """Single-line heartbeat emitted to stdout after each completed step.

    Pre-conditions: step/total_steps reflect completed work, memory is GiB.
    Post-conditions: serialisable line-safe payload; the thumbnail step reports
        scene=0 so scene numbers stay 1-based for real scenes.
    """

    type: Literal["progress"] = "progress"
    stage: Literal["image"] = "image"
    scene: int = Field(..., ge=0)
    step: int = Field(..., ge=0)
    total_steps: int = Field(..., ge=1)
    mem_gib: float = Field(default=0.0, ge=0.0)
    elapsed_sec: float = Field(default=0.0, ge=0.0)


def compose_flux_prompt(base_prompt: str, flux_style_anchor: str) -> str:
    """Compose a FLUX prompt with style anchor and vertical framing hint.

    Pre-conditions: `base_prompt` is non-empty after stripping.
    Post-conditions: returns base + (anchor if new) + vertical composition
        suffix; raises ImageDataError for an empty base prompt.
    """
    stripped = base_prompt.strip()
    if not stripped:
        raise ImageDataError("base_prompt must be a non-empty string")
    parts = [stripped]
    anchor = flux_style_anchor.strip()
    if anchor and anchor.lower() not in stripped.lower():
        parts.append(anchor)
    parts.append(_FLUX_ASPECT_SUFFIX)
    return ", ".join(parts)


_GIB: int = 1024**3
PNG_CONTENT_TYPE: str = "image/png"
JSON_CONTENT_TYPE: str = "application/json"
STATM_PATH: str = "/proc/self/statm"
_MISSING_OBJECT_CODES: frozenset[str] = frozenset({"NoSuchKey", "404", "NotFound", "NoSuchBucket"})
_DEFAULT_HEADLINE: str = "WATCH NOW"


class ObjectStore(Protocol):
    """Minimal object-storage contract used by the stage runner.

    Pre-conditions: implementations never log credentials.
    Post-conditions: reads raise ImageDataError for missing/unusable objects and
        ImageTransientError for retryable transport faults.
    """

    def get_bytes(self, key: str) -> bytes:
        """Fetch an object's full payload.

        Pre-conditions: ``key`` is a non-empty, store-relative object key.
        Post-conditions: returns the complete unmodified bytes; raises
            ImageDataError for missing/unusable objects and ImageTransientError
            for retryable transport faults.
        """
        ...

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Store an object and describe the accepted artifact.

        Pre-conditions: ``key`` is non-empty, ``data`` is the final payload,
            ``content_type`` is a valid MIME type, ``metadata`` holds only
            credential-free string values.
        Post-conditions: the object is durably readable via ``get_bytes`` and the
            returned meta reports the stored key, size, checksum and content type;
            transient faults raise ImageTransientError.
        """
        ...


class ImageBackend(Protocol):
    """Text-to-image backend contract (FLUX family in production).

    Pre-conditions: implementations load models lazily and never mutate inputs.
    Post-conditions: `generate_image` returns an RGB PIL image; memory probes
        report GiB values that are safe to serialise.
    """

    @property
    def model_id(self) -> str:
        """Stable identifier of the served model.

        Pre-conditions: none; safe to call before the model is loaded.
        Post-conditions: returns a non-empty, credential-free identifier that is
            stable for the lifetime of the instance.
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
        """Render one image from a text prompt.

        Pre-conditions: ``prompt`` is non-empty, ``width``/``height`` are positive
            multiples supported by the backend, ``num_inference_steps > 0``, and
            ``guidance_scale`` is within the model's sane range.
        Post-conditions: returns a non-empty RGB PIL image of the requested size,
            is deterministic for a fixed ``seed``, and leaves no prompt or
            credential material in error messages.
        """
        ...

    def peak_memory_gib(self) -> float:
        """Report the high-water mark of device/host memory usage.

        Pre-conditions: none; callable before or after any generation.
        Post-conditions: returns a non-negative GiB value safe to serialise.
        """
        ...

    def current_memory_gib(self) -> float:
        """Report the memory currently held by the loaded model.

        Pre-conditions: none; returns ``0.0`` when the model is unloaded.
        Post-conditions: returns a non-negative GiB value never exceeding
            ``peak_memory_gib``.
        """
        ...


class Boto3ObjectStore:
    """Path-style S3 object store for MinIO/S3-compatible endpoints.

    Pre-conditions: `env_cfg` carries validated endpoint, bucket and credentials.
    Post-conditions: keys are validated on both paths, uploads record a sha256
        object metadata entry, and no credential material reaches error messages.
    """

    def __init__(self, env_cfg: ContainerEnvConfig, s3_client: Any = None) -> None:
        self._env_cfg = env_cfg
        self._client: Any = s3_client if s3_client is not None else self._build_client(env_cfg)

    @staticmethod
    def _build_client(env_cfg: ContainerEnvConfig) -> Any:
        """Create a hardened S3 client for the configured endpoint.

        Pre-conditions: `env_cfg` is validated container configuration.
        Post-conditions: returns a path-style, signature-v4 client with bounded
            timeouts and standard retries; older botocore versions that reject
            the checksum kwargs are handled via a TypeError fallback.
        """
        config = Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=60,
            retries={"max_attempts": 3, "mode": "standard"},
        )
        base_kwargs: dict[str, Any] = {
            "service_name": "s3",
            "endpoint_url": env_cfg.s3_endpoint,
            "region_name": env_cfg.s3_region,
            "aws_access_key_id": env_cfg.s3_access_key.get_secret_value(),
            "aws_secret_access_key": env_cfg.s3_secret_key.get_secret_value(),
            "config": config,
        }
        checksum_kwargs: dict[str, Any] = {
            "request_checksum_calculation": "when_required",
            "response_checksum_validation": "when_required",
        }
        try:
            return boto3.client(**base_kwargs, **checksum_kwargs)
        except TypeError:
            return boto3.client(**base_kwargs)

    def get_bytes(self, key: str) -> bytes:
        """Fetch an object body as bytes.

        Pre-conditions: `key` is a relative S3 key.
        Post-conditions: returns the full body; raises ImageDataError for invalid
            keys and missing objects, ImageTransientError for transport faults.
        """
        try:
            validated = validate_s3_key(key, field_name="key")
        except ConfigValidationError as exc:
            raise ImageDataError(f"invalid S3 key for read: {exc}") from exc
        try:
            response: Any = self._client.get_object(Bucket=self._env_cfg.s3_bucket, Key=validated)
            body = response["Body"]
            payload: bytes = bytes(body.read())
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in _MISSING_OBJECT_CODES:
                raise ImageDataError(f"S3 object is missing for key '{validated}'") from exc
            raise ImageTransientError(f"S3 read failed for key '{validated}'") from exc
        except (BotoCoreError, OSError, KeyError, TypeError) as exc:
            raise ImageTransientError(f"S3 read unavailable for key '{validated}'") from exc
        return payload

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Upload bytes and return their integrity record.

        Pre-conditions: `data` is the final artifact payload.
        Post-conditions: object stored with a lowercase hex `sha256` metadata
            entry; returns matching OutputArtifactMeta; upload faults raise
            ImageTransientError.
        """
        try:
            validated = validate_s3_key(key, field_name="key")
        except ConfigValidationError as exc:
            raise ImageDataError(f"invalid S3 key for write: {exc}") from exc
        sha256_hex = hashlib.sha256(data).hexdigest()
        object_metadata: dict[str, str] = {
            str(name): str(value) for name, value in (metadata or {}).items()
        }
        object_metadata["sha256"] = sha256_hex
        try:
            self._client.put_object(
                Bucket=self._env_cfg.s3_bucket,
                Key=validated,
                Body=data,
                ContentType=content_type,
                Metadata=object_metadata,
            )
        except (ClientError, BotoCoreError, OSError) as exc:
            raise ImageTransientError(f"S3 write failed for key '{validated}'") from exc
        return OutputArtifactMeta(key=validated, sha256=sha256_hex, size_bytes=len(data))


def _host_memory_gib() -> float:
    """Read the process resident set size from procfs.

    Pre-conditions: none; safe on non-Linux hosts.
    Post-conditions: returns RSS in GiB, or 0.0 when procfs is unreadable.
    """
    try:
        with open(STATM_PATH, encoding="utf-8") as handle:
            resident_pages = int(handle.read().split()[1])
        page_size = int(os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError):
        return 0.0
    return float(resident_pages * page_size) / float(_GIB)


def _align_up_to_multiple(value: int, multiple: int = 16) -> int:
    """Round a positive dimension up to the nearest multiple.

    Pre-conditions: `value >= 1` and `multiple >= 1`.
    Post-conditions: returns the smallest integer `>= value` divisible by `multiple`.
    """
    if value < 1 or multiple < 1:
        raise ValueError("dimension and alignment multiple must be positive integers")
    remainder = value % multiple
    return value if remainder == 0 else value + (multiple - remainder)


class FluxDiffusersBackend:
    """FLUX backend that defers every torch/diffusers import to first use.

    Pre-conditions: `spec` and `env_cfg` are validated; the GPU extra may be
        absent, in which case only the memory probes stay usable.
    Post-conditions: model loading is memoised and OOM is reported as
        ImageOutOfMemoryError after releasing the CUDA cache.
    """

    def __init__(self, spec: ImageStageSpec, env_cfg: ContainerEnvConfig) -> None:
        self._spec = spec
        self._env_cfg = env_cfg
        self._pipeline: Any = None
        self._device: str = "cpu"

    @property
    def model_id(self) -> str:
        """Return the model identifier selected by the spec.

        Pre-conditions: none.
        Post-conditions: returns `spec.resolved_model_id` unchanged.
        """
        return self._spec.resolved_model_id

    @staticmethod
    def _torch() -> Any:
        """Import torch lazily.

        Pre-conditions: never called at module import time.
        Post-conditions: returns the torch module, or raises ImageTransientError
            when the optional GPU extra is not installed.
        """
        try:
            import torch
        except ImportError as exc:
            raise ImageTransientError("torch is not installed in this runtime") from exc
        return torch

    def _pipeline_class(self, diffusers: Any) -> Any:
        """Select the pipeline class matching the configured tier.

        Pre-conditions: `diffusers` is an imported module object.
        Post-conditions: returns a class exposing `from_pretrained`, or raises
            ImageTransientError when no compatible class is exported.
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
            candidate: Any = getattr(diffusers, name, None)
            if candidate is not None:
                return candidate
        raise ImageTransientError("no compatible diffusers FLUX pipeline is available")

    def _empty_cache(self) -> None:
        """Release cached CUDA blocks on a best-effort basis.

        Pre-conditions: may be called before torch is importable.
        Post-conditions: returns None; missing torch or CUDA is ignored.
        """
        try:
            torch = self._torch()
        except ImageTransientError:
            return
        if torch.cuda.is_available():
            torch.cuda.empty_cache()

    def _ensure_loaded(self) -> None:
        """Load and place the diffusion pipeline exactly once.

        Pre-conditions: no other thread is loading the same instance.
        Post-conditions: `self._pipeline` is loaded on cuda when available,
            otherwise on cpu; failures raise ImageOutOfMemoryError or
            ImageTransientError.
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
        """Denoise one image deterministically from `seed`.

        Pre-conditions: `prompt` is non-empty; `width >= 1` and `height >= 1`.
        Post-conditions: returns an RGB PIL image matching `(width, height)`; OOM
            releases the CUDA cache and raises ImageOutOfMemoryError, other faults
            raise ImageTransientError.
        """
        self._ensure_loaded()
        pipeline = self._pipeline
        if pipeline is None:
            raise ImageTransientError(f"image backend '{self.model_id}' is not loaded")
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
                    converted,
                    (target_w, target_h),
                    method=Image.Resampling.LANCZOS,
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
        """Report allocated CUDA memory, falling back to host RSS.

        Pre-conditions: none.
        Post-conditions: returns GiB from torch when CUDA is usable, otherwise
            the procfs RSS reading.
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
        """Return the peak allocated memory in GiB.

        Pre-conditions: none.
        Post-conditions: value is never negative.
        """
        return max(0.0, self._device_memory_gib(peak=True))

    def current_memory_gib(self) -> float:
        """Return the currently allocated memory in GiB.

        Pre-conditions: none.
        Post-conditions: value is never negative.
        """
        return max(0.0, self._device_memory_gib(peak=False))


def create_backend(spec: ImageStageSpec, env_cfg: ContainerEnvConfig) -> ImageBackend:
    """Build the production image backend for a stage spec.

    Pre-conditions: `spec` and `env_cfg` are validated.
    Post-conditions: returns a lazily loading FluxDiffusersBackend.
    """
    return FluxDiffusersBackend(spec, env_cfg)


def emit_progress(event: ProgressEvent, stream: TextIO) -> None:
    """Write one flushed JSON-lines progress record.

    Pre-conditions: `stream` is a writable text stream.
    Post-conditions: exactly one newline-terminated JSON line is flushed.
    """
    stream.write(event.model_dump_json() + "\n")
    stream.flush()


def _write_line(stream: TextIO, message: str) -> None:
    """Write one flushed text line.

    Pre-conditions: `stream` is a writable text stream.
    Post-conditions: `message` plus a newline is flushed; message is never
        truncated or redacted here.
    """
    stream.write(message + "\n")
    stream.flush()


def _encode_png_bytes(image: Image.Image) -> bytes:
    """Encode an image as RGB PNG bytes.

    Pre-conditions: `image` is a PIL image.
    Post-conditions: returns a non-empty PNG payload without mutating `image`.
    """
    rgb = image if image.mode == "RGB" else image.convert("RGB")
    buffer = io.BytesIO()
    rgb.save(buffer, format="PNG")
    return buffer.getvalue()


class ImageStageRunner:
    """Drive one image stage attempt end to end against an object store.

    Pre-conditions: `store` exposes the upstream script and writable output keys.
    Post-conditions: keyframes and the optional thumbnail are uploaded before the
        stage result document, and a progress line is emitted per completed step.
    """

    def __init__(
        self,
        store: ObjectStore,
        backend_factory: Callable[[ImageStageSpec, ContainerEnvConfig], ImageBackend] | None = None,
        stdout: TextIO | None = None,
        clock: Callable[[], float] | None = None,
        fonts_dir: Path | None = None,
    ) -> None:
        self._store = store
        self._backend_factory: Callable[[ImageStageSpec, ContainerEnvConfig], ImageBackend] = (
            backend_factory if backend_factory is not None else create_backend
        )
        self._stdout: TextIO = stdout if stdout is not None else sys.stdout
        self._clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self._fonts_dir = fonts_dir

    def execute(self, env_cfg: ContainerEnvConfig) -> StageResultPayload:
        """Run the stage and publish its result document.

        Pre-conditions: env configuration is validated and the script artifact is
            reachable at `spec.inputs.script_s3_key`.
        Post-conditions: returns a StageResultPayload with exit_code EXIT_OK whose
            document was the last object uploaded; contract breaches raise
            ImageDataError, backend faults raise ImageStageError subclasses.
        """
        started = self._clock()
        spec = self._load_spec(env_cfg)
        script = self._load_script(spec)
        brand_style = spec.resolved_brand_style()
        target_scenes = self._select_scenes(spec, script)
        try:
            backend = self._backend_factory(spec, env_cfg)
        except ImageStageError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                raise ImageOutOfMemoryError(
                    f"backend creation exhausted memory for tier '{spec.model_tier.value}'"
                ) from exc
            raise exc
        total_steps = len(target_scenes) + (1 if spec.render_thumbnail else 0)
        outputs: dict[str, OutputArtifactMeta] = {}
        rendered: dict[int, Image.Image] = {}

        for index, scene in enumerate(target_scenes, start=1):
            prompt = compose_flux_prompt(scene.visual_prompt, brand_style.flux_style_anchor)
            image = self._generate(
                backend,
                spec,
                prompt,
                seed=spec.seed + scene.scene_number,
                scene_number=scene.scene_number,
            )
            rendered[scene.scene_number] = image
            key = spec.outputs.resolve_keyframe_key(scene.scene_number)
            outputs[f"keyframe_{scene.scene_number:02d}"] = self._store.put_bytes(
                key, _encode_png_bytes(image), PNG_CONTENT_TYPE
            )
            self._emit(
                backend,
                scene=scene.scene_number,
                step=index,
                total=total_steps,
                started=started,
            )

        if spec.render_thumbnail:
            cached = (
                rendered.get(spec.thumbnail_scene_number)
                if spec.thumbnail_scene_number is not None
                else None
            )
            base_image = cached if cached is not None else self._generate(
                backend,
                spec,
                compose_flux_prompt(
                    script.thumbnail_prompt or target_scenes[0].visual_prompt,
                    brand_style.flux_style_anchor,
                ),
                seed=spec.seed + 1000,
                scene_number=0,
            )
            headline = script.hook or script.title or _DEFAULT_HEADLINE
            thumbnail: tuple[bytes, Any] = render_thumbnail_bytes(
                base_image, headline, brand_style, fonts_dir=self._fonts_dir
            )
            outputs["thumbnail"] = self._store.put_bytes(
                spec.outputs.thumbnail_s3_key, thumbnail[0], PNG_CONTENT_TYPE
            )
            self._emit(backend, scene=0, step=total_steps, total=total_steps, started=started)

        result = StageResultPayload(
            exit_code=EXIT_OK,
            duration_seconds=max(0.0, self._clock() - started),
            peak_memory_gib=max(0.0, backend.peak_memory_gib()),
            model_used=backend.model_id,
            outputs=outputs,
        )
        self._store.put_bytes(
            env_cfg.stage_result_s3_key,
            result.model_dump_json().encode("utf-8"),
            JSON_CONTENT_TYPE,
            metadata={"stage": "image", "run_id": spec.run_id, "attempt": str(spec.attempt)},
        )
        return result

    def _load_spec(self, env_cfg: ContainerEnvConfig) -> ImageStageSpec:
        """Load and validate the stage spec document.

        Pre-conditions: `env_cfg.stage_spec_s3_key` resolves to a JSON document.
        Post-conditions: returns a validated spec, or raises ImageDataError.
        """
        raw = self._store.get_bytes(env_cfg.stage_spec_s3_key)
        try:
            document: Any = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ImageDataError("stage spec is not valid JSON") from exc
        try:
            return ImageStageSpec.model_validate(document)
        except (ValidationError, ValueError) as exc:
            raise ImageDataError("stage spec is not a valid ImageStageSpec") from exc

    def _load_script(self, spec: ImageStageSpec) -> ShortScriptPayload:
        """Load and validate the upstream short script document.

        Pre-conditions: `spec.inputs.script_s3_key` resolves to a JSON document.
        Post-conditions: returns a validated payload, or raises ImageDataError.
        """
        raw = self._store.get_bytes(spec.inputs.script_s3_key)
        try:
            document: Any = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ImageDataError("script payload is not valid JSON") from exc
        try:
            return ShortScriptPayload.model_validate(document)
        except (ValidationError, ValueError) as exc:
            raise ImageDataError("script payload is not a valid ShortScriptPayload") from exc

    @staticmethod
    def _select_scenes(spec: ImageStageSpec, script: ShortScriptPayload) -> list[ScriptScene]:
        """Resolve the scenes to render for this attempt.

        Pre-conditions: `script.scenes` is non-empty with unique numbers.
        Post-conditions: returns scenes in `spec.scene_numbers` order without
            duplicates, or every scene sorted by number; unknown or empty
            selections raise ImageDataError.
        """
        by_number: dict[int, ScriptScene] = {scene.scene_number: scene for scene in script.scenes}
        if spec.scene_numbers is None:
            return sorted(script.scenes, key=lambda scene: scene.scene_number)
        ordered: list[int] = []
        seen: set[int] = set()
        for number in spec.scene_numbers:
            if number in seen:
                continue
            seen.add(number)
            ordered.append(number)
        if not ordered:
            raise ImageDataError("scene_numbers must not be empty")
        missing = [number for number in ordered if number not in by_number]
        if missing:
            raise ImageDataError(f"scene_numbers not present in script: {missing}")
        return [by_number[number] for number in ordered]

    @staticmethod
    def _generate(
        backend: ImageBackend,
        spec: ImageStageSpec,
        prompt: str,
        seed: int,
        scene_number: int,
    ) -> Image.Image:
        """Generate one image and assert the requested geometry.

        Pre-conditions: `prompt` is non-empty.
        Post-conditions: returns an RGB image of exactly (spec.width,
            spec.height), or raises ImageDataError on a geometry mismatch;
            allocation failures raise ImageOutOfMemoryError and other typed
            backend faults propagate unchanged.
        """
        try:
            image = backend.generate_image(
                prompt=prompt,
                width=spec.width,
                height=spec.height,
                seed=seed,
                num_inference_steps=spec.num_inference_steps,
                guidance_scale=spec.guidance_scale,
            )
        except ImageStageError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                raise ImageOutOfMemoryError(
                    f"image generation exhausted memory for scene {scene_number}"
                ) from exc
            raise exc
        if image.size != (spec.width, spec.height):
            raise ImageDataError(
                f"backend returned size {image.size} for scene {scene_number}, "
                f"expected {(spec.width, spec.height)}"
            )
        return image

    def _emit(
        self,
        backend: ImageBackend,
        scene: int,
        step: int,
        total: int,
        started: float,
    ) -> None:
        """Publish one progress line for a completed step.

        Pre-conditions: `step` counts completed work, `total` is >= 1.
        Post-conditions: a flushed ProgressEvent is written to the stdout stream.
        """
        emit_progress(
            ProgressEvent(
                scene=scene,
                step=step,
                total_steps=max(1, total),
                mem_gib=max(0.0, float(backend.current_memory_gib())),
                elapsed_sec=max(0.0, self._clock() - started),
            ),
            self._stdout,
        )


def run_cli(
    env: Mapping[str, str] | None = None,
    store_factory: Callable[[ContainerEnvConfig], ObjectStore] | None = None,
    backend_factory: Callable[[ImageStageSpec, ContainerEnvConfig], ImageBackend] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Container entry point: run the stage and map faults to exit codes.

    Pre-conditions: environment supplies the required container variables unless
        `env` is injected; injected factories keep the process testable.
    Post-conditions: `stdout` carries only ProgressEvent JSON lines, diagnostics
        go to `stderr`, and the returned code matches the typed fault
        (EXIT_OK/65/69/75); memory exhaustion reports EXIT_OOM.
    """
    out: TextIO = stdout if stdout is not None else sys.stdout
    err: TextIO = stderr if stderr is not None else sys.stderr
    try:
        env_cfg = ContainerEnvConfig.from_env(env)
    except ConfigValidationError as exc:
        _write_line(err, f"image stage configuration error: {exc}")
        return EXIT_DATA_ERROR

    resolved_store_factory: Callable[[ContainerEnvConfig], ObjectStore] = (
        store_factory if store_factory is not None else Boto3ObjectStore
    )
    try:
        store = resolved_store_factory(env_cfg)
    except ImageStageError as exc:
        _write_line(err, f"object store unavailable: {exc.message}")
        return exc.exit_code
    except (BotoCoreError, OSError, ValueError) as exc:
        _write_line(err, f"object store unavailable: {type(exc).__name__}")
        return EXIT_UNAVAILABLE

    runner = ImageStageRunner(
        store=store,
        backend_factory=backend_factory,
        stdout=out,
        clock=time.monotonic,
    )
    try:
        result = runner.execute(env_cfg)
    except ImageStageError as exc:
        _write_line(err, f"image stage failed: {exc.message}")
        return exc.exit_code
    except Exception as exc:
        if is_oom_error(exc):
            _write_line(err, f"image stage out of memory: {type(exc).__name__}")
            return EXIT_OOM
        _write_line(err, f"image stage crashed: {type(exc).__name__}")
        return EXIT_UNAVAILABLE
    return result.exit_code


def main() -> None:
    """Console-script wrapper around run_cli.

    Pre-conditions: the container environment is populated.
    Post-conditions: exits the process with the stage exit code.
    """
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
