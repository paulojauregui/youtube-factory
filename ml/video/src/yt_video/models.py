"""Validation helpers and Pydantic models for the video stage contract.

Pre-conditions: callers supply raw environment mappings and JSON stage-spec
    payloads that may originate from untrusted orchestration input.
Post-conditions: only validated, secret-free objects leave this module;
    accepted values are normalised and rejections raise
    :class:`~yt_video.errors.ConfigValidationError`. No ML, boto, or
    filesystem access happens here.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
from collections.abc import Mapping, Sequence
from typing import Any, Final, Literal
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from yt_video.errors import (
    DEFAULT_FPS,
    DEFAULT_GUIDANCE_SCALE,
    DEFAULT_HF_HOME,
    DEFAULT_INFERENCE_STEPS,
    DEFAULT_NEGATIVE_PROMPT,
    DEFAULT_NUM_FRAMES,
    DEFAULT_S3_REGION,
    DEFAULT_SEED,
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
    VideoModelTier,
    default_model_id_for_tier,
    resolve_model_tier,
)
from yt_video.progress import DEFAULT_PROGRESS_INTERVAL_SEC, MAX_PROGRESS_INTERVAL_SEC

__all__ = [
    "ContainerEnvConfig",
    "OutputArtifactMeta",
    "StageResultManifest",
    "VideoInputs",
    "VideoOutputs",
    "VideoStageSpec",
    "resolve_num_frames",
    "validate_s3_key",
]

_SHA256_HEX_RE: Final[re.Pattern[str]] = re.compile(r"\A[0-9a-fA-F]{64}\Z")
_TRUE_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "y", "on"})
_FALSE_VALUES: Final[frozenset[str]] = frozenset({"0", "false", "no", "n", "off"})
_MAX_DIAGNOSTIC_CHARS: Final[int] = 400
_REDACTED: Final[str] = "***"


def validate_s3_key(value: str, field_name: str = "s3_key") -> str:
    """Validate and normalise an object-store key.

    Pre-conditions: ``field_name`` labels the offending field in diagnostics.
    Post-conditions: returns the trimmed key, or raises
    :class:`ConfigValidationError` for non-strings, blanks, absolute or
    traversal paths, backslashes and control characters.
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
    if any(ord(char) < 32 or ord(char) == 127 for char in stripped):
        raise ConfigValidationError(f"{field_name} must not contain control characters")
    if ".." in stripped.split("/"):
        raise ConfigValidationError(f"{field_name} must not contain '..' segments")
    return stripped


def resolve_num_frames(
    duration_sec: float | None,
    fps: int = DEFAULT_FPS,
    explicit_num_frames: int | None = None,
) -> int:
    """Resolve a Wan2.2-compatible frame count from an optional clip duration.

    Pre-conditions:
        - ``fps`` is an integer within ``[MIN_FPS, MAX_FPS]``.
        - When ``explicit_num_frames`` is provided, it is an integer satisfying
          ``>= MIN_NUM_FRAMES`` and ``(n - 1) % NUM_FRAMES_MODULUS == 0``.
        - When ``duration_sec`` is provided (and ``explicit_num_frames`` is
          ``None``), ``duration_sec`` is a finite strictly positive number.
    Post-conditions:
        - If ``explicit_num_frames`` is not ``None``, returns it unchanged.
        - Else if ``duration_sec`` is ``None``, returns
          :data:`DEFAULT_NUM_FRAMES`.
        - Else snaps ``round(duration_sec * fps)`` to the nearest valid
          ``4*k + 1`` frame count (breaking exact midpoints upward) clamped to
          ``[MIN_NUM_FRAMES, MAX_NUM_FRAMES]``.
        - Raises :class:`ConfigValidationError` on invalid arguments.
    """
    if isinstance(fps, bool) or not isinstance(fps, int) or not (MIN_FPS <= fps <= MAX_FPS):
        raise ConfigValidationError(f"fps must be in [{MIN_FPS}, {MAX_FPS}]")

    if explicit_num_frames is not None:
        if (
            isinstance(explicit_num_frames, bool)
            or not isinstance(explicit_num_frames, int)
            or explicit_num_frames < MIN_NUM_FRAMES
            or (explicit_num_frames - 1) % NUM_FRAMES_MODULUS != 0
        ):
            reason = (
                f"num_frames must be >= {MIN_NUM_FRAMES} and "
                f"(n - 1) % {NUM_FRAMES_MODULUS} == 0"
            )
            raise ConfigValidationError(reason)
        return explicit_num_frames

    if duration_sec is None:
        return DEFAULT_NUM_FRAMES

    if (
        isinstance(duration_sec, bool)
        or not isinstance(duration_sec, int | float)
        or not (math.isfinite(duration_sec) and duration_sec > 0.0)
    ):
        raise ConfigValidationError("duration_sec must be a finite positive number")

    raw_frames = round(float(duration_sec) * fps)
    offset = raw_frames - 1
    k = (offset + NUM_FRAMES_MODULUS // 2) // NUM_FRAMES_MODULUS
    snapped = k * NUM_FRAMES_MODULUS + 1
    return max(MIN_NUM_FRAMES, min(MAX_NUM_FRAMES, snapped))


def _sha256_hex(data: bytes) -> str:
    """Hex digest of ``data``.

    Pre-conditions: ``data`` is decoded bytes, never a secret-bearing buffer.
    Post-conditions: returns a 64 character lowercase hexadecimal digest.
    """
    return hashlib.sha256(data).hexdigest()


def _is_sha256_hex(value: str) -> bool:
    """Report whether ``value`` is a well-formed SHA-256 hex digest.

    Pre-conditions: ``value`` may be any string from an upstream manifest.
    Post-conditions: returns ``True`` only for 64 hexadecimal characters.
    """
    return isinstance(value, str) and _SHA256_HEX_RE.match(value) is not None


def _reject_forbidden_keys(payload: Any, trail: str = "$") -> None:
    """Recursively reject credential-bearing spec keys.

    Pre-conditions: ``payload`` is JSON-compatible; ``trail`` is its dotted
        location used for diagnostics.
    Post-conditions: returns ``None``, or raises :class:`ConfigValidationError`
        naming ``trail.key`` for any key in :data:`FORBIDDEN_SPEC_KEYS`.
    """
    if isinstance(payload, Mapping):
        for raw_key, value in payload.items():
            key = str(raw_key)
            if key.strip().lower() in FORBIDDEN_SPEC_KEYS:
                message = f"forbidden credential key in stage spec: {trail}.{key}"
                raise ConfigValidationError(message)
            _reject_forbidden_keys(value, f"{trail}.{key}")
    elif isinstance(payload, list | tuple):
        for index, item in enumerate(payload):
            _reject_forbidden_keys(item, f"{trail}[{index}]")


def _redact(text: str, secrets: Sequence[str] = ()) -> str:
    """Scrub secrets and control whitespace from a diagnostic string.

    Pre-conditions: ``secrets`` holds plaintext credentials, possibly blank.
    Post-conditions: each non-empty secret becomes ``***``, newlines and tabs
        become spaces, and over-long text is truncated with a trailing ellipsis.
    """
    sanitized = text
    for secret in secrets:
        if secret:
            sanitized = sanitized.replace(secret, _REDACTED)
    for control in ("\r", "\n", "\t"):
        sanitized = sanitized.replace(control, " ")
    if len(sanitized) > _MAX_DIAGNOSTIC_CHARS:
        sanitized = sanitized[:_MAX_DIAGNOSTIC_CHARS] + "..."
    return sanitized


def _parse_bool(raw: str, field_name: str) -> bool:
    """Parse a permissive environment boolean.

    Pre-conditions: ``field_name`` names the originating variable.
    Post-conditions: returns the mapped truth value ignoring case and
        whitespace, or raises :class:`ConfigValidationError` on unknown tokens.
    """
    lowered = raw.strip().lower()
    if lowered in _TRUE_VALUES:
        return True
    if lowered in _FALSE_VALUES:
        return False
    raise ConfigValidationError(f"{field_name} must be a boolean value, got {lowered!r}")


class ContainerEnvConfig(BaseModel):
    """Validated container environment for one video stage run.

    Pre-conditions: built from an environment mapping via :meth:`from_env` or
        from explicit keyword arguments.
    Post-conditions: keys and endpoint are normalised, credentials are wrapped
        in :class:`SecretStr`, and the instance is frozen and extra-forbidding.
    """

    model_config = ConfigDict(
        extra="forbid", frozen=True, str_strip_whitespace=True, hide_input_in_errors=True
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
        return validate_s3_key(value)

    @field_validator("s3_endpoint")
    @classmethod
    def _validate_endpoint(cls, value: str) -> str:
        endpoint = value.strip().rstrip("/")
        if not endpoint:
            raise ConfigValidationError("s3_endpoint must be non-empty")
        parsed = urlsplit(endpoint)
        if parsed.scheme.lower() not in {"http", "https"}:
            raise ConfigValidationError("s3_endpoint must use http or https")
        if not parsed.hostname:
            raise ConfigValidationError("s3_endpoint must include a hostname")
        return endpoint

    @field_validator("s3_access_key", "s3_secret_key")
    @classmethod
    def _validate_credentials(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().strip():
            raise ConfigValidationError("credential must be non-empty")
        return value

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig:
        """Build the configuration from environment variables.

        Pre-conditions: ``env`` is ``None`` (use ``os.environ``) or a string
            mapping such as a fixture environment.
        Post-conditions: returns a validated instance, or raises
            :class:`ConfigValidationError` naming missing variables or
            summarising invalid fields without leaking credential values.
        """
        source = os.environ if env is None else env
        required = {
            "STAGE_SPEC_S3_KEY": "stage_spec_s3_key",
            "STAGE_RESULT_S3_KEY": "stage_result_s3_key",
            "S3_ENDPOINT": "s3_endpoint",
            "S3_BUCKET": "s3_bucket",
            "S3_ACCESS_KEY": "s3_access_key",
            "S3_SECRET_KEY": "s3_secret_key",
        }
        present = {field: (source.get(name) or "").strip() for name, field in required.items()}
        missing = sorted(name for name, field in required.items() if not present[field])
        if missing:
            raise ConfigValidationError(
                "missing required environment variables: " + ", ".join(missing)
            )
        values: dict[str, Any] = dict(present)
        for name, field in (("S3_REGION", "s3_region"), ("HF_HOME", "hf_home")):
            option = (source.get(name) or "").strip()
            if option:
                values[field] = option
        hf_offline = (source.get("HF_HUB_OFFLINE") or "").strip()
        if hf_offline:
            values["hf_hub_offline"] = _parse_bool(hf_offline, "HF_HUB_OFFLINE")
        try:
            return cls(**values)
        except ValidationError as exc:
            fields = sorted({str(err["loc"][0]) for err in exc.errors() if err.get("loc")})
            raise ConfigValidationError(
                "invalid container environment configuration: " + ", ".join(fields)
            ) from None

    def plaintext_secrets(self) -> tuple[str, ...]:
        """Return raw credentials for internal S3 client construction.

        Pre-conditions: the caller passes them straight to the client and
            never logs them.
        Post-conditions: returns ``(access_key, secret_key)`` in plaintext,
            suitable as redaction material for :func:`_redact`.
        """
        return (self.s3_access_key.get_secret_value(), self.s3_secret_key.get_secret_value())


class VideoInputs(BaseModel):
    """Input artifact references for a video stage.

    Pre-conditions: payload may carry unknown orchestration keys.
    Post-conditions: unknown keys are ignored and ``keyframe_s3_key`` is a
        validated, trimmed object key.
    """

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    keyframe_s3_key: str

    @field_validator("keyframe_s3_key")
    @classmethod
    def _validate_keyframe(cls, value: str) -> str:
        return validate_s3_key(value, "keyframe_s3_key")


class VideoOutputs(BaseModel):
    """Output artifact references for a video stage.

    Pre-conditions: payload may carry unknown orchestration keys.
    Post-conditions: unknown keys are ignored and ``clip_s3_key`` is a
        validated, trimmed object key.
    """

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    clip_s3_key: str

    @field_validator("clip_s3_key")
    @classmethod
    def _validate_clip(cls, value: str) -> str:
        return validate_s3_key(value, "clip_s3_key")


class VideoStageSpec(BaseModel):
    """Normalised per-scene image-to-video generation request.

    Pre-conditions: the payload is a decoded JSON mapping authored by the
        orchestrator.
    Post-conditions: every knob sits inside its safe generation range, no
        distillation LoRA survives, credential keys are rejected, and the tier
        default model id is available via :meth:`resolved_model_id`.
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
    duration_sec: float | None = Field(default=None, gt=0.0)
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
        _reject_forbidden_keys(data)
        return data

    @field_validator("run_id", "prompt")
    @classmethod
    def _validate_required_text(cls, value: str, info: ValidationInfo) -> str:
        if not value.strip():
            raise ConfigValidationError(f"{info.field_name} must be non-empty")
        return value

    @field_validator("model_tier", mode="before")
    @classmethod
    def _resolve_tier(cls, value: Any) -> Any:
        if isinstance(value, str):
            return resolve_model_tier(value)
        return value

    @field_validator("width", "height")
    @classmethod
    def _validate_resolution(cls, value: int, info: ValidationInfo) -> int:
        expected = TARGET_WIDTH if info.field_name == "width" else TARGET_HEIGHT
        if value != expected:
            raise ConfigValidationError(f"{info.field_name} must equal {expected}")
        return value

    @field_validator("num_inference_steps")
    @classmethod
    def _validate_steps(cls, value: int) -> int:
        if not MIN_INFERENCE_STEPS <= value <= MAX_INFERENCE_STEPS:
            bounds = f"[{MIN_INFERENCE_STEPS}, {MAX_INFERENCE_STEPS}]"
            raise ConfigValidationError(f"num_inference_steps must be in {bounds}")
        return value

    @field_validator("num_frames")
    @classmethod
    def _validate_frames(cls, value: int) -> int:
        if value < MIN_NUM_FRAMES or (value - 1) % NUM_FRAMES_MODULUS != 0:
            reason = (
                f"num_frames must be >= {MIN_NUM_FRAMES} and "
                f"(n - 1) % {NUM_FRAMES_MODULUS} == 0"
            )
            raise ConfigValidationError(reason)
        return value

    @field_validator("duration_sec")
    @classmethod
    def _validate_duration_sec(cls, value: float | None) -> float | None:
        if value is None:
            return None
        if not (math.isfinite(value) and value > 0.0):
            raise ConfigValidationError("duration_sec must be a finite positive number")
        return value

    @model_validator(mode="after")
    def _apply_duration_alignment(self) -> VideoStageSpec:
        if self.duration_sec is not None and "num_frames" not in self.model_fields_set:
            self.num_frames = resolve_num_frames(self.duration_sec, fps=self.fps)
        return self

    @field_validator("fps")
    @classmethod
    def _validate_fps(cls, value: int) -> int:
        if not MIN_FPS <= value <= MAX_FPS:
            raise ConfigValidationError(f"fps must be in [{MIN_FPS}, {MAX_FPS}]")
        return value

    @field_validator("guidance_scale")
    @classmethod
    def _validate_guidance(cls, value: float) -> float:
        if not (math.isfinite(value) and value > 0.0):
            raise ConfigValidationError("guidance_scale must be a finite positive number")
        return value

    @field_validator("lora_weights")
    @classmethod
    def _validate_lora(cls, value: str | None) -> str | None:
        if value is None or not value.strip():
            return None
        raise ValueError("step-distillation lora_weights are prohibited")

    @field_validator("progress_interval_sec")
    @classmethod
    def _validate_progress_interval(cls, value: float) -> float:
        if not (math.isfinite(value) and 0.0 < value <= MAX_PROGRESS_INTERVAL_SEC):
            upper = MAX_PROGRESS_INTERVAL_SEC
            raise ConfigValidationError(f"progress_interval_sec must be in (0.0, {upper}]")
        return value

    def resolved_model_id(self) -> str:
        """Return the effective Hugging Face model id for this spec.

        Pre-conditions: the instance passed validation.
        Post-conditions: returns the trimmed override when supplied, otherwise
            the default model id for the resolved tier.
        """
        if self.model_id and self.model_id.strip():
            return self.model_id.strip()
        return default_model_id_for_tier(self.model_tier)


class OutputArtifactMeta(BaseModel):
    """Manifest entry describing one produced artifact.

    Pre-conditions: ``key`` is a published object key and ``sha256`` was
        computed from the uploaded bytes.
    Post-conditions: fields are stored as given, with a non-negative size.
    """

    key: str
    sha256: str
    size_bytes: int = Field(ge=0)


class StageResultManifest(BaseModel):
    """Result summary uploaded as the stage's terminal record.

    Pre-conditions: the stage finished, so ``exit_code`` and the resource
        measurements exist.
    Post-conditions: durations and memory figures are non-negative and
        ``outputs`` maps artifact names to :class:`OutputArtifactMeta` entries.
    """

    exit_code: int
    duration_seconds: float = Field(ge=0.0)
    peak_memory_gib: float = Field(ge=0.0)
    model_used: str
    checkpoint_hit: bool = False
    outputs: dict[str, OutputArtifactMeta] = Field(default_factory=dict)
