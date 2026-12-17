"""Contract models for the image generation stage.

Owns the serialisable vocabulary of the image stage: container environment
configuration, stage spec, script payload, result payload, progress events,
S3 key hardening helpers and the FLUX prompt composer.

Pre-conditions: ``yt_image.errors`` and ``yt_image.thumbnail`` are importable
    and expose ``ConfigValidationError``, ``ImageDataError``, ``CANVAS_WIDTH``,
    ``CANVAS_HEIGHT`` and ``ThumbnailBrandStyle``.
Post-conditions: every public symbol is immutable Pydantic configuration that
    raises only ``ConfigValidationError`` or ``ImageDataError``; no GPU,
    ``diffusers`` or ``boto3`` dependency is imported here.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Literal, cast
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)

from yt_image.errors import ConfigValidationError, ImageDataError
from yt_image.thumbnail import CANVAS_HEIGHT, CANVAS_WIDTH, ThumbnailBrandStyle

DEFAULT_MODEL_FLUX2_KLEIN: str = "black-forest-labs/FLUX.2-klein-4B"
DEFAULT_MODEL_FLUX1_SCHNELL: str = "black-forest-labs/FLUX.1-schnell"
DEFAULT_NUM_INFERENCE_STEPS: int = 28
DEFAULT_GUIDANCE_SCALE: float = 3.5

FORBIDDEN_SPEC_KEYS: frozenset[str] = frozenset(
    {"s3_access_key", "s3_secret_key", "access_key", "secret_key"}
)

_FLUX_ASPECT_SUFFIX: str = "9:16 vertical composition, unobstructed center frame"
_TRUE_LITERALS: frozenset[str] = frozenset({"1", "true", "yes", "y", "on"})
_FALSE_LITERALS: frozenset[str] = frozenset({"0", "false", "no", "n", "off"})
_REQUIRED_ENV_VARS: dict[str, str] = {
    "STAGE_SPEC_S3_KEY": "stage_spec_s3_key",
    "STAGE_RESULT_S3_KEY": "stage_result_s3_key",
    "S3_ENDPOINT": "s3_endpoint",
    "S3_BUCKET": "s3_bucket",
    "S3_ACCESS_KEY": "s3_access_key",
    "S3_SECRET_KEY": "s3_secret_key",
}


def validate_s3_key(value: str, field_name: str = "s3_key") -> str:
    """Harden an S3 object key.

    Pre-conditions: ``value`` is a string and ``field_name`` names the field
    in error messages. Post-conditions: returns the whitespace-stripped key,
    rejecting empty keys, leading or trailing slashes, backslashes, control
    characters and ``..`` segments. Raises: ConfigValidationError on any
    violation of the S3 key policy.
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
    """Reject credential-bearing keys anywhere in a spec payload.

    Pre-conditions: ``obj`` is a JSON-like value and ``path`` is the
    breadcrumb used in error messages. Post-conditions: returns ``None`` when
    no key, case-insensitively, matches ``FORBIDDEN_SPEC_KEYS`` in the nested
    structure. Raises: ConfigValidationError when a forbidden key sits at
    ``path``.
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
    """Supported image generation backends.

    Pre-conditions: none. Post-conditions: members are stable wire strings
    usable directly in stage specs.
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
    """Base for immutable, closed, whitespace-trimmed configuration models.

    Pre-conditions: subclasses declare their own fields only.
    Post-conditions: instances reject unknown fields, are frozen after
    validation and never echo input values in error payloads.
    """

    model_config = ConfigDict(
        extra="forbid", frozen=True, str_strip_whitespace=True,
        hide_input_in_errors=True, validate_default=True,
    )


class ContainerEnvConfig(_StrictModel):
    """Container runtime configuration sourced from environment variables.

    Pre-conditions: the environment provides the required S3 coordinates and
    credentials. Post-conditions: all keys are hardened S3 keys, the endpoint
    is an absolute http(s) URL and credentials sit in ``SecretStr`` values.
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
        """Harden a stage spec or result S3 key.

        Pre-conditions: ``value`` is the raw key and ``info.field_name`` names
        the field in error messages. Post-conditions: returns the validated
        key. Raises: ConfigValidationError on a violation of the S3 key
        policy.
        """
        return validate_s3_key(value, field_name=info.field_name)

    @field_validator("s3_endpoint")
    @classmethod
    def _validate_endpoint(cls, value: str) -> str:
        """Normalise the S3 endpoint into an absolute http(s) URL.

        Pre-conditions: ``value`` is the raw configured endpoint.
        Post-conditions: returns it without surrounding whitespace or a
        trailing slash, carrying an http(s) scheme and a non-empty netloc.
        Raises: ConfigValidationError when it is not an absolute http(s) URL.
        """
        endpoint = value.strip().rstrip("/")
        parts = urlsplit(endpoint)
        if parts.scheme not in {"http", "https"} or not bool(parts.netloc):
            raise ConfigValidationError("s3_endpoint must be an absolute http(s) URL")
        return endpoint

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig:
        """Build the configuration from an environment mapping.

        Pre-conditions: ``env`` is ``None`` (use ``os.environ``) or a mapping
        of environment names to raw string values. Post-conditions: returns a
        validated instance, applying the documented fallbacks for the
        optional variables. Raises: ConfigValidationError for a missing or
        blank required variable, an unparsable boolean literal, or a field
        validation failure.
        """
        source = os.environ if env is None else env

        values: dict[str, str] = {}
        missing: list[str] = []
        for env_name, field_name in _REQUIRED_ENV_VARS.items():
            raw = source.get(env_name)
            if raw is None or not raw.strip():
                missing.append(env_name)
            else:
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
            hf_hub_offline = True
        elif offline in _FALSE_LITERALS:
            hf_hub_offline = False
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
                hf_hub_offline=hf_hub_offline,
            )
        except ValidationError as exc:
            detail = ", ".join(
                sorted({str(part) for error in exc.errors() for part in error["loc"]})
            )
            raise ConfigValidationError(
                f"invalid container configuration for: {detail}"
            ) from None


class ImageStageInputs(_StrictModel):
    """S3 locations of the artefacts consumed by the image stage.

    Pre-conditions: ``script_s3_key`` identifies a stored script payload.
    Post-conditions: ``script_s3_key`` is a hardened, non-empty S3 key.
    """

    script_s3_key: str

    @field_validator("script_s3_key")
    @classmethod
    def _validate_script_key(cls, value: str) -> str:
        """Harden the script S3 key.

        Pre-conditions: ``value`` is the raw script key. Post-conditions:
        returns the validated key. Raises: ConfigValidationError on a
        violation of the S3 key policy.
        """
        return validate_s3_key(value, field_name="script_s3_key")


class ImageStageOutputs(_StrictModel):
    """S3 locations of the artefacts produced by the image stage.

    Pre-conditions: ``thumbnail_s3_key`` is provided and keyframes are
    addressed either explicitly per scene or through a shared prefix.
    Post-conditions: all declared keys are hardened and
    ``resolve_keyframe_key`` is the sole source of keyframe placement.
    """

    thumbnail_s3_key: str
    keyframes_prefix_s3_key: str | None = None
    keyframe_s3_keys: dict[int, str] = Field(default_factory=dict)
    keyframe_version: int = Field(default=1, ge=1)

    @field_validator("thumbnail_s3_key")
    @classmethod
    def _validate_thumbnail_key(cls, value: str) -> str:
        """Harden the thumbnail S3 key.

        Pre-conditions: ``value`` is the raw thumbnail key. Post-conditions:
        returns the validated key. Raises: ConfigValidationError on a
        violation of the S3 key policy.
        """
        return validate_s3_key(value, field_name="thumbnail_s3_key")

    @field_validator("keyframes_prefix_s3_key")
    @classmethod
    def _validate_keyframes_prefix(cls, value: str | None) -> str | None:
        """Harden the optional shared keyframe prefix.

        Pre-conditions: ``value`` is ``None`` or the raw prefix.
        Post-conditions: returns ``None`` or the validated prefix. Raises:
        ConfigValidationError on a violation of the S3 key policy.
        """
        if value is None:
            return None
        return validate_s3_key(value, field_name="keyframes_prefix_s3_key")

    @field_validator("keyframe_s3_keys")
    @classmethod
    def _validate_keyframe_map(cls, value: dict[int, str]) -> dict[int, str]:
        """Harden explicit per-scene keyframe keys.

        Pre-conditions: ``value`` maps scene numbers to raw S3 keys.
        Post-conditions: returns a mapping keyed by int scene number with validated S3 keys.
        """
        resolved: dict[int, str] = {}
        for scene_number, key in value.items():
            field = f"keyframe_s3_keys[{scene_number}]"
            resolved[int(scene_number)] = validate_s3_key(key, field_name=field)
        return resolved

    def resolve_keyframe_key(self, scene_number: int) -> str:
        """Resolve the S3 key for one scene's keyframe.

        Pre-conditions: ``scene_number`` is a scene number of the script.
        Post-conditions: returns the explicit key when present, otherwise a
        ``<prefix>/scene_NN_vK.png`` path built from the prefix, version and
        zero-padded scene number. Raises: ImageDataError when neither an
        explicit key nor a prefix is configured.
        """
        explicit = self.keyframe_s3_keys.get(scene_number)
        if explicit is not None:
            return explicit
        if self.keyframes_prefix_s3_key is not None:
            prefix = self.keyframes_prefix_s3_key
            return f"{prefix}/scene_{scene_number:02d}_v{self.keyframe_version}.png"
        raise ImageDataError(f"no keyframe output key resolved for scene {scene_number}")


class ImageStageSpec(_StrictModel):
    """Declarative description of one image stage execution.

    Pre-conditions: ``run_id`` is non-empty and the referenced inputs and
    outputs are mutually consistent. Post-conditions: credential keys are
    rejected, the model tier is normalised, the canvas is pinned to the
    thumbnail dimensions and defaults match the FLUX baselines.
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
        """Reject credential-shaped keys anywhere in the raw payload.

        Pre-conditions: ``data`` is the raw mapping being validated.
        Post-conditions: returns ``data`` unchanged when no forbidden key is
        present. Raises: ConfigValidationError when a forbidden key exists.
        """
        _assert_no_forbidden_keys(data)
        return data

    @field_validator("model_tier", mode="before")
    @classmethod
    def _normalize_model_tier(cls, value: Any) -> Any:
        """Map free-form model tier strings onto ``ImageBackendKind``.

        Pre-conditions: ``value`` is an ``ImageBackendKind``, a known alias or
        any value Pydantic can coerce. Post-conditions: returns the canonical
        kind for known aliases and the untouched value otherwise.
        """
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in _MODEL_TIER_ALIASES:
                return _MODEL_TIER_ALIASES[normalized]
        return value

    @property
    def resolved_model_id(self) -> str:
        """Return the effective Hugging Face model identifier.

        Pre-conditions: none beyond a validated instance. Post-conditions:
        returns the trimmed explicit ``model_id`` when non-empty, else the
        default of the resolved ``model_tier``.
        """
        if self.model_id is not None:
            stripped = self.model_id.strip()
            if stripped:
                return stripped
        if self.model_tier is ImageBackendKind.FLUX2_KLEIN:
            return DEFAULT_MODEL_FLUX2_KLEIN
        return DEFAULT_MODEL_FLUX1_SCHNELL

    def resolved_brand_style(self) -> ThumbnailBrandStyle:
        """Build the thumbnail brand style from ``brand_tokens``.

        Pre-conditions: ``brand_tokens`` holds values accepted by
        ``ThumbnailBrandStyle``. Post-conditions: returns a populated
        ``ThumbnailBrandStyle``. Raises: ImageDataError when the tokens are
        not valid brand style tokens.
        """
        tokens = dict(self.brand_tokens)
        try:
            validator = getattr(ThumbnailBrandStyle, "model_validate", None)
            if callable(validator):
                return cast(ThumbnailBrandStyle, validator(tokens))
            return ThumbnailBrandStyle(**tokens)
        except (ValidationError, ValueError, TypeError) as exc:
            raise ImageDataError(
                "brand_tokens are not valid thumbnail brand style tokens"
            ) from exc


class ScriptScene(_StrictModel):
    """One scene of a short script as consumed by the image stage.

    Pre-conditions: unknown fields are tolerated and ignored.
    Post-conditions: ``scene_number`` is positive and ``visual_prompt`` is
    non-empty.
    """

    model_config = ConfigDict(
        extra="ignore", frozen=True, str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    scene_number: int = Field(..., ge=1)
    visual_prompt: str = Field(..., min_length=1)
    narration: str = ""
    duration_sec: int = Field(default=0, ge=0)


class ShortScriptPayload(_StrictModel):
    """The script document handed to the image stage.

    Pre-conditions: unknown fields are tolerated and ignored.
    Post-conditions: at least one scene is present and scene numbers are
    unique.
    """

    model_config = ConfigDict(
        extra="ignore", frozen=True, str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    title: str = ""
    hook: str = ""
    thumbnail_prompt: str = ""
    scenes: list[ScriptScene] = Field(..., min_length=1)

    @model_validator(mode="after")
    def _reject_duplicate_scenes(self) -> ShortScriptPayload:
        """Reject scripts that declare the same scene number twice.

        Pre-conditions: ``scenes`` is non-empty. Post-conditions: returns
        ``self`` when every scene number is unique. Raises: ValueError when a
        scene number is duplicated.
        """
        seen: set[int] = set()
        for scene in self.scenes:
            if scene.scene_number in seen:
                raise ValueError(
                    f"duplicate scene_number {scene.scene_number} in script payload"
                )
            seen.add(scene.scene_number)
        return self


class OutputArtifactMeta(_StrictModel):
    """Integrity metadata for one uploaded artefact.

    Pre-conditions: the artefact exists locally and has been hashed.
    Post-conditions: ``key`` is a hardened S3 key and ``size_bytes`` is
    non-negative.
    """

    key: str
    sha256: str
    size_bytes: int = Field(..., ge=0)

    @field_validator("key")
    @classmethod
    def _validate_key(cls, value: str) -> str:
        """Harden the artefact S3 key.

        Pre-conditions: ``value`` is the raw artefact key. Post-conditions:
        returns the validated key. Raises: ConfigValidationError on a
        violation of the S3 key policy.
        """
        return validate_s3_key(value, field_name="key")


class StageResultPayload(_StrictModel):
    """The result document published by a completed image stage.

    Pre-conditions: the stage has finished and its resources were measured.
    Post-conditions: durations and memory figures are non-negative and
    outputs are keyed by artefact name.
    """

    exit_code: int
    duration_seconds: float = Field(..., ge=0.0)
    peak_memory_gib: float = Field(..., ge=0.0)
    model_used: str
    outputs: dict[str, OutputArtifactMeta] = Field(default_factory=dict)


class ProgressEvent(_StrictModel):
    """A single streamed progress observation emitted during generation.

    Pre-conditions: the stage is actively denoising. Post-conditions: scene,
    step and metrics are non-negative and ``total_steps`` is at least one.
    """

    type: Literal["progress"] = "progress"
    stage: Literal["image"] = "image"
    scene: int = Field(..., ge=0)
    step: int = Field(..., ge=0)
    total_steps: int = Field(..., ge=1)
    mem_gib: float = Field(default=0.0, ge=0.0)
    elapsed_sec: float = Field(default=0.0, ge=0.0)


def compose_flux_prompt(base_prompt: str, flux_style_anchor: str) -> str:
    """Compose the final FLUX prompt from a base prompt and style anchor.

    Pre-conditions: ``base_prompt`` carries the scene description and
    ``flux_style_anchor`` is an optional style suffix. Post-conditions:
    returns a comma-joined prompt that appends the anchor only when it is not
    already present case-insensitively and always appends the vertical aspect
    suffix. Raises: ImageDataError when ``base_prompt`` is blank.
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


__all__ = [
    "DEFAULT_GUIDANCE_SCALE",
    "DEFAULT_MODEL_FLUX1_SCHNELL",
    "DEFAULT_MODEL_FLUX2_KLEIN",
    "DEFAULT_NUM_INFERENCE_STEPS",
    "FORBIDDEN_SPEC_KEYS",
    "_FLUX_ASPECT_SUFFIX",
    "_FALSE_LITERALS",
    "_MODEL_TIER_ALIASES",
    "_StrictModel",
    "_TRUE_LITERALS",
    "_assert_no_forbidden_keys",
    "ContainerEnvConfig",
    "ImageBackendKind",
    "ImageStageInputs",
    "ImageStageOutputs",
    "ImageStageSpec",
    "OutputArtifactMeta",
    "ProgressEvent",
    "ScriptScene",
    "ShortScriptPayload",
    "StageResultPayload",
    "compose_flux_prompt",
    "validate_s3_key",
]
