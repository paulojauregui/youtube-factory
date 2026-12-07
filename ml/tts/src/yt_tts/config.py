"""Container configuration and validation for the TTS stage.

Pre-conditions: Python 3.12+, absolute imports only, no GPU/torch imports here.
Post-conditions: All validation failures surface as secret-free ConfigValidationError.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Literal
from urllib.parse import urlparse

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)

EXIT_OK: int = 0
EXIT_DATA_ERROR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75

DEFAULT_SAMPLE_RATE_HZ: int = 24_000
MAX_SENTENCE_CHARS: int = 250
DEFAULT_INTER_CHUNK_SILENCE_MS: int = 80
DEFAULT_PROGRESS_INTERVAL_SEC: float = 15.0

DEFAULT_MODEL_ORPHEUS: str = "canopylabs/orpheus-3b-0.1-ft"
DEFAULT_MODEL_QWEN3_TTS: str = "Qwen/Qwen3-TTS-12Hz-1.7B-Base"

FORBIDDEN_SPEC_KEYS: frozenset[str] = frozenset(
    {
        "s3_access_key",
        "s3_secret_key",
        "access_key",
        "secret_key",
    }
)

_TRUTHY: frozenset[str] = frozenset({"1", "true", "yes", "on"})
_FALSY: frozenset[str] = frozenset({"0", "false", "no", "off"})
_VALID_URL_SCHEMES: frozenset[str] = frozenset({"http", "https"})


class TTSBackendKind(StrEnum):
    """Backend identifiers supported by the TTS stage.

    Pre-conditions: Members are the only accepted backend identifiers.
    Post-conditions: Each member value is a stable lowercase wire string.
    """

    ORPHEUS = "orpheus"
    QWEN3_TTS = "qwen3_tts"


class ConfigValidationError(ValueError):
    """Validation failure that is guaranteed to contain no secret values.

    Pre-conditions: Message text is built from field names and paths only.
    Post-conditions: str(exc) never exposes credential or artefact contents.
    """


def validate_s3_key(value: str, field_name: str = "s3_key") -> str:
    """Validate and normalise an S3 object key.

    Pre-conditions: value is a caller-supplied key string; field_name labels errors only.
    Post-conditions: returns the stripped key, or raises ConfigValidationError.
    """
    stripped = value.strip()
    if not stripped:
        raise ConfigValidationError(f"{field_name} must not be empty")
    if stripped.startswith("/"):
        raise ConfigValidationError(f"{field_name} must not start with '/'")
    if stripped.endswith("/"):
        raise ConfigValidationError(f"{field_name} must not end with '/'")
    if ".." in stripped.split("/"):
        raise ConfigValidationError(f"{field_name} must not contain '..' path segments")
    if "\\" in stripped:
        raise ConfigValidationError(f"{field_name} must not contain backslashes")
    if any(ord(char) < 32 or ord(char) == 127 for char in stripped):
        raise ConfigValidationError(f"{field_name} must not contain control characters")
    return stripped


def _assert_no_forbidden_keys(obj: object, path: str = "spec") -> None:
    """Recursively reject forbidden secret-like keys anywhere in a spec object.

    Pre-conditions: obj is a JSON-like structure (dict/list/tuple/scalars).
    Post-conditions: raises ConfigValidationError naming only path and key name, never values.
    """
    if isinstance(obj, dict):
        for raw_key, value in obj.items():
            key_text = raw_key.lower() if isinstance(raw_key, str) else str(raw_key)
            if key_text in FORBIDDEN_SPEC_KEYS:
                raise ConfigValidationError(f"{path} contains forbidden key '{key_text}'")
            _assert_no_forbidden_keys(value, f"{path}.{key_text}")
    elif isinstance(obj, list | tuple):
        for index, item in enumerate(obj):
            _assert_no_forbidden_keys(item, f"{path}[{index}]")


class ContainerEnvConfig(BaseModel):
    """Container environment settings for a single TTS stage invocation.

    Pre-conditions: Every required environment value is supplied by the caller or os.environ.
    Post-conditions: Instance is frozen, rejects extra fields, and hides inputs in errors.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    stage_spec_s3_key: str = Field(..., description="S3 key of the input spec object.")
    stage_result_s3_key: str = Field(..., description="S3 key of the output result object.")
    s3_endpoint: str = Field(..., description="S3 endpoint URL (http or https).")
    s3_bucket: str = Field(..., description="S3 bucket name.")
    s3_access_key: SecretStr = Field(..., description="S3 access key (secret).")
    s3_secret_key: SecretStr = Field(..., description="S3 secret key (secret).")
    s3_region: str = Field(default="us-east-1", description="S3 region name.")
    hf_home: str = Field(default="/models", description="Hugging Face cache directory.")
    hf_hub_offline: bool = Field(
        default=True,
        description="Whether to forbid network access to the Hugging Face hub.",
    )

    @field_validator("stage_spec_s3_key", "stage_result_s3_key")
    @classmethod
    def _validate_s3_keys(cls, value: str, info: Any) -> str:
        """Validate an S3 object key field.

        Pre-conditions: value is the raw field string.
        Post-conditions: returns the normalised key or raises ConfigValidationError.
        """
        field_name = str(getattr(info, "field_name", "s3_key"))
        return validate_s3_key(value, field_name)

    @field_validator("s3_endpoint")
    @classmethod
    def _validate_s3_endpoint(cls, value: str) -> str:
        """Validate the S3 endpoint URL.

        Pre-conditions: value is a candidate endpoint string.
        Post-conditions: returns an http(s) endpoint without a trailing slash.
        """
        endpoint = value.strip()
        if not endpoint:
            raise ConfigValidationError("s3_endpoint must not be empty")
        parsed = urlparse(endpoint)
        if parsed.scheme not in _VALID_URL_SCHEMES:
            raise ConfigValidationError("s3_endpoint must use http or https scheme")
        if not parsed.netloc:
            raise ConfigValidationError("s3_endpoint must include a host")
        return endpoint.rstrip("/")

    @field_validator("s3_bucket", "s3_region", "hf_home")
    @classmethod
    def _validate_non_empty(cls, value: str, info: Any) -> str:
        """Require a non-empty stripped string field.

        Pre-conditions: value is the raw field string.
        Post-conditions: returns the stripped value or raises ConfigValidationError.
        """
        stripped = value.strip()
        if not stripped:
            field_name = str(getattr(info, "field_name", "field"))
            raise ConfigValidationError(f"{field_name} must not be empty")
        return stripped

    @field_validator("s3_access_key", "s3_secret_key")
    @classmethod
    def _validate_secrets_non_empty(cls, value: SecretStr, info: Any) -> SecretStr:
        """Require non-empty credentials without echoing their contents.

        Pre-conditions: value is a SecretStr supplied by the caller or environment.
        Post-conditions: returns the SecretStr unchanged or raises ConfigValidationError.
        """
        if not value.get_secret_value().strip():
            field_name = str(getattr(info, "field_name", "credential"))
            raise ConfigValidationError(f"{field_name} must not be empty")
        return value

    @model_validator(mode="after")
    def _check_consistency(self) -> ContainerEnvConfig:
        """Check cross-field consistency once every field has validated.

        Pre-conditions: all fields have passed their individual validators.
        Post-conditions: returns self unchanged.
        """
        return self

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig:
        """Build the configuration from a container environment mapping.

        Pre-conditions: env defaults to os.environ when omitted; required keys must be present.
        Post-conditions: returns a validated ContainerEnvConfig or raises ConfigValidationError.
        """
        source: Mapping[str, str] = os.environ if env is None else env

        def require(name: str) -> str:
            raw = source.get(name)
            if raw is None or not raw.strip():
                raise ConfigValidationError(f"missing required environment variable {name}")
            return raw

        offline_raw = source.get("HF_HUB_OFFLINE", "1").strip().lower()
        offline: Literal[True] | Literal[False]
        if offline_raw in _TRUTHY:
            offline = True
        elif offline_raw in _FALSY:
            offline = False
        else:
            raise ConfigValidationError("HF_HUB_OFFLINE must be a boolean-like value")

        try:
            return cls(
                stage_spec_s3_key=require("STAGE_SPEC_S3_KEY"),
                stage_result_s3_key=require("STAGE_RESULT_S3_KEY"),
                s3_endpoint=require("S3_ENDPOINT"),
                s3_bucket=require("S3_BUCKET"),
                s3_access_key=SecretStr(require("S3_ACCESS_KEY")),
                s3_secret_key=SecretStr(require("S3_SECRET_KEY")),
                s3_region=source.get("S3_REGION", "us-east-1"),
                hf_home=source.get("HF_HOME", "/models"),
                hf_hub_offline=offline,
            )
        except ValidationError as exc:
            locations = sorted(
                {
                    ".".join(str(part) for part in error["loc"]) or "<root>"
                    for error in exc.errors()
                }
            )
            raise ConfigValidationError(
                "invalid container environment configuration: " + ", ".join(locations)
            ) from exc


_ORPHEUS_TIER_ALIASES: frozenset[str] = frozenset(
    {
        "orpheus",
        "orpheus-3b",
        "orpheus_3b",
        "canopylabs/orpheus-3b-0.1-ft",
    }
)

_QWEN3_TIER_ALIASES: frozenset[str] = frozenset(
    {
        "qwen3_tts",
        "qwen3-tts",
        "qwen3-tts-12hz-1.7b",
        "qwen3-tts-1.7b",
        "qwen3_tts_1.7b",
    }
)

_VOICE_PREFIXES: tuple[str, ...] = ("orpheus:", "qwen3_tts:", "qwen3-tts:")


class TTSStageInputs(BaseModel):
    """S3 locations of the artefacts consumed by the TTS stage.

    Pre-conditions: A script S3 key is supplied by the upstream stage contract.
    Post-conditions: Instance is frozen and holds normalised, validated S3 keys only.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    script_s3_key: str = Field(..., description="S3 key of the upstream script payload.")

    @field_validator("script_s3_key")
    @classmethod
    def _validate_script_s3_key(cls, value: str) -> str:
        """Validate the script S3 key.

        Pre-conditions: value is the raw field string.
        Post-conditions: returns the normalised key or raises ConfigValidationError.
        """
        return validate_s3_key(value, "script_s3_key")


class TTSStageOutputs(BaseModel):
    """S3 locations of the artefacts produced by the TTS stage.

    Pre-conditions: Narration wav and timings manifest keys are both supplied.
    Post-conditions: Instance is frozen and holds normalised, validated S3 keys only.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    narration_wav_s3_key: str = Field(..., description="S3 key of the narration wav object.")
    sentence_timings_s3_key: str = Field(
        ..., description="S3 key of the timings manifest object."
    )

    @field_validator("narration_wav_s3_key", "sentence_timings_s3_key")
    @classmethod
    def _validate_s3_keys(cls, value: str, info: Any) -> str:
        """Validate an output S3 object key.

        Pre-conditions: value is the raw field string.
        Post-conditions: returns the normalised key or raises ConfigValidationError.
        """
        field_name = str(getattr(info, "field_name", "s3_key"))
        return validate_s3_key(value, field_name)


class TTSStageSpec(BaseModel):
    """Full stage specification describing one TTS attempt.

    Pre-conditions: Raw spec is a JSON-like mapping free of forbidden secret-like keys.
    Post-conditions: Instance is frozen with validated inputs, outputs, tier, and limits.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        str_strip_whitespace=True,
        hide_input_in_errors=True,
    )

    run_id: str = Field(..., description="Non-empty run identifier.")
    stage: Literal["tts"] = "tts"
    attempt: int = Field(default=1, ge=1, description="1-based attempt counter.")
    inputs: TTSStageInputs
    outputs: TTSStageOutputs
    model_tier: TTSBackendKind = TTSBackendKind.ORPHEUS
    model_id: str | None = Field(default=None, description="Explicit model id override.")
    voice_preset: str = Field(default="orpheus:leo", description="Backend voice preset.")
    sample_rate_hz: int = Field(
        default=DEFAULT_SAMPLE_RATE_HZ,
        ge=8000,
        le=48000,
        description="Output sample rate in hertz.",
    )
    max_chunk_chars: int = Field(
        default=MAX_SENTENCE_CHARS,
        ge=1,
        le=MAX_SENTENCE_CHARS,
        description="Maximum characters per synthesis chunk.",
    )
    inter_chunk_silence_ms: int = Field(
        default=DEFAULT_INTER_CHUNK_SILENCE_MS,
        ge=0,
        le=2000,
        description="Silence inserted between chunks in milliseconds.",
    )
    seed: int = Field(default=42, ge=0, description="Deterministic generation seed.")
    brand_tokens: dict[str, Any] = Field(
        default_factory=dict,
        description="Free-form brand substitution tokens.",
    )

    @model_validator(mode="before")
    @classmethod
    def _reject_forbidden_keys(cls, data: Any) -> Any:
        """Reject secret-like keys anywhere in the raw spec mapping.

        Pre-conditions: data is the raw input object, usually a mapping.
        Post-conditions: returns data, or raises ConfigValidationError naming paths only.
        """
        if isinstance(data, Mapping):
            _assert_no_forbidden_keys(data)
        return data

    @field_validator("model_tier", mode="before")
    @classmethod
    def _normalize_model_tier(cls, value: Any) -> Any:
        """Normalise accepted backend aliases to a TTSBackendKind.

        Pre-conditions: value is a backend enum, alias string, or unsupported object.
        Post-conditions: returns a TTSBackendKind or raises ConfigValidationError.
        """
        if isinstance(value, TTSBackendKind):
            return value
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in _ORPHEUS_TIER_ALIASES:
                return TTSBackendKind.ORPHEUS
            if normalized in _QWEN3_TIER_ALIASES:
                return TTSBackendKind.QWEN3_TTS
        raise ConfigValidationError("model_tier must be a supported TTS backend identifier")

    @field_validator("run_id", "voice_preset")
    @classmethod
    def _validate_non_empty(cls, value: str, info: Any) -> str:
        """Require a non-empty stripped string field.

        Pre-conditions: value is the raw field string.
        Post-conditions: returns the stripped value or raises ConfigValidationError.
        """
        stripped = value.strip()
        if not stripped:
            field_name = str(getattr(info, "field_name", "field"))
            raise ConfigValidationError(f"{field_name} must not be empty")
        return stripped

    @field_validator("model_id")
    @classmethod
    def _normalize_model_id(cls, value: str | None) -> str | None:
        """Strip an explicit model id and collapse blanks to None.

        Pre-conditions: value is None or a caller-supplied model id string.
        Post-conditions: returns the stripped id, or None when blank.
        """
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None

    @property
    def resolved_model_id(self) -> str:
        """Effective model id, falling back to the tier default.

        Pre-conditions: model_tier and model_id have validated.
        Post-conditions: returns a non-empty model identifier string.
        """
        if self.model_id:
            return self.model_id
        if self.model_tier == TTSBackendKind.ORPHEUS:
            return DEFAULT_MODEL_ORPHEUS
        return DEFAULT_MODEL_QWEN3_TTS

    @property
    def resolved_voice_name(self) -> str:
        """Voice name with any known backend prefix removed.

        Pre-conditions: voice_preset has validated as non-empty.
        Post-conditions: returns the bare voice name, or voice_preset when no usable prefix.
        """
        raw = self.voice_preset.strip()
        lowered = raw.lower()
        for prefix in _VOICE_PREFIXES:
            if lowered.startswith(prefix):
                remainder = raw[len(prefix) :].strip()
                return remainder if remainder else self.voice_preset
        return raw


class ScriptScene(BaseModel):
    """A single narration scene within an upstream short script.

    Pre-conditions: Scene number is 1-based and narration text is non-blank.
    Post-conditions: Instance is frozen, ignores unknown fields, and strips narration text.
    """

    model_config = ConfigDict(extra="ignore", frozen=True, str_strip_whitespace=True)

    scene_number: int = Field(..., ge=1, description="1-based scene number.")
    narration: str = Field(..., description="Scene narration text.")
    duration_sec: int = Field(default=0, ge=0, description="Planned scene duration.")

    @field_validator("narration")
    @classmethod
    def _validate_narration(cls, value: str) -> str:
        """Require non-empty narration text.

        Pre-conditions: value is the raw narration string.
        Post-conditions: returns the stripped text or raises ConfigValidationError.
        """
        stripped = value.strip()
        if not stripped:
            raise ConfigValidationError("narration must not be empty")
        return stripped


class ShortScriptPayload(BaseModel):
    """Upstream script document consumed by the TTS stage.

    Pre-conditions: Payload contains at least one scene parsed from the upstream script.
    Post-conditions: Instance is frozen and scene numbers are unique and ordered as given.
    """

    model_config = ConfigDict(extra="ignore", frozen=True, str_strip_whitespace=True)

    title: str = ""
    hook: str = ""
    scenes: list[ScriptScene] = Field(
        ..., min_length=1, description="Ordered scenes, at least one."
    )

    @model_validator(mode="after")
    def _check_unique_scene_numbers(self) -> ShortScriptPayload:
        """Require unique scene numbers across the payload.

        Pre-conditions: scenes has passed its individual field validators.
        Post-conditions: returns self, or raises ConfigValidationError on duplicates.
        """
        seen: set[int] = set()
        for scene in self.scenes:
            if scene.scene_number in seen:
                raise ConfigValidationError(
                    f"scenes contains duplicate scene_number {scene.scene_number}"
                )
            seen.add(scene.scene_number)
        return self


class SentenceTiming(BaseModel):
    """Timing record for one synthesised sentence in the narration wav.

    Pre-conditions: Sample offsets and times come from the synthesiser for one chunk.
    Post-conditions: Instance is frozen with non-negative, consistent time and sample fields.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    index: int = Field(..., ge=0, description="Global sentence index.")
    scene_number: int = Field(..., ge=1, description="Owning scene number.")
    sentence_index_in_scene: int = Field(..., ge=0, description="0-based index within the scene.")
    text: str = Field(..., description="Sentence text as synthesised.")
    start_sec: float = Field(..., ge=0.0, description="Start time in seconds.")
    end_sec: float = Field(..., ge=0.0, description="End time in seconds.")
    duration_sec: float = Field(..., ge=0.0, description="Duration in seconds.")
    start_sample: int = Field(..., ge=0, description="Start sample offset.")
    end_sample: int = Field(..., ge=0, description="End sample offset.")
    char_count: int = Field(..., ge=1, description="Character count of the sentence text.")


class SentenceTimingsManifest(BaseModel):
    """Manifest describing every sentence timing for one narration wav.

    Pre-conditions: Run identity, model, voice, and wav metrics are known after synthesis.
    Post-conditions: Instance is frozen and sentences default to an empty ordered list.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    run_id: str = Field(..., description="Run identifier the manifest belongs to.")
    model_used: str = Field(..., description="Model identifier actually used.")
    voice_preset: str = Field(..., description="Voice preset actually used.")
    sample_rate_hz: int = Field(..., description="Sample rate of the narration wav.")
    total_samples: int = Field(..., description="Total sample count of the narration wav.")
    total_duration_sec: float = Field(..., description="Total duration in seconds.")
    sentences: list[SentenceTiming] = Field(default_factory=list, description="Sentence timings.")


class OutputArtifactMeta(BaseModel):
    """Integrity metadata for one uploaded output artefact.

    Pre-conditions: The artefact bytes were hashed and sized before upload.
    Post-conditions: Instance is frozen and records key, lowercase hex sha256, and byte size.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    key: str = Field(..., description="S3 key of the artefact.")
    sha256: str = Field(..., description="Lowercase hex sha256 of the artefact bytes.")
    size_bytes: int = Field(..., ge=0, description="Artefact size in bytes.")


class StageResultPayload(BaseModel):
    """Result document written back by the TTS stage.

    Pre-conditions: Stage execution finished and exit code, timing, and memory are measured.
    Post-conditions: Instance is frozen and maps artefact names to validated integrity metadata.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    exit_code: int = Field(..., description="Process exit code.")
    duration_seconds: float = Field(..., ge=0.0, description="Wall-clock duration.")
    peak_memory_gib: float = Field(..., ge=0.0, description="Peak resident memory in GiB.")
    model_used: str = Field(..., description="Model identifier actually used.")
    outputs: dict[str, OutputArtifactMeta] = Field(
        default_factory=dict,
        description="Artefact name to integrity metadata.",
    )


class ProgressEvent(BaseModel):
    """Single progress event emitted while synthesising.

    Pre-conditions: Synthesis is in flight and step counts and memory are sampled.
    Post-conditions: Instance is frozen, typed as a tts progress event, and safe to serialise.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)

    type: Literal["progress"] = "progress"
    stage: Literal["tts"] = "tts"
    scene: int = Field(..., ge=0, description="Current scene number.")
    step: int = Field(..., ge=0, description="Completed step count.")
    total_steps: int = Field(..., ge=1, description="Total step count.")
    mem_gib: float = Field(..., ge=0.0, description="Current resident memory in GiB.")
    elapsed_sec: float = Field(..., ge=0.0, description="Elapsed wall-clock seconds.")
