"""S3 object access and manifest-building helpers for the TTS stage.

Pre-conditions: Python 3.12+, absolute imports only; boto3 is importable and every
container credential comes from a validated ``ContainerEnvConfig``. Callers supply only
validated S3 keys and already-parsed pydantic models.
Post-conditions: object storage is reached through the ``ObjectStore`` protocol, every S3 or
validation failure surfaces as a typed TTSStageError carrying a stable exit code, and
progress lines plus sentence-timing and stage-result manifests are built deterministically
without ever echoing credentials or payload values.
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Protocol, TextIO

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from yt_tts.backends import _host_memory_gib
from yt_tts.chunking import TextChunk
from yt_tts.config import (
    EXIT_OK,
    ConfigValidationError,
    ContainerEnvConfig,
    OutputArtifactMeta,
    ProgressEvent,
    SentenceTiming,
    SentenceTimingsManifest,
    ShortScriptPayload,
    StageResultPayload,
    TTSStageSpec,
    validate_s3_key,
)
from yt_tts.errors import TTSDataError, TTSTransientError

_MISSING_OBJECT_CODES: frozenset[str] = frozenset(
    {"NoSuchKey", "404", "NotFound", "NoSuchBucket"}
)


class ObjectStore(Protocol):
    """Minimal object-storage contract: real S3 in production, fakes in tests.

    Pre-conditions: implementations are safe to share across chunks of one run.
    Post-conditions: every method accepts only validated keys and never exposes credentials.
    """

    def get_bytes(self, key: str) -> bytes:
        """Return the full object bytes for ``key`` or raise TTSStageError.

        Pre-conditions: key is a validated object key; the caller holds read access.
        Post-conditions: returns complete, untruncated bytes; missing objects raise
        TTSDataError and transport failures raise TTSTransientError.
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

        Pre-conditions: key is validated, data is the complete payload, metadata is
        secret-free; re-storing the same key is acceptable.
        Post-conditions: the object is durably readable and the returned meta reports its
        size, digest and content type consistent with what was written.
        """
        ...


class Boto3ObjectStore:
    """ObjectStore implementation backed by a path-style s3v4 boto3 client.

    Pre-conditions: env_cfg is a validated ContainerEnvConfig with a reachable endpoint and
    non-empty credentials, or s3_client is injected for tests.
    Post-conditions: satisfies the ObjectStore protocol, maps boto3 failures to typed stage
    errors, and keeps credentials out of logs, messages and exception chains.
    """

    def __init__(self, env_cfg: ContainerEnvConfig, s3_client: Any = None) -> None:
        """Build or accept an S3 client bound to the container environment.

        Pre-conditions: env_cfg is validated; s3_client may be injected for tests.
        Post-conditions: holds a client and never logs or echoes credentials.
        """
        self._env_cfg = env_cfg
        self._client: Any = self._build_client(env_cfg) if s3_client is None else s3_client

    @staticmethod
    def _build_client(env_cfg: ContainerEnvConfig) -> Any:
        """Create a path-style s3v4 client, degrading gracefully on older botocore.

        Pre-conditions: env_cfg carries a reachable endpoint and non-empty credentials.
        Post-conditions: returns a boto3 S3 client with bounded timeouts and retries.
        """
        try:
            client_config: Config = Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=10,
                read_timeout=60,
                retries={"max_attempts": 3, "mode": "standard"},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            )
        except TypeError:
            client_config = Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=10,
                read_timeout=60,
                retries={"max_attempts": 3, "mode": "standard"},
            )
        credentials = (
            env_cfg.s3_access_key.get_secret_value(),
            env_cfg.s3_secret_key.get_secret_value(),
        )
        return boto3.client(
            "s3",
            endpoint_url=env_cfg.s3_endpoint,
            region_name=env_cfg.s3_region,
            aws_access_key_id=credentials[0],
            aws_secret_access_key=credentials[1],
            config=client_config,
        )

    def get_bytes(self, key: str) -> bytes:
        """Fetch an object's bytes, mapping failures to typed stage errors.

        Pre-conditions: key is caller-supplied; the bucket comes from the env config.
        Post-conditions: returns raw bytes, or raises TTSDataError for a bad or missing key
        and TTSTransientError for transport/other S3 errors, never echoing secrets.
        """
        try:
            validated = validate_s3_key(key, "input_s3_key")
        except ConfigValidationError as exc:
            raise TTSDataError(f"invalid s3 key: {exc}") from exc
        try:
            response: dict[str, Any] = self._client.get_object(
                Bucket=self._env_cfg.s3_bucket,
                Key=validated,
            )
            body: Any = response["Body"].read()
        except ClientError as exc:
            code = self._error_code(exc)
            if code in _MISSING_OBJECT_CODES:
                raise TTSDataError(f"s3 object unavailable: {validated} ({code})") from exc
            raise TTSTransientError(f"s3 get_object failed: {validated} ({code})") from exc
        except (BotoCoreError, OSError) as exc:
            raise TTSTransientError(
                f"s3 get_object transport failure: {validated} ({type(exc).__name__})"
            ) from exc
        if not isinstance(body, bytes | bytearray | memoryview):
            raise TTSTransientError(f"s3 get_object returned an unsupported body: {validated}")
        return bytes(body)

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Upload bytes with sha256 user metadata and return integrity metadata.

        Pre-conditions: key is a valid object key; data is the complete artefact payload.
        Post-conditions: object stored with lowercased metadata including ``sha256`` and the
        returned OutputArtifactMeta matches key, digest, and size; S3 errors are transient.
        """
        try:
            validated = validate_s3_key(key, "output_s3_key")
        except ConfigValidationError as exc:
            raise TTSDataError(f"invalid s3 key: {exc}") from exc
        sha256_hex = hashlib.sha256(data).hexdigest()
        stored_metadata = {name.lower(): value for name, value in (metadata or {}).items()}
        stored_metadata["sha256"] = sha256_hex
        try:
            self._client.put_object(
                Bucket=self._env_cfg.s3_bucket,
                Key=validated,
                Body=data,
                ContentType=content_type,
                Metadata=stored_metadata,
            )
        except ClientError as exc:
            code = self._error_code(exc)
            raise TTSTransientError(f"s3 put_object failed: {validated} ({code})") from exc
        except (BotoCoreError, OSError) as exc:
            raise TTSTransientError(
                f"s3 put_object transport failure: {validated} ({type(exc).__name__})"
            ) from exc
        return OutputArtifactMeta(key=validated, sha256=sha256_hex, size_bytes=len(data))

    @staticmethod
    def _error_code(exc: ClientError) -> str:
        """Extract the S3 error code without touching request credentials.

        Pre-conditions: exc is a raised ClientError.
        Post-conditions: returns a short code string, or the exception class name if absent.
        """
        response: Any = getattr(exc, "response", None)
        if isinstance(response, Mapping):
            error = response.get("Error")
            if isinstance(error, Mapping):
                code = error.get("Code")
                if isinstance(code, str) and code.strip():
                    return code.strip()
        return type(exc).__name__


def emit_progress(event: ProgressEvent, stream: TextIO) -> None:
    """Write one progress event as a single JSON line and flush it.

    Pre-conditions: stream is a writable text stream; event is a validated ProgressEvent.
    Post-conditions: exactly one newline-terminated JSON line has been flushed to stream.
    """
    stream.write(event.model_dump_json() + "\n")
    stream.flush()


def make_progress_reporter(
    total_steps: int,
    stream: TextIO | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> Callable[[int, int], None]:
    """Build a callback that emits one progress JSON line per completed step.

    Pre-conditions: total_steps >= 1; stream defaults to stderr when omitted.
    Post-conditions: the returned callback accepts (scene, step) and writes one ProgressEvent
    per invocation carrying the current memory reading and monotonic elapsed seconds.
    """
    if total_steps < 1:
        raise TTSDataError("total_steps must be >= 1")
    destination: TextIO = sys.stderr if stream is None else stream
    started = clock()

    def report(scene: int, step: int) -> None:
        """Emit one progress event for the given scene and completed step count."""
        emit_progress(
            ProgressEvent(
                scene=scene,
                step=step,
                total_steps=total_steps,
                mem_gib=max(0.0, _host_memory_gib()),
                elapsed_sec=max(0.0, clock() - started),
            ),
            destination,
        )

    return report


def parse_stage_spec(raw: bytes) -> TTSStageSpec:
    """Parse raw JSON bytes into a validated TTS stage specification.

    Pre-conditions: raw holds UTF-8 JSON describing one stage spec.
    Post-conditions: returns a TTSStageSpec or raises TTSDataError naming only the exception
    class, never payload values.
    """
    try:
        return TTSStageSpec.model_validate_json(raw)
    except (ValidationError, ValueError, TypeError) as exc:
        raise TTSDataError(f"invalid stage spec: {type(exc).__name__}") from exc


def parse_script_payload(raw: bytes) -> ShortScriptPayload:
    """Parse raw JSON bytes into a validated upstream script payload.

    Pre-conditions: raw holds UTF-8 JSON describing one short script.
    Post-conditions: returns a ShortScriptPayload or raises TTSDataError naming only the
    failing exception class.
    """
    try:
        payload: Any = json.loads(raw.decode("utf-8"))
        return ShortScriptPayload.model_validate(payload)
    except (ValidationError, ValueError, UnicodeDecodeError, TypeError) as exc:
        raise TTSDataError(f"invalid script payload: {type(exc).__name__}") from exc


def build_sentence_timing(
    chunk: TextChunk,
    start_sample: int,
    end_sample: int,
    sample_rate_hz: int,
) -> SentenceTiming:
    """Build one sentence timing record from a chunk and its sample window.

    Pre-conditions: chunk is a produced TextChunk; 0 <= start_sample <= end_sample;
    sample_rate_hz > 0.
    Post-conditions: returns a SentenceTiming whose second offsets derive from the sample
    window and whose char_count matches the chunk text length.
    """
    if sample_rate_hz <= 0:
        raise TTSDataError("sample_rate_hz must be > 0")
    if start_sample < 0 or end_sample < start_sample:
        raise TTSDataError("invalid sentence sample window")
    if not chunk.text:
        raise TTSDataError("sentence text must not be empty")
    start_sec = start_sample / float(sample_rate_hz)
    end_sec = end_sample / float(sample_rate_hz)
    return SentenceTiming(
        index=chunk.index,
        scene_number=chunk.scene_number,
        sentence_index_in_scene=chunk.sentence_index_in_scene,
        text=chunk.text,
        start_sec=start_sec,
        end_sec=end_sec,
        duration_sec=max(0.0, end_sec - start_sec),
        start_sample=start_sample,
        end_sample=end_sample,
        char_count=len(chunk.text),
    )


def build_timings_manifest(
    spec: TTSStageSpec,
    model_used: str,
    sample_rate_hz: int,
    sentences: Sequence[SentenceTiming],
) -> SentenceTimingsManifest:
    """Assemble the sentence timings manifest for one narration wav.

    Pre-conditions: sentences are ordered by global index; sample_rate_hz > 0.
    Post-conditions: returns a manifest whose total_samples and total_duration_sec match the
    last sentence window (zero when the list is empty).
    """
    total_samples = max((item.end_sample for item in sentences), default=0)
    return SentenceTimingsManifest(
        run_id=spec.run_id,
        model_used=model_used,
        voice_preset=spec.voice_preset,
        sample_rate_hz=sample_rate_hz,
        total_samples=total_samples,
        total_duration_sec=total_samples / float(sample_rate_hz) if sample_rate_hz > 0 else 0.0,
        sentences=list(sentences),
    )


def build_stage_result(
    duration_seconds: float,
    peak_memory_gib: float,
    model_used: str,
    outputs: Mapping[str, OutputArtifactMeta],
    exit_code: int = EXIT_OK,
) -> StageResultPayload:
    """Build the stage result document written back to S3.

    Pre-conditions: duration_seconds >= 0; peak_memory_gib >= 0; outputs maps artefact names to
    integrity metadata.
    Post-conditions: returns a StageResultPayload carrying the supplied exit code, defaulting
    to EXIT_OK.
    """
    return StageResultPayload(
        exit_code=exit_code,
        duration_seconds=max(0.0, duration_seconds),
        peak_memory_gib=max(0.0, peak_memory_gib),
        model_used=model_used,
        outputs=dict(outputs),
    )


__all__ = [
    "Boto3ObjectStore",
    "ObjectStore",
    "build_sentence_timing",
    "build_stage_result",
    "build_timings_manifest",
    "emit_progress",
    "make_progress_reporter",
    "parse_script_payload",
    "parse_stage_spec",
]
