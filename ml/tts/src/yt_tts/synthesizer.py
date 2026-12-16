"""Deterministic narration chunking and S3 object access for the TTS stage.

Pre-conditions: Python 3.12+, absolute imports only; no torch/transformers import at module
scope (model loading is deferred to the backend layer) and no GPU access from this module.
Post-conditions: chunking is deterministic and lossless for non-whitespace characters; every
S3 or validation failure surfaces as a typed TTSStageError carrying a stable exit code.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import sys
import time
import wave
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, TextIO

import boto3
import numpy as np
import numpy.typing as npt
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from yt_tts.config import (
    EXIT_DATA_ERROR,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    MAX_SENTENCE_CHARS,
    ConfigValidationError,
    ContainerEnvConfig,
    OutputArtifactMeta,
    ProgressEvent,
    SentenceTiming,
    SentenceTimingsManifest,
    ShortScriptPayload,
    StageResultPayload,
    TTSBackendKind,
    TTSStageSpec,
    validate_s3_key,
)

_MISSING_OBJECT_CODES: frozenset[str] = frozenset(
    {"NoSuchKey", "404", "NotFound", "NoSuchBucket"}
)
_SENTENCE_TERMINATOR_RE: re.Pattern[str] = re.compile(r"""([.!?]["')\]]*)\s+""")
_CLAUSE_DELIMITERS: frozenset[str] = frozenset({";", ":", ",", "\u2014"})
_DASH_DELIMITER: str = " - "
_OOM_MARKERS: tuple[str, ...] = ("out of memory", "cudnn_status_alloc_failed")

ORPHEUS_BEGIN_OF_TEXT: int = 128000
ORPHEUS_START_OF_HUMAN: int = 128259
ORPHEUS_END_OF_TEXT: int = 128009
ORPHEUS_END_OF_HUMAN: int = 128260
ORPHEUS_START_OF_AI: int = 128261
ORPHEUS_START_OF_SPEECH: int = 128257
ORPHEUS_END_OF_SPEECH: int = 128258
ORPHEUS_AUDIO_TOKENS_START: int = 128266
ORPHEUS_SNAC_CODEBOOK_SIZE: int = 4096
ORPHEUS_SNAC_TOKENS_PER_FRAME: int = 7
ORPHEUS_PAD_TOKEN_ID: int = 128263
DEFAULT_SNAC_MODEL_ID: str = "hubertsiuzdak/snac_24khz"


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


def decode_orpheus_snac_tokens(
    token_ids: Sequence[int],
) -> tuple[list[int], list[int], list[int]]:
    """Unpack Orpheus-3B audio tokens into three 24 kHz SNAC codebook streams.

    Pre-conditions: ``token_ids`` is an integer sequence emitted after the prompt prefix.
    Post-conditions: slices after the last ``ORPHEUS_START_OF_SPEECH`` token if present,
        returns ``(layer_1, layer_2, layer_3)`` with every code clamped to ``[0, 4095]`` and
        frame ratios ``1 : 2 : 4`` before ``ORPHEUS_END_OF_SPEECH``; raises ``TTSTransientError``
        if fewer than one complete 7-token frame is present.
    """
    ints = [int(raw_tok) for raw_tok in token_ids]
    last_sos = -1
    for idx, tok in enumerate(ints):
        if tok == ORPHEUS_START_OF_SPEECH:
            last_sos = idx
    if last_sos >= 0:
        ints = ints[last_sos + 1 :]
    codes: list[int] = []
    for tok in ints:
        if tok == ORPHEUS_END_OF_SPEECH:
            break
        if tok >= ORPHEUS_AUDIO_TOKENS_START:
            codes.append(tok - ORPHEUS_AUDIO_TOKENS_START)
    n_frames = len(codes) // ORPHEUS_SNAC_TOKENS_PER_FRAME
    if n_frames <= 0:
        raise TTSTransientError("orpheus generation yielded no decodable SNAC frames")
    limit = ORPHEUS_SNAC_CODEBOOK_SIZE - 1
    layer_1: list[int] = []
    layer_2: list[int] = []
    layer_3: list[int] = []
    for frame_idx in range(n_frames):
        base = frame_idx * ORPHEUS_SNAC_TOKENS_PER_FRAME
        t0, t1, t2, t3, t4, t5, t6 = codes[base : base + ORPHEUS_SNAC_TOKENS_PER_FRAME]
        layer_1.append(max(0, min(limit, t0)))
        layer_2.append(max(0, min(limit, t1 - ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t2 - 2 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t3 - 3 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_2.append(max(0, min(limit, t4 - 4 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t5 - 5 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t6 - 6 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
    return layer_1, layer_2, layer_3


class TTSStageError(Exception):
    """Base stage failure carrying a process exit code and a secret-free message.

    Pre-conditions: message contains no credentials or raw request payloads.
    Post-conditions: instance exposes ``exit_code`` and ``message`` and chains its cause.
    """

    exit_code: int = EXIT_UNAVAILABLE

    def __init__(self, message: str, exit_code: int | None = None) -> None:
        """Store the message, optionally overriding the class-level exit code.

        Pre-conditions: message is secret-free text; exit_code is None or a valid status int.
        Post-conditions: self.message is set, self.exit_code equals exit_code when given, and
        the message is passed to the Exception base for rendering.
        """
        self.message = message
        if exit_code is not None:
            self.exit_code = exit_code
        super().__init__(message)


class TTSDataError(TTSStageError):
    """Unrecoverable input or validation failure; exit code 65.

    Pre-conditions: raised only for input the stage cannot recover from by retrying.
    Post-conditions: exit_code is EXIT_DATA_ERROR (65), signalling callers not to retry.
    """

    exit_code: int = EXIT_DATA_ERROR


class TTSTransientError(TTSStageError):
    """Retryable infrastructure failure; exit code 69.

    Pre-conditions: the failure is environmental and a rerun of the same input can succeed.
    Post-conditions: exit_code is EXIT_UNAVAILABLE (69), signalling callers to retry.
    """

    exit_code: int = EXIT_UNAVAILABLE


class TTSOutOfMemoryError(TTSStageError):
    """Memory exhaustion failure; exit code 75.

    Pre-conditions: raised only after is_oom_error classified the cause as memory exhaustion.
    Post-conditions: exit_code is EXIT_OOM (75), signalling callers to shrink or rerun.
    """

    exit_code: int = EXIT_OOM


def is_oom_error(exc: BaseException) -> bool:
    """Detect memory exhaustion anywhere in an exception chain.

    Pre-conditions: exc is a caught exception whose chain may be deep or cyclic.
    Post-conditions: returns True for TTSOutOfMemoryError/MemoryError, a class named
    OutOfMemoryError, or a RuntimeError whose text holds a known OOM marker.
    """
    seen: set[int] = set()
    pending: list[BaseException | None] = [exc]
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, TTSOutOfMemoryError | MemoryError):
            return True
        if type(current).__name__ == "OutOfMemoryError":
            return True
        if isinstance(current, RuntimeError):
            lowered = str(current).lower()
            if any(marker in lowered for marker in _OOM_MARKERS):
                return True
        pending.append(current.__cause__)
        pending.append(current.__context__)
    return False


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


class TTSBackend(Protocol):
    """Lazy inference backend contract; model loading stays out of this module.

    Pre-conditions: implementations defer heavy imports and weight loading until first use.
    Post-conditions: all members are callable in any order and are safe to query repeatedly.
    """

    @property
    def model_id(self) -> str:
        """Identifier of the model actually loaded.

        Pre-conditions: queryable before and after loading without triggering a download.
        Post-conditions: returns a non-empty, cache-safe identifier that never changes.
        """
        ...

    @property
    def sample_rate_hz(self) -> int:
        """Native sample rate produced by the backend in hertz.

        Pre-conditions: must be reported without loading weights when the value is static.
        Post-conditions: returns a positive integral hertz value matching synthesize_chunk
        output, so downstream resampling and timing math stay consistent.
        """
        ...

    def synthesize_chunk(self, text: str, voice_preset: str, seed: int) -> npt.NDArray[np.float32]:
        """Synthesise one narration chunk to mono float32 PCM samples.

        Pre-conditions: text is a non-empty validated chunk, voice_preset is an allowed
        preset, seed is deterministic; the same arguments must yield the same audio.
        Post-conditions: returns a 1-D contiguous float32 array in [-1.0, 1.0] at
        sample_rate_hz, and raises TTSOutOfMemoryError on exhaustion instead of crashing.
        """
        ...

    def peak_memory_gib(self) -> float:
        """Peak device/host memory observed so far in GiB.

        Pre-conditions: may be called before any synthesis; no reset is performed.
        Post-conditions: returns a non-negative value that is never lower than a previously
        reported peak for this instance.
        """
        ...

    def current_memory_gib(self) -> float:
        """Current device/host memory usage in GiB.

        Pre-conditions: may be called at any point in the instance lifetime.
        Post-conditions: returns a non-negative instantaneous reading, at most
        peak_memory_gib, and never raises for an unloaded model.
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


@dataclass(frozen=True)
class TextChunk:
    """One deterministic synthesis chunk with its global and per-scene positions.

    Pre-conditions: index, scene_number and sentence_index_in_scene are non-negative and
    come from the deterministic chunker; text is a non-empty stripped utterance.
    Post-conditions: immutable value object whose fields are stable for the whole run, so
    it can be hashed, compared and reused as a timing key across stages.
    """

    index: int
    scene_number: int
    sentence_index_in_scene: int
    text: str


def _split_into_clauses(sentence: str) -> list[str]:
    """Split a sentence on clause delimiters, keeping each delimiter with its left clause.

    Pre-conditions: sentence is stripped, whitespace-collapsed, non-empty text.
    Post-conditions: returns non-empty clauses preserving every non-whitespace character.
    """
    clauses: list[str] = []
    buffer: list[str] = []
    position = 0
    length = len(sentence)
    while position < length:
        delimiter: str | None = None
        if sentence[position] in _CLAUSE_DELIMITERS:
            delimiter = sentence[position]
        elif sentence.startswith(_DASH_DELIMITER, position):
            delimiter = _DASH_DELIMITER
        if delimiter is None:
            buffer.append(sentence[position])
            position += 1
            continue
        if "".join(buffer).strip():
            buffer.append(delimiter)
            clauses.append("".join(buffer).strip())
            buffer = []
        else:
            buffer.append(delimiter)
        position += len(delimiter)
    tail = "".join(buffer).strip()
    if tail:
        clauses.append(tail)
    return clauses


def _pack_clauses(clauses: list[str], max_chars: int) -> list[str]:
    """Greedily join adjacent clauses while the joined length stays within max_chars.

    Pre-conditions: clauses are stripped and non-empty; max_chars >= 1.
    Post-conditions: returns a greedy packing whose content matches the input verbatim.
    """
    packed: list[str] = []
    current = ""
    for clause in clauses:
        candidate = clause if not current else f"{current} {clause}"
        if current and len(candidate) > max_chars:
            packed.append(current)
            current = clause
        else:
            current = candidate
    if current:
        packed.append(current)
    return packed


def _wrap_words(piece: str, max_chars: int) -> list[str]:
    """Greedy word-wrap a piece into lines of at most max_chars characters when possible.

    Pre-conditions: piece is stripped, single-space text; max_chars >= 1.
    Post-conditions: preserves order and every non-whitespace character of piece.
    """
    lines: list[str] = []
    current = ""
    for word in piece.split(" "):
        if not word:
            continue
        candidate = word if not current else f"{current} {word}"
        if current and len(candidate) > max_chars:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return lines


def _hard_slice(token: str, max_chars: int) -> list[str]:
    """Hard slice an unbreakable token into max_chars-sized pieces.

    Pre-conditions: token is non-empty and max_chars >= 1.
    Post-conditions: concatenation of the result equals token exactly.
    """
    return [token[start : start + max_chars] for start in range(0, len(token), max_chars)]


def _chunk_long_sentence(sentence: str, max_chars: int) -> list[str]:
    """Reduce an over-long sentence into chunks of at most max_chars characters.

    Pre-conditions: sentence is stripped non-empty text and max_chars >= 1.
    Post-conditions: every returned chunk is non-empty, stripped, and at most max_chars long.
    """
    chunks: list[str] = []
    for clause in _pack_clauses(_split_into_clauses(sentence), max_chars):
        for line in _wrap_words(clause, max_chars):
            if len(line) <= max_chars:
                chunks.append(line)
            else:
                chunks.extend(_hard_slice(line, max_chars))
    return [chunk for chunk in (item.strip() for item in chunks) if chunk]


def _assert_chunk_invariants(collapsed: str, chunks: list[str], max_chars: int) -> None:
    """Verify chunking respected the size cap and dropped no non-whitespace characters.

    Pre-conditions: collapsed is the whitespace-collapsed input; chunks is the produced list.
    Post-conditions: returns None, or raises TTSDataError naming the breached invariant.
    """
    if "".join("".join(chunks).split()) != "".join(collapsed.split()):
        raise TTSDataError("narration chunking lost or reordered characters")
    for chunk in chunks:
        if not chunk.strip():
            raise TTSDataError("narration chunking produced an empty chunk")
        if len(chunk) > max_chars:
            raise TTSDataError("narration chunking exceeded max_chars")


def _split_sentences(collapsed: str) -> list[str]:
    """Split collapsed text on sentence terminators, keeping each terminator with its left side.

    Pre-conditions: collapsed is stripped, whitespace-collapsed, non-empty text.
    Post-conditions: returns non-empty stripped sentences whose concatenation preserves every
    non-whitespace character of collapsed in order.
    """
    parts = _SENTENCE_TERMINATOR_RE.split(collapsed)
    sentences: list[str] = []
    for position in range(0, len(parts) - 1, 2):
        sentence = (parts[position] + (parts[position + 1] or "")).strip()
        if sentence:
            sentences.append(sentence)
    tail = parts[-1].strip()
    if tail:
        sentences.append(tail)
    return sentences


def chunk_sentence_text(text: str, max_chars: int = MAX_SENTENCE_CHARS) -> list[str]:
    """Deterministically split narration text into synthesis-sized chunks.

    Pre-conditions: max_chars >= 1; text is arbitrary narration (whitespace is collapsed).
    Post-conditions: returns non-empty stripped chunks of at most max_chars characters in
    source order, losing no non-whitespace characters; blank text yields an empty list.
    """
    if max_chars < 1:
        raise TTSDataError("max_chars must be >= 1")
    collapsed = " ".join(text.split())
    if not collapsed:
        return []
    chunks: list[str] = []
    for sentence in _split_sentences(collapsed):
        if len(sentence) <= max_chars:
            chunks.append(sentence)
        else:
            chunks.extend(_chunk_long_sentence(sentence, max_chars))
    _assert_chunk_invariants(collapsed, chunks, max_chars)
    return chunks


def build_narration_chunks(
    script: ShortScriptPayload,
    max_chars: int = MAX_SENTENCE_CHARS,
) -> list[TextChunk]:
    """Build globally indexed narration chunks for an upstream script payload.

    Pre-conditions: script has at least one scene with unique scene_number values;
    max_chars >= 1.
    Post-conditions: chunks are ordered by (scene_number, position) with a global 0-based
    index and per-scene 0-based index; raises TTSDataError when nothing is chunked.
    """
    chunks: list[TextChunk] = []
    global_index = 0
    for scene in sorted(script.scenes, key=lambda item: item.scene_number):
        for local_index, piece in enumerate(chunk_sentence_text(scene.narration, max_chars)):
            chunks.append(
                TextChunk(
                    index=global_index,
                    scene_number=scene.scene_number,
                    sentence_index_in_scene=local_index,
                    text=piece,
                )
            )
            global_index += 1
    if not chunks:
        raise TTSDataError("script produced no narration chunks")
    return chunks


def normalize_chunk_audio(samples: npt.NDArray[np.float32]) -> npt.NDArray[np.float32]:
    """Normalise one backend output into a finite, clipped, 1-D float32 waveform.

    Pre-conditions: samples is an array-like of numbers, optionally shaped (1, N) or (N, 1).
    Post-conditions: returns a 1-D float32 array with values in [-1.0, 1.0] and no NaN or
    infinities; raises TTSDataError for empty, non-1-D, or non-finite input.
    """
    arr = np.asarray(samples, dtype=np.float32)
    if arr.ndim == 2 and 1 in arr.shape:
        arr = np.squeeze(arr)
    if arr.ndim != 1:
        raise TTSDataError(f"audio chunk must be 1-D, got shape {arr.shape}")
    if arr.size == 0:
        raise TTSDataError("audio chunk is empty")
    if not bool(np.all(np.isfinite(arr))):
        raise TTSDataError("audio chunk contains non-finite samples")
    return np.clip(arr, -1.0, 1.0).astype(np.float32)


def encode_pcm16_wav(samples: npt.NDArray[np.float32], sample_rate_hz: int) -> bytes:
    """Encode a mono float32 waveform as 16-bit PCM WAV bytes.

    Pre-conditions: sample_rate_hz > 0; samples is a 1-D finite float32 array.
    Post-conditions: returns a valid mono 16-bit PCM WAV byte string at sample_rate_hz;
    raises TTSDataError on a non-positive rate or malformed audio.
    """
    if sample_rate_hz <= 0:
        raise TTSDataError("sample_rate_hz must be > 0")
    arr = normalize_chunk_audio(samples)
    frames = np.round(np.clip(arr, -1.0, 1.0) * 32767.0).astype("<i2")
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as handle:
        handle.setnchannels(1)
        handle.setsampwidth(2)
        handle.setframerate(int(sample_rate_hz))
        handle.writeframes(frames.tobytes())
    return buffer.getvalue()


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


_GIB: float = float(1024**3)


def _host_memory_gib() -> float:
    """Read the process resident set size in GiB from procfs, or 0.0 when unavailable."""
    try:
        with open("/proc/self/statm", encoding="utf-8") as handle:
            fields = handle.read().split()
        resident_pages = float(fields[1])
        page_size = float(os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError):
        return 0.0
    return max(0.0, resident_pages * page_size / _GIB)


class _BaseTransformersTTSBackend:
    """Shared lazy transformers backend: deferred import, bf16 load, OOM mapping.

    Pre-conditions: subclasses are constructed with a TTSStageSpec and ContainerEnvConfig.
    Post-conditions: torch and transformers are imported only inside methods, never at module
    import time; every memory-exhaustion failure surfaces as TTSOutOfMemoryError.
    """

    def __init__(self, spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration without touching torch, transformers, or the GPU.

        Pre-conditions: spec and env_cfg are validated models.
        Post-conditions: the instance is unloaded and safe to construct on a CPU-only host.
        """
        self._spec = spec
        self._env_cfg = env_cfg
        self._model: Any = None
        self._processor: Any = None
        self._tokenizer: Any = None
        self._loaded: bool = False
        self._peak_gib: float = 0.0

    @property
    def model_id(self) -> str:
        """Identifier of the model actually loaded."""
        return self._spec.resolved_model_id

    @property
    def sample_rate_hz(self) -> int:
        """Native sample rate produced by the backend in hertz."""
        return int(self._spec.sample_rate_hz)

    @property
    def backend_kind(self) -> TTSBackendKind:
        """Backend tier this instance serves."""
        raise NotImplementedError

    @staticmethod
    def _torch() -> Any:
        """Import torch lazily so this module stays importable without the gpu extra."""
        import torch

        return torch

    @classmethod
    def _cuda_available(cls, torch: Any) -> bool:
        """Report whether a usable CUDA device exists for the lazily imported torch."""
        return bool(torch.cuda.is_available())

    def _release_memory(self, torch: Any) -> None:
        """Ask the CUDA allocator to drop cached blocks when CUDA is in use."""
        if self._cuda_available(torch):
            torch.cuda.empty_cache()

    def _load_kwargs(self, torch: Any) -> dict[str, Any]:
        """Return the shared from_pretrained options for an offline bf16 load."""
        return {
            "torch_dtype": torch.bfloat16,
            "local_files_only": self._env_cfg.hf_hub_offline,
            "cache_dir": resolve_hf_cache_dir(self._env_cfg.hf_home),
        }

    def _uses_processor(self) -> bool:
        """Whether this backend loads an AutoProcessor instead of a bare tokenizer."""
        return False

    def _ensure_loaded(self) -> None:
        """Load tokenizer/processor and model once, mapping OOM to a typed stage error.

        Pre-conditions: the model weights are reachable from the HF cache or hub.
        Post-conditions: model and tokenizer attributes are populated and _loaded is True;
        memory exhaustion raises TTSOutOfMemoryError after the allocator cache is released.
        """
        if self._loaded:
            return
        torch = self._torch()
        try:
            from transformers import AutoModelForCausalLM, AutoProcessor, AutoTokenizer
        except ImportError as exc:
            raise TTSTransientError("transformers is not installed in this image") from exc
        model_id = self.model_id
        try:
            os.makedirs(self._env_cfg.hf_home, exist_ok=True)
        except OSError as exc:
            raise TTSTransientError(
                f"cannot prepare model cache at {self._env_cfg.hf_home}"
            ) from exc
        torch.manual_seed(int(self._spec.seed))
        kwargs = self._load_kwargs(torch)
        try:
            if self._uses_processor():
                self._processor = AutoProcessor.from_pretrained(
                    model_id,
                    cache_dir=kwargs["cache_dir"],
                    local_files_only=kwargs["local_files_only"],
                )
                self._tokenizer = getattr(self._processor, "tokenizer", None)
            if self._tokenizer is None:
                self._tokenizer = AutoTokenizer.from_pretrained(
                    model_id,
                    cache_dir=kwargs["cache_dir"],
                    local_files_only=kwargs["local_files_only"],
                )
            self._model = AutoModelForCausalLM.from_pretrained(model_id, **kwargs)
            if hasattr(self._model, "eval"):
                self._model.eval()
            if self._cuda_available(torch) and hasattr(self._model, "to"):
                self._model = self._model.to("cuda")
        except Exception as exc:
            self._release_memory(torch)
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    f"{self.backend_kind.value} model load exhausted memory"
                ) from exc
            raise TTSTransientError(
                f"{self.backend_kind.value} model load failed: {type(exc).__name__}"
            ) from exc
        self._loaded = True

    def _format_prompt(self, text: str, voice_preset: str) -> str:
        """Render the model-specific prompt for one narration chunk."""
        raise NotImplementedError

    def _fast_path_waveform(self, prompt: str, seed: int) -> npt.NDArray[np.float32] | None:
        """Optional dedicated-library fast path; return None to use transformers."""
        return None

    @staticmethod
    def _model_device(model: Any) -> Any:
        """Resolve the execution device from a loaded model module."""
        if hasattr(model, "device"):
            return model.device
        params = getattr(model, "parameters", None)
        if callable(params):
            return next(params()).device
        return "cpu"

    def _encode_inputs(
        self,
        torch: Any,
        tokenizer: Any,
        text: str,
        voice_preset: str,
        device: Any,
    ) -> dict[str, Any]:
        """Encode one chunk into model input tensors placed on ``device``."""
        prompt = self._format_prompt(text, voice_preset)
        encoded: Any = tokenizer(prompt, return_tensors="pt")
        return {
            name: value.to(device) if hasattr(value, "to") else value
            for name, value in encoded.items()
        }

    def _generate_kwargs(self, prompt: str, encoded: Mapping[str, Any]) -> dict[str, Any]:
        """Build Hugging Face ``model.generate`` keyword arguments."""
        del encoded
        return {
            "do_sample": True,
            "max_new_tokens": self._max_new_tokens(prompt),
        }

    @staticmethod
    def _extract_generated_tokens(generated: Any, encoded: Mapping[str, Any]) -> Any:
        """Strip prompt prefix tokens when ``generated`` is a 2-D token batch."""
        input_ids = encoded.get("input_ids")
        if (
            input_ids is not None
            and hasattr(generated, "ndim")
            and getattr(generated, "ndim", 0) == 2
            and hasattr(input_ids, "shape")
            and len(input_ids.shape) == 2
        ):
            prompt_len = int(input_ids.shape[1])
            if int(generated.shape[1]) > prompt_len:
                return generated[:, prompt_len:]
        return generated

    def _max_new_tokens(self, prompt: str) -> int:
        """Bound generation length from the prompt size and output sample rate."""
        estimate = int(len(prompt) * max(8, self.sample_rate_hz // 40))
        return int(max(64, min(4096, estimate)))

    @staticmethod
    def _to_float32_array(candidate: Any) -> npt.NDArray[np.float32]:
        """Convert a tensor, ndarray, or nested sequence into a float32 ndarray."""
        value: Any = candidate
        if isinstance(value, list | tuple) and value:
            value = value[0]
        if hasattr(value, "detach"):
            value = value.detach().float().cpu().numpy()
        elif hasattr(value, "tolist"):
            value = value.tolist()
        return np.asarray(value, dtype=np.float32)

    def _decode_waveform(self, torch: Any, generated: Any) -> npt.NDArray[np.float32]:
        """Decode generated ids into a waveform via the model's audio decoder path.

        Pre-conditions: generated is the output of generate() and the model exposes an audio
        decoder, vocoder, or processor decode entry point.
        Post-conditions: returns a raw float32 waveform array; raises TTSTransientError when
        the model offers no decode path.
        """
        model = self._model
        for attr in ("audio_decoder", "decoder", "vocoder"):
            component = getattr(model, attr, None)
            if component is None:
                continue
            with torch.no_grad():
                if hasattr(component, "decode"):
                    decoded: Any = component.decode(generated)
                else:
                    try:
                        decoded = component(generated, output_type="np")
                    except TypeError:
                        decoded = component(generated)
            return self._to_float32_array(decoded)
        processor = self._processor
        if processor is not None and hasattr(processor, "decode"):
            try:
                decoded = processor.decode(generated, output_type="np")
            except TypeError:
                decoded = processor.decode(generated)
            return self._to_float32_array(decoded)
        raise TTSTransientError(f"{self.backend_kind.value} model exposes no audio decode path")

    def synthesize_chunk(self, text: str, voice_preset: str, seed: int) -> npt.NDArray[np.float32]:
        """Synthesise one narration chunk to mono float32 PCM samples.

        Pre-conditions: text is non-empty narration; seed is a non-negative integer.
        Post-conditions: returns a normalised 1-D float32 array; raises TTSDataError for empty
        text and TTSOutOfMemoryError after releasing the allocator cache on OOM.
        """
        if not text.strip():
            raise TTSDataError("chunk text must not be empty")
        self._ensure_loaded()
        torch = self._torch()
        prompt = self._format_prompt(text, voice_preset)
        try:
            fast = self._fast_path_waveform(prompt, seed)
            if fast is not None:
                return normalize_chunk_audio(fast)
            tokenizer = self._tokenizer
            model = self._model
            if tokenizer is None or model is None:
                raise TTSTransientError("backend is missing a tokenizer or model")
            device = self._model_device(model)
            encoded = self._encode_inputs(torch, tokenizer, text, voice_preset, device)
            torch.manual_seed(int(seed))
            if self._cuda_available(torch) and hasattr(torch, "cuda"):
                cuda_mod = torch.cuda
                if hasattr(cuda_mod, "manual_seed_all"):
                    cuda_mod.manual_seed_all(int(seed))
            with torch.no_grad():
                generated = model.generate(
                    **encoded,
                    **self._generate_kwargs(prompt, encoded),
                )
            generated_tokens = self._extract_generated_tokens(generated, encoded)
            waveform = self._decode_waveform(torch, generated_tokens)
        except TTSStageError:
            raise
        except Exception as exc:
            self._release_memory(torch)
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    f"{self.backend_kind.value} synthesis exhausted memory"
                ) from exc
            raise TTSTransientError(
                f"{self.backend_kind.value} synthesis failed: {type(exc).__name__}"
            ) from exc
        return normalize_chunk_audio(waveform)

    def _track_peak(self, observed_gib: float) -> float:
        """Remember and return the largest memory figure observed so far."""
        self._peak_gib = max(self._peak_gib, max(0.0, observed_gib))
        return self._peak_gib

    def peak_memory_gib(self) -> float:
        """Peak device or host memory observed so far in GiB.

        Pre-conditions: safe to call before or after loading the model.
        Post-conditions: returns a non-negative GiB figure and records it as the running peak,
        falling back to the procfs reading when the optional gpu extra is absent.
        """
        try:
            torch = self._torch()
        except ImportError:
            return self._track_peak(_host_memory_gib())
        if self._cuda_available(torch):
            return self._track_peak(float(torch.cuda.max_memory_allocated()) / _GIB)
        return self._track_peak(_host_memory_gib())

    def current_memory_gib(self) -> float:
        """Current device or host memory usage in GiB.

        Pre-conditions: safe to call before or after loading the model.
        Post-conditions: returns a non-negative GiB figure without mutating the recorded peak,
        falling back to the procfs reading when the optional gpu extra is absent.
        """
        try:
            torch = self._torch()
        except ImportError:
            return max(0.0, _host_memory_gib())
        if self._cuda_available(torch):
            return max(0.0, float(torch.cuda.memory_allocated()) / _GIB)
        return max(0.0, _host_memory_gib())


class OrpheusTTSBackend(_BaseTransformersTTSBackend):
    """Orpheus-3B causal-LM backend with an optional orpheus_tts fast path.

    Pre-conditions: spec selects the Orpheus tier and env_cfg is validated; the optional
    orpheus_tts package may be absent, which must not break construction.
    Post-conditions: satisfies TTSBackend, prefers the fast path when importable and
    otherwise falls back to transformers, surfacing OOM rather than swallowing it.
    """

    def __init__(self, spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration and leave the optional orpheus_tts engine unset.

        Pre-conditions: spec and env_cfg are validated models.
        Post-conditions: no torch, transformers, snac, or orpheus_tts import has happened yet.
        """
        super().__init__(spec, env_cfg)
        self._orpheus_engine: Any = None
        self._snac_model: Any = None

    def _encode_inputs(
        self,
        torch: Any,
        tokenizer: Any,
        text: str,
        voice_preset: str,
        device: Any,
    ) -> dict[str, Any]:
        """Format the Orpheus-3B prompt token sequence around text tokens.

        Pre-conditions: ``tokenizer`` is a loaded tokenizer; ``device`` matches model placement.
        Post-conditions: returns ``input_ids`` and ``attention_mask`` tensors on ``device``,
            wrapped with Orpheus control tokens when ``tokenizer.encode`` is available.
        """
        if not callable(getattr(tokenizer, "encode", None)):
            return super()._encode_inputs(torch, tokenizer, text, voice_preset, device)
        voice_name = (
            voice_preset.split(":", 1)[-1].strip() or self._spec.resolved_voice_name
        )
        prompt_text = f"{voice_name}: {text}"
        encoded_ids = [
            int(tok)
            for tok in tokenizer.encode(prompt_text, add_special_tokens=False)
        ]
        prompt_ids = [
            ORPHEUS_START_OF_HUMAN,
            ORPHEUS_BEGIN_OF_TEXT,
            *encoded_ids,
            ORPHEUS_END_OF_TEXT,
            ORPHEUS_END_OF_HUMAN,
        ]
        input_ids = torch.tensor([prompt_ids], dtype=torch.long, device=device)
        attention_mask = torch.ones_like(input_ids)
        return {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
        }

    def _generate_kwargs(self, prompt: str, encoded: Mapping[str, Any]) -> dict[str, Any]:
        """Return Orpheus-3B sampling parameters bounded by EOS audio token."""
        del encoded
        return {
            "do_sample": True,
            "temperature": 0.6,
            "top_p": 0.95,
            "repetition_penalty": 1.1,
            "eos_token_id": ORPHEUS_END_OF_SPEECH,
            "pad_token_id": ORPHEUS_PAD_TOKEN_ID,
            "max_new_tokens": self._max_new_tokens(prompt),
        }

    def _ensure_snac_loaded(self, torch: Any, device: Any) -> Any:
        """Lazily load and cache the 24 kHz SNAC audio codec onto ``device``."""
        if self._snac_model is not None:
            return self._snac_model
        os.environ.setdefault("HF_HOME", self._env_cfg.hf_home)
        if self._env_cfg.hf_hub_offline:
            os.environ.setdefault("HF_HUB_OFFLINE", "1")
        try:
            from snac import SNAC
        except ImportError as exc:
            raise TTSTransientError("snac is not installed in this image") from exc
        try:
            snac_model: Any = SNAC.from_pretrained(DEFAULT_SNAC_MODEL_ID)
            if hasattr(snac_model, "eval"):
                snac_model.eval()
            if hasattr(snac_model, "to"):
                snac_model = snac_model.to(device)
            self._snac_model = snac_model
            return snac_model
        except Exception as exc:
            self._release_memory(torch)
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    "orpheus snac decoder load exhausted memory"
                ) from exc
            raise TTSTransientError(
                f"orpheus snac decoder load failed: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _token_sequence(generated: Any) -> list[int]:
        """Flatten a 1-D or batch-1 generated token tensor/sequence to ints."""
        value: Any = generated
        if hasattr(value, "detach"):
            value = value.detach().cpu().tolist()
        elif hasattr(value, "tolist"):
            value = value.tolist()
        if isinstance(value, list) and value and isinstance(value[0], list):
            value = value[0]
        if not isinstance(value, Sequence) or isinstance(value, str | bytes):
            raise TTSTransientError("orpheus generation did not return a token sequence")
        return [int(item) for item in value]

    def _decode_waveform(self, torch: Any, generated: Any) -> npt.NDArray[np.float32]:
        """Decode Orpheus-3B tokens using SNAC 24 kHz unless the model has a built-in decoder.

        Pre-conditions: ``generated`` holds newly generated tokens from ``model.generate``.
        Post-conditions: returns a 1-D float32 mono waveform array; raises ``TTSTransientError``
            when no frames can be unpacked or the SNAC decoder fails.
        """
        model = self._model
        has_builtin_decoder = any(
            getattr(model, attr, None) is not None
            for attr in ("audio_decoder", "decoder", "vocoder")
        )
        if has_builtin_decoder:
            return super()._decode_waveform(torch, generated)
        if self._processor is not None and hasattr(self._processor, "decode"):
            return super()._decode_waveform(torch, generated)
        layer_1, layer_2, layer_3 = decode_orpheus_snac_tokens(self._token_sequence(generated))
        device = self._model_device(model)
        snac_model = self._ensure_snac_loaded(torch, device)
        codes = [
            torch.tensor([layer_1], dtype=torch.int32, device=device),
            torch.tensor([layer_2], dtype=torch.int32, device=device),
            torch.tensor([layer_3], dtype=torch.int32, device=device),
        ]
        with torch.no_grad():
            decoded = snac_model.decode(codes)
        arr = self._to_float32_array(decoded)
        if arr.ndim > 1 and all(dim == 1 for dim in arr.shape[:-1]):
            arr = arr.reshape(-1)
        return arr

    @property
    def backend_kind(self) -> TTSBackendKind:
        """Backend tier this instance serves.

        Pre-conditions: callable on an uninitialised instance; loads no weights or imports.
        Post-conditions: always returns TTSBackendKind.ORPHEUS for this class.
        """
        return TTSBackendKind.ORPHEUS

    def _format_prompt(self, text: str, voice_preset: str) -> str:
        """Render the Orpheus instruct prompt wrapped in its speaker header."""
        return f"<|start_header_id|>{voice_preset}<|end_header_id|>\n\n{text}\n"

    def _fast_path_waveform(self, prompt: str, seed: int) -> npt.NDArray[np.float32] | None:
        """Use the orpheus_tts package when installed, else None for the transformers path."""
        try:
            from orpheus_tts import OrpheusModel
        except ImportError:
            return None
        try:
            if self._orpheus_engine is None:
                torch = self._torch()
                self._orpheus_engine = OrpheusModel(
                    self.model_id,
                    dtype="bfloat16",
                    device="cuda" if self._cuda_available(torch) else "cpu",
                    local_files_only=self._env_cfg.hf_hub_offline,
                    models_dir=self._env_cfg.hf_home,
                )
            samples: Any = self._orpheus_engine.synthesize(
                self._spec.resolved_voice_name, prompt, seed=int(seed)
            )
        except Exception as exc:
            if is_oom_error(exc):
                raise
            return None
        return self._to_float32_array(samples)


class Qwen3TTSBackend(_BaseTransformersTTSBackend):
    """Qwen3-TTS backend driven by AutoProcessor with an optional qwen_tts fast path.

    Pre-conditions: spec selects the Qwen3-TTS tier and env_cfg is validated; the optional
    qwen_tts package may be absent, which must not break construction.
    Post-conditions: satisfies TTSBackend, routes audio through the multimodal processor,
    prefers the fast path when importable and re-raises OOM instead of falling back.
    """

    def __init__(self, spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration and leave the optional qwen_tts engine unset.

        Pre-conditions: spec and env_cfg are validated models.
        Post-conditions: no torch, transformers, or qwen_tts import has happened yet.
        """
        super().__init__(spec, env_cfg)
        self._qwen_engine: Any = None

    @property
    def backend_kind(self) -> TTSBackendKind:
        """Backend tier this instance serves.

        Pre-conditions: callable on an uninitialised instance; loads no weights or imports.
        Post-conditions: always returns TTSBackendKind.QWEN3_TTS for this class.
        """
        return TTSBackendKind.QWEN3_TTS

    def _uses_processor(self) -> bool:
        """Qwen3-TTS is driven through its multimodal processor."""
        return True

    def _format_prompt(self, text: str, voice_preset: str) -> str:
        """Render the Qwen3-TTS voice-clone prompt for one chunk."""
        return f"voice: {voice_preset}\ntext: {text}\n"

    def _fast_path_waveform(self, prompt: str, seed: int) -> npt.NDArray[np.float32] | None:
        """Use the qwen_tts package when installed, else None for the transformers path."""
        try:
            from qwen_tts import QwenTTS
        except ImportError:
            return None
        try:
            if self._qwen_engine is None:
                torch = self._torch()
                self._qwen_engine = QwenTTS(
                    model_name_or_path=self.model_id,
                    model_type="base",
                    device="cuda" if self._cuda_available(torch) else "cpu",
                    model_root=self._env_cfg.hf_home,
                )
            samples: Any = self._qwen_engine.generate_voice_clone(
                text=prompt,
                language="auto",
                x_vector_only_mode=True,
                seed=int(seed),
            )
        except Exception as exc:
            if is_oom_error(exc):
                raise
            return None
        return self._to_float32_array(samples)


def create_backend(spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> TTSBackend:
    """Create the inference backend named by the stage spec.

    Pre-conditions: spec and env_cfg are validated; no torch import has happened yet.
    Post-conditions: returns OrpheusTTSBackend for the orpheus tier and Qwen3TTSBackend
    otherwise; construction-time memory exhaustion raises TTSOutOfMemoryError.
    """
    try:
        if spec.model_tier == TTSBackendKind.ORPHEUS:
            return OrpheusTTSBackend(spec, env_cfg)
        return Qwen3TTSBackend(spec, env_cfg)
    except Exception as exc:
        if is_oom_error(exc):
            raise TTSOutOfMemoryError(
                f"backend construction exhausted memory: {spec.model_tier.value}"
            ) from exc
        raise


class TTSSynthesizer:
    """Orchestrate one TTS attempt: fetch inputs, synthesise, upload artefacts.

    Pre-conditions: store and backend_factory satisfy their protocols; env_cfg is validated.
    Post-conditions: execute writes wav, timings and stage result in that order and returns a
    StageResultPayload with exit_code EXIT_OK.
    """

    def __init__(
        self,
        store: ObjectStore,
        backend_factory: Callable[[TTSStageSpec, ContainerEnvConfig], TTSBackend] | None = None,
        stdout: TextIO | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Bind the object store, backend factory, progress stream and clock.

        Pre-conditions: store is usable; an injected factory must return a valid backend.
        Post-conditions: defaults to create_backend, sys.stdout and time.monotonic.
        """
        self._store = store
        self._backend_factory: Callable[[TTSStageSpec, ContainerEnvConfig], TTSBackend] = (
            create_backend if backend_factory is None else backend_factory
        )
        self._stdout: TextIO = sys.stdout if stdout is None else stdout
        self._clock: Callable[[], float] = time.monotonic if clock is None else clock

    def execute(self, env_cfg: ContainerEnvConfig) -> StageResultPayload:
        """Run the full narration synthesis pipeline for one stage spec.

        Pre-conditions: spec, script and output keys resolve in the store and hold valid JSON.
        Post-conditions: wav, timings manifest and stage result are uploaded (result last) and
        a StageResultPayload is returned; memory exhaustion raises TTSOutOfMemoryError.
        """
        started_at = self._clock()

        spec = parse_stage_spec(self._store.get_bytes(env_cfg.stage_spec_s3_key))
        script = parse_script_payload(self._store.get_bytes(spec.inputs.script_s3_key))
        chunks = build_narration_chunks(script, max_chars=spec.max_chunk_chars)

        try:
            backend = self._backend_factory(spec, env_cfg)
        except Exception as exc:
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    f"backend construction exhausted memory: {spec.run_id}"
                ) from exc
            raise

        if backend.sample_rate_hz > 0:
            sample_rate_hz = backend.sample_rate_hz
        else:
            sample_rate_hz = spec.sample_rate_hz
        silence_samples = int(round(spec.inter_chunk_silence_ms * sample_rate_hz / 1000.0))

        timings: list[SentenceTiming] = []
        audio_parts: list[npt.NDArray[np.float32]] = []
        cursor = 0
        total_steps = len(chunks)

        for idx, chunk in enumerate(chunks):
            step = idx + 1
            try:
                raw_audio = backend.synthesize_chunk(
                    chunk.text, spec.resolved_voice_name, spec.seed + chunk.index
                )
            except Exception as exc:
                if is_oom_error(exc):
                    raise TTSOutOfMemoryError(
                        f"synthesis exhausted memory at chunk {chunk.index}"
                    ) from exc
                raise

            chunk_audio = normalize_chunk_audio(raw_audio)
            start_sample = cursor
            end_sample = cursor + int(chunk_audio.size)

            timings.append(build_sentence_timing(chunk, start_sample, end_sample, sample_rate_hz))
            audio_parts.append(chunk_audio)
            cursor = end_sample

            if idx < total_steps - 1 and silence_samples > 0:
                audio_parts.append(np.zeros(silence_samples, dtype=np.float32))
                cursor += silence_samples

            emit_progress(
                ProgressEvent(
                    scene=chunk.scene_number,
                    step=step,
                    total_steps=total_steps,
                    mem_gib=round(max(0.0, backend.current_memory_gib()), 3),
                    elapsed_sec=round(max(0.0, self._clock() - started_at), 3),
                ),
                self._stdout,
            )

        full_audio = np.concatenate(audio_parts)
        wav_bytes = encode_pcm16_wav(full_audio, sample_rate_hz)

        manifest = build_timings_manifest(spec, backend.model_id, sample_rate_hz, timings)
        if manifest.total_samples != int(full_audio.size):
            raise TTSDataError("timings manifest sample count mismatch")
        manifest_bytes = (manifest.model_dump_json(indent=2) + "\n").encode("utf-8")

        wav_meta = self._store.put_bytes(
            spec.outputs.narration_wav_s3_key,
            wav_bytes,
            "audio/wav",
            {"run_id": spec.run_id, "stage": "tts", "model_used": backend.model_id},
        )
        timings_meta = self._store.put_bytes(
            spec.outputs.sentence_timings_s3_key,
            manifest_bytes,
            "application/json; charset=utf-8",
            {"run_id": spec.run_id, "stage": "tts"},
        )

        result = build_stage_result(
            duration_seconds=round(max(0.0, self._clock() - started_at), 3),
            peak_memory_gib=round(max(0.0, backend.peak_memory_gib()), 3),
            model_used=backend.model_id,
            outputs={"narration_wav": wav_meta, "sentence_timings": timings_meta},
            exit_code=EXIT_OK,
        )

        result_bytes = (result.model_dump_json(indent=2) + "\n").encode("utf-8")
        self._store.put_bytes(
            env_cfg.stage_result_s3_key,
            result_bytes,
            "application/json; charset=utf-8",
            {"run_id": spec.run_id, "stage": "tts"},
        )
        return result


def run_cli(
    env: Mapping[str, str] | None = None,
    store_factory: Callable[[ContainerEnvConfig], ObjectStore] | None = None,
    backend_factory: Callable[[TTSStageSpec, ContainerEnvConfig], TTSBackend] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Entry point glue: load env, wire dependencies, map failures onto process exit codes.

    Pre-conditions: injected factories (when given) are side-effect free at construction time.
    Post-conditions: returns EXIT_OK, EXIT_DATA_ERROR, EXIT_OOM or EXIT_UNAVAILABLE and writes
    only single-line secret-free diagnostics to the error stream.
    """
    err_stream: TextIO = sys.stderr if stderr is None else stderr
    out_stream: TextIO = sys.stdout if stdout is None else stdout

    try:
        env_cfg = ContainerEnvConfig.from_env(env)
    except ConfigValidationError as exc:
        err_stream.write(f"tts stage config invalid: {type(exc).__name__}\n")
        return EXIT_DATA_ERROR

    try:
        store = Boto3ObjectStore(env_cfg) if store_factory is None else store_factory(env_cfg)
        synthesizer = TTSSynthesizer(
            store=store,
            backend_factory=backend_factory,
            stdout=out_stream,
        )
        synthesizer.execute(env_cfg)
        return EXIT_OK
    except TTSOutOfMemoryError as exc:
        err_stream.write(f"tts stage out of memory: {exc.message}\n")
        return EXIT_OOM
    except TTSDataError as exc:
        err_stream.write(f"tts stage data error: {exc.message}\n")
        return EXIT_DATA_ERROR
    except TTSTransientError as exc:
        err_stream.write(f"tts stage unavailable: {exc.message}\n")
        return EXIT_UNAVAILABLE
    except Exception as exc:
        if is_oom_error(exc):
            err_stream.write(f"tts stage out of memory: {type(exc).__name__}\n")
            return EXIT_OOM
        err_stream.write(f"tts stage failed: {type(exc).__name__}\n")
        return EXIT_UNAVAILABLE


def main() -> None:
    """Console-script wrapper: exit with the status code returned by run_cli.

    Pre-conditions: argv and the container environment are process-controlled inputs.
    Post-conditions: never returns normally; raises SystemExit with the run_cli status.
    """
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
