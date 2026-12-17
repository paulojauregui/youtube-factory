"""CLI orchestration for the headless TTS narration stage.

This module is the thin composition root of the TTS ML stage: it wires the
object store, the model backend factory, the deterministic chunker and the
artefact builders together into :class:`TTSSynthesizer`, then maps typed stage
failures onto process exit codes for the container entry point. All reusable
logic lives in dedicated sibling modules (``yt_tts.audio``, ``yt_tts.backends``,
``yt_tts.chunking``, ``yt_tts.config``, ``yt_tts.errors`` and
``yt_tts.storage``), which are re-exported here so historical import sites keep
working.

Pre-conditions:
    Python 3.12+ with absolute imports only. No top-level ``torch``,
    ``transformers`` or ``snac`` import is performed (directly or indirectly)
    at module scope: heavy model loading is deferred to the lazily imported
    backends, so importing this module stays cheap on CPU-only machines and
    inside container build steps.

Post-conditions:
    Importing this module defines :class:`TTSSynthesizer`, ``run_cli`` and
    ``main``, and re-exports every symbol that moved to the sibling modules
    through ``__all__``. Running it as ``__main__`` never returns normally: it
    terminates via ``SystemExit`` carrying the ``run_cli`` status.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Callable, Mapping
from typing import TextIO

import numpy as np
import numpy.typing as npt

from yt_tts.audio import (
    decode_orpheus_snac_tokens,
    encode_pcm16_wav,
    normalize_chunk_audio,
)
from yt_tts.backends import (
    OrpheusTTSBackend,
    Qwen3TTSBackend,
    TTSBackend,
    _BaseTransformersTTSBackend,
    _host_memory_gib,
    create_backend,
)
from yt_tts.chunking import (
    TextChunk,
    _assert_chunk_invariants,
    _chunk_long_sentence,
    _hard_slice,
    _pack_clauses,
    _split_into_clauses,
    _split_sentences,
    _wrap_words,
    build_narration_chunks,
    chunk_sentence_text,
)
from yt_tts.config import (
    ConfigValidationError,
    ContainerEnvConfig,
    ProgressEvent,
    SentenceTiming,
    StageResultPayload,
    TTSStageSpec,
)
from yt_tts.errors import (
    DEFAULT_SNAC_MODEL_ID,
    EXIT_DATA_ERROR,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    ORPHEUS_AUDIO_TOKENS_START,
    ORPHEUS_BEGIN_OF_TEXT,
    ORPHEUS_END_OF_HUMAN,
    ORPHEUS_END_OF_SPEECH,
    ORPHEUS_END_OF_TEXT,
    ORPHEUS_PAD_TOKEN_ID,
    ORPHEUS_SNAC_CODEBOOK_SIZE,
    ORPHEUS_SNAC_TOKENS_PER_FRAME,
    ORPHEUS_START_OF_AI,
    ORPHEUS_START_OF_HUMAN,
    ORPHEUS_START_OF_SPEECH,
    TTSDataError,
    TTSOutOfMemoryError,
    TTSStageError,
    TTSTransientError,
    is_oom_error,
    resolve_hf_cache_dir,
)
from yt_tts.storage import (
    Boto3ObjectStore,
    ObjectStore,
    build_sentence_timing,
    build_stage_result,
    build_timings_manifest,
    emit_progress,
    make_progress_reporter,
    parse_script_payload,
    parse_stage_spec,
)

__all__ = [
    "Boto3ObjectStore",
    "DEFAULT_SNAC_MODEL_ID",
    "EXIT_DATA_ERROR",
    "EXIT_OK",
    "EXIT_OOM",
    "EXIT_UNAVAILABLE",
    "ORPHEUS_AUDIO_TOKENS_START",
    "ORPHEUS_BEGIN_OF_TEXT",
    "ORPHEUS_END_OF_HUMAN",
    "ORPHEUS_END_OF_SPEECH",
    "ORPHEUS_END_OF_TEXT",
    "ORPHEUS_PAD_TOKEN_ID",
    "ORPHEUS_SNAC_CODEBOOK_SIZE",
    "ORPHEUS_SNAC_TOKENS_PER_FRAME",
    "ORPHEUS_START_OF_AI",
    "ORPHEUS_START_OF_HUMAN",
    "ORPHEUS_START_OF_SPEECH",
    "ObjectStore",
    "OrpheusTTSBackend",
    "Qwen3TTSBackend",
    "TTSBackend",
    "TTSDataError",
    "TTSOutOfMemoryError",
    "TTSStageError",
    "TTSSynthesizer",
    "TTSTransientError",
    "TextChunk",
    "_BaseTransformersTTSBackend",
    "_assert_chunk_invariants",
    "_chunk_long_sentence",
    "_hard_slice",
    "_host_memory_gib",
    "_pack_clauses",
    "_split_into_clauses",
    "_split_sentences",
    "_wrap_words",
    "build_narration_chunks",
    "build_sentence_timing",
    "build_stage_result",
    "build_timings_manifest",
    "chunk_sentence_text",
    "create_backend",
    "decode_orpheus_snac_tokens",
    "emit_progress",
    "encode_pcm16_wav",
    "is_oom_error",
    "main",
    "make_progress_reporter",
    "normalize_chunk_audio",
    "parse_script_payload",
    "parse_stage_spec",
    "resolve_hf_cache_dir",
    "run_cli",
]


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
