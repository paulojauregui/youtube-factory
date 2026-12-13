"""End-to-end aligner stage orchestration (S3 -> ASR -> alignment -> artefacts).

Wires the object store, the pass-one transcriber, the wav2vec2 forced aligner,
the reconciliation layer and the ASS subtitle writer into one retryable stage
run, and exposes the environment driven CLI entrypoint.

Pre-conditions:
    - The module is importable from ``src`` via absolute imports only; relative
      imports are banned repository-wide by Ruff ``TID252``.
    - No ``av`` (PyAV) or ``pyannote`` dependency may ever be imported here,
      and ``boto3`` / ``torch`` are only imported inside the functions that need
      them so importing this module stays cheap and side-effect free.
    - Credentials are handed to :class:`Boto3S3ArtifactStore` as opaque strings
      and are never interpolated into messages, logs or exception texts.

Post-conditions:
    - Every failure surfaces through the :class:`AlignerError` hierarchy or the
      documented mapping performed by :func:`run_from_env`, which returns one of
      the ``EXIT_*`` constants and never leaks secret values to any stream.
    - A successful :meth:`AlignerPipeline.run` publishes three artefacts and,
      optionally, the terminal :class:`~yt_aligner.aligner.StageResult` JSON.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import resource
import sys
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Protocol, TextIO

from pydantic import ValidationError

from yt_aligner.aligner import (
    CPU_FALLBACK_TRANSCRIBE_MODEL,
    EXIT_DATAERR,
    EXIT_OK,
    EXIT_UNAVAILABLE,
    FORCED_ALIGN_MODEL,
    PRIMARY_TRANSCRIBE_MODEL,
    TARGET_SAMPLE_RATE,
    AlignerDataError,
    AlignerError,
    AlignerUnavailableError,
    ArtifactChecksum,
    FasterWhisperTranscriber,
    ForcedAligner,
    SentenceTimingHint,
    ShortScript,
    StageResult,
    StageSpec,
    Transcriber,
    WhisperXForcedAligner,
    build_alignment_segments,
    compute_wer,
    decode_audio_to_16khz_mono,
)
from yt_aligner.ass_writer import (
    BrandSubtitleStyle,
    WordTimingsDocument,
    render_ass_subtitles,
    write_ass_file,
    write_word_timings_json,
)
from yt_aligner.reconcile import reconcile_lexical_timings

TOTAL_STEPS: int = 4
AUDIO_FILENAME: str = "narration.wav"
WORD_TIMINGS_FILENAME: str = "word_timings.json"
WER_REPORT_FILENAME: str = "wer_report.json"
SUBTITLES_FILENAME: str = "subtitles.ass"
JSON_CONTENT_TYPE: str = "application/json"
ASS_CONTENT_TYPE: str = "text/plain; charset=utf-8"
DEFAULT_S3_REGION: str = "us-east-1"
_BYTES_PER_GIB: float = 1024.0 * 1024.0 * 1024.0
_KIB_PER_GIB: float = 1024.0 * 1024.0


class S3ArtifactStore(Protocol):
    """Minimal object-store contract required by the aligner stage.

    Pre-conditions:
        Implementations address objects by opaque ``key`` strings, return the
        exact stored bytes on download, and never embed credentials in the
        exceptions they raise.
    Post-conditions:
        ``upload_bytes`` returns an :class:`ArtifactChecksum` whose ``sha256``
        and ``size_bytes`` describe the payload exactly as accepted by the
        store, so the stage can publish integrity metadata without re-reading.
    """

    def download_bytes(self, key: str) -> bytes:
        """Return the full body of one object.

        Pre-conditions:
            ``key`` is a non-empty object key present in the configured bucket.
        Post-conditions:
            Returns the exact stored bytes; failures are reported through the
            :class:`~yt_aligner.aligner.AlignerError` hierarchy and never
            include credential material.
        """

        ...

    def upload_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> ArtifactChecksum:
        """Store ``data`` under ``key`` and describe what was written.

        Pre-conditions:
            ``key`` is a non-empty writable object key, ``data`` is the complete
            payload and ``content_type`` is a valid MIME type string.
        Post-conditions:
            Returns an :class:`ArtifactChecksum` carrying ``key``, the lowercase
            SHA-256 hex digest of ``data`` and ``len(data)``; any transport
            failure is raised as an availability error.
        """

        ...


class Boto3S3ArtifactStore:
    """S3-compatible :class:`S3ArtifactStore` backed by the ``boto3`` client.

    Pre-conditions:
        ``endpoint_url`` and ``bucket`` name a reachable S3-compatible service,
        and ``access_key``/``secret_key`` are credentials allowed to read and
        write ``bucket``. ``boto3`` is installed in the runtime image.
    Post-conditions:
        The client is built once and reused, ``boto3`` is imported lazily so the
        module stays importable without it, and every transport failure is
        re-raised as :class:`AlignerUnavailableError` naming only the object key
        (never the credentials or the raw client payload).
    """

    def __init__(
        self,
        endpoint_url: str,
        bucket: str,
        access_key: str,
        secret_key: str,
        region_name: str = DEFAULT_S3_REGION,
    ) -> None:
        """Build the S3 client for one bucket.

        Pre-conditions:
            All five arguments are strings; empty credentials are permitted only
            for anonymous endpoints and are validated by the service itself.
        Post-conditions:
            ``self._bucket`` and ``self._client`` are stored for reuse and no
            network call is performed yet; raises
            :class:`AlignerUnavailableError` when ``boto3`` is not installed.
        """

        try:
            import boto3
        except ImportError as exc:  # pragma: no cover - packaging guard
            raise AlignerUnavailableError(
                "boto3 is required to access the S3 artifact store",
            ) from exc

        self._bucket = bucket
        self._client: Any = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region_name,
        )

    def download_bytes(self, key: str) -> bytes:
        """Read one object body through the underlying S3 client.

        Pre-conditions:
            ``key`` is a non-empty object key expected to exist in the bucket.
        Post-conditions:
            Returns the exact stored bytes, or raises
            :class:`AlignerUnavailableError` whose message contains only
            ``key``; credentials and raw service payloads are never included.
        """

        try:
            body = self._client.get_object(Bucket=self._bucket, Key=key)["Body"]
            return bytes(body.read())
        except AlignerError:
            raise
        except Exception as exc:
            raise AlignerUnavailableError(f"s3 download failed for key {key!r}") from exc

    def upload_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> ArtifactChecksum:
        """Write one object body and return its integrity descriptor.

        Pre-conditions:
            ``key`` is a non-empty writable object key, ``data`` is the complete
            payload and ``content_type`` is a valid MIME type string.
        Post-conditions:
            The object is stored with ``content_type`` and an
            :class:`ArtifactChecksum` for ``key`` holding the locally computed
            SHA-256 digest and byte length is returned; transport failures
            become :class:`AlignerUnavailableError` naming only ``key``.
        """

        digest = hashlib.sha256(data).hexdigest()
        try:
            self._client.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
            )
        except AlignerError:
            raise
        except Exception as exc:
            raise AlignerUnavailableError(f"s3 upload failed for key {key!r}") from exc

        return ArtifactChecksum(key=key, sha256=digest, size_bytes=len(data))


def emit_progress(
    stage: str,
    step: int,
    total_steps: int,
    mem_gib: float,
    elapsed_sec: float,
    stream: TextIO | None = None,
) -> None:
    """Emit one machine-readable progress line for a stage step.

    Pre-conditions:
        ``stage`` names the running stage, ``step`` is the 1-based completed
        step, ``total_steps`` is positive, and the memory/elapsed figures are
        finite numbers; ``stream`` defaults to :data:`sys.stdout`.
    Post-conditions:
        Exactly one JSON object line with ``type``, ``stage``, ``step``,
        ``total_steps``, ``mem_gib`` (3 decimals) and ``elapsed_sec``
        (2 decimals) is written and flushed, and nothing is returned.
    """

    target = sys.stdout if stream is None else stream
    payload: dict[str, object] = {
        "type": "progress",
        "stage": stage,
        "step": step,
        "total_steps": total_steps,
        "mem_gib": round(mem_gib, 3),
        "elapsed_sec": round(elapsed_sec, 2),
    }
    target.write(json.dumps(payload, separators=(",", ":")) + "\n")
    target.flush()


def _measure_peak_memory_gib() -> float:
    """Return the process peak resident memory, including CUDA allocations.

    Pre-conditions:
        The call happens on Linux where ``ru_maxrss`` is reported in KiB; no
        argument is required and torch may or may not be imported.
    Post-conditions:
        Returns the greater of the RSS in GiB and, when :mod:`torch` is already
        imported and CUDA is usable, the peak CUDA allocation in GiB; CUDA
        introspection errors are ignored so measurement never fails.
    """

    rss_kib = float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    peak_gib = rss_kib / _KIB_PER_GIB

    if "torch" in sys.modules:
        with contextlib.suppress(Exception):  # observability must never fail
            import torch

            if bool(torch.cuda.is_available()):
                cuda_bytes = float(torch.cuda.max_memory_allocated())
                peak_gib = max(peak_gib, cuda_bytes / _BYTES_PER_GIB)

    return peak_gib


def _parse_sentence_timing_hints(payload: bytes, key: str) -> list[SentenceTimingHint]:
    """Decode a sentence-timing document into validated hints.

    Pre-conditions:
        ``payload`` is UTF-8 JSON holding either a list of hint objects or an
        object with a ``"sentences"``/``"timings"`` array, and ``key`` is the
        object key it was read from (used only for error messages).
    Post-conditions:
        Returns the hints in document order; raises :class:`AlignerDataError`
        for malformed JSON, an unsupported shape or invalid hint fields.
    """

    try:
        decoded: object = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AlignerDataError(f"sentence timings artifact {key!r} is not valid JSON") from exc

    candidate: object = decoded
    if isinstance(decoded, Mapping):
        for field in ("sentences", "timings"):
            nested = decoded.get(field)
            if isinstance(nested, list):
                candidate = nested
                break
        else:
            raise AlignerDataError(
                f"sentence timings artifact {key!r} must be a list or"
                " hold a 'sentences'/'timings' array",
            )

    if not isinstance(candidate, list):
        raise AlignerDataError(
            f"sentence timings artifact {key!r} must be a JSON array of hints",
        )

    try:
        return [SentenceTimingHint.model_validate(item) for item in candidate]
    except (ValidationError, ValueError) as exc:
        raise AlignerDataError(f"sentence timings artifact {key!r} holds invalid hints") from exc


class AlignerPipeline:
    """Executable aligner stage: fetch, transcribe, align, publish artefacts.

    Pre-conditions:
        ``s3_store`` can read every key referenced by a :class:`StageSpec` and
        write the three output keys; ``transcriber``/``forced_aligner`` default
        to the ``faster-whisper`` and ``whisperx`` backends when omitted, and
        ``ffmpeg_bin`` is an executable resolvable on ``PATH``.
    Post-conditions:
        :meth:`run` produces ``narration.wav``, ``word_timings.json``,
        ``wer_report.json`` and ``subtitles.ass`` inside ``work_dir``, uploads the
        three artefacts before reporting, optionally uploads the stage result
        last, and emits four progress lines. Failures use only the
        :class:`AlignerError` hierarchy.
    """

    def __init__(
        self,
        s3_store: S3ArtifactStore,
        transcriber: Transcriber | None = None,
        forced_aligner: ForcedAligner | None = None,
        ffmpeg_bin: str = "ffmpeg",
        progress_stream: TextIO | None = None,
    ) -> None:
        """Wire the stage collaborators.

        Pre-conditions:
            ``s3_store`` implements the artifact-store contract; optional
            backends are either ``None`` or objects satisfying their protocols;
            ``ffmpeg_bin`` is an executable path or ``PATH`` name.
        Post-conditions:
            Collaborators are stored without performing IO; the default
            transcriber becomes :class:`FasterWhisperTranscriber` and the default
            aligner :class:`WhisperXForcedAligner`, keeping the instance
            stateless and reusable across attempts.
        """

        self._s3_store = s3_store
        self._transcriber: Transcriber = (
            FasterWhisperTranscriber() if transcriber is None else transcriber
        )
        self._forced_aligner: ForcedAligner = (
            WhisperXForcedAligner() if forced_aligner is None else forced_aligner
        )
        self._ffmpeg_bin = ffmpeg_bin
        self._progress_stream = progress_stream

    def _emit(self, stage: str, step: int, t0: float) -> None:
        """Report completion of one pipeline step.

        Pre-conditions:
            ``stage`` is the running stage name, ``step`` is the 1-based step
            index in ``[1, TOTAL_STEPS]`` and ``t0`` is a ``time.monotonic()``
            value taken at the start of the run.
        Post-conditions:
            One progress line is written to the configured stream (stdout by
            default) carrying freshly measured peak memory and elapsed time.
        """

        emit_progress(
            stage=stage,
            step=step,
            total_steps=TOTAL_STEPS,
            mem_gib=_measure_peak_memory_gib(),
            elapsed_sec=time.monotonic() - t0,
            stream=self._progress_stream,
        )

    def run(
        self,
        spec: StageSpec,
        work_dir: Path,
        result_s3_key: str | None = None,
    ) -> StageResult:
        """Execute the whole aligner stage for one job specification.

        Pre-conditions:
            ``spec`` is validated, its audio/script keys exist in the store,
            ``work_dir`` is a writable location (created when missing) and
            ``result_s3_key`` is ``None``, empty, or a writable object key.
        Post-conditions:
            Returns a :class:`StageResult` with :data:`EXIT_OK`, the measured
            duration/peak memory, ``model_used`` combining the transcription and
            alignment models, the WER figures and the checksums of the three
            uploaded artefacts; the result JSON is uploaded last and only when
            ``result_s3_key`` is non-empty. Data faults raise
            :class:`AlignerDataError`, backend faults
            :class:`AlignerUnavailableError` or an OOM error.
        """

        work_dir.mkdir(parents=True, exist_ok=True)
        t0 = time.monotonic()

        audio_payload = self._s3_store.download_bytes(spec.inputs.audio_s3_key)
        audio_path = work_dir / AUDIO_FILENAME
        audio_path.write_bytes(audio_payload)

        script_payload = self._s3_store.download_bytes(spec.inputs.script_s3_key)
        try:
            script = ShortScript.model_validate_json(script_payload)
        except (ValidationError, ValueError) as exc:
            raise AlignerDataError(f"script artifact is invalid: {exc}") from exc

        hints: list[SentenceTimingHint] | None = None
        if spec.inputs.sentence_timings_s3_key:
            hint_payload = self._s3_store.download_bytes(spec.inputs.sentence_timings_s3_key)
            hints = _parse_sentence_timing_hints(hint_payload, spec.inputs.sentence_timings_s3_key)

        audio = decode_audio_to_16khz_mono(audio_path, ffmpeg_bin=self._ffmpeg_bin)
        audio_duration_sec = float(audio.shape[0]) / float(TARGET_SAMPLE_RATE)
        self._emit(spec.stage, 1, t0)

        if spec.model_tier == "gpu":
            model_name, device, compute_type = PRIMARY_TRANSCRIBE_MODEL, "cuda", "float16"
        else:
            model_name, device, compute_type = CPU_FALLBACK_TRANSCRIBE_MODEL, "cpu", "int8"

        hypothesis = self._transcriber.transcribe(
            audio,
            language=spec.language,
            model_name=model_name,
            device=device,
            compute_type=compute_type,
        )
        reference = script.full_narration()
        wer_report = compute_wer(
            reference,
            hypothesis,
            model=model_name,
            threshold=spec.wer_threshold,
        )
        self._emit(spec.stage, 2, t0)

        segments = build_alignment_segments(script, audio_duration_sec, hints=hints)
        align_device = "cuda" if spec.model_tier == "gpu" else "cpu"
        aligned_words = self._forced_aligner.align(
            audio,
            segments,
            language=spec.language,
            device=align_device,
            model_name=FORCED_ALIGN_MODEL,
        )
        words = reconcile_lexical_timings(segments, aligned_words, audio_duration_sec)
        self._emit(spec.stage, 3, t0)

        try:
            ass_content = render_ass_subtitles(
                words,
                BrandSubtitleStyle(
                    font_family=spec.brand_tokens.font_family,
                    primary_color=spec.brand_tokens.primary_color,
                    active_word_color=spec.brand_tokens.active_word_color,
                ),
            )
        except ValueError as exc:
            raise AlignerDataError(f"subtitle rendering failed: {exc}") from exc

        document = WordTimingsDocument(
            schema_version=1,
            language=spec.language,
            audio_duration_sec=audio_duration_sec,
            model=FORCED_ALIGN_MODEL,
            words=words,
        )
        word_timings_payload = write_word_timings_json(document, work_dir / WORD_TIMINGS_FILENAME)
        wer_payload = (wer_report.model_dump_json(indent=2) + "\n").encode("utf-8")
        (work_dir / WER_REPORT_FILENAME).write_bytes(wer_payload)
        ass_payload = write_ass_file(ass_content, work_dir / SUBTITLES_FILENAME)

        outputs: dict[str, ArtifactChecksum] = {
            "word_timings": self._s3_store.upload_bytes(
                spec.outputs.word_timings_s3_key,
                word_timings_payload,
                JSON_CONTENT_TYPE,
            ),
            "wer_report": self._s3_store.upload_bytes(
                spec.outputs.wer_report_s3_key,
                wer_payload,
                JSON_CONTENT_TYPE,
            ),
            "subtitles_ass": self._s3_store.upload_bytes(
                spec.outputs.subtitles_ass_s3_key,
                ass_payload,
                ASS_CONTENT_TYPE,
            ),
        }

        stage_result = StageResult(
            exit_code=EXIT_OK,
            duration_seconds=round(time.monotonic() - t0, 3),
            peak_memory_gib=round(_measure_peak_memory_gib(), 4),
            model_used=f"{model_name}+{FORCED_ALIGN_MODEL}",
            wer=wer_report.wer,
            wer_flagged=wer_report.flagged,
            outputs=outputs,
        )

        if result_s3_key:
            self._s3_store.upload_bytes(
                result_s3_key,
                (stage_result.model_dump_json(indent=2) + "\n").encode("utf-8"),
                JSON_CONTENT_TYPE,
            )

        self._emit(spec.stage, 4, t0)
        return stage_result


def _require_env(env: Mapping[str, str], name: str) -> str | None:
    """Read one required environment variable without echoing its value.

    Pre-conditions:
        ``env`` is the environment mapping to consult and ``name`` is the
        variable that must be present and non-empty.
    Post-conditions:
        Returns the value when it is a non-blank string; otherwise a short
        message naming only ``name`` is written to :data:`sys.stderr` and
        ``None`` is returned so the caller can exit as unavailable.
    """

    value = env.get(name, "")
    if not value.strip():
        print(f"yt-aligner: missing required environment variable {name}", file=sys.stderr)
        return None
    return value


def run_from_env(
    environ: Mapping[str, str] | None = None,
    s3_store: S3ArtifactStore | None = None,
    transcriber: Transcriber | None = None,
    forced_aligner: ForcedAligner | None = None,
    ffmpeg_bin: str = "ffmpeg",
    progress_stream: TextIO | None = None,
) -> int:
    """Run one aligner attempt driven entirely by environment variables.

    Pre-conditions:
        ``environ`` defaults to :data:`os.environ`; ``STAGE_SPEC_S3_KEY`` and
        ``STAGE_RESULT_S3_KEY`` must be set, and when ``s3_store`` is omitted so
        must ``S3_ENDPOINT``, ``S3_BUCKET``, ``S3_ACCESS_KEY`` and
        ``S3_SECRET_KEY`` (``S3_REGION`` defaults to ``"us-east-1"``).
    Post-conditions:
        Returns :data:`EXIT_OK` on success, ``exc.exit_code`` for any
        :class:`AlignerError`, :data:`EXIT_DATAERR` for an invalid stage spec and
        :data:`EXIT_UNAVAILABLE` for missing configuration or unexpected faults;
        all diagnostics name only variable names, never their values, and the
        scratch work directory is always removed.
    """

    env = os.environ if environ is None else environ

    spec_key = _require_env(env, "STAGE_SPEC_S3_KEY")
    if spec_key is None:
        return EXIT_UNAVAILABLE
    result_key = _require_env(env, "STAGE_RESULT_S3_KEY")
    if result_key is None:
        return EXIT_UNAVAILABLE

    store = s3_store
    if store is None:
        endpoint = _require_env(env, "S3_ENDPOINT")
        bucket = _require_env(env, "S3_BUCKET")
        access_key = _require_env(env, "S3_ACCESS_KEY")
        secret_key = _require_env(env, "S3_SECRET_KEY")
        if endpoint is None or bucket is None or access_key is None or secret_key is None:
            return EXIT_UNAVAILABLE
        store = Boto3S3ArtifactStore(
            endpoint_url=endpoint,
            bucket=bucket,
            access_key=access_key,
            secret_key=secret_key,
            region_name=env.get("S3_REGION", DEFAULT_S3_REGION) or DEFAULT_S3_REGION,
        )

    try:
        spec_payload = store.download_bytes(spec_key)
        try:
            spec = StageSpec.model_validate_json(spec_payload)
        except (ValidationError, ValueError) as exc:
            print(f"yt-aligner: invalid stage spec {spec_key!r}: {exc}", file=sys.stderr)
            return EXIT_DATAERR

        with tempfile.TemporaryDirectory(prefix="yt-aligner-") as tmp_dir:
            pipeline = AlignerPipeline(
                s3_store=store,
                transcriber=transcriber,
                forced_aligner=forced_aligner,
                ffmpeg_bin=ffmpeg_bin,
                progress_stream=progress_stream,
            )
            pipeline.run(spec, Path(tmp_dir), result_s3_key=result_key)
    except AlignerError as exc:
        print(f"yt-aligner: {exc.message}", file=sys.stderr)
        return exc.exit_code
    except (ValidationError, ValueError) as exc:
        print(f"yt-aligner: invalid stage input data: {exc}", file=sys.stderr)
        return EXIT_DATAERR
    except Exception as exc:  # pragma: no cover - defensive top-level guard
        print(f"yt-aligner: unexpected failure: {type(exc).__name__}", file=sys.stderr)
        return EXIT_UNAVAILABLE

    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Console-script entrypoint for the ``yt-aligner`` stage binary.

    Pre-conditions:
        No arguments are required; ``argv`` is accepted (and ignored) for
        ``prog:main`` entrypoint compatibility since the stage is configured
        exclusively through environment variables.
    Post-conditions:
        Returns the process exit code produced by :func:`run_from_env` without
        printing secrets, and never raises into the interpreter.
    """

    return run_from_env()
