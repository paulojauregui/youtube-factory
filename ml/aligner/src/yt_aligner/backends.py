"""Inference backends for transcription and forced alignment.

Responsibility: adapt the optional third-party inference stacks
(``faster-whisper`` and ``whisperx``) to the aligner's narrow contracts. This
module owns backend selection details (CUDA capability probing, CPU fallback,
memory-exhaustion classification) so the orchestrating aligner never imports
heavy ML libraries directly.

Pre-conditions:
    Callers supply audio as a mono ``float32`` waveform array and pass model,
    device and compute-type identifiers as plain strings.
Post-conditions:
    Successful calls return plain Python data (a transcript string or a list
    of word dictionaries). Failures are surfaced exclusively as
    :class:`yt_aligner.errors.AlignerError` subclasses.
"""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from typing import Any, Protocol

import numpy as np
from numpy.typing import NDArray

from yt_aligner.errors import (
    AlignerDataError,
    AlignerError,
    AlignerOOMError,
    AlignerUnavailableError,
    _is_cuda_oom,
)
from yt_aligner.models import AlignmentSegment


class Transcriber(Protocol):
    """Contract for a speech-to-text backend.

    Pre-conditions:
        ``audio`` is a one-dimensional mono waveform of samples normalised to
        the ``[-1, 1]`` range. ``language`` is a language code, ``model_name``
        identifies a resolvable model, ``device`` is a torch style device name
        and ``compute_type`` is a backend-recognised quantisation name.
    Post-conditions:
        Implementations return the full transcript as a single string, or
        raise an :class:`AlignerError` subclass when the backend cannot run.
    """

    def transcribe(
        self,
        audio: NDArray[np.float32],
        language: str,
        model_name: str,
        device: str,
        compute_type: str,
    ) -> str:
        """Transcribe ``audio`` into a plain-text transcript.

        Pre-conditions:
            ``audio`` is a one-dimensional mono ``float32`` waveform with
            samples normalised to ``[-1, 1]``. ``language`` is a language
            code, ``model_name`` a resolvable model identifier, ``device`` a
            torch style device name and ``compute_type`` a backend
            recognised quantisation name.
        Post-conditions:
            Returns the complete transcript as a single string, or raises an
            :class:`yt_aligner.errors.AlignerError` subclass when the backend
            cannot run. Implementations never mutate ``audio``.
        """
        ...


def _ctranslate2_cuda_available() -> bool:
    """Report whether the installed ``ctranslate2`` sees a CUDA device.

    Pre-conditions:
        None; the function never raises regardless of what is installed.
    Post-conditions:
        Returns ``True`` only when ``ctranslate2`` is importable, exposes a
        callable ``get_cuda_device_count`` and that call reports at least one
        device. Any import, attribute or call failure yields ``False``.
    """
    try:
        ct2: Any = importlib.import_module("ctranslate2")
        count_fn = getattr(ct2, "get_cuda_device_count", None)
        if not callable(count_fn):
            return False
        return int(count_fn()) > 0
    except Exception:
        return False


def _is_ctranslate2_cuda_unsupported(exc: BaseException) -> bool:
    """Detect the "ctranslate2 not compiled with CUDA support" failure mode.

    Pre-conditions:
        ``exc`` is a caught exception instance.
    Post-conditions:
        Returns ``True`` when ``exc`` or any exception reachable through its
        ``__cause__`` / ``__context__`` chains mentions that CUDA support is
        missing. Traversal is cycle-safe; unrelated chains return ``False``.
    """
    seen: set[int] = set()
    pending: list[BaseException | None] = [exc]
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        if "not compiled with cuda support" in str(current).lower():
            return True
        pending.append(current.__cause__)
        pending.append(current.__context__)
    return False


class FasterWhisperTranscriber:
    """Transcribe audio with ``faster-whisper``.

    Pre-conditions:
        Same argument contract as :class:`Transcriber`. The ``faster_whisper``
        package must be importable at call time; it is imported lazily so this
        module stays light to import.
    Post-conditions:
        Returns whitespace-joined non-empty segment texts. When the installed
        ``ctranslate2`` build lacks CUDA support, the run transparently falls
        back to CPU with ``int8`` compute. Memory exhaustion raises
        :class:`AlignerOOMError`; any other backend failure raises
        :class:`AlignerUnavailableError`.
    """

    def transcribe(
        self,
        audio: NDArray[np.float32],
        language: str,
        model_name: str,
        device: str,
        compute_type: str,
    ) -> str:
        """Run speech-to-text over ``audio``.

        Pre-conditions:
            ``audio`` is a mono ``float32`` waveform; ``language``,
            ``model_name``, ``device`` and ``compute_type`` are non-empty
            backend-recognised identifiers.
        Post-conditions:
            Returns a single transcript string built from the backend's
            segment texts, or raises an :class:`AlignerError` subclass.
        """
        effective_device = device
        effective_compute_type = compute_type
        if device == "cuda" and not _ctranslate2_cuda_available():
            effective_device = "cpu"
            effective_compute_type = "int8"

        try:
            from faster_whisper import WhisperModel

            def _run(dev: str, ctype: str) -> str:
                model = WhisperModel(model_name, device=dev, compute_type=ctype)
                segments, _info = model.transcribe(
                    audio, language=language, beam_size=5, vad_filter=False
                )
                pieces: list[str] = []
                for segment in segments:
                    text = str(segment.text).strip()
                    if text:
                        pieces.append(text)
                return " ".join(pieces)

            try:
                return _run(effective_device, effective_compute_type)
            except Exception as exc:
                if effective_device == "cuda" and _is_ctranslate2_cuda_unsupported(exc):
                    effective_device = "cpu"
                    effective_compute_type = "int8"
                    return _run(effective_device, effective_compute_type)
                raise
        except AlignerError:
            raise
        except Exception as exc:
            if _is_cuda_oom(exc):
                raise AlignerOOMError(
                    f"faster-whisper ({model_name}) exhausted its memory budget on "
                    f"{effective_device}: {exc}"
                ) from exc
            raise AlignerUnavailableError(
                f"faster-whisper transcription failed with {model_name} on "
                f"{effective_device}: {exc}"
            ) from exc


class ForcedAligner(Protocol):
    """Contract for a word-level forced alignment backend.

    Pre-conditions:
        ``audio`` is a mono ``float32`` waveform, ``segments`` is a non-empty
        ordered timeline of :class:`yt_aligner.models.AlignmentSegment`,
        ``language`` is a language code, ``device`` is a torch style device
        name and ``model_name`` identifies an alignment model.
    Post-conditions:
        Implementations return a list of word dictionaries carrying at least a
        ``scene_number`` key, or raise an :class:`AlignerError` subclass.
    """

    def align(
        self,
        audio: NDArray[np.float32],
        segments: Sequence[AlignmentSegment],
        language: str,
        device: str,
        model_name: str,
    ) -> list[dict[str, Any]]:
        """Force-align ``segments`` onto ``audio`` at word level.

        Pre-conditions:
            ``audio`` is a one-dimensional mono ``float32`` waveform,
            ``segments`` is a non-empty ordered timeline of
            :class:`yt_aligner.models.AlignmentSegment`, ``language`` is a
            language code, ``device`` a torch style device name and
            ``model_name`` an alignment model identifier.
        Post-conditions:
            Returns one dictionary per aligned word, each carrying at least a
            ``scene_number`` key and preserving the timeline order, or raises
            an :class:`yt_aligner.errors.AlignerError` subclass. Implementations
            never mutate ``audio`` or ``segments``.
        """
        ...


class WhisperXForcedAligner:
    """Align segment texts to audio with ``whisperx``.

    Pre-conditions:
        The ``whisperx`` package must be importable at call time; it is
        imported lazily so this module stays light to import.
    Post-conditions:
        Returns one dictionary per aligned word, each merged with the
        ``scene_number`` of the owning segment. An empty ``segments`` timeline
        raises :class:`AlignerDataError`. Memory exhaustion raises
        :class:`AlignerOOMError`; any other backend failure raises
        :class:`AlignerUnavailableError`.
    """

    def align(
        self,
        audio: NDArray[np.float32],
        segments: Sequence[AlignmentSegment],
        language: str,
        device: str,
        model_name: str,
    ) -> list[dict[str, Any]]:
        """Force-align ``segments`` onto ``audio``.

        Pre-conditions:
            ``segments`` is non-empty; ``audio`` is a mono ``float32``
            waveform; ``language``, ``device`` and ``model_name`` identify an
            installable alignment model.
        Post-conditions:
            Returns aligned word dictionaries annotated with ``scene_number``,
            or raises an :class:`AlignerError` subclass.
        """
        if not segments:
            raise AlignerDataError("cannot force-align an empty segment timeline")

        try:
            import whisperx

            align_model, metadata = whisperx.load_align_model(
                language_code=language, device=device, model_name=model_name
            )
            payload = [
                {"text": segment.text, "start": segment.start, "end": segment.end}
                for segment in segments
            ]
            result = whisperx.align(
                payload, align_model, metadata, audio, device, return_char_alignments=False
            )
            raw_segments = result.get("segments", [])
            if not raw_segments:
                raw_segments = result.get("word_segments", [])
            last_index = len(segments) - 1
            words: list[dict[str, Any]] = []
            for index, raw_segment in enumerate(raw_segments):
                scene_number = segments[min(index, last_index)].scene_number
                if not isinstance(raw_segment, dict):
                    continue
                nested = raw_segment.get("words")
                rows = nested if isinstance(nested, list) else [raw_segment]
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    words.append({**row, "scene_number": scene_number})
            return words
        except AlignerError:
            raise
        except Exception as exc:
            if _is_cuda_oom(exc):
                raise AlignerOOMError(
                    f"whisperx alignment ({model_name}) on {device} exhausted its "
                    f"memory budget: {exc}"
                ) from exc
            raise AlignerUnavailableError(
                f"whisperx forced alignment failed with {model_name} on {device}: {exc}"
            ) from exc
