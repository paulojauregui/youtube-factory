"""WhisperX two-pass alignment stage: contracts, audio decoding and WER scoring.

This module owns the stage contract (exit codes, model identifiers, Pydantic
input/output models), the ``ffmpeg`` CLI based audio decoder that produces
16 kHz mono ``float32`` samples, and the exact-Levenshtein word error rate
scorer used to gate the pipeline. Heavy inference imports are deferred to the
runtime helpers so importing this module stays cheap and side-effect free.

Pre-conditions:
    - The module is importable from ``src`` via absolute imports only; relative
      imports are banned repository-wide by Ruff ``TID252``.
    - No ``av`` (PyAV) or ``pyannote`` dependency may ever be imported here;
      decoding uses the ``ffmpeg`` executable plus ``soundfile`` only.

Post-conditions:
    - Every public constant, exception, model and function documented below
      behaves exactly as specified in its own Design-by-Contract block.
    - Failures are reported exclusively through the :class:`AlignerError`
      hierarchy, each carrying the process exit code the CLI must return.
"""

from __future__ import annotations

import importlib
import math
import re
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, Protocol

import numpy as np
import soundfile
from numpy.typing import NDArray
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

EXIT_OK: int = 0
EXIT_DATAERR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75
TARGET_SAMPLE_RATE: int = 16000
DEFAULT_WER_THRESHOLD: float = 0.08
PRIMARY_TRANSCRIBE_MODEL: str = "large-v3-turbo"
CPU_FALLBACK_TRANSCRIBE_MODEL: str = "small.en"
FORCED_ALIGN_MODEL: str = "WAV2VEC2_ASR_LARGE_LV60K_960H"

_WER_TOKEN_RE: re.Pattern[str] = re.compile(r"[a-z0-9]+(?:'[a-z0-9]+)*")


class AlignerError(Exception):
    """Base failure raised by the aligner stage, carrying a process exit code.

    Pre-conditions:
        ``message`` is a human-readable description of the failure and
        ``exit_code`` is the numeric status the CLI must return.
    Post-conditions:
        The exception stores both values on ``self.message`` and
        ``self.exit_code`` and forwards ``message`` to :class:`Exception`, so
        ``str(err)`` equals ``message``.
    """

    def __init__(self, message: str, exit_code: int) -> None:
        super().__init__(message)
        self.message = message
        self.exit_code = exit_code


class AlignerDataError(AlignerError):
    """Invalid, missing or unreadable input data (``EX_DATAERR`` exit code).

    Pre-conditions:
        ``message`` describes the offending input; ``exit_code`` may be
        overridden but defaults to :data:`EXIT_DATAERR`.
    Post-conditions:
        ``exit_code`` equals :data:`EXIT_DATAERR` unless explicitly overridden.
    """

    def __init__(self, message: str, exit_code: int = EXIT_DATAERR) -> None:
        super().__init__(message, exit_code)


class AlignerUnavailableError(AlignerError):
    """A required external dependency is unavailable (``EX_UNAVAILABLE``).

    Pre-conditions:
        ``message`` identifies the missing binary, model or service;
        ``exit_code`` defaults to :data:`EXIT_UNAVAILABLE`.
    Post-conditions:
        ``exit_code`` equals :data:`EXIT_UNAVAILABLE` unless explicitly
        overridden, signalling that a retry after provisioning may succeed.
    """

    def __init__(self, message: str, exit_code: int = EXIT_UNAVAILABLE) -> None:
        super().__init__(message, exit_code)


class AlignerOOMError(AlignerError):
    """The stage exhausted its memory budget (``EX_DATAERR``-style OOM code).

    Pre-conditions:
        ``message`` describes the memory pressure observed; ``exit_code``
        defaults to :data:`EXIT_OOM`.
    Post-conditions:
        ``exit_code`` equals :data:`EXIT_OOM` unless explicitly overridden,
        signalling that the caller should retry on a smaller model tier.
    """

    def __init__(self, message: str, exit_code: int = EXIT_OOM) -> None:
        super().__init__(message, exit_code)


class BrandTokens(BaseModel):
    """Brand styling tokens forwarded to the subtitle renderer.

    Pre-conditions:
        ``font_family``, ``primary_color`` and ``active_word_color`` are
        supplied by the brand context; ``font_file`` is an empty string when no
        custom font asset is available.
    Post-conditions:
        Values are stored verbatim and unknown extra fields supplied by
        upstream producers are ignored.
    """

    model_config = ConfigDict(extra="ignore")

    font_family: str
    primary_color: str
    active_word_color: str
    font_file: str = ""


class AlignerInputs(BaseModel):
    """S3 locations of the artefacts consumed by the aligner stage.

    Pre-conditions:
        ``audio_s3_key`` and ``script_s3_key`` reference objects that exist and
        ``sentence_timings_s3_key`` is ``None`` or a key holding sentence-level
        timing hints.
    Post-conditions:
        Keys are stored verbatim; unknown extra fields are ignored.
    """

    model_config = ConfigDict(extra="ignore")

    audio_s3_key: str
    script_s3_key: str
    sentence_timings_s3_key: str | None = None


class AlignerOutputs(BaseModel):
    """S3 locations the aligner stage writes its artefacts to.

    Pre-conditions:
        The three keys are distinct and writable by the stage credentials.
    Post-conditions:
        Keys are stored verbatim and are used to publish word timings, the WER
        report and the rendered ``.ass`` subtitle file.
    """

    word_timings_s3_key: str
    wer_report_s3_key: str
    subtitles_ass_s3_key: str


class StageSpec(BaseModel):
    """Full job description handed to the aligner stage by the orchestrator.

    Pre-conditions:
        ``run_id`` is non-empty, ``attempt`` is a positive integer,
        ``model_tier`` is ``"gpu"`` or ``"cpu"``, and ``inputs``/``outputs``
        /``brand_tokens`` are populated.
    Post-conditions:
        ``stage`` defaults to ``"aligner"``, ``attempt`` to ``1``,
        ``model_tier`` to ``"gpu"``, ``language`` to ``"en"`` and
        ``wer_threshold`` to :data:`DEFAULT_WER_THRESHOLD`; extra fields are
        ignored so the orchestrator may evolve its payload.
    """

    model_config = ConfigDict(extra="ignore")

    run_id: str
    stage: str = "aligner"
    attempt: int = 1
    model_tier: Literal["gpu", "cpu"] = "gpu"
    language: str = "en"
    wer_threshold: float = DEFAULT_WER_THRESHOLD
    inputs: AlignerInputs
    outputs: AlignerOutputs
    brand_tokens: BrandTokens


class ScriptScene(BaseModel):
    """One narrated scene of the short-form script.

    Pre-conditions:
        ``scene_number`` is the 1-based scene index, ``narration`` is the
        spoken text and ``duration_sec`` is the planned on-screen duration.
    Post-conditions:
        Fields are stored verbatim; unknown extra fields are ignored.
    """

    model_config = ConfigDict(extra="ignore")

    scene_number: int
    narration: str
    duration_sec: float = 0.0


class ShortScript(BaseModel):
    """Parsed script document: the ordered list of scenes to be aligned.

    Pre-conditions:
        ``scenes`` is ordered by ascending ``scene_number``.
    Post-conditions:
        The scene list is stored verbatim and :meth:`full_narration` yields the
        reference transcript used for transcription quality scoring.
    """

    model_config = ConfigDict(extra="ignore")

    scenes: list[ScriptScene]

    def full_narration(self) -> str:
        """Join every non-empty scene narration into one reference transcript.

        Pre-conditions:
            No arguments are required beyond a constructed instance; scenes may
            contain blank or whitespace-only narration.
        Post-conditions:
            Returns the scene narrations, each stripped of surrounding
            whitespace, joined by single spaces; blank narrations are skipped
            entirely so gaps never produce double spaces.
        """

        return " ".join(s.narration.strip() for s in self.scenes if s.narration.strip())


class SentenceTimingHint(BaseModel):
    """Sentence-level timing hint used to seed forced alignment.

    Pre-conditions:
        ``text`` is the sentence as spoken and ``end >= start`` with both
        values expressed in seconds (accepted via ``start``/``start_sec`` and
        ``end``/``end_sec`` aliases).
    Post-conditions:
        Fields are stored verbatim on ``.start`` and ``.end``; ``scene_number``
        defaults to ``1`` and unknown extra fields are ignored.
    """

    model_config = ConfigDict(extra="ignore")

    text: str
    start: float = Field(validation_alias=AliasChoices("start", "start_sec"))
    end: float = Field(validation_alias=AliasChoices("end", "end_sec"))
    scene_number: int = 1


class AlignmentSegment(BaseModel):
    """A time-aligned segment of narration attributed to one scene.

    Pre-conditions:
        ``start`` and ``end`` are non-negative seconds with ``end >= start``,
        measured from the beginning of the audio asset.
    Post-conditions:
        The segment carries the aligned ``text`` together with its scene
        attribution and time interval, ready for word-level expansion.
    """

    scene_number: int
    text: str
    start: float
    end: float


class WERReport(BaseModel):
    """Serialisable word error rate report published by the stage.

    Pre-conditions:
        Word counts are non-negative, ``wer`` is the normalised edit distance
        of :func:`compute_wer`, and ``flagged`` is ``wer > threshold``.
    Post-conditions:
        ``schema_version`` defaults to ``1`` and the reference and hypothesis
        texts are retained verbatim for downstream auditing.
    """

    schema_version: int = 1
    model: str
    reference_word_count: int
    hypothesis_word_count: int
    substitutions: int
    deletions: int
    insertions: int
    wer: float
    threshold: float
    flagged: bool
    flag_reason: str | None = None
    reference_text: str
    hypothesis_text: str


class ArtifactChecksum(BaseModel):
    """Integrity descriptor for one published artefact.

    Pre-conditions:
        ``sha256`` is the lowercase hex digest of the object body and
        ``size_bytes`` is its exact byte length.
    Post-conditions:
        The values are stored verbatim and are recorded in
        :attr:`StageResult.outputs` under the output field name.
    """

    key: str
    sha256: str
    size_bytes: int


class StageResult(BaseModel):
    """Terminal outcome of one aligner attempt, reported to the orchestrator.

    Pre-conditions:
        ``exit_code`` is one of the ``EXIT_*`` constants, ``model_used`` names
        the transcription model that ran, and every key of ``outputs`` matches
        an :class:`AlignerOutputs` field name.
    Post-conditions:
        The instance is JSON-serialisable and fully describes the attempt for
        retries, observability and WER gating decisions.
    """

    exit_code: int
    duration_seconds: float
    peak_memory_gib: float
    model_used: str
    wer: float
    wer_flagged: bool
    outputs: dict[str, ArtifactChecksum]


class _EditOps(NamedTuple):
    """Immutable container for the Levenshtein edit counts of one comparison.

    Pre-conditions:
        ``total`` equals ``substitutions + deletions + insertions`` for the
        compared token sequences.
    Post-conditions:
        The four integers are stored immutably and are unpacked by
        :func:`compute_wer` into the published :class:`WERReport`.
    """

    total: int
    substitutions: int
    deletions: int
    insertions: int


def _levenshtein_ops(reference: list[str], hypothesis: list[str]) -> _EditOps:
    """Compute the exact Levenshtein edit breakdown between two token lists.

    Pre-conditions:
        ``reference`` and ``hypothesis`` are (possibly empty) sequences of
        already-normalised tokens; neither list is mutated.
    Post-conditions:
        Returns an :class:`_EditOps` whose ``total`` is the minimal number of
        single-token substitutions, deletions and insertions turning
        ``reference`` into ``hypothesis``, with the per-operation counters
        summing to that same minimum.
    """

    rows = len(reference) + 1
    cols = len(hypothesis) + 1
    cost = [[0] * cols for _ in range(rows)]
    subs = [[0] * cols for _ in range(rows)]
    dels = [[0] * cols for _ in range(rows)]
    inss = [[0] * cols for _ in range(rows)]

    for row in range(1, rows):
        cost[row][0] = row
        dels[row][0] = row
    for col in range(1, cols):
        cost[0][col] = col
        inss[0][col] = col

    for row in range(1, rows):
        ref_token = reference[row - 1]
        for col in range(1, cols):
            if ref_token == hypothesis[col - 1]:
                cost[row][col] = cost[row - 1][col - 1]
                subs[row][col] = subs[row - 1][col - 1]
                dels[row][col] = dels[row - 1][col - 1]
                inss[row][col] = inss[row - 1][col - 1]
                continue
            deletion = cost[row - 1][col] + 1
            insertion = cost[row][col - 1] + 1
            substitution = cost[row - 1][col - 1] + 1
            best = deletion
            if insertion < best:
                best = insertion
            if substitution < best:
                best = substitution
            cost[row][col] = best
            if best == substitution:
                subs[row][col] = subs[row - 1][col - 1] + 1
                dels[row][col] = dels[row - 1][col - 1]
                inss[row][col] = inss[row - 1][col - 1]
            elif best == deletion:
                subs[row][col] = subs[row - 1][col]
                dels[row][col] = dels[row - 1][col] + 1
                inss[row][col] = inss[row - 1][col]
            else:
                subs[row][col] = subs[row][col - 1]
                dels[row][col] = dels[row][col - 1]
                inss[row][col] = inss[row][col - 1] + 1

    return _EditOps(
        total=cost[rows - 1][cols - 1],
        substitutions=subs[rows - 1][cols - 1],
        deletions=dels[rows - 1][cols - 1],
        insertions=inss[rows - 1][cols - 1],
    )


def decode_audio_to_16khz_mono(audio_path: Path, ffmpeg_bin: str = "ffmpeg") -> NDArray[np.float32]:
    """Decode any media file into 16 kHz mono ``float32`` samples via ``ffmpeg``.

    Pre-conditions:
        ``audio_path`` is an existing readable regular media file and
        ``ffmpeg_bin`` is an executable resolvable on ``PATH`` (or an absolute
        path) able to write ``pcm_f32le`` wav output.
    Post-conditions:
        Returns a contiguous one-dimensional ``float32`` array sampled at
        :data:`TARGET_SAMPLE_RATE`, containing only finite values and at least
        one sample; the temporary wav file is always removed. Raises
        :class:`AlignerDataError` when the file is missing, ``ffmpeg`` exits
        non-zero, or the decoded payload is malformed, and
        :class:`AlignerUnavailableError` when ``ffmpeg`` cannot be executed.
    """

    if not audio_path.is_file():
        raise AlignerDataError(f"audio file not found: {audio_path}")

    handle = tempfile.NamedTemporaryFile(suffix=".wav", delete=False)
    tmp_path = Path(handle.name)
    handle.close()

    try:
        command = [
            ffmpeg_bin,
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-y",
            "-i",
            str(audio_path),
            "-ac",
            "1",
            "-ar",
            str(TARGET_SAMPLE_RATE),
            "-f",
            "wav",
            "-acodec",
            "pcm_f32le",
            str(tmp_path),
        ]
        try:
            completed = subprocess.run(
                command,
                check=False,
                capture_output=True,
                text=True,
            )
        except (FileNotFoundError, OSError) as exc:
            raise AlignerUnavailableError(
                f"unable to execute ffmpeg ({ffmpeg_bin!r}): {exc}",
            ) from exc

        if completed.returncode != 0:
            detail = (completed.stderr or "").strip() or f"exit code {completed.returncode}"
            raise AlignerDataError(f"ffmpeg failed to decode {audio_path}: {detail}")

        try:
            raw_audio, sample_rate = soundfile.read(str(tmp_path), dtype="float32", always_2d=False)
        except AlignerError:
            raise
        except Exception as exc:
            raise AlignerDataError(f"unable to read decoded wav for {audio_path}: {exc}") from exc

        if int(sample_rate) != TARGET_SAMPLE_RATE:
            raise AlignerDataError(
                f"decoded sample rate {int(sample_rate)} != required {TARGET_SAMPLE_RATE}",
            )

        audio = np.asarray(raw_audio, dtype=np.float32)
        if audio.ndim != 1:
            raise AlignerDataError(f"decoded audio must be mono 1-D, got shape {audio.shape}")
        if audio.size == 0:
            raise AlignerDataError(f"decoded audio for {audio_path} is empty")
        if not bool(np.all(np.isfinite(audio))):
            raise AlignerDataError(f"decoded audio for {audio_path} contains non-finite samples")

        return audio
    finally:
        tmp_path.unlink(missing_ok=True)


_UNIT_WORDS: dict[str, int] = {
    "zero": 0,
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
}

_TEEN_WORDS: dict[str, int] = {
    "ten": 10,
    "eleven": 11,
    "twelve": 12,
    "thirteen": 13,
    "fourteen": 14,
    "fifteen": 15,
    "sixteen": 16,
    "seventeen": 17,
    "eighteen": 18,
    "nineteen": 19,
}

_TENS_WORDS: dict[str, int] = {
    "twenty": 20,
    "thirty": 30,
    "forty": 40,
    "fifty": 50,
    "sixty": 60,
    "seventy": 70,
    "eighty": 80,
    "ninety": 90,
}

_SCALE_WORDS: dict[str, int] = {
    "billion": 1_000_000_000,
    "million": 1_000_000,
    "thousand": 1_000,
}


def _parse_two_digit_word(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a spoken integer in ``0..99`` starting at ``idx`` if present.

    Pre-conditions:
        ``tokens`` contains lower-case word tokens and ``0 <= idx <= len(tokens)``.
    Post-conditions:
        Returns ``(value, next_idx)`` when a valid cardinal word or tens+unit
        pair starts at ``idx``, or ``None`` without mutating ``tokens``.
    """

    if idx >= len(tokens):
        return None
    tok = tokens[idx]
    if tok in _UNIT_WORDS:
        return _UNIT_WORDS[tok], idx + 1
    if tok in _TEEN_WORDS:
        return _TEEN_WORDS[tok], idx + 1
    if tok in _TENS_WORDS:
        val = _TENS_WORDS[tok]
        next_idx = idx + 1
        if (
            next_idx < len(tokens)
            and tokens[next_idx] in _UNIT_WORDS
            and _UNIT_WORDS[tokens[next_idx]] > 0
        ):
            val += _UNIT_WORDS[tokens[next_idx]]
            next_idx += 1
        return val, next_idx
    return None


def _parse_under_thousand(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a spoken integer under 1,000 (including ``NN hundred ...``) at ``idx``.

    Pre-conditions:
        ``tokens`` contains lower-case word tokens and ``0 <= idx <= len(tokens)``.
    Post-conditions:
        Returns ``(value, next_idx)`` for cardinals such as ``42``, ``105``, or
        ``1900`` (``nineteen hundred``), or ``None`` if ``idx`` does not start
        with a cardinal number word.
    """

    head = _parse_two_digit_word(tokens, idx)
    if head is None:
        return None
    val, next_idx = head
    if next_idx < len(tokens) and tokens[next_idx] == "hundred" and 1 <= val <= 99:
        val *= 100
        next_idx += 1
        tail_idx = next_idx
        if tail_idx < len(tokens) and tokens[tail_idx] == "and":
            tail_idx += 1
            tail = _parse_two_digit_word(tokens, tail_idx)
            if tail is not None and tail[0] > 0:
                return val + tail[0], tail[1]
            return val, next_idx
        tail = _parse_two_digit_word(tokens, next_idx)
        if tail is not None and tail[0] > 0:
            return val + tail[0], tail[1]
    return val, next_idx


def _parse_cardinal_number(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse a multi-scale spoken English cardinal integer starting at ``idx``.

    Pre-conditions:
        ``tokens`` contains lower-case word tokens and ``0 <= idx <= len(tokens)``.
    Post-conditions:
        Returns ``(value, next_idx)`` for cardinals using decreasing scales
        (``billion``, ``million``, ``thousand``) and optional ``and`` connectors
        between a scale and a sub-hundred remainder, or ``None`` when no
        cardinal begins at ``idx``.
    """

    chunk = _parse_under_thousand(tokens, idx)
    if chunk is None:
        return None
    val, next_idx = chunk
    if next_idx >= len(tokens) or tokens[next_idx] not in _SCALE_WORDS:
        return val, next_idx

    total = 0
    prev_scale = 10_000_000_000
    cur_val = val
    pos = next_idx
    while pos < len(tokens) and tokens[pos] in _SCALE_WORDS:
        scale = _SCALE_WORDS[tokens[pos]]
        if scale >= prev_scale or cur_val == 0:
            break
        total += cur_val * scale
        prev_scale = scale
        pos += 1
        if pos >= len(tokens):
            return total, pos
        rem_pos = pos
        had_and = False
        if tokens[rem_pos] == "and":
            had_and = True
            rem_pos += 1
        rem = _parse_under_thousand(tokens, rem_pos)
        if rem is None:
            if had_and:
                return total, pos
            return total, pos
        if had_and and rem[0] >= 100:
            return total, pos
        cur_val, pos = rem
        if pos < len(tokens) and tokens[pos] in _SCALE_WORDS:
            continue
        return total + cur_val, pos
    return total + cur_val, pos


def _parse_spoken_year(tokens: list[str], idx: int) -> tuple[int, int] | None:
    """Parse four-digit spoken English years such as ``nineteen fourteen``.

    Pre-conditions:
        ``tokens`` contains lower-case word tokens and ``0 <= idx <= len(tokens)``.
    Post-conditions:
        Returns ``(year, next_idx)`` for patterns like ``nineteen fourteen``
        (``1914``), ``nineteen oh six`` (``1906``), ``nineteen forty three``
        (``1943``), and ``twenty twenty six`` (``2026``), without matching
        multiplier phrases such as ``twenty thousand``.
    """

    if idx >= len(tokens):
        return None
    tok = tokens[idx]
    century: int | None = None
    if tok in _TEEN_WORDS and tok != "ten":
        century = _TEEN_WORDS[tok]
    elif tok == "twenty":
        century = 20
    if century is None or idx + 1 >= len(tokens):
        return None
    nxt = tokens[idx + 1]
    if nxt in _SCALE_WORDS or nxt == "hundred":
        return None
    if nxt in {"oh", "o"} and idx + 2 < len(tokens) and tokens[idx + 2] in _UNIT_WORDS:
        unit = _UNIT_WORDS[tokens[idx + 2]]
        if 1 <= unit <= 9:
            return century * 100 + unit, idx + 3
        return None
    tail = _parse_two_digit_word(tokens, idx + 1)
    if tail is None or tail[0] < 10:
        return None
    tail_val, end_idx = tail
    if end_idx < len(tokens) and (tokens[end_idx] in _SCALE_WORDS or tokens[end_idx] == "hundred"):
        return None
    return century * 100 + tail_val, end_idx


def _normalize_number_tokens(tokens: list[str]) -> list[str]:
    """Canonicalize spoken English cardinal numbers and years into digit strings.

    Pre-conditions:
        ``tokens`` is a list of lower-case alphanumeric tokens produced from free
        text.
    Post-conditions:
        Returns a new token list in document order with spoken years and
        cardinal numbers replaced by canonical base-10 digit strings, leaving
        non-numeric words, articles (such as ``a``), and contractions untouched.
    """

    out: list[str] = []
    idx = 0
    while idx < len(tokens):
        year_match = _parse_spoken_year(tokens, idx)
        if year_match is not None:
            year_val, idx = year_match
            out.append(str(year_val))
            continue
        cardinal_match = _parse_cardinal_number(tokens, idx)
        if cardinal_match is not None:
            num_val, idx = cardinal_match
            out.append(str(num_val))
            continue
        out.append(tokens[idx])
        idx += 1
    return out


def normalize_wer_tokens(text: str) -> list[str]:
    """Split free text into canonical lower-case word tokens used for WER scoring.

    Pre-conditions:
        ``text`` is any string; punctuation, casing and whitespace style are
        irrelevant and the input is not mutated.
    Post-conditions:
        Returns the non-empty matches of ``[a-z0-9]+(?:'[a-z0-9]+)*`` against
        ``text.lower()`` in document order with spoken English cardinal numbers
        and four-digit years canonicalized to digit tokens, keeping
        contractions intact and producing no punctuation tokens.
    """

    return _normalize_number_tokens(_WER_TOKEN_RE.findall(text.lower()))


def compute_wer(
    reference: str,
    hypothesis: str,
    model: str,
    threshold: float = DEFAULT_WER_THRESHOLD,
) -> WERReport:
    """Score a transcription against its reference script with exact WER.

    Pre-conditions:
        ``reference`` is the ground-truth narration, ``hypothesis`` is the
        transcription, ``model`` names the transcription model, and
        ``threshold`` is a non-negative WER budget.
    Post-conditions:
        Returns a :class:`WERReport` whose ``wer`` is the minimal edit distance
        (substitutions + deletions + insertions) divided by the reference token
        count rounded to six decimals, ``flagged`` is ``wer > threshold``, and
        ``flag_reason`` explains the flag when set. Raises
        :class:`AlignerDataError` when ``threshold`` is negative or the
        reference yields no tokens.
    """

    if threshold < 0.0:
        raise AlignerDataError(f"wer threshold must be >= 0.0, got {threshold}")

    ref_tokens = normalize_wer_tokens(reference)
    hyp_tokens = normalize_wer_tokens(hypothesis)
    if not ref_tokens:
        raise AlignerDataError("reference text contains no word tokens to score against")

    ops = _levenshtein_ops(ref_tokens, hyp_tokens)
    wer = round((ops.substitutions + ops.deletions + ops.insertions) / len(ref_tokens), 6)
    flagged = wer > threshold
    flag_reason = f"WER {wer:.4f} exceeds threshold {threshold:.4f}" if flagged else None

    return WERReport(
        schema_version=1,
        model=model,
        reference_word_count=len(ref_tokens),
        hypothesis_word_count=len(hyp_tokens),
        substitutions=ops.substitutions,
        deletions=ops.deletions,
        insertions=ops.insertions,
        wer=wer,
        threshold=threshold,
        flagged=flagged,
        flag_reason=flag_reason,
        reference_text=reference,
        hypothesis_text=hypothesis,
    )


def _is_cuda_oom(exc: BaseException) -> bool:
    """Detect an out-of-memory failure anywhere in an exception chain.

    Pre-conditions:
        ``exc`` is a raised exception; its ``__cause__`` / ``__context__``
        chain may be cyclic or deeply nested.
    Post-conditions:
        Returns ``True`` when any exception reachable from ``exc`` (following
        both explicit chaining and implicit context, each node visited at most
        once) is named ``OutOfMemoryError`` or mentions ``"out of memory"`` in
        its message; otherwise ``False``. The exception graph is never mutated.
    """

    pending: list[BaseException] = [exc]
    seen: set[int] = {id(exc)}
    while pending:
        current = pending.pop()
        is_oom_type = current.__class__.__name__ == "OutOfMemoryError"
        if is_oom_type or "out of memory" in str(current).lower():
            return True
        for linked in (current.__cause__, current.__context__):
            if linked is not None and id(linked) not in seen:
                seen.add(id(linked))
                pending.append(linked)
    return False


def build_alignment_segments(
    script: ShortScript,
    audio_duration_sec: float,
    hints: Sequence[SentenceTimingHint] | None = None,
) -> list[AlignmentSegment]:
    """Map script scenes onto concrete ``[start, end]`` intervals of the audio.

    Pre-conditions:
        ``script`` holds the ordered scenes to align, ``audio_duration_sec`` is
        a finite strictly positive number of seconds, and ``hints`` is either
        ``None``, empty, or sentence timings expressed in the same time base as
        the decoded audio.
    Post-conditions:
        Returns one :class:`AlignmentSegment` per emitted scene, each with a
        non-empty ``text`` and ``0.0 <= start < end <= audio_duration_sec``.
        When usable hints are supplied (``0.0 <= start < end`` with finite
        bounds) their intervals are clamped into the audio range and attributed
        to the scene whose ``scene_number`` matches, falling back to positional
        pairing when ``len(hints)`` equals the number of usable scenes; the
        result is ordered by ``(scene_number, start)``. Otherwise the timeline is
        partitioned proportionally over the scenes using their ``duration_sec``
        weights (when all are finite and positive) or ``float(len(text))``
        otherwise, producing contiguous non-overlapping intervals covering
        ``[0.0, audio_duration_sec]`` exactly, with the final segment ending on
        the audio duration. Raises :class:`AlignerDataError` for a non-positive
        or non-finite duration, or when the script has no non-empty narration.
    """

    if not math.isfinite(audio_duration_sec) or audio_duration_sec <= 0.0:
        raise AlignerDataError(
            f"audio_duration_sec must be finite and > 0.0, got {audio_duration_sec!r}",
        )

    scenes: list[tuple[int, str, float]] = [
        (scene.scene_number, scene.narration.strip(), scene.duration_sec)
        for scene in script.scenes
        if scene.narration.strip()
    ]
    if not scenes:
        raise AlignerDataError("script contains no scene with non-empty narration to align")

    segments: list[AlignmentSegment] = []
    if hints:
        usable = [
            hint
            for hint in hints
            if math.isfinite(hint.start)
            and math.isfinite(hint.end)
            and 0.0 <= hint.start < hint.end
        ]
        index_by_scene_number = {scene[0]: position for position, scene in enumerate(scenes)}
        pair_positionally = len(hints) == len(scenes)
        for position, hint in enumerate(usable):
            scene_index = index_by_scene_number.get(hint.scene_number)
            if scene_index is None and pair_positionally and position < len(scenes):
                scene_index = position
            if scene_index is None:
                continue
            scene_number, scene_text, _planned = scenes[scene_index]
            text = hint.text.strip() or scene_text
            start = min(max(hint.start, 0.0), audio_duration_sec)
            end = min(max(hint.end, 0.0), audio_duration_sec)
            if not text or end <= start:
                continue
            segments.append(
                AlignmentSegment(scene_number=scene_number, text=text, start=start, end=end),
            )
        segments.sort(key=lambda segment: (segment.scene_number, segment.start))

    if segments:
        return segments

    durations = [scene[2] for scene in scenes]
    weights: list[float] = (
        [float(weight) for weight in durations]
        if all(math.isfinite(weight) and weight > 0.0 for weight in durations)
        else [float(len(scene[1])) for scene in scenes]
    )
    total_weight = sum(weights)
    if not math.isfinite(total_weight) or total_weight <= 0.0:
        raise AlignerDataError("unable to derive positive segment weights from the script")

    partitioned: list[AlignmentSegment] = []
    cursor = 0.0
    consumed = 0.0
    last_index = len(scenes) - 1
    for index, (scene_number, text, _planned) in enumerate(scenes):
        if index == last_index:
            boundary = audio_duration_sec
        else:
            consumed += weights[index]
            boundary = audio_duration_sec * (consumed / total_weight)
        end = min(audio_duration_sec, max(cursor, boundary))
        if end <= cursor:
            continue
        partitioned.append(
            AlignmentSegment(scene_number=scene_number, text=text, start=cursor, end=end),
        )
        cursor = end

    if not partitioned:
        raise AlignerDataError(
            f"audio duration {audio_duration_sec} is too short to align any scene",
        )
    return partitioned


class Transcriber(Protocol):
    """Pass-one speech-to-text provider used to score transcription quality.

    Pre-conditions:
        Implementations accept 16 kHz mono ``float32`` samples as produced by
        :func:`decode_audio_to_16khz_mono`, an ISO-like ``language`` tag, a
        model identifier, a device string (``"cuda"`` / ``"cpu"``) and a
        compute type (for example ``"float16"`` or ``"int8"``).
    Post-conditions:
        ``transcribe`` returns the recognised text as a single string, and
        reports failures only through the :class:`AlignerError` hierarchy so
        the CLI can distinguish data, availability and OOM exits.
    """

    def transcribe(
        self,
        audio: NDArray[np.float32],
        language: str,
        model_name: str,
        device: str,
        compute_type: str,
    ) -> str:
        """Transcribe ``audio`` and return the hypothesis text.

        Pre-conditions:
            ``audio`` is a contiguous one-dimensional ``float32`` waveform, and
            ``language``, ``model_name``, ``device`` and ``compute_type`` are
            supported by the concrete backend.
        Post-conditions:
            Returns the recognised text; raises :class:`AlignerOOMError` on
            memory exhaustion and :class:`AlignerUnavailableError` for any
            other backend failure.
        """

        ...


def _ctranslate2_cuda_available() -> bool:
    """Report whether CTranslate2 exposes at least one CUDA device.

    Pre-conditions: callable at runtime before ``WhisperModel(..., device="cuda")``.
    Post-conditions: returns True only when ``ctranslate2.get_cuda_device_count() > 0``;
        returns False when missing or compiled without CUDA support.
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
    """Detect a CPU-only CTranslate2 CUDA failure anywhere in an exception chain.

    Pre-conditions: ``exc`` is an exception caught during WhisperModel construction/inference.
    Post-conditions: returns True when ``not compiled with cuda support`` appears in the chain.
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
    """``faster_whisper`` backed :class:`Transcriber` with lazy model loading.

    Pre-conditions:
        The optional ``faster-whisper`` distribution is installed in the
        runtime image and the requested ``model_name`` is resolvable offline or
        through the configured HF cache.
    Post-conditions:
        Instances are stateless, import ``faster_whisper`` only inside
        :meth:`transcribe` (so module import stays cheap and side-effect free),
        automatically fall back to CPU ``int8`` when CTranslate2 lacks CUDA
        support (e.g. aarch64 PyPI wheels) and translate backend failures into
        :class:`AlignerOOMError` or :class:`AlignerUnavailableError`.
    """

    def transcribe(
        self,
        audio: NDArray[np.float32],
        language: str,
        model_name: str,
        device: str,
        compute_type: str,
    ) -> str:
        """Run beam-search transcription over ``audio`` with ``faster_whisper``.

        Pre-conditions:
            ``audio`` is a 16 kHz mono ``float32`` waveform, ``language`` is the
            spoken language tag, ``model_name`` names a CTranslate2 Whisper
            model, ``device`` and ``compute_type`` are valid for that runtime.
        Post-conditions:
            Returns the non-empty segment texts, stripped and joined by single
            spaces, transcribed with ``beam_size=5`` and VAD filtering disabled
            so no narration is dropped. Falls back cleanly to ``cpu``/``int8``
            when ``device=="cuda"`` is unsupported by CTranslate2, and raises
            :class:`AlignerOOMError` or :class:`AlignerUnavailableError` on fault.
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
                    audio,
                    language=language,
                    beam_size=5,
                    vad_filter=False,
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
                    f"faster-whisper ({model_name}) exhausted its memory budget"
                    f" on {effective_device}: {exc}",
                ) from exc
            raise AlignerUnavailableError(
                f"faster-whisper transcription failed with {model_name}"
                f" on {effective_device}: {exc}",
            ) from exc


class ForcedAligner(Protocol):
    """Word-level forced alignment provider used to time every narration word.

    Pre-conditions:
        Implementations accept the same 16 kHz mono ``float32`` waveform used
        for transcription, the segment timeline to align, the spoken
        ``language``, a device string and an alignment model identifier.
    Post-conditions:
        ``align`` returns one flat dictionary per aligned word, each annotated
        with the ``scene_number`` owning it, and surfaces failures only through
        the :class:`AlignerError` hierarchy.
    """

    def align(
        self,
        audio: NDArray[np.float32],
        segments: Sequence[AlignmentSegment],
        language: str,
        device: str,
        model_name: str,
    ) -> list[dict[str, Any]]:
        """Align ``segments`` against ``audio`` and return flattened word dicts.

        Pre-conditions:
            ``audio`` is the 16 kHz mono ``float32`` waveform covering every
            segment, ``segments`` is non-empty and ordered, and ``language``,
            ``device`` and ``model_name`` are supported by the backend.
        Post-conditions:
            Returns a list of word dictionaries (``word``, ``start``, ``end``,
            plus the injected ``scene_number``) in document order; raises
            :class:`AlignerDataError` for an empty timeline,
            :class:`AlignerOOMError` on memory exhaustion and
            :class:`AlignerUnavailableError` for any other backend failure.
        """

        ...


class WhisperXForcedAligner:
    """``whisperx`` backed :class:`ForcedAligner` using wav2vec2 only.

    Pre-conditions:
        The optional ``whisperx`` distribution is installed in the runtime
        image and ``model_name`` names a supported Hugging Face alignment
        checkpoint.
    Post-conditions:
        Instances are stateless, import ``whisperx`` only inside :meth:`align`,
        never reach for ``pyannote`` (diarization is not used), and translate
        backend failures into :class:`AlignerOOMError` or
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
        """Force-align the segment texts and flatten the resulting word rows.

        Pre-conditions:
            ``audio`` is the 16 kHz mono ``float32`` waveform, ``segments`` is a
            non-empty ordered timeline of narrated scenes, ``language`` is the
            language code, ``device`` is ``"cuda"`` or ``"cpu"`` and
            ``model_name`` identifies the wav2vec2 alignment model.
        Post-conditions:
            Returns every aligned word as a dictionary copying the backend
            fields and adding ``scene_number`` taken from the owning segment
            (indices beyond the provided timeline reuse the last scene); the
            per-segment ``words`` payloads are preferred and the flat
            ``word_segments`` list is used only when no segments come back.
            Character-level alignments are never requested. Raises
            :class:`AlignerDataError` when ``segments`` is empty,
            :class:`AlignerOOMError` on memory exhaustion and
            :class:`AlignerUnavailableError` for any other failure (including a
            missing ``whisperx`` installation).
        """

        if not segments:
            raise AlignerDataError("cannot force-align an empty segment timeline")

        try:
            import whisperx

            align_model, metadata = whisperx.load_align_model(
                language_code=language,
                device=device,
                model_name=model_name,
            )
            payload = [
                {"text": segment.text, "start": segment.start, "end": segment.end}
                for segment in segments
            ]
            result = whisperx.align(
                payload,
                align_model,
                metadata,
                audio,
                device,
                return_char_alignments=False,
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
                    f"whisperx alignment ({model_name}) on {device} "
                    f"exhausted its memory budget: {exc}",
                ) from exc
            raise AlignerUnavailableError(
                f"whisperx forced alignment failed with {model_name} on {device}: {exc}",
            ) from exc


if TYPE_CHECKING:
    from yt_aligner.pipeline import (  # noqa: I001
        AlignerPipeline as AlignerPipeline,
        Boto3S3ArtifactStore as Boto3S3ArtifactStore,
        S3ArtifactStore as S3ArtifactStore,
        emit_progress as emit_progress,
        main as main,
        run_from_env as run_from_env,
    )
    from yt_aligner.reconcile import (
        reconcile_lexical_timings as reconcile_lexical_timings,
    )

_LAZY_PIPELINE_EXPORTS: frozenset[str] = frozenset(
    {
        "AlignerPipeline",
        "Boto3S3ArtifactStore",
        "S3ArtifactStore",
        "emit_progress",
        "main",
        "run_from_env",
    }
)


def __getattr__(name: str) -> Any:
    """Lazily re-export pipeline and reconcile symbols without circular imports.

    Pre-conditions: ``name`` is an attribute lookup on ``yt_aligner.aligner``.
    Post-conditions: resolves re-exported pipeline/reconcile symbols after module
        initialisation completes, or raises ``AttributeError``.
    """
    if name in _LAZY_PIPELINE_EXPORTS:
        import yt_aligner.pipeline as pipeline_mod

        return getattr(pipeline_mod, name)
    if name == "reconcile_lexical_timings":
        import yt_aligner.reconcile as reconcile_mod

        return reconcile_mod.reconcile_lexical_timings
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


if __name__ == "__main__":
    sys.modules.setdefault("yt_aligner.aligner", sys.modules[__name__])
    from yt_aligner.pipeline import main as _cli_main

    raise SystemExit(_cli_main())
