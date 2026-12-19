"""Data contracts for the aligner stage.

This module holds the Pydantic models exchanged between the orchestrator and
the aligner stage: the stage specification (inputs, outputs, brand tokens and
run metadata), the short-form script representation, upstream sentence timing
hints, alignment output segments, the word-error-rate report and the stage
result envelope.

It is intentionally free of media and diarisation dependencies so the schema
can be imported by lightweight workers, validators and tooling.

Pre-conditions:
    None. Importing this module has no side effects and requires no external
    services, files or GPU/CPU resources.

Post-conditions:
    All model classes are defined and importable; the WER threshold default is
    sourced from :mod:`yt_aligner.errors` (``DEFAULT_WER_THRESHOLD``).
"""

from __future__ import annotations

from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from yt_aligner.errors import DEFAULT_WER_THRESHOLD


class BrandTokens(BaseModel):
    """Visual identity tokens used when rendering subtitles.

    Pre-conditions:
        ``font_family``, ``primary_color`` and ``active_word_color`` are
        supplied by the caller; ``font_file`` may be empty when the renderer
        falls back to a system font.

    Post-conditions:
        Unknown fields are ignored, leaving exactly the four declared tokens.
    """

    model_config = ConfigDict(extra="ignore")

    font_family: str
    primary_color: str
    active_word_color: str
    font_file: str = ""


class AlignerInputs(BaseModel):
    """S3 locations of the artefacts consumed by the aligner.

    Pre-conditions:
        ``audio_s3_key`` and ``script_s3_key`` reference objects that exist in
        the configured bucket; ``sentence_timings_s3_key`` is either ``None``
        or a key naming a JSON array of sentence timing hints.

    Post-conditions:
        The model is a pure value object: no object is fetched during
        validation and unknown fields are ignored.
    """

    model_config = ConfigDict(extra="ignore")

    audio_s3_key: str
    script_s3_key: str
    sentence_timings_s3_key: str | None = None


class AlignerOutputs(BaseModel):
    """S3 locations the aligner is contractually required to produce.

    Pre-conditions:
        Callers provide the destination keys; the aligner is expected to write
        word timings, the WER report and the ASS subtitle file to them.

    Post-conditions:
        The three keys are present as plain strings and can be used directly by
        the storage layer.
    """

    model_config = ConfigDict(extra="ignore")

    word_timings_s3_key: str
    wer_report_s3_key: str
    subtitles_ass_s3_key: str


class StageSpec(BaseModel):
    """Full specification of a single aligner stage run.

    Pre-conditions:
        ``run_id`` identifies the pipeline run, ``inputs`` and ``outputs``
        describe existing/expected S3 objects and ``brand_tokens`` carries the
        rendering identity. ``model_tier`` is ``"gpu"`` or ``"cpu"`` and
        ``attempt`` is the 1-based retry counter.

    Post-conditions:
        The spec is self-contained: stage name, language, WER threshold and
        model tier all carry defaults, so a minimal payload validates into a
        runnable request.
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
    """One narration beat of a short-form script.

    Pre-conditions:
        ``scene_number`` is the 1-based ordinal of the scene and ``narration``
        holds the text to be spoken over it. ``duration_sec`` is the planned
        screen time and may be ``0.0`` when the plan does not constrain it.

    Post-conditions:
        Unknown fields are ignored so upstream plan formats remain compatible.
    """

    model_config = ConfigDict(extra="ignore")

    scene_number: int
    narration: str
    duration_sec: float = 0.0


class ShortScript(BaseModel):
    """Ordered collection of narration scenes making up a short.

    Pre-conditions:
        ``scenes`` is provided in playback order; individual scenes may hold
        blank narration, which is skipped when assembling the full text.

    Post-conditions:
        The model exposes :meth:`full_narration` for WER reference text and
        ignores unknown fields from upstream generators.
    """

    model_config = ConfigDict(extra="ignore")

    scenes: list[ScriptScene]

    def full_narration(self) -> str:
        """Return the concatenated narration of every non-empty scene.

        Pre-conditions:
            ``scenes`` is already validated; no further ordering or whitespace
            guarantees are required from the caller.

        Post-conditions:
            Returns the stripped narrations joined by a single space, omitting
            scenes whose narration is empty or whitespace only. The result is
            ``""`` when no scene carries narration.
        """
        return " ".join(s.narration.strip() for s in self.scenes if s.narration.strip())


class SentenceTimingHint(BaseModel):
    """Upstream sentence-level timing used to seed the alignment.

    Pre-conditions:
        ``text`` is the sentence as spoken and the timing pair is supplied
        either as ``start``/``end`` or as the ``start_sec``/``end_sec``
        aliases, in seconds from the start of the audio. ``end`` is expected to
        be greater than or equal to ``start``.

    Post-conditions:
        ``start`` and ``end`` are populated as floats regardless of which
        alias was used, and ``scene_number`` defaults to ``1``.
    """

    model_config = ConfigDict(extra="ignore")

    text: str
    start: float = Field(validation_alias=AliasChoices("start", "start_sec"))
    end: float = Field(validation_alias=AliasChoices("end", "end_sec"))
    scene_number: int = 1


class AlignmentSegment(BaseModel):
    """Aligned text span with audio-relative boundaries.

    Pre-conditions:
        ``start`` and ``end`` are seconds into the audio track and belong to
        the scene identified by ``scene_number``.

    Post-conditions:
        The segment is a serialisable record suitable for the word timing
        artefact and subtitle rendering.
    """

    scene_number: int
    text: str
    start: float
    end: float


class WERReport(BaseModel):
    """Word-error-rate measurement of the transcription against the script.

    Pre-conditions:
        ``reference_text`` is the expected narration and ``hypothesis_text``
        the transcription; the edit counts and ``wer`` are derived from those
        two strings. ``threshold`` is the acceptance bound for ``wer``.

    Post-conditions:
        The report records both texts, all word counts and edit counts plus the
        verdict (``flagged`` and optional ``flag_reason``) and defaults to
        ``schema_version`` 1.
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
    """Integrity record for one uploaded artefact.

    Pre-conditions:
        ``key`` is the S3 key of the artefact, ``sha256`` the hex digest of the
        uploaded bytes and ``size_bytes`` the object size.

    Post-conditions:
        The record can be embedded in :class:`StageResult` so downstream
        stages can verify what the aligner produced.
    """

    key: str
    sha256: str
    size_bytes: int


class StageResult(BaseModel):
    """Outcome envelope returned by an aligner run.

    Pre-conditions:
        The stage has finished (successfully or not) so ``exit_code``,
        ``duration_seconds``, ``peak_memory_gib``, ``model_used``, ``wer`` and
        ``wer_flagged`` describe a completed attempt, and ``outputs`` maps each
        produced artefact name to its checksum.

    Post-conditions:
        The result is fully serialisable and drives the orchestrator's retry
        and publication decisions.
    """

    exit_code: int
    duration_seconds: float
    peak_memory_gib: float
    model_used: str
    wer: float
    wer_flagged: bool
    outputs: dict[str, ArtifactChecksum]
