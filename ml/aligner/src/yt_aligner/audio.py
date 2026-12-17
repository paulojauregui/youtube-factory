"""Audio decoding and timeline construction helpers for the aligner.

This module owns the two audio-facing responsibilities of the alignment
pipeline: decoding an arbitrary media file into the mono 16 kHz float32
waveform expected by the aligner, and turning a script (optionally with
sentence timing hints) into concrete ``AlignmentSegment`` intervals.

Decoding is performed with the ``ffmpeg`` command line tool via
``subprocess.run`` plus ``soundfile`` for wav parsing; no in-process media or
diarisation libraries are imported.

Pre-conditions:
    Callers must pass existing media files for ``audio_path`` and a positive,
    finite ``audio_duration_sec`` when building segments.
Post-conditions:
    Successful calls return validated values; every documented contract
    violation raises an ``AlignerError`` subclass (``AlignerDataError`` or
    ``AlignerUnavailableError``).
"""

from __future__ import annotations

import math
import subprocess
import tempfile
from collections.abc import Sequence
from pathlib import Path

import numpy as np
import soundfile
from numpy.typing import NDArray

from yt_aligner.errors import (
    TARGET_SAMPLE_RATE,
    AlignerDataError,
    AlignerError,
    AlignerUnavailableError,
)
from yt_aligner.models import AlignmentSegment, SentenceTimingHint, ShortScript


def decode_audio_to_16khz_mono(
    audio_path: Path,
    ffmpeg_bin: str = "ffmpeg",
) -> NDArray[np.float32]:
    """Decode ``audio_path`` into a mono float32 waveform at 16 kHz.

    Pre-conditions:
        ``audio_path`` must point to an existing readable file decodable by
        ``ffmpeg_bin``; ``ffmpeg_bin`` must be an executable name or path.
    Post-conditions:
        Returns a 1-D ``numpy`` array of dtype ``float32`` sampled at
        ``TARGET_SAMPLE_RATE`` samples per second, containing at least one
        sample and only finite values. Raises ``AlignerDataError`` for missing
        or undecodable input and ``AlignerUnavailableError`` when ``ffmpeg``
        cannot be executed. The temporary wav file is always removed.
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
                f"unable to execute ffmpeg ({ffmpeg_bin!r}): {exc}"
            ) from exc

        if completed.returncode != 0:
            detail = (completed.stderr or "").strip() or f"exit code {completed.returncode}"
            raise AlignerDataError(f"ffmpeg failed to decode {audio_path}: {detail}")

        try:
            raw_audio, sample_rate = soundfile.read(
                str(tmp_path),
                dtype="float32",
                always_2d=False,
            )
        except AlignerError:
            raise
        except Exception as exc:
            raise AlignerDataError(
                f"unable to read decoded wav for {audio_path}: {exc}"
            ) from exc

        if int(sample_rate) != TARGET_SAMPLE_RATE:
            raise AlignerDataError(
                f"decoded sample rate {int(sample_rate)} != required {TARGET_SAMPLE_RATE}"
            )

        audio = np.asarray(raw_audio, dtype=np.float32)

        if audio.ndim != 1:
            raise AlignerDataError(f"decoded audio must be mono 1-D, got shape {audio.shape}")
        if audio.size == 0:
            raise AlignerDataError(f"decoded audio for {audio_path} is empty")
        if not bool(np.all(np.isfinite(audio))):
            raise AlignerDataError(f"decoded audio for {audio_path} contains non-finite samples")
    finally:
        tmp_path.unlink(missing_ok=True)

    return audio


def build_alignment_segments(
    script: ShortScript,
    audio_duration_sec: float,
    hints: Sequence[SentenceTimingHint] | None = None,
) -> list[AlignmentSegment]:
    """Build aligned segments for ``script`` across a decoded audio timeline.

    Timing hints are preferred when they are usable; otherwise the audio
    duration is partitioned proportionally to the planned scene durations,
    falling back to narration lengths when durations are unusable.

    Pre-conditions:
        ``audio_duration_sec`` must be finite and strictly positive, and
        ``script`` must contain at least one scene with non-empty narration.
    Post-conditions:
        Returns a non-empty list of ``AlignmentSegment`` values ordered by
        scene number then start time, each with ``0.0 <= start < end <=
        audio_duration_sec`` and non-empty text. Raises ``AlignerDataError``
        when no segment can be produced.
    """
    if not math.isfinite(audio_duration_sec) or audio_duration_sec <= 0.0:
        raise AlignerDataError(
            f"audio_duration_sec must be finite and > 0.0, got {audio_duration_sec!r}"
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
            if (
                math.isfinite(hint.start)
                and math.isfinite(hint.end)
                and 0.0 <= hint.start < hint.end
            )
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
                AlignmentSegment(scene_number=scene_number, text=text, start=start, end=end)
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
            AlignmentSegment(scene_number=scene_number, text=text, start=cursor, end=end)
        )
        cursor = end

    if not partitioned:
        raise AlignerDataError(
            f"audio duration {audio_duration_sec} is too short to align any scene"
        )

    return partitioned
