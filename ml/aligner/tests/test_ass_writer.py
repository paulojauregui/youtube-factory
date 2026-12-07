"""Tests for yt_aligner.ass_writer subtitle rendering helpers."""

from __future__ import annotations

from pathlib import Path

import pytest

from yt_aligner.ass_writer import (
    BrandSubtitleStyle,
    SubtitleChunk,
    WordTiming,
    WordTimingsDocument,
    chunk_words_for_subtitles,
    format_ass_timestamp,
    hex_to_ass_bgr,
    render_ass_subtitles,
    validate_ass_safe_zone,
    write_ass_file,
    write_word_timings_json,
)

STYLE = BrandSubtitleStyle(
    font_family="Space Grotesk",
    primary_color="#F4F4F6",
    active_word_color="#38BDF8",
)


def _word(index: int, scene: int, text: str, start: float, end: float) -> WordTiming:
    """Build a word timing record.

    Pre-conditions: end >= start and both values are non-negative.
    Post-conditions: returns a WordTiming with default score and no interpolation.
    """
    return WordTiming(
        index=index,
        scene_number=scene,
        word=text,
        start=start,
        end=end,
    )


def _doc(words: list[WordTiming]) -> WordTimingsDocument:
    """Build a word timings document for the given words.

    Pre-conditions: words is non-empty and ordered by start time.
    Post-conditions: returns a WordTimingsDocument with fixed model metadata.
    """
    return WordTimingsDocument(
        language="en",
        audio_duration_sec=words[-1].end,
        model="whisper-large-v3",
        words=words,
    )


def chunk_text(chunk: SubtitleChunk, line: list[int]) -> str:
    """Render one chunk line to its display text.

    Pre-conditions: every entry of ``line`` is a valid index into ``chunk.words``.
    Post-conditions: returns the space-joined words of the line in display order.
    """
    return " ".join(chunk.words[i].word for i in line)


def test_hex_to_ass_bgr_all_channels() -> None:
    """Convert brand hex colors to ASS BGR values and reject malformed input.

    Pre-conditions: none.
    Post-conditions: every documented brand color maps to its &H00BBGGRR form.
    """
    cases = {
        "#F5E6C8": "&H00C8E6F5",
        "#D4AF37": "&H0037AFD4",
        "#38BDF8": "&H00F8BD38",
        "#4ADE80": "&H0080DE4A",
        "#FB7185": "&H008571FB",
        "#FBBF24": "&H0024BFFB",
        "#2DD4BF": "&H00BFD42D",
        "#EF4444": "&H004444EF",
    }
    for hex_color, expected in cases.items():
        assert hex_to_ass_bgr(hex_color) == expected

    for bad in ("123456", "#GGGGGG", "#12345"):
        with pytest.raises(ValueError):
            hex_to_ass_bgr(bad)


def test_format_ass_timestamp_and_rollover() -> None:
    """Format seconds as ASS timestamps including centisecond rollover.

    Pre-conditions: none.
    Post-conditions: timestamps use H:MM:SS.cc and round up across unit boundaries.
    """
    assert format_ass_timestamp(0.0) == "0:00:00.00"
    assert format_ass_timestamp(59.999) == "0:01:00.00"
    assert format_ass_timestamp(3661.25) == "1:01:01.25"

    for bad in (-0.1, float("nan")):
        with pytest.raises(ValueError):
            format_ass_timestamp(bad)


def test_chunk_words_scene_boundary_and_long_token() -> None:
    """Chunk words without crossing scenes and split over-long tokens.

    Pre-conditions: none.
    Post-conditions: chunks respect scene boundaries and the 4 word / 2 line /
    16 char limits, while long tokens split into segments of at most 16 chars.
    """
    words = [
        _word(0, 1, "the", 0.0, 0.3),
        _word(1, 1, "quick", 0.3, 0.6),
        _word(2, 1, "brown", 0.6, 0.9),
        _word(3, 1, "fox", 0.9, 1.2),
        _word(4, 1, "jumps", 1.2, 1.5),
        _word(5, 2, "over", 1.5, 1.8),
        _word(6, 2, "the", 1.8, 2.1),
        _word(7, 3, "supercalifragilistic", 2.1, 3.0),
        _word(8, 3, "hyper-accelerated-chip", 3.0, 4.0),
    ]

    chunks = chunk_words_for_subtitles(words)
    assert chunks

    for chunk in chunks:
        rendered = [chunk_text(chunk, line) for line in chunk.lines]
        assert len(chunk.lines) <= 2
        assert len(chunk.words) <= 4
        assert len({w.scene_number for w in chunk.words}) == 1
        for line in rendered:
            assert len(line) <= 16

    joined = "".join(
        chunk_text(chunk, line).replace(" ", "")
        for chunk in chunks
        for line in chunk.lines
    )
    assert "supercalifragilistic" in joined
    assert "hyper-accelerated-chip" in joined

    oversized = [
        line
        for chunk in chunks
        for line in (chunk_text(chunk, idx) for idx in chunk.lines)
        if len(line) > 10
    ]
    assert oversized
    for line in oversized:
        assert len(line) <= 16


def test_render_ass_subtitles_and_writers(tmp_path: Path) -> None:
    """Render full ASS output, validate the safe zone, write both artifacts.

    Pre-conditions: tmp_path is a writable directory provided by pytest.
    Post-conditions: the ASS and JSON files exist and are not empty.
    """
    words = [
        _word(0, 1, "hello", 0.0, 0.4),
        _word(1, 1, "bright", 0.4, 0.8),
        _word(2, 1, "future", 0.8, 1.2),
        _word(3, 2, "today", 1.2, 1.6),
    ]

    ass = render_ass_subtitles(words, STYLE)
    assert "PlayResX: 1080" in ass
    assert "PlayResY: 1920" in ass
    assert ",2,180,180,480,1" in ass
    assert r"{\c&H00F8BD38&}" in ass
    assert r"{\c&H00F6F4F4&}" in ass
    validate_ass_safe_zone(ass)

    json_path = tmp_path / "timings.json"
    payload = write_word_timings_json(_doc(words), json_path)
    assert json_path.exists()
    assert payload
    assert json_path.read_bytes() == payload

    ass_path = tmp_path / "subs.ass"
    written = write_ass_file(ass, ass_path)
    assert ass_path.exists()
    assert written
    assert ass_path.read_bytes() == written


def test_validate_ass_safe_zone_rejects_violations() -> None:
    """Reject ASS content that breaks the 1080x1920 bottom safe zone.

    Pre-conditions: none.
    Post-conditions: each injected violation raises ValueError.
    """
    words = [
        _word(0, 1, "safe", 0.0, 0.4),
        _word(1, 1, "zone", 0.4, 0.8),
    ]
    baseline = render_ass_subtitles(words, STYLE)
    validate_ass_safe_zone(baseline)

    violations = [
        baseline.replace("PlayResY: 1920", "PlayResY: 1280"),
        baseline.replace(",2,180,180,480,1", ",8,180,180,480,1"),
        baseline.replace(",2,180,180,480,1", ",2,180,180,120,1"),
        baseline.replace("zone", "zone\\nmore\\nlast"),
        baseline.replace("safe", "seventeenchars123"),
        baseline.replace("safe", r"{\pos(500,100)}safe"),
    ]
    for bad in violations:
        assert bad != baseline
        with pytest.raises(ValueError):
            validate_ass_safe_zone(bad)
