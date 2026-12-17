"""Tests for the yt_aligner alignment pipeline helpers."""

from __future__ import annotations

import ast
import sys
import types
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import soundfile as sf

from yt_aligner.aligner import (
    EXIT_DATAERR,
    EXIT_UNAVAILABLE,
    AlignerDataError,
    AlignerUnavailableError,
    AlignmentSegment,
    FasterWhisperTranscriber,
    compute_wer,
    decode_audio_to_16khz_mono,
    normalize_wer_tokens,
    reconcile_lexical_timings,
)

FORBIDDEN_PREFIXES = ("av", "pyannote")


def test_static_zero_pyav_zero_pyannote_zero_relative_imports() -> None:
    """Assert no heavy ASR deps and no relative imports or emojis leak into the package."""
    src_dir = Path(__file__).resolve().parents[1] / "src" / "yt_aligner"
    tests_dir = Path(__file__).resolve().parent
    assert src_dir.is_dir()
    for path in sorted(src_dir.glob("*.py")):
        tree = ast.parse(path.read_text("utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                assert not any(a.name.startswith(FORBIDDEN_PREFIXES) for a in node.names), path
            elif isinstance(node, ast.ImportFrom):
                assert node.level == 0, path
                assert node.module is not None, path
                assert not node.module.startswith(FORBIDDEN_PREFIXES), path
    for path in sorted([*src_dir.glob("*.py"), *tests_dir.glob("*.py")]):
        text = path.read_text("utf-8")
        assert not [ch for ch in text if ord(ch) >= 0x1F000], path


def test_decode_audio_to_16khz_mono_real_ffmpeg_and_errors(tmp_path: Path) -> None:
    """Decode a synthesized 24kHz stereo wav via real ffmpeg and check both error paths."""
    sample_rate = 24000
    duration = 0.5
    frames = int(sample_rate * duration)
    t = np.arange(frames, dtype=np.float32) / sample_rate
    wave = (0.3 * np.sin(2.0 * np.pi * 220.0 * t)).astype(np.float32)
    stereo = np.column_stack([wave, wave]).astype(np.float32)
    wav_path = tmp_path / "in.wav"
    sf.write(wav_path, stereo, sample_rate, subtype="FLOAT")

    audio = decode_audio_to_16khz_mono(wav_path)
    assert audio.dtype == np.float32
    assert audio.ndim == 1
    assert 7800 <= audio.size <= 8200
    assert bool(np.all(np.isfinite(audio)))

    bad_path = tmp_path / "bad.wav"
    bad_path.write_bytes(b"not-a-wav")
    with pytest.raises(AlignerDataError) as exc:
        decode_audio_to_16khz_mono(bad_path)
    assert exc.value.exit_code == EXIT_DATAERR

    with pytest.raises(AlignerUnavailableError) as exc2:
        decode_audio_to_16khz_mono(wav_path, ffmpeg_bin="nonexistent-ffmpeg-xyz")
    assert exc2.value.exit_code == EXIT_UNAVAILABLE


def test_normalize_wer_tokens_canonicalizes_spoken_numbers_and_years() -> None:
    """Verify spoken years and cardinals match written numerals without altering prose."""
    assert normalize_wer_tokens("In nineteen fourteen the ships arrived") == [
        "in",
        "1914",
        "the",
        "ships",
        "arrived",
    ]
    assert normalize_wer_tokens("nineteen forty three and nineteen oh six") == [
        "1943",
        "and",
        "1906",
    ]
    assert normalize_wer_tokens("nineteen hundred") == ["1900"]
    assert normalize_wer_tokens("nineteen hundred forty three") == ["1943"]
    assert normalize_wer_tokens("in twenty twenty six") == ["in", "2026"]
    assert normalize_wer_tokens("two thousand twenty four and two thousand six") == [
        "2024",
        "and",
        "2006",
    ]
    assert normalize_wer_tokens("forty two ships and three hundred fifty sailors") == [
        "42",
        "ships",
        "and",
        "350",
        "sailors",
    ]
    assert normalize_wer_tokens("a ship won't turn around for one and two") == [
        "a",
        "ship",
        "won't",
        "turn",
        "around",
        "for",
        "1",
        "and",
        "2",
    ]

    report_year = compute_wer(
        "The sea attacked England in nineteen fourteen",
        "The sea attacked England in 1914",
        model="whisper-test",
    )
    assert report_year.wer == 0.0
    assert report_year.flagged is False


def test_compute_wer_thresholds_and_empty_reference() -> None:
    """Check WER normalization, the flag threshold boundary and empty reference errors."""
    report = compute_wer("Hello, world!", "hello world", model="whisper-test")
    assert report.wer == 0.0
    assert not report.flagged

    ref_words = [f"word{i}" for i in range(20)]
    hyp_words = list(ref_words)
    hyp_words[3] = "substituted"
    report2 = compute_wer(" ".join(ref_words), " ".join(hyp_words), model="whisper-test")
    assert report2.wer == 0.05
    assert not report2.flagged
    assert report2.flag_reason is None

    ref10 = [f"tok{i}" for i in range(10)]
    hyp10 = list(ref10)
    hyp10[1] = "wrong"
    hyp10[6] = "wrong"
    report3 = compute_wer(" ".join(ref10), " ".join(hyp10), model="whisper-test")
    assert report3.wer == 0.2
    assert report3.flagged is True
    assert report3.flag_reason is not None

    with pytest.raises(AlignerDataError):
        compute_wer("...", "anything at all", model="whisper-test")


def test_reconcile_lexical_timings_preserves_tokens_and_interpolates() -> None:
    """Verify token order is preserved from the segment text and gaps are interpolated."""
    seg = AlignmentSegment(
        scene_number=1,
        text="$NVDA beats S&P 500 under Section 230",
        start=0.0,
        end=4.0,
    )
    aligned_words = [
        {"word": "nvda", "start": 0.1, "end": 0.6, "score": 0.9, "scene_number": 1},
        {"word": "beats", "start": 0.6, "end": 1.0, "score": 0.85, "scene_number": 1},
        {"word": "500", "start": 1.6, "end": 2.1, "score": 0.8, "scene_number": 1},
        {"word": "under", "start": 2.1, "end": 2.6, "score": 0.9, "scene_number": 1},
        {"word": "section", "start": 2.6, "end": 3.2, "score": 0.95, "scene_number": 1},
    ]

    words = reconcile_lexical_timings([seg], aligned_words, audio_duration_sec=4.0)
    assert [w.word for w in words] == ["$NVDA", "beats", "S&P", "500", "under", "Section", "230"]
    assert words[2].interpolated is True
    assert words[6].interpolated is True
    assert words[0].interpolated is False

    prev_end = 0.0
    for w in words:
        assert 0.0 <= prev_end <= w.start < w.end <= 4.0
        prev_end = w.end



def test_faster_whisper_cpu_fallback_when_ctranslate2_has_no_cuda(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify FasterWhisperTranscriber falls back to cpu/int8 when CTranslate2 lacks CUDA.

    Pre-conditions: ctranslate2 reports 0 CUDA devices or raises not-compiled error on cuda.
    Post-conditions: WhisperModel is invoked with device=cpu, compute_type=int8 keeping model_name.
    """
    calls: list[tuple[str, str, str]] = []

    class _FakeSegment:
        def __init__(self, text: str) -> None:
            self.text = text

    class _FakeWhisperModel:
        def __init__(self, model_name: str, device: str, compute_type: str) -> None:
            calls.append((model_name, device, compute_type))
            if device == "cuda":
                raise RuntimeError("This CTranslate2 package was not compiled with CUDA support")

        def transcribe(
            self,
            _audio: Any,
            *,
            language: str,
            beam_size: int,
            vad_filter: bool,
        ) -> tuple[list[_FakeSegment], dict[str, str]]:
            assert language == "en"
            assert beam_size == 5
            assert vad_filter is False
            return [_FakeSegment("Hello"), _FakeSegment("world.")], {}

    fake_fw = types.ModuleType("faster_whisper")
    fake_fw.WhisperModel = _FakeWhisperModel  # type: ignore[attr-defined]
    fake_ct2_zero = types.ModuleType("ctranslate2")
    fake_ct2_zero.get_cuda_device_count = lambda: 0  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "faster_whisper", fake_fw)
    monkeypatch.setitem(sys.modules, "ctranslate2", fake_ct2_zero)

    audio = np.zeros(1600, dtype=np.float32)
    out = FasterWhisperTranscriber().transcribe(
        audio, language="en", model_name="large-v3-turbo", device="cuda", compute_type="float16"
    )
    assert out == "Hello world."
    assert calls == [("large-v3-turbo", "cpu", "int8")]

    calls.clear()
    fake_ct2_one = types.ModuleType("ctranslate2")
    fake_ct2_one.get_cuda_device_count = lambda: 1  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "ctranslate2", fake_ct2_one)

    out2 = FasterWhisperTranscriber().transcribe(
        audio, language="en", model_name="large-v3-turbo", device="cuda", compute_type="float16"
    )
    assert out2 == "Hello world."
    assert calls == [
        ("large-v3-turbo", "cuda", "float16"),
        ("large-v3-turbo", "cpu", "int8"),
    ]
