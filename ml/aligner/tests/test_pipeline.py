"""End-to-end tests for the aligner stage and its environment driven entrypoint."""

from __future__ import annotations

import hashlib
import io
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import soundfile as sf
from numpy.typing import NDArray

from yt_aligner.aligner import (
    EXIT_DATAERR,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    AlignerInputs,
    AlignerOOMError,
    AlignerOutputs,
    AlignerPipeline,
    AlignmentSegment,
    ArtifactChecksum,
    BrandTokens,
    ScriptScene,
    ShortScript,
    StageSpec,
    run_from_env,
)
from yt_aligner.ass_writer import validate_ass_safe_zone
from yt_aligner.pipeline import _parse_sentence_timing_hints

SAMPLE_RATE = 16_000
NARRATION = "Hello world from Spark."
ENV = {"STAGE_SPEC_S3_KEY": "runs/r1/spec.json", "STAGE_RESULT_S3_KEY": "runs/r1/result.json"}
ALIGNED_WORDS: list[dict[str, Any]] = [
    {"word": "Hello", "start": 0.05, "end": 0.25, "score": 0.9, "scene_number": 1},
    {"word": "world", "start": 0.25, "end": 0.50, "score": 0.9, "scene_number": 1},
    {"word": "from", "start": 0.50, "end": 0.70, "score": 0.9, "scene_number": 1},
    {"word": "Spark.", "start": 0.70, "end": 0.95, "score": 0.9, "scene_number": 1},
]


class _FakeS3Store:
    """In-memory artifact store recording every uploaded key in order."""

    def __init__(self) -> None:
        """Pre: none. Post: empty object store and upload order."""
        self.objects: dict[str, bytes] = {}
        self.upload_order: list[str] = []

    def download_bytes(self, key: str) -> bytes:
        """Pre: key is stored. Post: exact stored bytes, else KeyError(key)."""
        if key not in self.objects:
            raise KeyError(key)
        return self.objects[key]

    def upload_bytes(
        self, key: str, data: bytes, content_type: str = "application/octet-stream"
    ) -> ArtifactChecksum:
        """Pre: key is non-empty. Post: key recorded last, checksum returned."""
        self.upload_order.append(key)
        self.objects[key] = data
        digest = hashlib.sha256(data).hexdigest()
        return ArtifactChecksum(key=key, sha256=digest, size_bytes=len(data))


class _FakeTranscriber:
    """Transcriber stub echoing a fixed hypothesis text."""

    def __init__(self, text: str = NARRATION, *, oom: bool = False) -> None:
        """Pre: text is the hypothesis. Post: settings retained, no IO performed."""
        self._text, self._oom = text, oom

    def transcribe(
        self,
        audio: NDArray[np.float32],
        language: str,
        model_name: str,
        device: str,
        compute_type: str,
    ) -> str:
        """Pre: audio is 16 kHz mono float32. Post: text or AlignerOOMError."""
        if self._oom:
            raise AlignerOOMError("oom")
        return self._text


class _FakeForcedAligner:
    """Forced aligner stub returning fixed word level timings."""

    def align(
        self,
        audio: NDArray[np.float32],
        segments: Sequence[AlignmentSegment],
        language: str,
        device: str,
        model_name: str,
    ) -> list[dict[str, Any]]:
        """Pre: segments is non-empty. Post: copies of the canned word rows."""
        return [dict(row) for row in ALIGNED_WORDS]


def _spec() -> StageSpec:
    """Pre: none. Post: valid gpu tier spec pointing at the seeded keys."""
    return StageSpec(
        run_id="r1",
        model_tier="gpu",
        language="en",
        wer_threshold=0.08,
        inputs=AlignerInputs(
            audio_s3_key="runs/r1/narration.wav", script_s3_key="runs/r1/script.json"
        ),
        outputs=AlignerOutputs(
            word_timings_s3_key="runs/r1/word_timings.json",
            wer_report_s3_key="runs/r1/wer_report.json",
            subtitles_ass_s3_key="runs/r1/subtitles.ass",
        ),
        brand_tokens=BrandTokens(
            font_family="Cinzel", primary_color="#F5E6C8", active_word_color="#D4AF37"
        ),
    )


def _seed(store: _FakeS3Store, tmp_path: Path, spec: StageSpec) -> None:
    """Pre: tmp_path is writable. Post: audio, script and spec keys stored."""
    ticks = np.arange(SAMPLE_RATE, dtype=np.float32)
    samples = (0.2 * np.sin(2.0 * np.pi * 440.0 * ticks / SAMPLE_RATE)).astype(np.float32)
    audio_path = tmp_path / "in.wav"
    sf.write(audio_path, samples, SAMPLE_RATE, format="WAV", subtype="FLOAT")
    store.objects["runs/r1/narration.wav"] = audio_path.read_bytes()
    script = ShortScript(
        scenes=[ScriptScene(scene_number=1, narration=NARRATION, duration_sec=1.0)]
    )
    store.objects["runs/r1/script.json"] = script.model_dump_json().encode("utf-8")
    store.objects["runs/r1/spec.json"] = spec.model_dump_json().encode("utf-8")


def test_pipeline_end_to_end_uploads_and_progress(tmp_path: Path) -> None:
    """Pre: tmp_path writable. Post: ordered uploads, checksums, safe zone, progress."""
    spec = _spec()
    store = _FakeS3Store()
    _seed(store, tmp_path, spec)
    stream = io.StringIO()

    result = AlignerPipeline(
        store,
        transcriber=_FakeTranscriber(),
        forced_aligner=_FakeForcedAligner(),
        progress_stream=stream,
    ).run(spec, tmp_path / "work", result_s3_key="runs/r1/result.json")

    assert result.exit_code == EXIT_OK
    assert store.upload_order == [
        "runs/r1/word_timings.json",
        "runs/r1/wer_report.json",
        "runs/r1/subtitles.ass",
        "runs/r1/result.json",
    ]
    for artifact in result.outputs.values():
        assert artifact.sha256 == hashlib.sha256(store.objects[artifact.key]).hexdigest()
    validate_ass_safe_zone(store.objects["runs/r1/subtitles.ass"].decode("utf-8"))

    lines = stream.getvalue().splitlines()
    assert len(lines) == 4
    assert all(json.loads(line)["type"] == "progress" for line in lines)


def test_run_from_env_exit_codes(tmp_path: Path) -> None:
    """Pre: tmp_path writable. Post: each scenario yields its documented exit code."""
    spec = _spec()

    def run(store: _FakeS3Store, env: dict[str, str], *, oom: bool = False) -> int:
        """Pre: store seeded, env holds the stage keys. Post: run_from_env exit code."""
        return run_from_env(
            env,
            store,
            transcriber=_FakeTranscriber(oom=oom),
            forced_aligner=_FakeForcedAligner(),
            progress_stream=io.StringIO(),
        )

    ok_store = _FakeS3Store()
    _seed(ok_store, tmp_path, spec)
    assert run(ok_store, ENV) == EXIT_OK

    oom_store = _FakeS3Store()
    _seed(oom_store, tmp_path, spec)
    assert run(oom_store, ENV, oom=True) == EXIT_OOM

    bad_store = _FakeS3Store()
    _seed(bad_store, tmp_path, spec)
    bad_store.objects["runs/r1/spec.json"] = b"{bad-json"
    assert run(bad_store, ENV) == EXIT_DATAERR

    missing_store = _FakeS3Store()
    _seed(missing_store, tmp_path, spec)
    assert run(missing_store, {}) == EXIT_UNAVAILABLE



def test_module_entrypoint_no_circular_import() -> None:
    """Verify python3 -m yt_aligner.aligner and direct pipeline import succeed cleanly.

    Pre-conditions: src/yt_aligner is importable under current interpreter sys.executable.
    Post-conditions: subprocess -m execution exits with EXIT_UNAVAILABLE (69) without a
        Traceback/ImportError, and importing yt_aligner.pipeline in a fresh interpreter succeeds.
    """
    src_root = str(Path(__file__).resolve().parents[1] / "src")
    sub_env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": src_root}
    proc = subprocess.run(
        [sys.executable, "-m", "yt_aligner.aligner"],
        env=sub_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert "Traceback" not in proc.stderr, proc.stderr
    assert proc.returncode == EXIT_UNAVAILABLE

    pipe_proc = subprocess.run(
        [sys.executable, "-c", "import yt_aligner.pipeline; print('OK')"],
        env=sub_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert pipe_proc.returncode == 0, pipe_proc.stderr
    assert pipe_proc.stdout.strip() == "OK"



def test_parse_tts_sentence_timings_manifest_aliases() -> None:
    """Verify _parse_sentence_timing_hints accepts ml/tts start_sec/end_sec manifests.

    Pre-conditions: payload mirrors ml/tts SentenceTimingsManifest JSON structure.
    Post-conditions: parses start_sec/end_sec into SentenceTimingHint.start/.end cleanly.
    """
    payload = json.dumps(
        {
            "run_id": "run-tts-1",
            "model_used": "canopylabs/orpheus-3b-0.1-ft",
            "voice_preset": "leo",
            "sample_rate_hz": 24000,
            "total_samples": 30000,
            "total_duration_sec": 1.25,
            "sentences": [
                {
                    "index": 0,
                    "scene_number": 1,
                    "sentence_index_in_scene": 0,
                    "text": "Rome was not built in a day.",
                    "start_sec": 0.0,
                    "end_sec": 1.25,
                    "duration_sec": 1.25,
                    "start_sample": 0,
                    "end_sample": 30000,
                    "char_count": 28,
                }
            ],
        }
    ).encode("utf-8")

    hints = _parse_sentence_timing_hints(payload, "runs/run-tts-1/ml/tts/sentence_timings_v1.json")
    assert len(hints) == 1
    assert hints[0].text == "Rome was not built in a day."
    assert hints[0].start == 0.0
    assert hints[0].end == 1.25
    assert hints[0].scene_number == 1
