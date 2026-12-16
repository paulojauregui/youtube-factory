"""Unit tests for the M14 TTS stage config, spec model and chunker (Part 1 of 2).

Pre-conditions: yt_tts is importable from src with pytest, numpy and pydantic installed; no
torch, transformers, GPU device, S3 endpoint or network access is needed by this module.
Post-conditions: every assertion names a contract breach, and no credential material ever
appears in a config repr, str, serialisation or raised exception message.
"""

from __future__ import annotations

import hashlib
import io
import json
import sys
import types
import wave
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy as np
import numpy.typing as npt
import pytest

from yt_tts.config import (
    DEFAULT_MODEL_ORPHEUS,
    DEFAULT_MODEL_QWEN3_TTS,
    EXIT_DATA_ERROR,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    MAX_SENTENCE_CHARS,
    ConfigValidationError,
    ContainerEnvConfig,
    OutputArtifactMeta,
    ProgressEvent,
    ScriptScene,
    SentenceTimingsManifest,
    ShortScriptPayload,
    StageResultPayload,
    TTSBackendKind,
    TTSStageSpec,
)
from yt_tts.synthesizer import (
    ORPHEUS_AUDIO_TOKENS_START,
    ORPHEUS_BEGIN_OF_TEXT,
    ORPHEUS_END_OF_HUMAN,
    ORPHEUS_END_OF_SPEECH,
    ORPHEUS_END_OF_TEXT,
    ORPHEUS_PAD_TOKEN_ID,
    ORPHEUS_SNAC_CODEBOOK_SIZE,
    ORPHEUS_START_OF_HUMAN,
    ORPHEUS_START_OF_SPEECH,
    OrpheusTTSBackend,
    TextChunk,
    TTSDataError,
    TTSStageError,
    TTSSynthesizer,
    TTSTransientError,
    build_narration_chunks,
    chunk_sentence_text,
    decode_orpheus_snac_tokens,
    parse_stage_spec,
    resolve_hf_cache_dir,
    run_cli,
)

_ACCESS_KEY: str = "super-secret-ak-12345"
_SECRET_KEY: str = "super-secret-sk-67890"
_RUN_ID: str = "run-42"


class FakeObjectStore:
    """In-memory ObjectStore double with injectable failures and upload ordering.

    Pre-conditions: keys are caller-supplied strings; injected failures are Exception instances.
    Post-conditions: get_bytes returns stored bytes or raises the injected/typed error, and
    put_bytes records upload order plus bytes, metadata and integrity metadata.
    """

    def __init__(
        self,
        objects: Mapping[str, bytes] | None = None,
        fail_get_with: Mapping[str, Exception] | None = None,
        fail_put_with: Mapping[str, Exception] | None = None,
    ) -> None:
        """Seed the object map and the optional per-key failure injections.

        Pre-conditions: objects and both failure maps are key-to-value mappings or None.
        Post-conditions: the store is empty apart from the seeded objects and ready for use.
        """
        self.objects: dict[str, bytes] = dict(objects or {})
        self.metadata: dict[str, dict[str, str]] = {}
        self.upload_order: list[str] = []
        self.fail_get_with: dict[str, Exception] = dict(fail_get_with or {})
        self.fail_put_with: dict[str, Exception] = dict(fail_put_with or {})

    def get_bytes(self, key: str) -> bytes:
        """Return stored bytes for a key, honouring injected failures and missing keys.

        Pre-conditions: key is the exact object key requested by the stage.
        Post-conditions: returns the stored bytes, or raises the injected exception for that
        key, or TTSDataError when the key was never seeded.
        """
        if key in self.fail_get_with:
            raise self.fail_get_with[key]
        if key not in self.objects:
            raise TTSDataError(f"s3 object unavailable: {key}")
        return self.objects[key]

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Store bytes under a key and return its integrity metadata.

        Pre-conditions: key is a valid object key and data is the full artefact payload.
        Post-conditions: key is appended to upload_order, data and lowercased metadata are
        stored, and the returned metadata matches key, sha256 and size; content_type is
        recorded under the reserved 'content_type' metadata name.
        """
        if key in self.fail_put_with:
            raise self.fail_put_with[key]
        self.upload_order.append(key)
        sha256_hex = hashlib.sha256(data).hexdigest()
        stored = {name.lower(): value for name, value in (metadata or {}).items()}
        stored["sha256"] = sha256_hex
        stored["content_type"] = content_type
        self.objects[key] = data
        self.metadata[key] = stored
        return OutputArtifactMeta(key=key, sha256=sha256_hex, size_bytes=len(data))


class FakeTTSBackend:
    """Deterministic TTSBackend double producing sine/ramp float32 audio without torch.

    Pre-conditions: model_id is non-empty, sample_rate_hz and samples_per_char are positive.
    Post-conditions: synthesize_chunk is a pure function of (text, voice_preset, seed) and
    every call is recorded in self.calls; the configured OOM index raises instead of audio.
    """

    def __init__(
        self,
        model_id: str,
        sample_rate_hz: int = 24_000,
        samples_per_char: int = 120,
        oom_on_chunk_index: int | None = None,
        oom_exception: Exception | None = None,
    ) -> None:
        """Configure the synthetic backend and its optional OOM trigger.

        Pre-conditions: sample_rate_hz >= 1 and samples_per_char >= 1; oom_exception, when
        given, is the exception raised at oom_on_chunk_index.
        Post-conditions: no audio has been produced yet and calls and memory readings start
        at zero.
        """
        self._model_id = model_id
        self._sample_rate_hz = int(sample_rate_hz)
        self._samples_per_char = max(1, int(samples_per_char))
        self._oom_on_chunk_index = oom_on_chunk_index
        self._oom_exception = oom_exception
        self.calls: list[tuple[str, str, int]] = []
        self._peak_gib: float = 0.0

    @property
    def model_id(self) -> str:
        """Identifier of the model this double pretends to have loaded."""
        return self._model_id

    @property
    def sample_rate_hz(self) -> int:
        """Native sample rate produced by this double in hertz."""
        return self._sample_rate_hz

    def synthesize_chunk(self, text: str, voice_preset: str, seed: int) -> npt.NDArray[np.float32]:
        """Produce deterministic sine-plus-ramp audio sized from the chunk text.

        Pre-conditions: text is the chunk to speak and seed is a non-negative integer.
        Post-conditions: the call is appended to self.calls and either the configured OOM
        exception is raised at the configured index, or a finite 1-D float32 array of length
        max(16, len(text) * samples_per_char) with values in [-1.0, 1.0] is returned.
        """
        if self._oom_on_chunk_index is not None and self._oom_on_chunk_index == len(self.calls):
            raise self._oom_exception or RuntimeError("CUDA out of memory")
        self.calls.append((text, voice_preset, seed))
        length = max(16, len(text) * self._samples_per_char)
        positions = np.arange(length, dtype=np.float32)
        digest = hashlib.sha256(f"{text}|{voice_preset}|{seed}".encode()).digest()
        phase_offset = float(int.from_bytes(digest[:4], "big") % 64)
        sine = np.sin(2.0 * np.pi * (positions + phase_offset) / 64.0)
        ramp = (positions % 256.0) / 256.0
        waveform = (0.9 * sine + 0.1 * ramp).astype(np.float32)
        self._peak_gib = max(self._peak_gib, 0.25 + 0.05 * float(len(self.calls)))
        return waveform

    def peak_memory_gib(self) -> float:
        """Peak synthetic memory observed so far in GiB."""
        return self._peak_gib

    def current_memory_gib(self) -> float:
        """Current synthetic memory usage in GiB, never exceeding the recorded peak."""
        return min(self._peak_gib, 0.25 + 0.05 * float(len(self.calls)))


def _base_env() -> dict[str, str]:
    """Build a complete, valid container environment mapping for one stage invocation.

    Pre-conditions: none; the returned mapping is fresh and safe to mutate per test.
    Post-conditions: contains every required container variable, including the shared test
    credentials that the leakage assertions look for.
    """
    return {
        "STAGE_SPEC_S3_KEY": f"runs/{_RUN_ID}/spec.json",
        "STAGE_RESULT_S3_KEY": f"runs/{_RUN_ID}/result.json",
        "S3_ENDPOINT": "http://minio:9000",
        "S3_BUCKET": "shorts-factory",
        "S3_ACCESS_KEY": _ACCESS_KEY,
        "S3_SECRET_KEY": _SECRET_KEY,
    }


def _spec_payload(**overrides: Any) -> dict[str, Any]:
    """Build a minimal valid stage spec payload with optional field overrides.

    Pre-conditions: overrides name TTSStageSpec fields and carry JSON-compatible values.
    Post-conditions: returns a fresh mutable payload dict, with overrides applied last.
    """
    payload: dict[str, Any] = {
        "run_id": _RUN_ID,
        "stage": "tts",
        "attempt": 1,
        "inputs": {"script_s3_key": f"runs/{_RUN_ID}/script.json"},
        "outputs": {
            "narration_wav_s3_key": f"runs/{_RUN_ID}/narration.wav",
            "sentence_timings_s3_key": f"runs/{_RUN_ID}/timings.json",
        },
        "voice_preset": "orpheus:leo",
    }
    payload.update(overrides)
    return payload


def _json_bytes(payload: Mapping[str, Any]) -> bytes:
    """Serialise a mapping to deterministic UTF-8 JSON bytes.

    Pre-conditions: payload is JSON-serialisable.
    Post-conditions: returns newline-terminated UTF-8 bytes with sorted keys.
    """
    return (json.dumps(dict(payload), sort_keys=True) + "\n").encode("utf-8")


def _decode_pcm16_wav(data: bytes) -> tuple[int, npt.NDArray[np.float32]]:
    """Decode a mono 16-bit PCM WAV payload into its sample rate and float32 samples.

    Pre-conditions: data is a WAV byte string written by the stage.
    Post-conditions: returns (sample_rate_hz, samples) with samples in [-1.0, 1.0], or raises
    AssertionError when the payload is not mono 16-bit PCM.
    """
    with wave.open(io.BytesIO(data), "rb") as handle:
        channels = handle.getnchannels()
        sample_width = handle.getsampwidth()
        rate = handle.getframerate()
        frames = handle.readframes(handle.getnframes())
    if channels != 1 or sample_width != 2:
        raise AssertionError(f"unexpected wav layout: channels={channels} width={sample_width}")
    samples = np.frombuffer(frames, dtype="<i2").astype(np.float32) / 32767.0
    return int(rate), samples


def _non_whitespace(text: str) -> str:
    """Return the text with every whitespace character removed.

    Pre-conditions: text is arbitrary narration text.
    Post-conditions: returns the concatenated non-whitespace characters in source order.
    """
    return "".join(text.split())


def test_container_env_config_valid_and_missing_fields() -> None:
    """Container environment parsing accepts valid input and never echoes credentials."""
    env = _base_env()
    cfg = ContainerEnvConfig.from_env(env)

    assert cfg.stage_spec_s3_key == f"runs/{_RUN_ID}/spec.json"
    assert cfg.stage_result_s3_key == f"runs/{_RUN_ID}/result.json"
    assert cfg.s3_endpoint == "http://minio:9000"
    assert cfg.s3_bucket == "shorts-factory"
    assert cfg.s3_region == "us-east-1"
    assert cfg.hf_home == "/models"
    assert cfg.hf_hub_offline is True
    assert cfg.s3_access_key.get_secret_value() == _ACCESS_KEY
    assert cfg.s3_secret_key.get_secret_value() == _SECRET_KEY

    rendered: list[str] = [repr(cfg), str(cfg), cfg.model_dump_json()]

    stripped = ContainerEnvConfig.from_env(
        {
            **env,
            "STAGE_SPEC_S3_KEY": f"  runs/{_RUN_ID}/spec.json  ",
            "S3_ENDPOINT": "http://minio:9000/",
        }
    )
    assert stripped.stage_spec_s3_key == f"runs/{_RUN_ID}/spec.json"
    assert stripped.s3_endpoint == "http://minio:9000"

    for raw in ("1", "true", "TRUE", " yes ", "On"):
        assert ContainerEnvConfig.from_env({**env, "HF_HUB_OFFLINE": raw}).hf_hub_offline is True
    for raw in ("0", "false", "No", " OFF "):
        assert ContainerEnvConfig.from_env({**env, "HF_HUB_OFFLINE": raw}).hf_hub_offline is False

    def _message(candidate: Mapping[str, str]) -> str:
        """Return the secret-free ConfigValidationError text produced for one environment."""
        with pytest.raises(ConfigValidationError) as excinfo:
            ContainerEnvConfig.from_env(candidate)
        rendered.append(str(excinfo.value))
        rendered.append(repr(excinfo.value))
        return str(excinfo.value)

    for raw in ("", "maybe", "2", "truthy", "1.0"):
        assert "HF_HUB_OFFLINE" in _message({**env, "HF_HUB_OFFLINE": raw})

    for endpoint in ("", "   ", "ftp://minio:9000", "minio:9000", "http://", "https://"):
        assert "s3_endpoint" in _message({**env, "S3_ENDPOINT": endpoint}).lower()

    for bad_key in ("/absolute/spec.json", "runs/spec.json/", "runs/../spec.json"):
        assert "stage_spec_s3_key" in _message({**env, "STAGE_SPEC_S3_KEY": bad_key})
    assert "stage_result_s3_key" in _message({**env, "STAGE_RESULT_S3_KEY": "/abs/result.json"})

    for name in (
        "STAGE_SPEC_S3_KEY",
        "STAGE_RESULT_S3_KEY",
        "S3_ENDPOINT",
        "S3_BUCKET",
        "S3_ACCESS_KEY",
        "S3_SECRET_KEY",
    ):
        missing = dict(env)
        del missing[name]
        assert name in _message(missing)
        blank = dict(env)
        blank[name] = "   "
        assert name in _message(blank)

    assert "s3_access_key" in _message({**env, "S3_ACCESS_KEY": " "}).lower()
    assert "s3_bucket" in _message({**env, "S3_BUCKET": "\t"}).lower()
    assert ContainerEnvConfig.from_env({**env, "UNEXPECTED_VAR": "x"}).s3_bucket == "shorts-factory"

    for sample in rendered:
        assert _ACCESS_KEY not in sample
        assert _SECRET_KEY not in sample


def test_stage_spec_validation_and_aliases() -> None:
    """Stage spec defaults, tier aliases, voice stripping and secret keys behave as specified."""
    default_spec = TTSStageSpec.model_validate(_spec_payload())
    assert default_spec.stage == "tts"
    assert default_spec.attempt == 1
    assert default_spec.model_tier is TTSBackendKind.ORPHEUS
    assert default_spec.model_id is None
    assert default_spec.resolved_model_id == DEFAULT_MODEL_ORPHEUS
    assert default_spec.voice_preset == "orpheus:leo"
    assert default_spec.sample_rate_hz == 24_000
    assert default_spec.max_chunk_chars == MAX_SENTENCE_CHARS
    assert default_spec.inter_chunk_silence_ms == 80
    assert default_spec.seed == 42
    assert default_spec.brand_tokens == {}

    round_tripped = parse_stage_spec(_json_bytes(_spec_payload()))
    assert round_tripped.run_id == _RUN_ID
    assert round_tripped.inputs.script_s3_key == f"runs/{_RUN_ID}/script.json"

    orpheus = TTSStageSpec.model_validate(_spec_payload(model_tier="orpheus-3b"))
    assert orpheus.model_tier is TTSBackendKind.ORPHEUS
    assert orpheus.resolved_model_id == DEFAULT_MODEL_ORPHEUS

    qwen = TTSStageSpec.model_validate(_spec_payload(model_tier="qwen3-tts-12hz-1.7b"))
    assert qwen.model_tier is TTSBackendKind.QWEN3_TTS
    assert qwen.resolved_model_id == DEFAULT_MODEL_QWEN3_TTS

    with pytest.raises(ValueError):
        TTSStageSpec.model_validate(_spec_payload(model_tier="llama-tts"))
    with pytest.raises(ValueError):
        TTSStageSpec.model_validate(_spec_payload(max_chunk_chars=251))
    with pytest.raises(ValueError):
        TTSStageSpec.model_validate(_spec_payload(max_chunk_chars=0))
    with pytest.raises(ValueError):
        TTSStageSpec.model_validate(_spec_payload(sample_rate_hz=48_001))
    with pytest.raises(ValueError):
        TTSStageSpec.model_validate(_spec_payload(attempt=0))
    with pytest.raises(ValueError):
        TTSStageSpec.model_validate(_spec_payload(unknown_field="x"))

    assert (
        TTSStageSpec.model_validate(_spec_payload(voice_preset="orpheus:leo")).resolved_voice_name
        == "leo"
    )
    assert (
        TTSStageSpec.model_validate(_spec_payload(voice_preset="qwen3-tts:tara")).resolved_voice_name
        == "tara"
    )
    assert (
        TTSStageSpec.model_validate(_spec_payload(voice_preset="qwen3_tts:Ana")).resolved_voice_name
        == "Ana"
    )
    assert (
        TTSStageSpec.model_validate(_spec_payload(voice_preset="plain-voice")).resolved_voice_name
        == "plain-voice"
    )

    top_level = _spec_payload(s3_access_key="leaked-value")
    with pytest.raises(ValueError) as excinfo:
        TTSStageSpec.model_validate(top_level)
    assert "s3_access_key" in str(excinfo.value)
    assert "leaked-value" not in str(excinfo.value)

    nested = _spec_payload(brand_tokens={"tone": {"s3_secret_key": "leaked-value"}})
    with pytest.raises(ValueError) as nested_excinfo:
        TTSStageSpec.model_validate(nested)
    assert "brand_tokens" in str(nested_excinfo.value)
    assert "s3_secret_key" in str(nested_excinfo.value)
    assert "leaked-value" not in str(nested_excinfo.value)

    with pytest.raises(TTSDataError) as parse_excinfo:
        parse_stage_spec(_json_bytes(nested))
    assert "leaked-value" not in str(parse_excinfo.value)

    with pytest.raises(TTSDataError):
        parse_stage_spec(b"{not json")


def test_chunk_sentence_text_splits_sentences_clauses_and_long_tokens() -> None:
    """Chunking splits sentences, clauses and unbreakable tokens without losing characters."""
    multi_sentence = "First sentence here. Second one follows! And a third? trailing tail"
    sentences = chunk_sentence_text(multi_sentence)
    assert sentences == [
        "First sentence here.",
        "Second one follows!",
        "And a third?",
        "trailing tail",
    ]
    assert _non_whitespace(" ".join(sentences)) == _non_whitespace(multi_sentence)

    whitespace_heavy = "  Collapsed   whitespace\t\tbetween\nwords.  Second part here.  "
    assert chunk_sentence_text(whitespace_heavy) == [
        "Collapsed whitespace between words.",
        "Second part here.",
    ]

    clause = "clause number {n} keeps on going with extra words"
    rich_sentence = ", ".join(clause.format(n=index) for index in range(14)) + ";"
    rich_sentence += "; and then it ends properly."
    assert len(rich_sentence) > 250
    rich_chunks = chunk_sentence_text(rich_sentence)
    assert len(rich_chunks) > 1
    assert _non_whitespace(" ".join(rich_chunks)) == _non_whitespace(rich_sentence)

    long_token = "z" * 300
    tokenised = f"prefix {long_token} suffix"
    token_chunks = chunk_sentence_text(tokenised)
    assert len(token_chunks) > 1
    assert _non_whitespace(" ".join(token_chunks)) == _non_whitespace(tokenised)

    combined = f"Short intro. {rich_sentence} Token {long_token} done. Final words here."
    all_chunks = chunk_sentence_text(combined)
    assert all_chunks
    for chunk in all_chunks:
        assert chunk
        assert chunk.strip() == chunk
        assert len(chunk) <= MAX_SENTENCE_CHARS
    assert _non_whitespace(" ".join(all_chunks)) == _non_whitespace(combined)

    assert chunk_sentence_text("   \n\t ") == []
    with pytest.raises(TTSDataError):
        chunk_sentence_text("anything", max_chars=0)

    script = ShortScriptPayload(
        title="title",
        hook="hook",
        scenes=[
            ScriptScene(scene_number=3, narration="Third scene opens. Third scene closes."),
            ScriptScene(scene_number=1, narration="First scene opens."),
            ScriptScene(scene_number=2, narration=f"Second scene. {rich_sentence}"),
        ],
    )
    chunks: list[TextChunk] = build_narration_chunks(script)
    assert [chunk.index for chunk in chunks] == list(range(len(chunks)))
    assert [chunk.scene_number for chunk in chunks] == sorted(
        chunk.scene_number for chunk in chunks
    )
    assert [chunk.scene_number for chunk in chunks][:3] == [1, 2, 2]
    assert [chunk.sentence_index_in_scene for chunk in chunks][:3] == [0, 0, 1]
    assert chunks[-1].scene_number == 3
    for text_chunk in chunks:
        assert 0 < len(text_chunk.text) <= MAX_SENTENCE_CHARS
    joined = _non_whitespace(" ".join(text_chunk.text for text_chunk in chunks))
    expected = "".join(
        _non_whitespace(scene.narration)
        for scene in sorted(script.scenes, key=lambda item: item.scene_number)
    )
    assert joined == expected

    blank_script = ShortScriptPayload.model_construct(
        title="title",
        hook="hook",
        scenes=[ScriptScene.model_construct(scene_number=1, narration="   \t ", duration_sec=3)],
    )
    with pytest.raises(TTSDataError) as blank_excinfo:
        build_narration_chunks(blank_script)
    assert isinstance(blank_excinfo.value, TTSStageError)
    assert blank_excinfo.value.exit_code == 65


@pytest.mark.parametrize(
    ("model_tier", "expected_model"),
    [("orpheus", DEFAULT_MODEL_ORPHEUS), ("qwen3_tts", DEFAULT_MODEL_QWEN3_TTS)],
)
def test_synthesizer_execute_orpheus_and_qwen3_tts(model_tier: str, expected_model: str) -> None:
    """End-to-end execute covers both tiers, artefact order, timings, integrity and progress.

    Pre-conditions: the container environment is complete, the seeded spec and script are
    valid, and the backend double is deterministic for the given sample rate and chunk size.
    Post-conditions: execute returns EXIT_OK with the tier's model, uploads narration, timings
    and stage result in that order, writes mono 16-bit PCM at 24 kHz with 80 ms inter-chunk
    gaps and no trailing silence, records matching sha256/size for both artefacts, and emits
    one progress event per chunk on stdout.
    """
    env = _base_env()
    env_cfg = ContainerEnvConfig.from_env(env)

    spec_dict: dict[str, Any] = _spec_payload(
        model_tier=model_tier,
        inter_chunk_silence_ms=80,
        voice_preset=f"{model_tier}:leo",
    )
    spec = TTSStageSpec.model_validate(spec_dict)

    script_dict: dict[str, Any] = {
        "title": "Two scene short",
        "hook": "Hook line one.",
        "scenes": [
            {
                "scene_number": 1,
                "narration": "Hook line one. Second sentence here.",
                "duration_sec": 6.0,
            },
            {
                "scene_number": 2,
                "narration": "Closing scene beat.",
                "duration_sec": 3.0,
            },
        ],
    }

    store = FakeObjectStore(
        {
            env_cfg.stage_spec_s3_key: _json_bytes(spec_dict),
            spec.inputs.script_s3_key: _json_bytes(script_dict),
        }
    )
    backend = FakeTTSBackend(
        model_id=spec.resolved_model_id,
        sample_rate_hz=24_000,
        samples_per_char=100,
    )
    stdout_buf = io.StringIO()

    result = TTSSynthesizer(
        store=store,
        backend_factory=lambda _s, _e: backend,
        stdout=stdout_buf,
    ).execute(env_cfg)

    assert result.exit_code == EXIT_OK
    assert result.model_used == expected_model

    assert store.upload_order == [
        spec.outputs.narration_wav_s3_key,
        spec.outputs.sentence_timings_s3_key,
        env_cfg.stage_result_s3_key,
    ]

    rate, samples = _decode_pcm16_wav(store.objects[spec.outputs.narration_wav_s3_key])
    assert rate == 24_000

    manifest = SentenceTimingsManifest.model_validate_json(
        store.objects[spec.outputs.sentence_timings_s3_key]
    )
    assert manifest.total_samples == len(samples)
    assert len(manifest.sentences) == 3
    assert manifest.sentences[1].start_sample - manifest.sentences[0].end_sample == 1920
    assert manifest.sentences[2].start_sample - manifest.sentences[1].end_sample == 1920
    assert manifest.sentences[-1].end_sample == manifest.total_samples

    stored_result = StageResultPayload.model_validate_json(
        store.objects[env_cfg.stage_result_s3_key]
    )
    narration_bytes = store.objects[spec.outputs.narration_wav_s3_key]
    timings_bytes = store.objects[spec.outputs.sentence_timings_s3_key]
    wav_meta = stored_result.outputs["narration_wav"]
    timings_meta = stored_result.outputs["sentence_timings"]
    assert wav_meta.sha256 == hashlib.sha256(narration_bytes).hexdigest()
    assert wav_meta.size_bytes == len(narration_bytes)
    assert timings_meta.sha256 == hashlib.sha256(timings_bytes).hexdigest()
    assert timings_meta.size_bytes == len(timings_bytes)

    events: list[ProgressEvent] = [
        ProgressEvent.model_validate_json(line) for line in stdout_buf.getvalue().splitlines()
    ]
    assert len(events) == 3
    assert [event.step for event in events] == [1, 2, 3]
    assert all(event.total_steps == 3 for event in events)


def test_run_cli_exit_codes_and_secret_safety() -> None:
    """The CLI maps every failure class to its contract exit code without leaking secrets.

    Pre-conditions: the container environment, spec and single-scene script match the
    happy-path fixtures, and the store/backend doubles inject exactly one failure per case.
    Post-conditions: OOM returns EXIT_OOM without publishing a stage result, invalid input
    returns EXIT_DATA_ERROR, transient transport faults return EXIT_UNAVAILABLE, and neither
    credential ever reaches stdout or stderr.
    """

    class OutOfMemoryError(Exception):
        """Local stand-in for a backend-specific torch out-of-memory exception type."""

    def _assert_no_secrets(out: str, err: str) -> None:
        """Fail when either credential appears on either captured CLI stream.

        Pre-conditions: out and err are the captured CLI stream contents.
        Post-conditions: both streams are proven free of the shared access and secret keys.
        """
        assert _ACCESS_KEY not in out
        assert _SECRET_KEY not in out
        assert _ACCESS_KEY not in err
        assert _SECRET_KEY not in err

    def _invoke(
        env: Mapping[str, str],
        store: FakeObjectStore,
        backend: FakeTTSBackend,
    ) -> tuple[int, str, str]:
        """Run the CLI against injected doubles and capture its exit code and streams.

        Pre-conditions: env carries the container variables, store is seeded, backend is
        configured for the failure under test.
        Post-conditions: returns (exit code, captured stdout, captured stderr) and never
        raises, since the CLI is responsible for translating failures into exit codes.
        """
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        code = run_cli(
            env=env,
            store_factory=lambda _c: store,
            backend_factory=lambda _s, _e: backend,
            stdout=out_buf,
            stderr=err_buf,
        )
        return code, out_buf.getvalue(), err_buf.getvalue()

    script_dict: dict[str, Any] = {
        "title": "One scene short",
        "hook": "Hook line one.",
        "scenes": [
            {
                "scene_number": 1,
                "narration": "Hook line one. Second sentence here.",
                "duration_sec": 4.0,
            },
        ],
    }

    def _healthy_seed(env: Mapping[str, str], spec: TTSStageSpec) -> dict[str, bytes]:
        """Build the valid spec plus script object map used by the failure cases.

        Pre-conditions: env is the container environment and spec matches the seeded payload.
        Post-conditions: returns a fresh key-to-bytes mapping for the spec and script objects.
        """
        return {
            env["STAGE_SPEC_S3_KEY"]: _json_bytes(_spec_payload()),
            spec.inputs.script_s3_key: _json_bytes(script_dict),
        }

    assert EXIT_DATA_ERROR == 65
    assert EXIT_UNAVAILABLE == 69

    for oom_exception in (OutOfMemoryError("oom"), RuntimeError("CUDA out of memory")):
        env = _base_env()
        spec = TTSStageSpec.model_validate(_spec_payload())
        store = FakeObjectStore(_healthy_seed(env, spec))
        backend = FakeTTSBackend(
            model_id=spec.resolved_model_id,
            samples_per_char=40,
            oom_on_chunk_index=0,
            oom_exception=oom_exception,
        )

        code, out, err = _invoke(env, store, backend)

        assert code == EXIT_OOM
        assert env["STAGE_RESULT_S3_KEY"] not in store.objects
        _assert_no_secrets(out, err)

    env = _base_env()
    spec = TTSStageSpec.model_validate(_spec_payload())
    del env["S3_ENDPOINT"]
    code, out, err = _invoke(
        env,
        FakeObjectStore(_healthy_seed(_base_env(), spec)),
        FakeTTSBackend(model_id=spec.resolved_model_id, samples_per_char=40),
    )
    assert code == EXIT_DATA_ERROR
    _assert_no_secrets(out, err)

    env = _base_env()
    code, out, err = _invoke(
        env,
        FakeObjectStore({env["STAGE_SPEC_S3_KEY"]: b"{bad"}),
        FakeTTSBackend(model_id=DEFAULT_MODEL_ORPHEUS, samples_per_char=40),
    )
    assert code == EXIT_DATA_ERROR
    _assert_no_secrets(out, err)

    env = _base_env()
    spec = TTSStageSpec.model_validate(_spec_payload())
    code, out, err = _invoke(
        env,
        FakeObjectStore({env["STAGE_SPEC_S3_KEY"]: _json_bytes(_spec_payload())}),
        FakeTTSBackend(model_id=spec.resolved_model_id, samples_per_char=40),
    )
    assert code == EXIT_DATA_ERROR
    _assert_no_secrets(out, err)

    env = _base_env()
    spec = TTSStageSpec.model_validate(_spec_payload())
    store = FakeObjectStore(
        _healthy_seed(env, spec),
        fail_get_with={env["STAGE_SPEC_S3_KEY"]: TTSTransientError("s3 down")},
    )
    code, out, err = _invoke(
        env,
        store,
        FakeTTSBackend(model_id=spec.resolved_model_id, samples_per_char=40),
    )
    assert code == EXIT_UNAVAILABLE
    _assert_no_secrets(out, err)

    env = _base_env()
    spec = TTSStageSpec.model_validate(_spec_payload())
    store = FakeObjectStore(
        _healthy_seed(env, spec),
        fail_put_with={spec.outputs.narration_wav_s3_key: TTSTransientError("put fail")},
    )
    code, out, err = _invoke(
        env,
        store,
        FakeTTSBackend(model_id=spec.resolved_model_id, samples_per_char=40),
    )
    assert code == EXIT_UNAVAILABLE
    _assert_no_secrets(out, err)



def test_resolve_hf_cache_dir_prefers_hub_subdir(tmp_path: Path) -> None:
    """Verify resolve_hf_cache_dir selects <hf_home>/hub when present.

    Pre-conditions: tmp_path exists as a temporary filesystem directory.
    Post-conditions: returns str(tmp_path) without hub/, and str(tmp_path / "hub") once created.
    """
    assert resolve_hf_cache_dir(str(tmp_path)) == str(tmp_path)
    hub_dir = tmp_path / "hub"
    hub_dir.mkdir()
    assert resolve_hf_cache_dir(str(tmp_path)) == str(hub_dir)


def test_decode_orpheus_snac_tokens_unpacks_frames_and_rejects_empty() -> None:
    """Verify 7-token Orpheus frame unpacking and empty-frame error handling.

    Pre-conditions: audio tokens offset by ORPHEUS_AUDIO_TOKENS_START + slot * 4096.
    Post-conditions: extracts clamped [0, 4095] codes before END_OF_SPEECH and discards trailing
        partial frames; raises TTSTransientError when zero full frames are present.
    """
    offset = ORPHEUS_AUDIO_TOKENS_START
    step = ORPHEUS_SNAC_CODEBOOK_SIZE
    frame = [
        offset + 11,
        offset + step + 22,
        offset + 2 * step + 33,
        offset + 3 * step + 44,
        offset + 4 * step + 55,
        offset + 5 * step + 66,
        offset + 6 * step + 77,
    ]
    trailing_partial = [offset + 99, offset + step + 88]
    l1, l2, l3 = decode_orpheus_snac_tokens(
        [100, ORPHEUS_START_OF_SPEECH, *frame, *trailing_partial, ORPHEUS_END_OF_SPEECH, offset + 5]
    )
    assert l1 == [11]
    assert l2 == [22, 55]
    assert l3 == [33, 44, 66, 77]

    with pytest.raises(TTSTransientError):
        decode_orpheus_snac_tokens([10, 20, offset + 1, ORPHEUS_END_OF_SPEECH])


def test_orpheus_backend_prompt_generation_and_snac_decode(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify OrpheusTTSBackend encodes prompts, skips invalid generator kwarg, and decodes SNAC.

    Pre-conditions: torch, transformers, and snac are stubbed via sys.modules.
    Post-conditions: cache_dir resolves to <hf_home>/hub, generate receives eos/pad tokens without
        generator, and (1, 1, N) SNAC output is normalised to 1-D float32 audio.
    """
    hub_dir = tmp_path / "hub"
    hub_dir.mkdir()
    captured: dict[str, Any] = {}

    class _FakeTensor:
        def __init__(self, data: Any, dtype: Any = None, device: Any = "cpu") -> None:
            self.arr = np.asarray(data)
            self.dtype = dtype
            self.device = device
            self.ndim = self.arr.ndim
            self.shape = self.arr.shape

        def to(self, device: Any) -> _FakeTensor:
            return _FakeTensor(self.arr, dtype=self.dtype, device=device)

        def detach(self) -> _FakeTensor:
            return self

        def float(self) -> _FakeTensor:
            return _FakeTensor(self.arr.astype(np.float32), device=self.device)

        def cpu(self) -> _FakeTensor:
            return self

        def numpy(self) -> npt.NDArray[Any]:
            return self.arr

        def tolist(self) -> Any:
            return self.arr.tolist()

        def __getitem__(self, item: Any) -> Any:
            return _FakeTensor(self.arr[item], dtype=self.dtype, device=self.device)

    class _FakeNoGrad:
        def __enter__(self) -> None:
            return None

        def __exit__(self, *args: object) -> None:
            return None

    fake_torch = types.ModuleType("torch")
    fake_torch.bfloat16 = "bfloat16"  # type: ignore[attr-defined]
    fake_torch.long = "int64"  # type: ignore[attr-defined]
    fake_torch.int32 = "int32"  # type: ignore[attr-defined]
    fake_torch.cuda = types.SimpleNamespace(  # type: ignore[attr-defined]
        is_available=lambda: False,
        empty_cache=lambda: None,
        manual_seed_all=lambda _s: None,
        max_memory_allocated=lambda: 0,
        memory_allocated=lambda: 0,
    )
    fake_torch.manual_seed = lambda _s: None  # type: ignore[attr-defined]
    fake_torch.no_grad = lambda: _FakeNoGrad()  # type: ignore[attr-defined]
    fake_torch.tensor = (  # type: ignore[attr-defined]
        lambda data, dtype=None, device="cpu": _FakeTensor(data, dtype=dtype, device=device)
    )
    fake_torch.ones_like = lambda t: _FakeTensor(np.ones(t.shape, dtype=np.int64))  # type: ignore[attr-defined]

    class _FakeTokenizer:
        @classmethod
        def from_pretrained(cls, model_id: str, **kwargs: Any) -> _FakeTokenizer:
            captured["tok_model_id"] = model_id
            captured["tok_kwargs"] = dict(kwargs)
            return cls()

        def encode(self, text: str, add_special_tokens: bool = True) -> list[int]:
            captured["encoded_text"] = text
            captured["add_special_tokens"] = add_special_tokens
            return [42, 43]

    class _FakeCausalLM:
        def __init__(self) -> None:
            self.device = "cpu"

        @classmethod
        def from_pretrained(cls, model_id: str, **kwargs: Any) -> _FakeCausalLM:
            captured["lm_model_id"] = model_id
            captured["lm_kwargs"] = dict(kwargs)
            return cls()

        def eval(self) -> _FakeCausalLM:
            return self

        def generate(self, **kwargs: Any) -> _FakeTensor:
            captured["generate_kwargs"] = dict(kwargs)
            prompt_row = kwargs["input_ids"].tolist()[0]
            offset = ORPHEUS_AUDIO_TOKENS_START
            step = ORPHEUS_SNAC_CODEBOOK_SIZE
            audio_tokens = [
                offset + 1,
                offset + step + 2,
                offset + 2 * step + 3,
                offset + 3 * step + 4,
                offset + 4 * step + 5,
                offset + 5 * step + 6,
                offset + 6 * step + 7,
                ORPHEUS_END_OF_SPEECH,
            ]
            return _FakeTensor([prompt_row + audio_tokens])

    fake_transformers = types.ModuleType("transformers")
    fake_transformers.AutoTokenizer = _FakeTokenizer  # type: ignore[attr-defined]
    fake_transformers.AutoProcessor = types.SimpleNamespace()  # type: ignore[attr-defined]
    fake_transformers.AutoModelForCausalLM = _FakeCausalLM  # type: ignore[attr-defined]

    class _FakeSNAC:
        @classmethod
        def from_pretrained(cls, model_id: str) -> _FakeSNAC:
            captured["snac_model_id"] = model_id
            return cls()

        def eval(self) -> _FakeSNAC:
            return self

        def to(self, _device: Any) -> _FakeSNAC:
            return self

        def decode(self, codes: list[_FakeTensor]) -> _FakeTensor:
            captured["snac_codes"] = [c.tolist()[0] for c in codes]
            return _FakeTensor([[[0.25, -0.5, 0.75]]])

    fake_snac = types.ModuleType("snac")
    fake_snac.SNAC = _FakeSNAC  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "torch", fake_torch)
    monkeypatch.setitem(sys.modules, "transformers", fake_transformers)
    monkeypatch.setitem(sys.modules, "snac", fake_snac)

    env_dict = _base_env()
    env_dict["HF_HOME"] = str(tmp_path)
    env_cfg = ContainerEnvConfig.from_env(env_dict)
    spec = TTSStageSpec.model_validate(_spec_payload())
    backend = OrpheusTTSBackend(spec, env_cfg)

    pcm = backend.synthesize_chunk("Hello world.", "orpheus:leo", 7)

    assert captured["tok_kwargs"]["cache_dir"] == str(hub_dir)
    assert captured["lm_kwargs"]["cache_dir"] == str(hub_dir)
    assert captured["encoded_text"] == "leo: Hello world."
    assert captured["add_special_tokens"] is False
    gen_kwargs = captured["generate_kwargs"]
    assert "generator" not in gen_kwargs
    assert gen_kwargs["eos_token_id"] == ORPHEUS_END_OF_SPEECH
    assert gen_kwargs["pad_token_id"] == ORPHEUS_PAD_TOKEN_ID
    assert gen_kwargs["input_ids"].tolist()[0] == [
        ORPHEUS_START_OF_HUMAN,
        ORPHEUS_BEGIN_OF_TEXT,
        42,
        43,
        ORPHEUS_END_OF_TEXT,
        ORPHEUS_END_OF_HUMAN,
    ]
    assert captured["snac_codes"] == [[1], [2, 5], [3, 4, 6, 7]]
    assert pcm.ndim == 1
    assert pcm.dtype == np.float32
    assert np.allclose(pcm, np.array([0.25, -0.5, 0.75], dtype=np.float32))
