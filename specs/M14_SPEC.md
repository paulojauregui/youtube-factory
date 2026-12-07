# Milestone M14 Specification: Python ML Stage `ml/tts` (Orpheus-3B / Qwen3-TTS)

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M14`
**Branch:** `agy-wt/M14`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `ml/tts/pyproject.toml`
- `ml/tts/poetry.lock`
- `ml/tts/src/yt_tts/__init__.py`
- `ml/tts/src/yt_tts/config.py`
- `ml/tts/src/yt_tts/synthesizer.py`
- `ml/tts/tests/test_synthesizer.py`
- `ml/tts/Dockerfile.arm64`

**Exit-Criteria Verification Command:**
```bash
(cd ml/tts && poetry check --lock && poetry run ruff check . && poetry run mypy src tests && poetry run pytest)
```

---

## 1. Engineering & Runtime Invariants

1. **Python & Poetry Environment:**
   - Package under `ml/tts/` targeting `python = ">=3.12,<3.15"`.
   - Use Poetry `2.5.1` and run `poetry env use 3.12` inside `ml/tts/`.
   - Heavy CUDA/model dependencies MUST live under an optional Poetry dependency group `[tool.poetry.group.gpu]` (`optional = true`) so `poetry install --with dev --without gpu` installs and runs cleanly on CPU-only machines and GitHub `ubuntu-latest` CI runners.
   - `ml/tts/poetry.lock` MUST be generated and pass `poetry check --lock`.
2. **Strict Absolute Imports:**
   - Every Python file in `ml/tts/src/yt_tts/` and `ml/tts/tests/` MUST use absolute imports exclusively (for example `from yt_tts.config import ContainerEnvConfig`). Relative imports (`from . import ...` or `from .config import ...`) are strictly prohibited.
3. **Design by Contract (DbC):**
   - Every module, public class, dataclass, protocol, function, and method MUST include a structured docstring with explicit `Pre-conditions:` and `Post-conditions:` sections.
4. **Zero Emojis & Secret Hygiene:**
   - Zero emojis anywhere in code, docstrings, comments, tests, or Dockerfiles.
   - `s3_access_key` and `s3_secret_key` MUST use `pydantic.SecretStr` and MUST NEVER appear in exception messages, `repr()`, `str()`, stdout JSON progress events, stderr error logs, or uploaded JSON payloads.
5. **Strict Static Analysis:**
   - Must pass `poetry run ruff check .` and `poetry run mypy src tests` (with `strict = true`) with zero warnings or errors.
6. **Lazy GPU Imports:**
   - `torch`, `transformers`, `accelerate`, `safetensors`, `einops`, `snac`, `orpheus_tts`, and `qwen_tts` MUST NEVER be imported at module top-level in `yt_tts/config.py`, `yt_tts/synthesizer.py`, or `tests/test_synthesizer.py`. Import them lazily inside GPU backend methods only, so CPU unit tests run without CUDA packages installed.

---

## 2. `ml/tts/pyproject.toml` & `ml/tts/src/yt_tts/__init__.py`

### 2.1 `ml/tts/pyproject.toml`
Exact configuration:
```toml
[tool.poetry]
name = "yt-tts"
version = "0.1.0"
description = "Headless YouTube Shorts Factory narration TTS ML stage (Orpheus-3B / Qwen3-TTS)"
authors = ["tron-agent-mainframe[bot] <5533130+tron-agent-mainframe[bot]@users.noreply.github.com>"]
packages = [{ include = "yt_tts", from = "src" }]

[tool.poetry.scripts]
yt-tts = "yt_tts.synthesizer:main"

[tool.poetry.dependencies]
python = ">=3.12,<3.15"
pydantic = "^2.10"
boto3 = "^1.36"
numpy = "^2.1"

[tool.poetry.group.dev.dependencies]
pytest = "^8.3"
ruff = "^0.9"
mypy = "^1.14"
boto3-stubs = { version = "^1.36", extras = ["s3"] }

[tool.poetry.group.gpu]
optional = true

[tool.poetry.group.gpu.dependencies]
torch = ">=2.6.0,<3.0.0"
transformers = ">=4.48.0,<5.0.0"
accelerate = ">=1.2.0,<2.0.0"
safetensors = ">=0.5.0,<1.0.0"
einops = ">=0.8.0,<1.0.0"

[tool.ruff]
target-version = "py312"
line-length = 100
src = ["src", "tests"]

[tool.ruff.lint]
select = ["E", "F", "I", "W", "UP", "B", "SIM"]

[tool.mypy]
python_version = "3.12"
strict = true
mypy_path = "src"
explicit_package_bases = true
warn_return_any = true
warn_unused_configs = true

[[tool.mypy.overrides]]
module = [
  "torch",
  "torch.*",
  "transformers",
  "transformers.*",
  "snac",
  "snac.*",
  "qwen_tts",
  "qwen_tts.*",
  "orpheus_tts",
  "orpheus_tts.*",
]
ignore_missing_imports = true

[tool.pytest.ini_options]
testpaths = ["tests"]
addopts = "-ra"

[build-system]
requires = ["poetry-core>=2.0.0,<3.0.0"]
build-backend = "poetry.core.masonry.api"
```

### 2.2 `ml/tts/src/yt_tts/__init__.py`
- Module docstring with `Pre-conditions:` / `Post-conditions:`.
- Exports `__all__` with package version `"0.1.0"` (`__version__ = "0.1.0"`). Do NOT perform relative imports or heavy imports here.

---

## 3. `ml/tts/src/yt_tts/config.py` Specification

### 3.1 Constants & Enums
- Exit codes (aligned with `IMPLEMENTATION_PLAN_V2.md` Section 1.3):
  - `EXIT_OK: int = 0`
  - `EXIT_DATA_ERROR: int = 65`
  - `EXIT_UNAVAILABLE: int = 69`
  - `EXIT_OOM: int = 75`
- Audio & synthesis constants:
  - `DEFAULT_SAMPLE_RATE_HZ: int = 24_000`
  - `MAX_SENTENCE_CHARS: int = 250`
  - `DEFAULT_INTER_CHUNK_SILENCE_MS: int = 80`
  - `DEFAULT_PROGRESS_INTERVAL_SEC: float = 15.0`
  - `DEFAULT_MODEL_ORPHEUS: str = "canopylabs/orpheus-3b-0.1-ft"`
  - `DEFAULT_MODEL_QWEN3_TTS: str = "Qwen/Qwen3-TTS-12Hz-1.7B-Base"`
- `class TTSBackendKind(StrEnum)`:
  - `ORPHEUS = "orpheus"`
  - `QWEN3_TTS = "qwen3_tts"`
- `class ConfigValidationError(ValueError)`:
  - Secret-free validation error raised when container environment or spec configuration is invalid.

### 3.2 S3 Key & Credential Helpers
- `validate_s3_key(value: str, field_name: str = "s3_key") -> str`:
  - Strips surrounding whitespace.
  - Rejects empty string, leading `/`, trailing `/`, `".."` path segments, backslashes, or ASCII control characters (`ord(ch) < 32 or ord(ch) == 127`) with `ConfigValidationError`.
- Forbidden credential keys constant:
  - `FORBIDDEN_SPEC_KEYS: frozenset[str] = frozenset({"s3_access_key", "s3_secret_key", "access_key", "secret_key"})`
- Recursive check helper `_assert_no_forbidden_keys(obj: object, path: str = "spec") -> None`:
  - Walks dicts and lists recursively; if any dict key (case-insensitive) is in `FORBIDDEN_SPEC_KEYS`, raises `ConfigValidationError` naming the field path (never the value).

### 3.3 Models (`pydantic.BaseModel`)
1. `ContainerEnvConfig(BaseModel)`:
   - Fields:
     - `stage_spec_s3_key: str` (validated with `validate_s3_key`)
     - `stage_result_s3_key: str` (validated with `validate_s3_key`)
     - `s3_endpoint: str` (stripped; must start with `http://` or `https://` and have a non-empty `netloc` via `urllib.parse.urlparse`; trailing `/` stripped)
     - `s3_bucket: str` (stripped; non-empty)
     - `s3_access_key: SecretStr` (non-empty after stripping `.get_secret_value()`)
     - `s3_secret_key: SecretStr` (non-empty after stripping `.get_secret_value()`)
     - `s3_region: str = "us-east-1"` (stripped; non-empty)
     - `hf_home: str = "/models"` (stripped; non-empty)
     - `hf_hub_offline: bool = True`
   - `@classmethod def from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig`:
     - Uses `os.environ` if `env is None`.
     - Reads `STAGE_SPEC_S3_KEY`, `STAGE_RESULT_S3_KEY`, `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, optional `S3_REGION` (default `"us-east-1"`), `HF_HOME` (default `"/models"`), `HF_HUB_OFFLINE` (default `"1"`, truthy values `"1"`, `"true"`, `"yes"`, `"on"`; falsy `"0"`, `"false"`, `"no"`, `"off"`, invalid raises `ConfigValidationError`).
     - Catches `pydantic.ValidationError` and raises `ConfigValidationError` summarizing missing/invalid field names WITHOUT ever echoing secret values.

2. `TTSStageInputs(BaseModel)`:
   - `script_s3_key: str` (validated via `validate_s3_key`).

3. `TTSStageOutputs(BaseModel)`:
   - `narration_wav_s3_key: str` (validated via `validate_s3_key`).
   - `sentence_timings_s3_key: str` (validated via `validate_s3_key`).

4. `TTSStageSpec(BaseModel)`:
   - `run_id: str` (non-empty stripped)
   - `stage: Literal["tts"] = "tts"`
   - `attempt: int = Field(default=1, ge=1)`
   - `inputs: TTSStageInputs`
   - `outputs: TTSStageOutputs`
   - `model_tier: TTSBackendKind = TTSBackendKind.ORPHEUS`
     - `mode="before"` validator normalizing string aliases (case-insensitive, stripped):
       - `"orpheus"`, `"orpheus-3b"`, `"orpheus_3b"`, `"canopylabs/orpheus-3b-0.1-ft"` -> `TTSBackendKind.ORPHEUS`
       - `"qwen3_tts"`, `"qwen3-tts"`, `"qwen3-tts-12hz-1.7b"`, `"qwen3-tts-1.7b"`, `"qwen3_tts_1.7b"` -> `TTSBackendKind.QWEN3_TTS`
   - `model_id: str | None = None` (stripped if non-None; empty string normalized to `None`)
   - `voice_preset: str = "orpheus:leo"` (non-empty stripped)
   - `sample_rate_hz: int = Field(default=DEFAULT_SAMPLE_RATE_HZ, ge=8000, le=48000)`
   - `max_chunk_chars: int = Field(default=MAX_SENTENCE_CHARS, ge=1, le=MAX_SENTENCE_CHARS)`
   - `inter_chunk_silence_ms: int = Field(default=DEFAULT_INTER_CHUNK_SILENCE_MS, ge=0, le=2000)`
   - `seed: int = Field(default=42, ge=0)`
   - `brand_tokens: dict[str, Any] = Field(default_factory=dict)`
   - `@model_validator(mode="before")`: runs `_assert_no_forbidden_keys` on the raw input dictionary before field parsing so credentials embedded anywhere in `StageSpec` or `brand_tokens` are rejected immediately.
   - `@property def resolved_model_id(self) -> str`: returns `self.model_id` if non-empty, else `DEFAULT_MODEL_ORPHEUS` when `model_tier == TTSBackendKind.ORPHEUS`, else `DEFAULT_MODEL_QWEN3_TTS`.
   - `@property def resolved_voice_name(self) -> str`: strips an optional `"orpheus:"`, `"qwen3_tts:"`, or `"qwen3-tts:"` prefix (case-insensitive) from `self.voice_preset`; if the remaining suffix is empty, returns `self.voice_preset`.

5. `ScriptScene(BaseModel)`:
   - `model_config = ConfigDict(extra="ignore")`
   - `scene_number: int = Field(ge=1)`
   - `narration: str` (non-empty after stripping)
   - `duration_sec: int = Field(default=0, ge=0)`

6. `ShortScriptPayload(BaseModel)`:
   - `model_config = ConfigDict(extra="ignore")`
   - `title: str = ""`
   - `hook: str = ""`
   - `scenes: list[ScriptScene]` (must have `len(scenes) >= 1`; validate unique `scene_number` values).

7. `SentenceTiming(BaseModel)`:
   - `index: int = Field(ge=0)`
   - `scene_number: int = Field(ge=1)`
   - `sentence_index_in_scene: int = Field(ge=0)`
   - `text: str`
   - `start_sec: float = Field(ge=0.0)`
   - `end_sec: float = Field(ge=0.0)`
   - `duration_sec: float = Field(ge=0.0)`
   - `start_sample: int = Field(ge=0)`
   - `end_sample: int = Field(ge=0)`
   - `char_count: int = Field(ge=1)`

8. `SentenceTimingsManifest(BaseModel)`:
   - `run_id: str`
   - `model_used: str`
   - `voice_preset: str`
   - `sample_rate_hz: int`
   - `total_samples: int`
   - `total_duration_sec: float`
   - `sentences: list[SentenceTiming]`

9. `OutputArtifactMeta(BaseModel)`:
   - `key: str`
   - `sha256: str`
   - `size_bytes: int = Field(ge=0)`

10. `StageResultPayload(BaseModel)`:
    - `exit_code: int`
    - `duration_seconds: float = Field(ge=0.0)`
    - `peak_memory_gib: float = Field(ge=0.0)`
    - `model_used: str`
    - `outputs: dict[str, OutputArtifactMeta]`

11. `ProgressEvent(BaseModel)`:
    - `type: Literal["progress"] = "progress"`
    - `stage: Literal["tts"] = "tts"`
    - `scene: int = Field(ge=0)`
    - `step: int = Field(ge=0)`
    - `total_steps: int = Field(ge=1)`
    - `mem_gib: float = Field(ge=0.0)`
    - `elapsed_sec: float = Field(ge=0.0)`

---

## 4. `ml/tts/src/yt_tts/synthesizer.py` Specification

### 4.1 Exceptions & OOM Classification
- `TTSStageError(Exception)`: stores `exit_code: int` and `message: str`.
- `TTSDataError(TTSStageError)`: `exit_code = EXIT_DATA_ERROR` (`65`).
- `TTSTransientError(TTSStageError)`: `exit_code = EXIT_UNAVAILABLE` (`69`).
- `TTSOutOfMemoryError(TTSStageError)`: `exit_code = EXIT_OOM` (`75`).
- `is_oom_error(exc: BaseException) -> bool`:
  - Walks the exception (`exc`, `exc.__cause__`, `exc.__context__`) safely without cycles.
  - Returns `True` if any exception in the chain is `TTSOutOfMemoryError`, `MemoryError`, has `type(e).__name__ == "OutOfMemoryError"` (catches `torch.cuda.OutOfMemoryError` without top-level `torch` import), or is a `RuntimeError` whose lowercased message contains `"out of memory"` or `"cudnn_status_alloc_failed"`.

### 4.2 Protocols & S3 Store
- `ObjectStore(Protocol)`:
  - `def get_bytes(self, key: str) -> bytes: ...`
  - `def put_bytes(self, key: str, data: bytes, content_type: str, metadata: Mapping[str, str] | None = None) -> OutputArtifactMeta: ...`
- `TTSBackend(Protocol)`:
  - `@property def model_id(self) -> str: ...`
  - `@property def sample_rate_hz(self) -> int: ...`
  - `def synthesize_chunk(self, text: str, voice_preset: str, seed: int) -> npt.NDArray[np.float32]: ...`
  - `def peak_memory_gib(self) -> float: ...`
  - `def current_memory_gib(self) -> float: ...`
- `Boto3ObjectStore`:
  - Constructed from `ContainerEnvConfig` (with optional injectable `s3_client: Any = None` for unit testing).
  - Configures `botocore.config.Config` with `signature_version="s3v4"`, `s3={"addressing_style": "path"}`, `connect_timeout=10`, `read_timeout=60`, `retries={"max_attempts": 3, "mode": "standard"}`, plus SeaweedFS-safe `request_checksum_calculation="when_required"` and `response_checksum_validation="when_required"` (passing them only when supported by the installed `botocore.config.Config` signature or catching `TypeError`).
  - `get_bytes(key)`: validates key, calls `get_object(Bucket=..., Key=...)`, reads bytes. Maps `ClientError` with error code in `{"NoSuchKey", "404", "NotFound", "NoSuchBucket"}` to `TTSDataError`; maps other `ClientError` / `BotoCoreError` / `OSError` to `TTSTransientError` without echoing secrets.
  - `put_bytes(key, data, content_type, metadata=None)`: validates key, computes local `sha256_hex = hashlib.sha256(data).hexdigest()`, merges `{"sha256": sha256_hex}` into S3 user metadata (preserving caller keys lowercased), calls `put_object`, and returns `OutputArtifactMeta(key=key, sha256=sha256_hex, size_bytes=len(data))`. Maps S3 failures to `TTSTransientError`.

### 4.3 Deterministic Sentence Chunking (`<= 250` Chars)
- `@dataclass(frozen=True) class TextChunk`:
  - `index: int`
  - `scene_number: int`
  - `sentence_index_in_scene: int`
  - `text: str`
- `chunk_sentence_text(text: str, max_chars: int = MAX_SENTENCE_CHARS) -> list[str]`:
  - Pre-conditions: `max_chars >= 1`.
  - Collapses runs of whitespace (`" ".join(text.split())`). If empty, returns `[]`.
  - Splits into primary sentences on sentence-ending punctuation (`.`, `!`, `?`, optionally followed by `"` / `'` / `)` / `]`) followed by whitespace.
  - For each sentence:
    - If `len(sentence) <= max_chars`, emits it as-is.
    - If `len(sentence) > max_chars`, recursively splits on clause delimiters (`;`, `:`, `,`, `—`, ` - `) keeping delimiter attached to the left clause, greedily packing adjacent clauses together when their joined length `<= max_chars`.
    - Any clause still `> max_chars` is greedily word-wrapped (`" ".join(...) <= max_chars`).
    - Any single unbroken token `> max_chars` is sliced into `max_chars`-length segments so `len(chunk) <= max_chars` is an unconditional post-condition.
  - Post-conditions: every chunk is non-empty, stripped, `1 <= len(chunk) <= max_chars`, and no non-whitespace characters are lost.
- `build_narration_chunks(script: ShortScriptPayload, max_chars: int = MAX_SENTENCE_CHARS) -> list[TextChunk]`:
  - Iterates `sorted(script.scenes, key=lambda s: s.scene_number)`.
  - Calls `chunk_sentence_text(scene.narration, max_chars=max_chars)` for each scene.
  - Assigns global 0-based `index` (`0, 1, ...`) and per-scene 0-based `sentence_index_in_scene`.
  - Raises `TTSDataError` if the resulting chunk list is empty.

### 4.4 Audio Normalization, WAV Encoding & Progress Streaming
- `normalize_chunk_audio(samples: npt.NDArray[np.float32]) -> npt.NDArray[np.float32]`:
  - Converts input with `np.asarray(samples, dtype=np.float32)`.
  - Squeezes singleton dimensions if `ndim == 2` and one dimension is `1` (`(1, N)` or `(N, 1)`). If still not 1-D or `size == 0`, raises `TTSDataError`.
  - If `not np.all(np.isfinite(arr))`, raises `TTSDataError`.
  - Clips values to `[-1.0, 1.0]` (`np.clip(arr, -1.0, 1.0)`).
- `encode_pcm16_wav(samples: npt.NDArray[np.float32], sample_rate_hz: int) -> bytes`:
  - Validates `sample_rate_hz > 0` and 1-D finite `samples` (allows empty or non-empty normalized 1-D array; for synthesis, `samples.size >= 1`).
  - Converts float32 `[-1.0, 1.0]` to `int16` (`np.clip(samples, -1.0, 1.0) * 32767.0`, `.astype("<i2")`).
  - Writes RIFF WAV bytes in memory (`io.BytesIO` + `wave.open(..., "wb")`) with `nchannels=1`, `sampwidth=2`, `framerate=sample_rate_hz`.
- `emit_progress(event: ProgressEvent, stream: TextIO) -> None`:
  - Writes `event.model_dump_json() + "\n"` and calls `stream.flush()`.

### 4.5 GPU Backends (`OrpheusTTSBackend`, `Qwen3TTSBackend`, `create_backend`)
- Both backends share helper methods for lazy `torch` / `transformers` loading, `local_files_only=env_cfg.hf_hub_offline`, `cache_dir=env_cfg.hf_home`, `torch.bfloat16`, deterministic `torch.manual_seed(seed)`, and CUDA memory stats (`torch.cuda.max_memory_allocated()` / `torch.cuda.memory_allocated()` divided by `1024**3`, returning `0.0` if CUDA is unavailable).
- `OrpheusTTSBackend`:
  - Loads model/tokenizer (or optional `orpheus_tts` / `snac` pipeline if available, falling back cleanly to `transformers` causal LM generation + SNAC/audio decoding when `orpheus_tts` is installed in the image).
  - Formats prompt with voice prefix (`f"{voice_name}: {text}"`) and ensures any OOM raises `TTSOutOfMemoryError` (clearing `torch.cuda.empty_cache()` when available).
- `Qwen3TTSBackend`:
  - Loads `Qwen/Qwen3-TTS-12Hz-1.7B-Base` (via `qwen_tts` if installed or `transformers` `AutoModelForCausalLM` / `AutoProcessor`) in `bfloat16` with `local_files_only=env_cfg.hf_hub_offline`.
  - Wraps OOM exceptions into `TTSOutOfMemoryError`.
- `create_backend(spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> TTSBackend`:
  - Instantiates `OrpheusTTSBackend` for `TTSBackendKind.ORPHEUS` or `Qwen3TTSBackend` for `TTSBackendKind.QWEN3_TTS`, converting any OOM into `TTSOutOfMemoryError`.

### 4.6 Orchestrator (`TTSSynthesizer`, `run_cli`, `main`)
- `TTSSynthesizer`:
  - `__init__(self, store: ObjectStore, backend_factory: Callable[[TTSStageSpec, ContainerEnvConfig], TTSBackend] | None = None, stdout: TextIO | None = None, clock: Callable[[], float] | None = None)`
  - `execute(self, env_cfg: ContainerEnvConfig) -> StageResultPayload`:
    1. Fetch `env_cfg.stage_spec_s3_key` -> parse JSON & validate `TTSStageSpec` (JSONDecodeError / pydantic ValidationError / ConfigValidationError -> `TTSDataError`).
    2. Fetch `spec.inputs.script_s3_key` -> parse JSON & validate `ShortScriptPayload` (bad JSON/schema -> `TTSDataError`).
    3. Build chunks via `build_narration_chunks(script, max_chars=spec.max_chunk_chars)`.
    4. Construct backend via `backend_factory(spec, env_cfg)` (catching OOM -> `TTSOutOfMemoryError`).
    5. Determine `sample_rate_hz = backend.sample_rate_hz or spec.sample_rate_hz` and `silence_samples = int(round(spec.inter_chunk_silence_ms * sample_rate_hz / 1000.0))`.
    6. For each chunk (`step = idx + 1`, `total_steps = len(chunks)`):
       - Synthesize audio (`backend.synthesize_chunk(chunk.text, spec.resolved_voice_name, spec.seed + chunk.index)`), catching `is_oom_error(exc)` -> `raise TTSOutOfMemoryError(...) from exc`.
       - Normalize audio with `normalize_chunk_audio`.
       - Record `start_sample = cursor`, `end_sample = cursor + len(chunk_audio)`.
       - Append `SentenceTiming` with `start_sec = round(start_sample / sample_rate_hz, 6)`, `end_sec = round(end_sample / sample_rate_hz, 6)`, `duration_sec = round((end_sample - start_sample) / sample_rate_hz, 6)`.
       - Advance `cursor = end_sample`; if `idx < len(chunks) - 1` and `silence_samples > 0`, append `np.zeros(silence_samples, dtype=np.float32)` and advance `cursor += silence_samples`.
       - Emit `ProgressEvent(scene=chunk.scene_number, step=step, total_steps=total_steps, mem_gib=round(backend.current_memory_gib(), 3), elapsed_sec=round(max(0.0, clock() - started_at), 3))` to `stdout`.
    7. Concatenate audio buffers (`np.concatenate`), encode WAV via `encode_pcm16_wav(..., sample_rate_hz)`.
    8. Build `SentenceTimingsManifest` and serialize to UTF-8 JSON (`indent=2` or compact deterministic JSON).
    9. Upload `narration.wav` (`audio/wav`) -> `spec.outputs.narration_wav_s3_key`.
    10. Upload `sentence_timings.json` (`application/json; charset=utf-8`) -> `spec.outputs.sentence_timings_s3_key`.
    11. Build `StageResultPayload(exit_code=EXIT_OK, duration_seconds=..., peak_memory_gib=..., model_used=backend.model_id, outputs={"narration_wav": wav_meta, "sentence_timings": timings_meta})`.
    12. Upload `stage_result.json` (`application/json; charset=utf-8`) LAST to `env_cfg.stage_result_s3_key`, and return `StageResultPayload`.
- `run_cli(env: Mapping[str, str] | None = None, store_factory: Callable[[ContainerEnvConfig], ObjectStore] | None = None, backend_factory: Callable[[TTSStageSpec, ContainerEnvConfig], TTSBackend] | None = None, stdout: TextIO | None = None, stderr: TextIO | None = None) -> int`:
  - Returns `EXIT_OK` (`0`) on success.
  - Catches `ConfigValidationError` and `TTSDataError` -> writes single-line secret-free error to `stderr`, returns `EXIT_DATA_ERROR` (`65`).
  - Catches `TTSOutOfMemoryError` or any exception where `is_oom_error(exc)` is `True` -> writes single-line error to `stderr`, returns `EXIT_OOM` (`75`).
  - Catches `TTSTransientError` -> writes single-line error to `stderr`, returns `EXIT_UNAVAILABLE` (`69`).
  - Catches any other unexpected `Exception` -> returns `EXIT_OOM` (`75`) if `is_oom_error(exc)` else `EXIT_UNAVAILABLE` (`69`).
- `main() -> None`:
  - Calls `raise SystemExit(run_cli())`.
- `if __name__ == "__main__": main()` at module bottom so `python3 -m yt_tts.synthesizer` works directly.

---

## 5. `ml/tts/tests/test_synthesizer.py` Specification

CPU-only unit tests using `FakeObjectStore` (recording upload order and returning stored bytes/SHA-256) and `FakeTTSBackend` (deterministic sine/constant `float32` waveforms, optional OOM injection):
1. `test_container_env_config_valid_and_missing_fields`: verifies valid env parsing, `HF_HUB_OFFLINE` parsing, invalid S3 endpoint/key rejection, and that `S3_ACCESS_KEY`/`S3_SECRET_KEY` values never appear in exception strings or `repr(cfg)`.
2. `test_stage_spec_validation_and_aliases`: verifies defaults, `orpheus-3b` / `qwen3-tts` alias normalization, `max_chunk_chars > 250` rejection, `voice_preset` stripping (`orpheus:leo` -> `leo`), and rejection of embedded credential keys (`s3_access_key` inside spec or `brand_tokens`).
3. `test_chunk_sentence_text_splits_sentences_clauses_and_long_tokens`: verifies `<= 250` char invariant across multi-sentence paragraphs, `> 250` char clause-heavy sentences, unbroken `300`-char tokens, and multi-scene ordering with zero dropped words.
4. `test_synthesizer_execute_orpheus_and_qwen3_tts`: end-to-end mocked execution for both `orpheus` and `qwen3_tts`, verifying:
   - Valid RIFF WAV header (`wave.open` reports `1` channel, `2` sampwidth, `24000` Hz, exact total frames matching `manifest.total_samples`).
   - Exact sample-accurate `SentenceTiming` offsets accounting for `inter_chunk_silence_ms` gaps between chunks (and no trailing silence after the last chunk).
   - `stage_result.json` uploaded strictly AFTER `narration.wav` and `sentence_timings.json`, with matching `sha256` and `size_bytes` and `exit_code == 0`.
   - Every stdout line parses as valid `ProgressEvent` JSON with monotonic `step` up to `total_steps`.
5. `test_run_cli_exit_codes_and_secret_safety`:
   - Simulated `OutOfMemoryError` (both custom class named `OutOfMemoryError` and `RuntimeError("CUDA out of memory")`) returns exit code `75` and never uploads `stage_result.json`.
   - Invalid `TTSStageSpec`, missing `script_s3_key`, or invalid env returns exit code `65`.
   - Transient S3 `TTSTransientError` returns exit code `69` without leaking `S3_ACCESS_KEY` or `S3_SECRET_KEY` into `stdout` or `stderr`.

---

## 6. `ml/tts/Dockerfile.arm64` Specification

Build context in `.github/workflows/ci.yml` is the repository root (`.`) with `file: ml/tts/Dockerfile.arm64`.
- `FROM ghcr.io/paulojauregui/youtube-factory-ml-base:cuda13.0-arm64`
- `USER root`
- `WORKDIR /app/ml/tts`
- `COPY ml/tts/pyproject.toml ml/tts/poetry.lock /app/ml/tts/`
- `COPY ml/tts/src /app/ml/tts/src`
- Install runtime packages WITHOUT overwriting the base image's `cu130` `aarch64` `torch` wheel:
  ```dockerfile
  RUN pip install --no-cache-dir \
        "pydantic>=2.10,<3.0" \
        "boto3>=1.36,<2.0" \
        "numpy>=2.1,<3.0" \
        "transformers>=4.48.0,<5.0.0" \
        "accelerate>=1.2.0,<2.0.0" \
        "safetensors>=0.5.0,<1.0.0" \
        "einops>=0.8.0,<1.0.0" && \
      pip install --no-cache-dir --no-deps /app/ml/tts && \
      chown -R 10001:10001 /app/ml/tts
  ```
- `USER 10001:10001`
- `ENV HF_HOME=/models HF_HUB_OFFLINE=1 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1`
- `ENTRYPOINT ["python3", "-m", "yt_tts.synthesizer"]`
