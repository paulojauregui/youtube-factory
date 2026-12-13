# Milestone M15 Specification: Python ML Stage `ml/aligner` (2-Pass WhisperX + Safe-Zone ASS)

**Target Worktree:** `/tmp/agy-worktrees/youtube-factory-M15`
**Branch:** current checked-out worktree branch (`agy-wt/M15`)
**Primary Owner:** `@spark-coder`
**Target Files:**
- `ml/aligner/pyproject.toml`
- `ml/aligner/poetry.lock`
- `ml/aligner/src/yt_aligner/__init__.py`
- `ml/aligner/src/yt_aligner/ass_writer.py`
- `ml/aligner/src/yt_aligner/aligner.py`
- `ml/aligner/tests/test_aligner.py`
- `ml/aligner/Dockerfile.arm64`

**Exit-Criteria Verification Command:**
```bash
(cd ml/aligner && poetry check --lock && poetry run ruff check . && poetry run mypy src tests && poetry run pytest)
```

---

## 1. General Engineering Invariants

1. **Strict Layout & Python Version:**
   - Package layout: `ml/aligner/src/yt_aligner/` and `ml/aligner/tests/`.
   - Python requirement in `pyproject.toml`: `python = ">=3.12,<3.15"`.
   - On `agent-workshop`, configure the Poetry virtualenv with `poetry env use 3.12` (Poetry-managed CPython `3.12.15` is pre-installed).
   - Generate `ml/aligner/poetry.lock` and verify CPU-only dev installation succeeds cleanly via `poetry install --with dev --without gpu`.
2. **Absolute Imports Exclusively:**
   - Every Python module in `src/yt_aligner/` and `tests/` MUST use absolute imports (`from yt_aligner.ass_writer import ...`, `from yt_aligner.aligner import ...`). Zero relative imports (`from . import ...` or `from .. import ...`), enforced by Ruff `ban-relative-imports = "all"`.
3. **Design by Contract (DbC):**
   - Every public class, dataclass, Pydantic model, protocol, function, and method MUST have a structured docstring containing explicit `Pre-conditions:` and `Post-conditions:` sections.
4. **Zero Emojis:**
   - Zero emojis anywhere in source code, docstrings, comments, error messages, or tests.
5. **Zero PyAV and Zero Pyannote:**
   - `ml/aligner/src/yt_aligner/` MUST NEVER import `av` (PyAV) or `pyannote` anywhere. Audio decoding MUST use `ffmpeg` CLI subprocess + `soundfile`. Forced alignment MUST use `whisperx.load_align_model` + `whisperx.align` only (no diarization / `pyannote`).
6. **Secret Hygiene:**
   - Never print, log, or include `S3_ACCESS_KEY`, `S3_SECRET_KEY`, or any credential value in error messages or JSON outputs.

---

## 2. Poetry Project & Container Contract

### 2.1 `ml/aligner/pyproject.toml`

Define a Poetry 2.x compatible `pyproject.toml`:
- `[tool.poetry]`:
  - `name = "yt-aligner"`
  - `version = "0.1.0"`
  - `description = "2-Pass WhisperX WER QA, wav2vec2 forced aligner, and 1080x1920 safe-zone ASS subtitle writer."`
  - `authors = ["tron-agent-mainframe[bot] <5533130+tron-agent-mainframe[bot]@users.noreply.github.com>"]`
  - `packages = [{ include = "yt_aligner", from = "src" }]`
- `[tool.poetry.dependencies]`:
  - `python = ">=3.12,<3.15"`
  - `numpy = "^2.1.0"`
  - `soundfile = "^0.13.0"`
  - `boto3 = "^1.35.0"`
  - `pydantic = "^2.10.0"`
- `[tool.poetry.group.gpu]` with `optional = true` and `[tool.poetry.group.gpu.dependencies]`:
  - `faster-whisper = "^1.2.0"`
  - `torch = { version = ">=2.8.0,<2.9.0", python = ">=3.12,<3.14" }`
  - `torchaudio = { version = ">=2.8.0,<2.9.0", python = ">=3.12,<3.14" }`
  - `whisperx = { version = "^3.8.0", python = ">=3.12,<3.14" }`
  *(Note: PyPI `whisperx` 3.8.x declares `requires_python <3.14,>=3.10` and `torch~=2.8.0` / `torchaudio~=2.8.0`, so the per-dependency `python = ">=3.12,<3.14"` constraint is required for `poetry lock` to succeed when project `python` is `>=3.12,<3.15`.)*
- `[tool.poetry.group.dev.dependencies]`:
  - `pytest = "^8.3.0"`
  - `ruff = "^0.11.0"`
  - `mypy = "^1.15.0"`
- `[tool.poetry.scripts]`:
  - `yt-aligner = "yt_aligner.aligner:main"`
- `[build-system]`:
  - `requires = ["poetry-core>=1.9.0"]`
  - `build-backend = "poetry.core.masonry.api"`
- Tooling sections:
  - `[tool.ruff]`: `line-length = 100`, `target-version = "py312"`, `src = ["src", "tests"]`
  - `[tool.ruff.lint]`: `select = ["E", "F", "I", "UP", "B", "TID"]`
  - `[tool.ruff.lint.flake8-tidy-imports]`: `ban-relative-imports = "all"`
  - `[tool.mypy]`: `python_version = "3.12"`, `strict = true`, `mypy_path = "src"`, `explicit_package_bases = true`, `namespace_packages = true`
  - `[[tool.mypy.overrides]]`:
    `module = ["boto3", "boto3.*", "botocore", "botocore.*", "soundfile", "whisperx", "whisperx.*", "faster_whisper", "faster_whisper.*", "torch", "torch.*", "torchaudio", "torchaudio.*"]`
    `ignore_missing_imports = true`
  - `[tool.pytest.ini_options]`: `testpaths = ["tests"]`, `pythonpath = ["src"]`

### 2.2 `ml/aligner/src/yt_aligner/__init__.py`

Export the primary public symbols via absolute imports from `yt_aligner.aligner` and `yt_aligner.ass_writer`, or keep lightweight package metadata (`__all__`, `__version__ = "0.1.0"`) so importing `yt_aligner` in tests/CLI does not eagerly import heavy dependencies. Include module docstring and DbC notes.

### 2.3 `ml/aligner/Dockerfile.arm64`

Build context in `.github/workflows/ci.yml` is the repository root (`.`), with `-f ml/aligner/Dockerfile.arm64`:
- `FROM ghcr.io/paulojauregui/youtube-factory-ml-base:cuda13.0-arm64`
- Install system audio dependencies (`ffmpeg`, `libsndfile1`) with `--no-install-recommends` and clean `/var/lib/apt/lists/*`.
- `WORKDIR /app`
- `COPY ml/aligner/pyproject.toml ml/aligner/poetry.lock ./`
- `COPY ml/aligner/src ./src`
- Install main Python dependencies cleanly via Poetry (`--only main`, no virtualenv creation inside container or `--no-root` + `pip install --no-deps .` after) plus install `faster-whisper` and `whisperx` (`--no-deps` for `whisperx` along with alignment runtime deps such as `transformers`, `huggingface-hub`, `ctranslate2`, `nltk`, `pandas`, `omegaconf`, `tqdm`, `tokenizers`, `onnxruntime`, preserving base image `cu130` `torch`/`torchaudio` and avoiding `pyannote-audio` / `av` runtime usage).
- `ENV HF_HOME=/models HF_HUB_OFFLINE=1 PYTHONUNBUFFERED=1`
- `USER 10001:10001`
- `ENTRYPOINT ["python3", "-m", "yt_aligner.aligner"]`

---

## 3. Safe-Zone ASS & Word Timings (`ml/aligner/src/yt_aligner/ass_writer.py`)

### 3.1 Constants (Must match `docs/DESIGN_SYSTEM.md` 7.2 & `internal/composite/safezone_ass.go`)

```python
PLAY_RES_X: int = 1080
PLAY_RES_Y: int = 1920
WRAP_STYLE: int = 2
ASS_ALIGNMENT: int = 2
MARGIN_L: int = 180
MARGIN_R: int = 180
MARGIN_V: int = 480
DEFAULT_FONT_SIZE: int = 64
OUTLINE_COLOUR: str = "&H0008080A"
BACK_COLOUR: str = "&H99000000"
OUTLINE_WIDTH: int = 4
SHADOW_DEPTH: int = 2
MAX_LINES_PER_EVENT: int = 2
MAX_CHARS_PER_LINE: int = 16
MAX_WORDS_PER_CHUNK: int = 4
```

### 3.2 Data Models

1. `WordTiming(BaseModel)`:
   - `index: int` (0-based monotonic word index across narration)
   - `scene_number: int` (1-based scene number)
   - `word: str` (exact lexical token from `script.json`)
   - `start: float` (seconds, `>= 0.0`)
   - `end: float` (seconds, `> start`)
   - `score: float = 1.0` (CTC alignment confidence in `[0.0, 1.0]`)
   - `interpolated: bool = False` (`True` if boundary was deterministically interpolated rather than directly emitted by `wav2vec2`)
2. `WordTimingsDocument(BaseModel)`:
   - `schema_version: int = 1`
   - `language: str`
   - `audio_duration_sec: float`
   - `model: str`
   - `words: list[WordTiming]`
3. `BrandSubtitleStyle(BaseModel)`:
   - `font_family: str` (non-empty)
   - `primary_color: str` (`#RRGGBB`)
   - `active_word_color: str` (`#RRGGBB`)
   - `font_size: int = DEFAULT_FONT_SIZE` (`> 0`)
4. `SubtitleChunk(BaseModel)`:
   - `words: list[WordTiming]`
   - `lines: list[list[int]]` (1 or 2 lists of indices into `words`)

### 3.3 Required Public Functions

1. `hex_to_ass_bgr(hex_color: str) -> str`:
   - **Pre-conditions:** `hex_color` matches `^#[0-9A-Fa-f]{6}$`.
   - **Post-conditions:** Returns `f"&H00{BB}{GG}{RR}"` uppercase (ASS `&HAABBGGRR` byte order with `AA=00`). Raises `ValueError` on invalid hex color.
2. `format_ass_timestamp(seconds: float) -> str`:
   - **Pre-conditions:** `seconds` is a finite number `>= 0.0`.
   - **Post-conditions:** Returns `H:MM:SS.cc` rounded to centiseconds (handling `cc == 100` rollover cleanly so centiseconds are always `00..99` and minutes/seconds are `00..59`).
3. `sanitize_ass_text(text: str) -> str`:
   - **Pre-conditions:** `text` is a string.
   - **Post-conditions:** Strips/replaces `{`, `}`, `\N`, `\n`, `\r`, `\t`, and collapses extra internal spaces so arbitrary script tokens cannot break ASS override syntax or inject line breaks.
4. `chunk_words_for_subtitles(words: Sequence[WordTiming], max_words: int = MAX_WORDS_PER_CHUNK, max_lines: int = MAX_LINES_PER_EVENT, max_chars_per_line: int = MAX_CHARS_PER_LINE) -> list[SubtitleChunk]`:
   - **Pre-conditions:** `words` are ordered chronologically; `max_words >= 1`, `max_lines >= 1`, `max_chars_per_line >= 1`.
   - **Post-conditions:**
     - Never merges words across different `scene_number` values.
     - Each chunk contains `1..max_words` tokens and `1..max_lines` lines.
     - Every rendered line (joined by single spaces) has visible length `<= max_chars_per_line` (`<= 16`).
     - If any single sanitized token exceeds `max_chars_per_line` characters, split that token into sub-segments of length `<= max_chars_per_line` (preferring split after `-` when feasible, otherwise hard split) before packing so no line ever exceeds `max_chars_per_line` chars.
5. `render_ass_subtitles(words: Sequence[WordTiming], style: BrandSubtitleStyle) -> str`:
   - **Pre-conditions:** `words` is non-empty with valid strictly positive-duration timings (`start < end`); `style` has valid `#RRGGBB` colors and non-empty `font_family`.
   - **Post-conditions:**
     - Emits exact `[Script Info]`:
       ```ini
       [Script Info]
       ScriptType: v4.00+
       PlayResX: 1080
       PlayResY: 1920
       WrapStyle: 2
       ScaledBorderAndShadow: yes
       ```
     - Emits exact `[V4+ Styles]` header and `Style: Default,<font_family>,<font_size>,<primary_bgr>,<active_bgr>,&H0008080A,&H99000000,-1,0,0,0,100,100,0,0,1,4,2,2,180,180,480,1`.
     - Emits `[Events]` header `Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text` and one `Dialogue: 0,<start>,<end>,Default,,0,0,0,,<text>` event per active word in each chunk.
     - Inside each `Dialogue`, highlights only the active word with `{\c<active_bgr>&}<active_word>{\c<primary_bgr>&}` (note: if active word is last in line/chunk, still close or ensure subsequent words use `<primary_bgr>`) and joins 2 lines with `\N`.
     - All Dialogue intervals are strictly positive (`start < end`) and non-overlapping across consecutive events (clamping/adjusting centisecond boundaries if rounding collides).
     - Calls `validate_ass_safe_zone` on the generated string before returning.
6. `validate_ass_safe_zone(ass_content: str) -> None`:
   - **Pre-conditions:** `ass_content` is a raw ASS subtitle document string.
   - **Post-conditions:**
     - Parses `[Script Info]`, `[V4+ Styles]`, and `[Events]`.
     - Verifies `PlayResX == 1080`, `PlayResY == 1920`, at least one style, `Alignment == 2`, `MarginL >= 180`, `MarginR >= 180`, `MarginV >= 480`.
     - For every `Dialogue:` line, verifies no `\pos`/`\move` or non-2 `\an` overrides, splits rendered text (after stripping `{...}` blocks) on `\N` / `\n`, verifies line count `<= 2`, and verifies each line length `<= 16` chars.
     - Raises `ValueError` with a descriptive message on any violation.
7. `write_word_timings_json(doc: WordTimingsDocument, output_path: Path) -> bytes` and `write_ass_file(ass_content: str, output_path: Path) -> bytes`:
   - **Pre-conditions:** Parent directory exists or can be created; `ass_content` passes `validate_ass_safe_zone`.
   - **Post-conditions:** Writes UTF-8 bytes to `output_path` and returns the exact written bytes.

---

## 4. 2-Pass WhisperX Aligner (`ml/aligner/src/yt_aligner/aligner.py`)

### 4.1 Standardized Exit Codes & Exceptions

- `EXIT_OK = 0`
- `EXIT_DATAERR = 65` (invalid spec, corrupt/empty audio, invalid `script.json`, safe-zone violation)
- `EXIT_UNAVAILABLE = 69` (missing `ffmpeg`, S3 / model load / transient runtime failure)
- `EXIT_OOM = 75` (caught `torch.cuda.OutOfMemoryError` or CUDA OOM `RuntimeError`)
- Custom exceptions: `AlignerError(Exception)` carrying `exit_code: int`, with subclasses `AlignerDataError` (`65`), `AlignerUnavailableError` (`69`), `AlignerOOMError` (`75`).

### 4.2 Constants & Models

- `TARGET_SAMPLE_RATE = 16000`
- `DEFAULT_WER_THRESHOLD = 0.08`
- `PRIMARY_TRANSCRIBE_MODEL = "large-v3-turbo"`
- `CPU_FALLBACK_TRANSCRIBE_MODEL = "small.en"`
- `FORCED_ALIGN_MODEL = "WAV2VEC2_ASR_LARGE_LV60K_960H"`
- Pydantic models (all with DbC docstrings, `ConfigDict(extra="ignore")` on input payloads so upstream Go structs can carry extra fields):
  - `BrandTokens`: `font_family: str`, `primary_color: str`, `active_word_color: str`, `font_file: str = ""`
  - `AlignerInputs`: `audio_s3_key: str`, `script_s3_key: str`, `sentence_timings_s3_key: str | None = None`
  - `AlignerOutputs`: `word_timings_s3_key: str`, `wer_report_s3_key: str`, `subtitles_ass_s3_key: str`
  - `StageSpec`:
    - `run_id: str`
    - `stage: str = "aligner"`
    - `attempt: int = 1`
    - `model_tier: Literal["gpu", "cpu"] = "gpu"`
    - `language: str = "en"`
    - `wer_threshold: float = DEFAULT_WER_THRESHOLD`
    - `inputs: AlignerInputs`
    - `outputs: AlignerOutputs`
    - `brand_tokens: BrandTokens`
  - `ScriptScene`: `scene_number: int`, `narration: str`, `duration_sec: float = 0.0`
  - `ShortScript`: `scenes: list[ScriptScene]` with `full_narration() -> str` joining non-empty trimmed scene narrations with `" "`
  - `SentenceTimingHint`: `text: str`, `start: float`, `end: float`, `scene_number: int = 1`
  - `AlignmentSegment`: `scene_number: int`, `text: str`, `start: float`, `end: float`
  - `WERReport`:
    - `schema_version: int = 1`
    - `model: str`
    - `reference_word_count: int`
    - `hypothesis_word_count: int`
    - `substitutions: int`
    - `deletions: int`
    - `insertions: int`
    - `wer: float`
    - `threshold: float`
    - `flagged: bool`
    - `flag_reason: str | None = None`
    - `reference_text: str`
    - `hypothesis_text: str`
  - `ArtifactChecksum`: `key: str`, `sha256: str`, `size_bytes: int`
  - `StageResult`:
    - `exit_code: int`
    - `duration_seconds: float`
    - `peak_memory_gib: float`
    - `model_used: str`
    - `wer: float`
    - `wer_flagged: bool`
    - `outputs: dict[str, ArtifactChecksum]`

### 4.3 Audio Decoding (Zero PyAV)

- `decode_audio_to_16khz_mono(audio_path: Path, ffmpeg_bin: str = "ffmpeg") -> np.ndarray`:
  - **Pre-conditions:** `audio_path` exists and is a readable audio file; `ffmpeg_bin` is executable on `PATH` or absolute path.
  - **Post-conditions:**
    - Runs subprocess: `[ffmpeg_bin, "-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-i", str(audio_path), "-ac", "1", "-ar", "16000", "-f", "wav", "-acodec", "pcm_f32le", str(tmp_wav_path)]`.
    - Reads `tmp_wav_path` using `soundfile.read(..., dtype="float32", always_2d=False)`.
    - Ensures sample rate == `16000`, 1-D `np.ndarray` of `dtype=np.float32`, non-empty, all finite values (`np.isfinite`).
    - Cleans up `tmp_wav_path` in `finally`.
    - Raises `AlignerUnavailableError` if `ffmpeg` binary is missing (`FileNotFoundError`), or `AlignerDataError` if `audio_path` is missing, `ffmpeg` fails, or decoded audio is empty/non-finite.

### 4.4 WER Computation (Pass 1 QA)

- `normalize_wer_tokens(text: str) -> list[str]`:
  - Lowercases `text`, strips punctuation except internal apostrophes/alphanumerics (e.g., regex `r"[a-z0-9]+(?:'[a-z0-9]+)*"`), returns token list.
- `compute_wer(reference: str, hypothesis: str, model: str, threshold: float = DEFAULT_WER_THRESHOLD) -> WERReport`:
  - **Pre-conditions:** `reference` normalizes to at least 1 word; `threshold >= 0.0`.
  - **Post-conditions:**
    - Computes exact word-level Levenshtein minimum edit distance `(S, D, I)` via DP between `normalize_wer_tokens(reference)` and `normalize_wer_tokens(hypothesis)`.
    - `wer = round((S + D + I) / len(ref_tokens), 6)`.
    - `flagged = wer > threshold`.
    - `flag_reason = f"WER {wer:.4f} exceeds threshold {threshold:.4f}"` when `flagged`, else `None`.
    - Raises `AlignerDataError` if normalized reference is empty.

### 4.5 Segment Timing Construction & Pass 1 / Pass 2 Abstractions

- `build_alignment_segments(script: ShortScript, audio_duration_sec: float, hints: Sequence[SentenceTimingHint] | None = None) -> list[AlignmentSegment]`:
  - **Pre-conditions:** `script.scenes` contains at least one scene with non-empty narration; `audio_duration_sec > 0.0`.
  - **Post-conditions:** Returns contiguous/non-overlapping `AlignmentSegment`s spanning `[0.0, audio_duration_sec]` covering every non-empty scene narration in order. If `hints` are supplied and match the non-empty scenes cleanly (or map cleanly by `scene_number` / order within `[0.0, audio_duration_sec]`), uses their intervals clamped to `[0.0, audio_duration_sec]`; otherwise partitions `[0.0, audio_duration_sec]` proportionally by `duration_sec` (if positive sum) or character count.
- `Transcriber` (`Protocol`):
  - `def transcribe(self, audio: np.ndarray, language: str, model_name: str, device: str, compute_type: str) -> str: ...`
- `FasterWhisperTranscriber`:
  - Lazily imports `WhisperModel` from `faster_whisper` inside `transcribe` (zero `av` usage; passes `np.ndarray` directly).
  - Calls `model.transcribe(audio, language=language, beam_size=5, vad_filter=False)` and joins segment texts.
  - Catches CUDA OOM (`torch.cuda.OutOfMemoryError` or `"out of memory"` in exception text) -> raises `AlignerOOMError`.
- `ForcedAligner` (`Protocol`):
  - `def align(self, audio: np.ndarray, segments: Sequence[AlignmentSegment], language: str, device: str, model_name: str) -> list[dict[str, Any]]: ...`
- `WhisperXForcedAligner`:
  - Lazily imports `whisperx` (`whisperx.load_align_model` and `whisperx.align` ONLY; zero `pyannote` usage).
  - Loads `model_name="WAV2VEC2_ASR_LARGE_LV60K_960H"` (`load_align_model(language_code=language, device=device, model_name=model_name)`).
  - Calls `whisperx.align(transcript_dicts, align_model, metadata, audio, device, return_char_alignments=False)`.
  - Returns flattened word dicts (`word`, `start`, `end`, `score`, `scene_number`).
  - Catches CUDA OOM -> raises `AlignerOOMError`.
- `reconcile_lexical_timings(segments: Sequence[AlignmentSegment], aligned_words: Sequence[dict[str, Any]], audio_duration_sec: float) -> list[WordTiming]`:
  - **Pre-conditions:** `segments` is non-empty; `audio_duration_sec > 0.0`.
  - **Post-conditions:**
    - Emits one `WordTiming` for EVERY whitespace token across `segments` in exact lexical form from `script.json` (never alters `$NVDA`, `S&P`, `Section 230`, punctuation, casing, or proper nouns).
    - Matches aligned CTC words to exact script tokens in order within each segment; any token missing `start`/`end` or NaN receives deterministic linear interpolation within its enclosing neighbor/segment window with `interpolated=True` and `score=0.0`.
    - Enforces strictly monotonic non-overlapping bounds: `0.0 <= w.start < w.end <= audio_duration_sec` and `prev.end <= curr.start` with minimum duration floor (e.g. `0.04s` when space permits).

### 4.6 S3 Store, Progress, and Pipeline Execution

- `S3ArtifactStore` (`Protocol`):
  - `download_bytes(key: str) -> bytes`
  - `upload_bytes(key: str, data: bytes, content_type: str = "application/octet-stream") -> ArtifactChecksum`
- `Boto3S3ArtifactStore`:
  - Uses `boto3.client("s3", endpoint_url=..., aws_access_key_id=..., aws_secret_access_key=..., region_name=...)`.
  - Wraps client/network errors into `AlignerUnavailableError` without ever leaking credentials.
- `emit_progress(stage: str, step: int, total_steps: int, mem_gib: float, elapsed_sec: float, stream: TextIO | None = None) -> None`:
  - Writes single-line flushed JSON to stdout matching `{"type":"progress","stage":"aligner","step":step,"total_steps":total_steps,"mem_gib":mem_gib,"elapsed_sec":elapsed_sec}`.
- `AlignerPipeline`:
  - Accepts injected `s3_store: S3ArtifactStore`, `transcriber: Transcriber`, `forced_aligner: ForcedAligner`, `ffmpeg_bin: str = "ffmpeg"`.
  - `run(self, spec: StageSpec, work_dir: Path) -> StageResult`:
    1. Downloads `spec.inputs.audio_s3_key`, `spec.inputs.script_s3_key`, and optional `spec.inputs.sentence_timings_s3_key`; decodes audio to 16kHz mono float32 (`emit_progress` step 1/4).
    2. Runs Pass 1 `transcriber.transcribe(...)` and `compute_wer(...)` (`emit_progress` step 2/4).
    3. Builds segments and runs Pass 2 `forced_aligner.align(...)` + `reconcile_lexical_timings(...)` (`emit_progress` step 3/4).
    4. Renders & validates ASS (`BrandSubtitleStyle` from `spec.brand_tokens`), writes local `word_timings.json`, `wer_report.json`, `subtitles.ass`, uploads all three artifacts (`outputs`), builds `StageResult`, and uploads `StageResult` JSON LAST (`emit_progress` step 4/4).
- `run_from_env(environ: Mapping[str, str] | None = None, ...) -> int` and `main(argv: Sequence[str] | None = None) -> int`:
  - Reads `STAGE_SPEC_S3_KEY`, `STAGE_RESULT_S3_KEY`, `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_REGION` (default `"us-east-1"`).
  - Returns `EXIT_OK` (0) on success, `EXIT_DATAERR` (65) on schema/data/safe-zone errors, `EXIT_UNAVAILABLE` (69) on missing env/ffmpeg/S3/model availability errors, `EXIT_OOM` (75) on CUDA OOM.

---

## 5. Unit Test Suite (`ml/aligner/tests/test_aligner.py`)

Write comprehensive, fast (`< 5s`), deterministic CPU-only unit tests using `pytest`:
1. **Static Safety Guards:**
   - AST scan of all `.py` files under `ml/aligner/src/yt_aligner/` asserting zero imports of `av` / `pyav` and zero imports of `pyannote`.
   - AST scan asserting zero relative imports (`ImportFrom` with `level > 0`).
   - Verify zero emojis across `ml/aligner/src/` and `ml/aligner/tests/`.
2. **Real `ffmpeg` + `soundfile` Audio Decoding:**
   - Synthesize a 24kHz stereo WAV file via `soundfile.write`, run `decode_audio_to_16khz_mono`, assert `dtype == np.float32`, `ndim == 1`, expected sample count `~16000 * duration`, and finite values.
   - Corrupt audio file raises `AlignerDataError` (`exit_code == 65`); missing `ffmpeg` binary raises `AlignerUnavailableError` (`exit_code == 69`).
3. **WER Computation (Pass 1):**
   - Exact match -> `wer == 0.0`, `flagged is False`.
   - Minor punctuation/casing differences -> `wer == 0.0`, `flagged is False`.
   - Small error rate `<= 0.08` -> `flagged is False`, `flag_reason is None`.
   - Error rate `> 0.08` -> `flagged is True`, non-empty `flag_reason`.
   - Empty reference -> `AlignerDataError`.
4. **Forced Alignment Lexical Reconciliation (Pass 2):**
   - Exact preservation of tickers, statutes, and proper nouns (`$NVDA`, `S&P 500`, `Section 230`, `Powell`) even if Pass 1 transcript had errors.
   - Missing CTC timestamps in aligned output are deterministically interpolated (`interpolated=True`) with strict monotonic `start < end`.
5. **Safe-Zone ASS Writer & Validator:**
   - Test `hex_to_ass_bgr` against all 7 channel color pairs from `config/channels.yaml`.
   - Test `format_ass_timestamp` including centisecond rollover (`59.999 -> 0:01:00.00`).
   - Test `chunk_words_for_subtitles` enforces `<= 4` words, `<= 2` lines, `<= 16` chars/line, scene boundary isolation, and `> 16`-char word splitting (`supercalifragilistic` / hyphenated tokens).
   - Test `render_ass_subtitles` emits exact `PlayResX: 1080`, `PlayResY: 1920`, `Alignment=2`, `MarginL=180`, `MarginR=180`, `MarginV=480`, active-word `{\c&H00...&}` highlight tags, and passes `validate_ass_safe_zone`.
   - Negative tests: `validate_ass_safe_zone` rejects wrong `PlayRes`, `Alignment != 2`, `MarginV < 480`, `> 2` lines, and `> 16` char lines.
6. **End-to-End Pipeline & Exit Codes (Mocked S3 + ML Backends):**
   - In-memory `S3ArtifactStore` recording upload order; mocked `Transcriber` and `ForcedAligner`.
   - Verifies `word_timings.json`, `wer_report.json`, and `subtitles.ass` are uploaded BEFORE `stage_result.json`, SHA-256 checksums match uploaded bytes, and stdout receives valid JSON `progress` records.
   - Verifies `AlignerOOMError` propagates to `main()` exit code `75`, `AlignerDataError` -> `65`, `AlignerUnavailableError` -> `69`.
