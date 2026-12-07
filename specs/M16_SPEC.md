# Milestone M16 Specification: Python ML Stage `ml/image` (`FLUX.2` + Pillow Scrim Thumbnail)

**Target Repository:** `/tmp/agy-worktrees/youtube-factory-M16`
**Branch:** `agy-wt/M16`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `ml/image/pyproject.toml`
- `ml/image/poetry.lock`
- `ml/image/src/yt_image/__init__.py`
- `ml/image/src/yt_image/thumbnail.py`
- `ml/image/src/yt_image/generator.py`
- `ml/image/tests/test_generator.py`
- `ml/image/Dockerfile.arm64`

**Exit-Criteria Verification Command:**
```bash
(cd ml/image && poetry check --lock && poetry run ruff check . && poetry run mypy src tests && poetry run pytest)
```

---

## 1. Engineering & Runtime Invariants

1. **Python & Poetry Environment:**
   - Package under `ml/image/` targeting `python = ">=3.12,<3.15"`.
   - Use Poetry `2.5.1` and run `poetry env use 3.12` inside `ml/image/`.
   - Heavy CUDA/model dependencies MUST live under an optional Poetry dependency group `[tool.poetry.group.gpu]` (`optional = true`) so `poetry install --with dev --without gpu` installs and runs cleanly on CPU-only machines and GitHub `ubuntu-latest` CI runners.
   - `ml/image/poetry.lock` MUST be generated and pass `poetry check --lock`.
2. **Strict Absolute Imports:**
   - Every Python file in `ml/image/src/yt_image/` and `ml/image/tests/` MUST use absolute imports exclusively (for example `from yt_image.thumbnail import ThumbnailBrandStyle`). Relative imports (`from . import ...` or `from .thumbnail import ...`) are strictly prohibited.
3. **Design by Contract (DbC):**
   - Every module, public class, dataclass, protocol, function, and method MUST include a structured docstring with explicit `Pre-conditions:` and `Post-conditions:` sections.
4. **Zero Emojis & Secret Hygiene:**
   - Zero emojis anywhere in code, docstrings, comments, tests, or Dockerfiles.
   - `s3_access_key` and `s3_secret_key` MUST use `pydantic.SecretStr` and MUST NEVER appear in exception messages, `repr()`, `str()`, stdout JSON progress events, stderr error logs, or uploaded JSON payloads.
   - Forbidden secret-like keys (`s3_access_key`, `s3_secret_key`, `access_key`, `secret_key`) MUST be rejected recursively anywhere inside stage spec JSON.
5. **Strict Static Analysis:**
   - Must pass `poetry run ruff check .` and `poetry run mypy src tests` (with `strict = true`) with zero warnings or errors.
6. **Lazy GPU Imports:**
   - `torch`, `diffusers`, `transformers`, `accelerate`, `safetensors`, and `sentencepiece` MUST NEVER be imported at module top-level in `yt_image/__init__.py`, `yt_image/thumbnail.py`, `yt_image/generator.py`, or `tests/test_generator.py`. Import them lazily inside GPU backend methods only, so CPU unit tests run without CUDA packages installed.

---

## 2. `ml/image/pyproject.toml`, `ml/image/src/yt_image/__init__.py`, & `ml/image/Dockerfile.arm64`

### 2.1 `ml/image/pyproject.toml`

Exact configuration:
```toml
[tool.poetry]
name = "yt-image"
version = "0.1.0"
description = "Headless YouTube Shorts Factory keyframe and thumbnail ML stage (FLUX.2 [klein] 4B + Pillow Scrim)"
authors = ["tron-agent-mainframe[bot] <5533130+tron-agent-mainframe[bot]@users.noreply.github.com>"]
packages = [{ include = "yt_image", from = "src" }]

[tool.poetry.scripts]
yt-image = "yt_image.generator:main"

[tool.poetry.dependencies]
python = ">=3.12,<3.15"
pydantic = "^2.10"
boto3 = "^1.36"
pillow = "^11.1"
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
diffusers = ">=0.32.0,<1.0.0"
transformers = ">=4.48.0,<5.0.0"
accelerate = ">=1.2.0,<2.0.0"
safetensors = ">=0.5.0,<1.0.0"
sentencepiece = ">=0.2.0,<1.0.0"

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
  "diffusers",
  "diffusers.*",
  "transformers",
  "transformers.*",
  "accelerate",
  "accelerate.*",
  "safetensors",
  "safetensors.*",
]
ignore_missing_imports = true

[tool.pytest.ini_options]
testpaths = ["tests"]
addopts = "-ra"

[build-system]
requires = ["poetry-core>=2.0.0,<3.0.0"]
build-backend = "poetry.core.masonry.api"
```

### 2.2 `ml/image/src/yt_image/__init__.py`

- Expose `__version__ = "0.1.0"` and `__all__ = ["__version__"]`.
- Include module docstring with explicit `Pre-conditions:` and `Post-conditions:`.
- Perform zero third-party or GPU imports.

### 2.3 `ml/image/Dockerfile.arm64`

Thin ARM64 container image built from repo root context (`.` with `-f ml/image/Dockerfile.arm64`):
- `FROM ghcr.io/paulojauregui/youtube-factory-ml-base:cuda13.0-arm64`
- `USER root`
- `WORKDIR /app/ml/image`
- `COPY ml/image/pyproject.toml ml/image/poetry.lock /app/ml/image/`
- `COPY ml/image/src /app/ml/image/src`
- Install runtime dependencies (`pydantic>=2.10,<3.0`, `boto3>=1.36,<2.0`, `pillow>=11.1,<12.0`, `numpy>=2.1,<3.0`, `diffusers>=0.32.0,<1.0.0`, `transformers>=4.48.0,<5.0.0`, `accelerate>=1.2.0,<2.0.0`, `safetensors>=0.5.0,<1.0.0`, `sentencepiece>=0.2.0,<1.0.0`) without overwriting base `torch` wheel, then `pip install --no-cache-dir --no-deps /app/ml/image`, then `chown -R 10001:10001 /app/ml/image`.
- `USER 10001:10001`
- `ENV HF_HOME=/models HF_HUB_OFFLINE=1 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1`
- `ENTRYPOINT ["python3", "-m", "yt_image.generator"]`

---

## 3. `ml/image/src/yt_image/thumbnail.py` (Pillow Dark Gradient Scrim + Safe-Zone Wrapped Headline)

Normative geometry from `IMPLEMENTATION_PLAN_V2.md` Section 3.4 and `docs/DESIGN_SYSTEM.md` Section 7.3:

### 3.1 Constants
- `CANVAS_WIDTH: int = 1080`
- `CANVAS_HEIGHT: int = 1920`
- `SCRIM_START_Y: int = 860`
- `SCRIM_END_Y: int = 1560`
- `SCRIM_MAX_ALPHA_FRACTION: float = 0.86`
- `SCRIM_MAX_ALPHA: int = round(SCRIM_MAX_ALPHA_FRACTION * 255)` (`219`)
- `SCRIM_RGB: tuple[int, int, int] = (10, 10, 12)`
- `SAFE_BOX_X_MIN: int = 96`
- `SAFE_BOX_X_MAX: int = 984` (`width = 888`)
- `SAFE_BOX_Y_MIN: int = 1060`
- `SAFE_BOX_Y_MAX: int = 1380` (`height = 320`)
- `HEADLINE_MAX_LINES: int = 3`
- `FONT_SIZE_MAX: int = 96`
- `FONT_SIZE_MIN: int = 68`
- `FONT_SIZE_STEP: int = 4`
- `LINE_SPACING_PX: int = 12`
- `STROKE_WIDTH_PX: int = 4`
- `STROKE_RGB: tuple[int, int, int] = (8, 8, 10)`
- `BADGE_X: int = 96`
- `BADGE_Y: int = 260`
- `BADGE_MAX_HEIGHT: int = 56`
- `BADGE_BG_RGBA: tuple[int, int, int, int] = (10, 10, 12, 199)` (`round(0.78 * 255)`)

### 3.2 Data Models & Helpers
- `ThumbnailBrandStyle(BaseModel)` (`ConfigDict(extra="ignore", frozen=True, str_strip_whitespace=True)`):
  - `font_family: str = "DejaVu Sans"`
  - `font_file: str = "DejaVuSans-Bold.ttf"`
  - `primary_color: str = "#F4F4F6"` (validated `#RRGGBB` 6-hex-digit uppercase normalized)
  - `active_word_color: str = "#38BDF8"` (validated `#RRGGBB` 6-hex-digit uppercase normalized)
  - `series_badge_label: str = ""`
  - `flux_style_anchor: str = ""`
- `parse_hex_rgb(color: str) -> tuple[int, int, int]`: parses `#RRGGBB` into RGB integer triple; raises `ValueError` on invalid format.
- `resolve_font_path(font_file: str, fonts_dir: Path | None = None) -> Path | None`: searches `[fonts_dir, env YT_FONTS_DIR, Path("/app/assets/fonts"), Path("assets/fonts")]` for `font_file` (and basename), then system fallbacks (`/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf`, `/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf`, `/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf`).
- `load_font(font_file: str, size: int, fonts_dir: Path | None = None) -> tuple[ImageFont.FreeTypeFont | ImageFont.ImageFont, str | None]`: loads TrueType font at `size` (`size >= 1`) or falls back to `ImageFont.load_default(size=size)` (or `ImageFont.load_default()` if `TypeError`).

### 3.3 Scrim & Layout Functions
- `build_scrim_overlay(width: int = CANVAS_WIDTH, height: int = CANVAS_HEIGHT) -> Image.Image`:
  - Returns RGBA image of `(width, height)`.
  - Every pixel has RGB `(10, 10, 12)`.
  - Alpha profile across rows `y`:
    - `y < 860`: `alpha = 0`
    - `860 <= y <= 1560`: `alpha = round(219 * (y - 860) / (1560 - 860))` (monotonic `0 -> 219`)
    - `y > 1560`: `alpha = 219`
- `apply_dark_gradient_scrim(image: Image.Image) -> Image.Image`:
  - Validates `image.size == (CANVAS_WIDTH, CANVAS_HEIGHT)` (raises `ValueError` otherwise).
  - Alpha-composites `build_scrim_overlay()` onto RGBA copy of `image` and returns RGBA image.
- `HeadlineLayout(dataclass(frozen=True))`:
  - `lines: tuple[str, ...]`
  - `font_size: int`
  - `line_heights: tuple[int, ...]`
  - `total_width: int`
  - `total_height: int`
  - `truncated: bool`
- `layout_headline(headline: str, brand_style: ThumbnailBrandStyle, fonts_dir: Path | None = None) -> HeadlineLayout`:
  - Normalizes whitespace (`" ".join(headline.split())`); raises `ValueError` if empty.
  - Iterates `font_size` in `range(FONT_SIZE_MAX, FONT_SIZE_MIN - 1, -FONT_SIZE_STEP)` (`96, 92, ..., 68`).
  - Uses Pillow `ImageDraw.textbbox((0, 0), text, font=font, stroke_width=STROKE_WIDTH_PX)` to measure true rendered `(width, height)` (`right - left`, `bottom - top`).
  - Performs greedy word wrapping against `SAFE_BOX_X_MAX - SAFE_BOX_X_MIN` (`888px`).
  - Selects the largest `font_size` where `len(lines) <= HEADLINE_MAX_LINES` (`3`), every line width `<= 888`, and `sum(line_heights) + LINE_SPACING_PX * (len(lines) - 1) <= 320`.
  - If `68px` still exceeds 3 lines or `320px` height (or a single unbreakable word exceeds `888px`), truncates deterministically to `<= 3` lines ending with `"..."` (and character-slices oversized tokens if needed) so `len(lines) <= 3`, `total_width <= 888`, `total_height <= 320`, and `truncated=True`.
- `ThumbnailRenderReport(dataclass(frozen=True))`:
  - `width: int`
  - `height: int`
  - `layout: HeadlineLayout`
  - `headline_bbox: tuple[int, int, int, int]` (`(left, top, right, bottom)` actual rendered pixel bounds)
  - `badge_bbox: tuple[int, int, int, int] | None`
  - `font_path_used: str | None`
- `render_thumbnail(base_image: Image.Image, headline: str, brand_style: ThumbnailBrandStyle, fonts_dir: Path | None = None, emphasis_words: Sequence[str] | None = None) -> tuple[Image.Image, ThumbnailRenderReport]`:
  - Validates `base_image.size == (CANVAS_WIDTH, CANVAS_HEIGHT)` (raises `ValueError` otherwise).
  - Applies `apply_dark_gradient_scrim`.
  - If `brand_style.series_badge_label.strip()` is non-empty, draws pill badge anchored at `(96, 260)` (`BADGE_X, BADGE_Y`), height `<= 56` (`BADGE_MAX_HEIGHT`), fill `BADGE_BG_RGBA`, 1px outline in `active_word_color`, uppercase label in `active_word_color`.
  - Draws each line of `layout_headline(...)` inside `x: [96, 984]`, `y: [1060, 1380]`, subtracting `bbox[0]` / `bbox[1]` offsets so every rendered stroke/glyph pixel stays strictly within `[96, 984]` and `[1060, 1380]`.
  - Uses `stroke_width=4`, `stroke_fill=(8, 8, 10, 255)`, `primary_color` text fill (tinting matching `emphasis_words` tokens with `active_word_color` when supplied).
  - Converts final image to `"RGB"` (`1080x1920`) and returns `(final_image, report)`.
- `render_thumbnail_bytes(...) -> tuple[bytes, ThumbnailRenderReport]`: encodes `"RGB"` PNG bytes via `io.BytesIO`.

---

## 4. `ml/image/src/yt_image/generator.py` (`FLUX.2 [klein] 4B` Generator + S3 Stage Runner + CLI)

### 4.1 Exit Codes & Typed Stage Errors
- `EXIT_OK: int = 0`
- `EXIT_DATA_ERROR: int = 65`
- `EXIT_UNAVAILABLE: int = 69`
- `EXIT_OOM: int = 75`
- `ImageStageError(Exception)`, `ImageDataError(ImageStageError)` (`65`), `ImageTransientError(ImageStageError)` (`69`), `ImageOutOfMemoryError(ImageStageError)` (`75`).
- `is_oom_error(exc: BaseException) -> bool`: traverses `__cause__` and `__context__` with cycle detection; returns `True` for `ImageOutOfMemoryError`, `MemoryError`, exception class named `"OutOfMemoryError"`, or `RuntimeError` whose lowercased message contains `"out of memory"` or `"cudnn_status_alloc_failed"`.

### 4.2 Configuration & Contracts (Pydantic `BaseModel`, `extra="forbid"`, `frozen=True`, `hide_input_in_errors=True`)
- `ImageBackendKind(StrEnum)`:
  - `FLUX2_KLEIN = "flux2_klein"` (`DEFAULT_MODEL_FLUX2_KLEIN = "black-forest-labs/FLUX.2-klein-4B"`)
  - `FLUX1_SCHNELL = "flux1_schnell"` (`DEFAULT_MODEL_FLUX1_SCHNELL = "black-forest-labs/FLUX.1-schnell"`)
- `ContainerEnvConfig`: `from_env(env: Mapping[str, str] | None = None) -> ContainerEnvConfig` reading `STAGE_SPEC_S3_KEY`, `STAGE_RESULT_S3_KEY`, `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY` (`SecretStr`), `S3_SECRET_KEY` (`SecretStr`), `S3_REGION` (`"us-east-1"`), `HF_HOME` (`"/models"`), `HF_HUB_OFFLINE` (`True`).
- `ImageStageInputs`: `script_s3_key: str`
- `ImageStageOutputs`:
  - `thumbnail_s3_key: str`
  - `keyframes_prefix_s3_key: str | None = None`
  - `keyframe_s3_keys: dict[int, str] = Field(default_factory=dict)`
  - `keyframe_version: int = Field(default=1, ge=1)`
  - `resolve_keyframe_key(scene_number: int) -> str`: returns explicit `keyframe_s3_keys[scene_number]` if present, else `f"{keyframes_prefix_s3_key.rstrip('/')}/scene_{scene_number:02d}_v{keyframe_version}.png"` (raising `ImageDataError` if neither resolves).
- `ImageStageSpec`:
  - `run_id: str`
  - `stage: Literal["image"] = "image"`
  - `attempt: int = Field(default=1, ge=1)`
  - `inputs: ImageStageInputs`
  - `outputs: ImageStageOutputs`
  - `model_tier: ImageBackendKind = ImageBackendKind.FLUX2_KLEIN` (accepts aliases `"flux2"`, `"flux.2"`, `"flux2-klein"`, `"flux2-klein-4b"`, `"black-forest-labs/flux.2-klein-4b"`, `"flux1"`, `"flux.1-schnell"`, `"flux1-schnell"`, `"black-forest-labs/flux.1-schnell"`)
  - `model_id: str | None = None`
  - `width: int = Field(default=CANVAS_WIDTH, ge=CANVAS_WIDTH, le=CANVAS_WIDTH)` (`1080`)
  - `height: int = Field(default=CANVAS_HEIGHT, ge=CANVAS_HEIGHT, le=CANVAS_HEIGHT)` (`1920`)
  - `num_inference_steps: int = Field(default=28, ge=1, le=100)`
  - `guidance_scale: float = Field(default=3.5, ge=0.0, le=20.0)`
  - `seed: int = Field(default=42, ge=0)`
  - `scene_numbers: list[int] | None = None` (optional subset filter for surgical regeneration)
  - `thumbnail_scene_number: int | None = None` (optional scene keyframe to reuse as thumbnail base instead of extra generation)
  - `render_thumbnail: bool = True`
  - `brand_tokens: dict[str, Any] = Field(default_factory=dict)`
  - Recursive forbidden-key check rejecting `s3_access_key`, `s3_secret_key`, `access_key`, `secret_key` anywhere in raw JSON.
  - Helper `resolved_brand_style() -> ThumbnailBrandStyle` parsing `brand_tokens`.
- `ScriptScene` & `ShortScriptPayload` (`extra="ignore"`): matches Go `internal/script/schema.go` (`title`, `hook`, `thumbnail_prompt`, `scenes` with `scene_number`, `visual_prompt`, `narration`, `duration_sec`).
- `OutputArtifactMeta`, `StageResultPayload`, `ProgressEvent` (`type: Literal["progress"] = "progress"`, `stage: Literal["image"] = "image"`, `scene`, `step`, `total_steps`, `mem_gib`, `elapsed_sec`).

### 4.3 Prompt Composition, S3 Store, Lazy Diffusers Backend & Runner
- `compose_flux_prompt(base_prompt: str, flux_style_anchor: str) -> str`:
  - Trims `base_prompt` (raises `ImageDataError` if empty).
  - Appends `flux_style_anchor` (if non-empty and not already present case-insensitively) plus `"9:16 vertical composition, unobstructed center frame"`.
- `ObjectStore` Protocol & `Boto3ObjectStore`: path-style `s3v4`, `sha256` metadata, missing object -> `ImageDataError`, transport/other S3 error -> `ImageTransientError`, zero credential leakage.
- `ImageBackend` Protocol:
  - `@property def model_id(self) -> str`
  - `def generate_image(self, prompt: str, width: int, height: int, seed: int, num_inference_steps: int, guidance_scale: float) -> Image.Image`
  - `def peak_memory_gib(self) -> float`
  - `def current_memory_gib(self) -> float`
- `FluxDiffusersBackend`:
  - Imports `torch` and `diffusers` (`Flux2Pipeline` / `FluxPipeline` / `DiffusionPipeline`) lazily inside methods only.
  - Loads in `torch.bfloat16` with `local_files_only=env_cfg.hf_hub_offline`, `cache_dir=env_cfg.hf_home`.
  - Runs `torch.no_grad()` with `torch.Generator(device=...).manual_seed(int(seed))`.
  - On OOM (`is_oom_error(exc)`), releases CUDA cache (`torch.cuda.empty_cache()`) and raises `ImageOutOfMemoryError`.
  - `peak_memory_gib()` / `current_memory_gib()` use `torch.cuda.max_memory_allocated()` / `torch.cuda.memory_allocated()` when CUDA is available, falling back to `/proc/self/statm`.
- `ImageStageRunner`:
  - `execute(env_cfg: ContainerEnvConfig) -> StageResultPayload`:
    1. Fetch and validate `ImageStageSpec` and `ShortScriptPayload`.
    2. Select scenes (all scenes sorted by `scene_number`, or filtered by `spec.scene_numbers`; raise `ImageDataError` if any requested scene is missing).
    3. Compute `total_steps = len(target_scenes) + (1 if spec.render_thumbnail else 0)` (must be >= 1).
    4. For each target scene, compose prompt with `brand_style.flux_style_anchor`, call `backend.generate_image(...)`, validate returned `Image.Image` is `1080x1920`, encode RGB PNG, upload to `spec.outputs.resolve_keyframe_key(scene.scene_number)`, and flush single-line JSON `ProgressEvent` to `stdout`.
    5. If `spec.render_thumbnail`: select/generate `1080x1920` base image (`thumbnail_scene_number` if already generated, else `backend.generate_image(compose_flux_prompt(script.thumbnail_prompt or script.scenes[0].visual_prompt, brand_style.flux_style_anchor), ...)`), composite Pillow dark gradient scrim + wrapped headline (`script.hook or script.title`) + optional series badge via `render_thumbnail_bytes`, upload to `spec.outputs.thumbnail_s3_key`, and flush final `ProgressEvent(scene=0, ...)` to `stdout`.
    6. Build `StageResultPayload` with `exit_code=0`, `duration_seconds`, `peak_memory_gib`, `model_used`, `outputs` (`keyframe_XX`, `thumbnail`), and upload `env_cfg.stage_result_s3_key` LAST.
- `run_cli(...) -> int` & `main() -> None`: maps `ImageOutOfMemoryError` / `is_oom_error` -> `75`, `ConfigValidationError` / `ImageDataError` -> `65`, `ImageTransientError` / unexpected -> `69`, writing secret-free diagnostics to `stderr`.

---

## 5. `ml/image/tests/test_generator.py`

Comprehensive CPU-only unit tests (using `InMemoryObjectStore` and deterministic `FakeImageBackend`, zero network/GPU required):
1. All 7 channel configs parsed from `config/channels.yaml` have distinct `flux_style_anchor`, `font_file`, `primary_color`, `active_word_color`, `series_badge_label` and render valid thumbnails.
2. Scrim overlay pixel check: `y < 860` alpha `== 0`, `y == 860` alpha `== 0`, monotonic increase `860 -> 1560`, `y == 1560` alpha `== 219`, `y > 1560` alpha `== 219`; pure white `(255, 255, 255)` base image darkens to `<= 45` channel intensity in `[1560, 1919]`.
3. Headline greedy wrap & font-size search (`96px -> 68px`): short hooks pick larger font (`<= 96px`), medium hooks wrap `<= 3` lines within `x: [96, 984], y: [1060, 1380]`, extreme-length hooks truncate cleanly with `"..."` within `<= 3` lines and safe box bounds.
4. Series badge pill renders within `(96, 260)` and `height <= 56`, never intruding into top dead zone (`y < 220`) or left overscan (`x < 72`).
5. End-to-end `ImageStageRunner.execute` and `run_cli`: uploads `1080x1920` PNG keyframes with `flux_style_anchor` injected into backend prompts, uploads `thumbnail_v1.png`, computes exact SHA-256 checksums, uploads `stage_result.json` LAST, and writes valid single-line JSON `ProgressEvent` lines to `stdout`.
6. Surgical regeneration (`scene_numbers=[2]`, `render_thumbnail=False`) renders only scene 2 without uploading a thumbnail.
7. CUDA OOM classification (`RuntimeError("CUDA out of memory")`, custom `OutOfMemoryError`, `ImageOutOfMemoryError`) returns exit code `75`.
8. Invalid env/spec/forbidden secret keys/wrong image dimensions return exit code `65`; transient S3 errors return exit code `69`.
9. Secret hygiene: `s3_access_key` and `s3_secret_key` never appear in stdout, stderr, or any uploaded S3 object.
10. Lazy GPU import check: `"torch" not in sys.modules` and `"diffusers" not in sys.modules` after importing `yt_image`, `yt_image.thumbnail`, and `yt_image.generator`.
