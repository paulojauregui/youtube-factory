# Milestone M17 Specification: Python ML Stage `ml/video` (Wan2.2 Per-Scene I2V + Progress/OOM)

**Target Worktree:** `/tmp/agy-worktrees/youtube-factory-M17`
**Branch:** current checked-out worktree branch (`agy-wt/M17`)
**Primary Owner:** `@spark-coder`
**Target Files:**
- `ml/video/pyproject.toml`
- `ml/video/poetry.lock`
- `ml/video/src/yt_video/__init__.py`
- `ml/video/src/yt_video/progress.py`
- `ml/video/src/yt_video/animator.py`
- `ml/video/tests/test_animator.py`
- `ml/video/Dockerfile.arm64`

**Exit-Criteria Verification Command:**
```bash
(cd ml/video && poetry check --lock && poetry run ruff check . && poetry run mypy src tests && poetry run pytest)
```

---

## 1. General Engineering Invariants

1. **Strict Layout & Python Version:**
   - Package layout: `ml/video/src/yt_video/` (`__init__.py`, `progress.py`, `animator.py`) and `ml/video/tests/test_animator.py`, plus `ml/video/pyproject.toml`, `ml/video/poetry.lock`, and `ml/video/Dockerfile.arm64`.
   - Python requirement in `pyproject.toml`: `python = ">=3.12,<3.15"`.
   - On `agent-workshop`, configure the Poetry virtualenv with `poetry env use 3.12` (Poetry-managed CPython `3.12.15` is pre-installed).
   - Generate `ml/video/poetry.lock` and verify CPU-only dev installation succeeds cleanly via `poetry install --with dev --without gpu` and `poetry check --lock`.
2. **Absolute Imports Exclusively:**
   - Every Python module in `src/yt_video/` and `tests/` MUST use absolute imports exclusively (`from yt_video.progress import ...`, `from yt_video.animator import ...`). Zero relative imports (`from . import ...` or `from .. import ...`), enforced by Ruff `ban-relative-imports = "all"`.
3. **Design by Contract (DbC):**
   - Every module, public class, dataclass, Pydantic model, protocol, function, and method MUST have a structured docstring containing explicit `Pre-conditions:` and `Post-conditions:` sections.
4. **Zero Emojis & Secret Hygiene:**
   - Zero emojis anywhere in source code, docstrings, comments, error messages, Dockerfile, or tests.
   - `s3_access_key` and `s3_secret_key` MUST use `pydantic.SecretStr` and MUST NEVER appear in `stdout`, `stderr`, exception messages, `repr()`, `str()`, JSON progress lines, or uploaded JSON payloads.
5. **Lazy GPU Imports:**
   - `torch`, `diffusers`, `transformers`, `accelerate`, `safetensors`, `einops`, `ftfy`, `imageio`, and `imageio_ffmpeg` MUST NEVER be imported at module top-level in `yt_video/__init__.py`, `yt_video/progress.py`, `yt_video/animator.py`, or `tests/test_animator.py`. Import heavy ML/CUDA libraries lazily inside GPU backend methods only, so CPU unit tests execute fast without CUDA wheels installed.

---

## 2. Poetry Project, Package Init & Container Contract

### 2.1 `ml/video/pyproject.toml`

Exact Poetry configuration:
```toml
[tool.poetry]
name = "yt-video"
version = "0.1.0"
description = "Headless YouTube Shorts Factory Wan2.2 per-scene I2V ML stage with JSON progress and OOM classification."
authors = ["tron-agent-mainframe[bot] <5533130+tron-agent-mainframe[bot]@users.noreply.github.com>"]
packages = [{ include = "yt_video", from = "src" }]

[tool.poetry.scripts]
yt-video = "yt_video.animator:main"

[tool.poetry.dependencies]
python = ">=3.12,<3.15"
pydantic = "^2.10"
boto3 = "^1.36"
numpy = "^2.1"
pillow = "^11.0"

[tool.poetry.group.dev.dependencies]
pytest = "^8.3"
ruff = "^0.11"
mypy = "^1.15"

[tool.poetry.group.gpu]
optional = true

[tool.poetry.group.gpu.dependencies]
torch = ">=2.6.0,<3.0.0"
diffusers = ">=0.32.0,<1.0.0"
transformers = ">=4.48.0,<5.0.0"
accelerate = ">=1.2.0,<2.0.0"
safetensors = ">=0.5.0,<1.0.0"
einops = ">=0.8.0,<1.0.0"
ftfy = ">=6.2.0,<7.0.0"
imageio = ">=2.36.0,<3.0.0"
imageio-ffmpeg = ">=0.5.1,<1.0.0"

[tool.ruff]
line-length = 100
target-version = "py312"
src = ["src", "tests"]

[tool.ruff.lint]
select = ["E", "F", "I", "W", "UP", "B", "SIM", "TID"]

[tool.ruff.lint.flake8-tidy-imports]
ban-relative-imports = "all"

[tool.mypy]
python_version = "3.12"
strict = true
mypy_path = "src"
explicit_package_bases = true
namespace_packages = true
warn_return_any = true
warn_unused_configs = true

[[tool.mypy.overrides]]
module = [
  "boto3",
  "boto3.*",
  "botocore",
  "botocore.*",
  "PIL",
  "PIL.*",
  "torch",
  "torch.*",
  "diffusers",
  "diffusers.*",
  "transformers",
  "transformers.*",
  "accelerate",
  "accelerate.*",
  "imageio",
  "imageio.*",
  "imageio_ffmpeg",
  "imageio_ffmpeg.*",
]
ignore_missing_imports = true

[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["src"]
addopts = "-ra"

[build-system]
requires = ["poetry-core>=2.0.0,<3.0.0"]
build-backend = "poetry.core.masonry.api"
```
*(Note: If `poetry lock` fails because any optional `gpu` group dependency declares `Requires-Python <3.14`, constrain that GPU dependency with `python = ">=3.12,<3.14"` while keeping project `python = ">=3.12,<3.15"`, mirroring `ml/aligner/pyproject.toml`.)*

### 2.2 `ml/video/src/yt_video/__init__.py`

- Module docstring with explicit `Pre-conditions:` and `Post-conditions:`.
- Defines `__version__ = "0.1.0"` and `__all__ = ["__version__"]`.
- Performs zero relative imports and zero heavy GPU/network imports.

### 2.3 `ml/video/Dockerfile.arm64`

Build context in `.github/workflows/ci.yml` is the repository root (`.`) with `-f ml/video/Dockerfile.arm64`:
- `FROM ghcr.io/paulojauregui/youtube-factory-ml-base:cuda13.0-arm64`
- `USER root`
- `ENV DEBIAN_FRONTEND=noninteractive PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1`
- Install system `ffmpeg` via `apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*`.
- `WORKDIR /app`
- `COPY ml/video/pyproject.toml ml/video/poetry.lock ./`
- `COPY ml/video/src ./src`
- Install runtime Python dependencies (`pydantic`, `boto3`, `numpy`, `pillow`) and Diffusers runtime dependencies (`diffusers`, `transformers`, `accelerate`, `safetensors`, `einops`, `ftfy`, `imageio`, `imageio-ffmpeg`) WITHOUT overwriting or reinstalling the base image's `cu130` `torch` wheel (for example: install non-torch deps cleanly, install `diffusers`/`accelerate` with `--no-deps` if needed or explicit non-torch deps, and install local package with `pip install --no-cache-dir --no-deps .`), then `chown -R 10001:10001 /app`.
- `ENV HF_HOME=/models HF_HUB_OFFLINE=1 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1`
- `USER 10001:10001`
- `ENTRYPOINT ["python3", "-m", "yt_video.animator"]`

---

## 3. Progress Reporter (`ml/video/src/yt_video/progress.py`)

Exact wire compatibility with `internal/gpuexec/runner.go` (`ProgressEvent`).

### 3.1 Constants & Model

- `STAGE_NAME: str = "video"`
- `MAX_PROGRESS_INTERVAL_SEC: float = 15.0`
- `DEFAULT_PROGRESS_INTERVAL_SEC: float = 10.0`
- `class ProgressEvent(BaseModel)` with `model_config = ConfigDict(extra="forbid", frozen=True)`:
  - `type: Literal["progress"] = "progress"`
  - `stage: str = STAGE_NAME`
  - `scene: int = Field(default=0, ge=0)`
  - `step: int = Field(default=0, ge=0)`
  - `total_steps: int = Field(default=0, ge=0)`
  - `mem_gib: float = Field(default=0.0, ge=0.0)`
  - `elapsed_sec: float = Field(default=0.0, ge=0.0)`
  - `message: str = ""`
  - Method `to_json_line(self) -> str`:
    - **Pre-conditions:** Model fields are valid.
    - **Post-conditions:** Sanitizes `\r`, `\n`, and `\t` in `message` to spaces so output is strictly single-line, and returns compact JSON (`json.dumps(..., separators=(",", ":"))`) containing keys `type`, `stage`, `scene`, `step`, `total_steps`, `mem_gib`, `elapsed_sec`, `message`.

### 3.2 Memory Probe Helpers (Zero Top-Level `torch` Import)

- `read_current_memory_gib() -> float`:
  - **Pre-conditions:** None; safe in both CPU-only and CUDA environments.
  - **Post-conditions:** If `"torch"` is already present in `sys.modules` and `torch.cuda.is_available()`, returns `round(float(torch.cuda.memory_allocated()) / (1024**3), 3)`. Otherwise reads Linux `/proc/self/status` `VmRSS:` (converted from KiB to GiB, rounded to 3 decimals), returning `0.0` if unavailable. Never imports `torch` on its own.
- `read_peak_memory_gib() -> float`:
  - **Pre-conditions:** None; safe in both CPU-only and CUDA environments.
  - **Post-conditions:** If `"torch"` is already present in `sys.modules` and `torch.cuda.is_available()`, returns `round(float(torch.cuda.max_memory_allocated()) / (1024**3), 3)`. Otherwise uses `resource.getrusage(resource.RUSAGE_SELF).ru_maxrss` (KiB on Linux) converted to GiB, returning non-negative float `>= 0.0`.

### 3.3 `ProgressReporter`

- Constructor:
  ```python
  def __init__(
      self,
      scene: int,
      stage: str = STAGE_NAME,
      interval_sec: float = DEFAULT_PROGRESS_INTERVAL_SEC,
      stream: TextIO | None = None,
      clock: Callable[[], float] | None = None,
      memory_probe: Callable[[], float] | None = None,
  ) -> None
  ```
  - **Pre-conditions:** `scene >= 0`, `stage.strip() != ""`, `0.0 < interval_sec <= MAX_PROGRESS_INTERVAL_SEC`. Raises `ValueError` on violation.
  - **Post-conditions:** Initializes thread-safe (`threading.Lock`) progress state (`_start_time = clock()`, `_last_emit_time = None`, `_latest_step = 0`, `_latest_total_steps = 0`, `_latest_message = "initialized"`, `_emit_count = 0`, `_peak_mem_gib = 0.0`) and background heartbeat stop event. Defaults: `stream = sys.stdout`, `clock = time.monotonic`, `memory_probe = read_current_memory_gib`.
- Properties:
  - `emit_count -> int`
  - `peak_memory_gib -> float` (returns max of tracked `_peak_mem_gib` and `read_peak_memory_gib()`)
  - `elapsed_sec -> float` (returns `max(0.0, clock() - _start_time)`)
- `emit(self, step: int, total_steps: int, message: str = "", *, force: bool = False) -> bool`:
  - **Pre-conditions:** `step >= 0`, `total_steps >= 0`.
  - **Post-conditions:** Updates tracked `_latest_step`, `_latest_total_steps`, `_latest_message` (when non-empty), and `_peak_mem_gib` under lock. Emits and flushes one JSON line to `stream` iff `force` is `True`, this is the first emit (`_last_emit_time is None`), `total_steps > 0 and step >= total_steps`, or `now - _last_emit_time >= self._interval_sec`. Returns `True` if written, `False` if throttled.
- `start_heartbeat(self) -> None` and `stop_heartbeat(self) -> None`:
  - **Pre-conditions:** None (idempotent start/stop).
  - **Post-conditions:** `start_heartbeat` starts a daemon thread (`name="yt-video-heartbeat"`) waiting on `_stop_event.wait(timeout=self._interval_sec)` and calling `self.emit(step=self._latest_step, total_steps=self._latest_total_steps, message=self._latest_message or "heartbeat", force=False)` whenever awake without stop, guaranteeing stdout JSON emission every `<= interval_sec` (`<= 15s`) even during long model loads or slow CUDA steps. `stop_heartbeat` sets `_stop_event` and joins the thread cleanly (`timeout=2.0`).
- Context manager `__enter__(self) -> ProgressReporter` and `__exit__(...) -> None`:
  - Starts heartbeat on enter, stops heartbeat deterministically on exit.
- `make_diffusers_callback(self, total_steps: int) -> Callable[..., dict[str, Any]]`:
  - **Pre-conditions:** `total_steps >= 1`.
  - **Post-conditions:** Returns a callback compatible with Diffusers `callback_on_step_end(pipe, step_index, timestep, callback_kwargs)` that computes `step = min(max(int(step_index) + 1, 1), total_steps)`, calls `self.emit(step=step, total_steps=total_steps, message=f"denoising step {step}/{total_steps}", force=(step == 1 or step >= total_steps))`, and returns `callback_kwargs`.

---

## 4. Wan2.2 Per-Scene I2V Animator (`ml/video/src/yt_video/animator.py`)

### 4.1 Standardized Exit Codes, Constants & Tiers

- Exit codes (aligned with `IMPLEMENTATION_PLAN_V2.md` Section 1.3 and `internal/gpuexec/runner.go`):
  - `EXIT_OK: int = 0`
  - `EXIT_INVALID_ARGS: int = 2`
  - `EXIT_DATA_ERROR: int = 65`
  - `EXIT_UNAVAILABLE: int = 69`
  - `EXIT_OOM: int = 75`
- Video & Wan2.2 constants:
  - `TARGET_WIDTH: int = 720`
  - `TARGET_HEIGHT: int = 1280`
  - `MIN_INFERENCE_STEPS: int = 30`
  - `MAX_INFERENCE_STEPS: int = 50`
  - `DEFAULT_INFERENCE_STEPS: int = 35`
  - `DEFAULT_NUM_FRAMES: int = 81`
  - `DEFAULT_FPS: int = 16`
  - `DEFAULT_GUIDANCE_SCALE: float = 5.0`
  - `DEFAULT_MODEL_WAN22_A14B: str = "Wan-AI/Wan2.2-I2V-A14B-Diffusers"`
  - `DEFAULT_MODEL_WAN22_TI2V_5B: str = "Wan-AI/Wan2.2-TI2V-5B-Diffusers"`
  - `FORBIDDEN_SPEC_KEYS: frozenset[str] = frozenset({"s3_access_key", "s3_secret_key", "access_key", "secret_key"})`
- `class VideoModelTier(StrEnum)`:
  - `WAN22_A14B = "wan2.2-a14b"`
  - `WAN22_TI2V_5B = "wan2.2-ti2v-5b"`
- `resolve_model_tier(raw: str) -> VideoModelTier`:
  - **Pre-conditions:** `raw` is a tier identifier or known alias string.
  - **Post-conditions:** Maps `"wan2.2-a14b"`, `"wan22-a14b"`, `"wan22_a14b"`, `"a14b"`, `"primary"` -> `VideoModelTier.WAN22_A14B`; `"wan2.2-ti2v-5b"`, `"wan22-ti2v-5b"`, `"wan22_ti2v_5b"`, `"wan22-5b"`, `"wan22_5b"`, `"ti2v-5b"`, `"5b"`, `"fallback"` -> `VideoModelTier.WAN22_TI2V_5B`. Raises `VideoDataError` on unknown values.
- `default_model_id_for_tier(tier: VideoModelTier) -> str`:
  - Returns `DEFAULT_MODEL_WAN22_A14B` or `DEFAULT_MODEL_WAN22_TI2V_5B`.

### 4.2 Exceptions & OOM Classification

- `VideoStageError(Exception)` storing `self.message: str` and `self.exit_code: int`.
- `VideoDataError(VideoStageError)` (`exit_code = EXIT_DATA_ERROR`, `65`).
- `VideoUnavailableError(VideoStageError)` (`exit_code = EXIT_UNAVAILABLE`, `69`).
- `VideoOOMError(VideoStageError)` (`exit_code = EXIT_OOM`, `75`).
- `is_oom_error(exc: BaseException) -> bool`:
  - **Pre-conditions:** `exc` is any exception (possibly with cyclic `__cause__` / `__context__`).
  - **Post-conditions:** Performs cycle-safe graph walk over `__cause__` and `__context__`. Returns `True` if any exception in the chain is `VideoOOMError` or `MemoryError`, has `type(cur).__name__ == "OutOfMemoryError"` (catching `torch.cuda.OutOfMemoryError` without top-level `torch` import), or is a `RuntimeError` whose lowercased message contains `"out of memory"`, `"cudnn_status_alloc_failed"`, or `"cublas_status_alloc_failed"`.

### 4.3 Configuration, Validation & Data Models

- `validate_s3_key(value: str, field_name: str = "s3_key") -> str`:
  - Strips whitespace; rejects empty string, leading `/`, trailing `/`, `".."` path segment, backslash `\`, or control chars (`ord(c) < 32 or ord(c) == 127`) with `ConfigValidationError(ValueError)` (or `VideoDataError`).
- `ConfigValidationError(ValueError)`: secret-free validation error.
- `ContainerEnvConfig(BaseModel)` (`model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True, hide_input_in_errors=True)`):
  - `stage_spec_s3_key: str`
  - `stage_result_s3_key: str`
  - `s3_endpoint: str` (`http://` or `https://`, non-empty host, stripped trailing `/`)
  - `s3_bucket: str`
  - `s3_access_key: SecretStr`
  - `s3_secret_key: SecretStr`
  - `s3_region: str = "us-east-1"`
  - `hf_home: str = "/models"`
  - `hf_hub_offline: bool = True`
  - `from_env(cls, env: Mapping[str, str] | None = None) -> ContainerEnvConfig`: validates all required env vars (`STAGE_SPEC_S3_KEY`, `STAGE_RESULT_s3_key`, `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`), never exposing secret values in raised errors.
- `VideoInputs(BaseModel)`:
  - `keyframe_s3_key: str` (validated with `validate_s3_key`)
- `VideoOutputs(BaseModel)`:
  - `clip_s3_key: str` (validated with `validate_s3_key`)
- `VideoStageSpec(BaseModel)` (`model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)`):
  - `model_validator(mode="before")`: recursively walks incoming payload and rejects any dict key (case-insensitive) in `FORBIDDEN_SPEC_KEYS` without leaking values.
  - Fields:
    - `run_id: str` (non-empty)
    - `stage: Literal["video"] = "video"`
    - `attempt: int = Field(default=1, ge=1)`
    - `scene_number: int = Field(..., ge=1)`
    - `model_tier: VideoModelTier = VideoModelTier.WAN22_A14B` (validator runs `resolve_model_tier` if str)
    - `model_id: str | None = None`
    - `prompt: str` (non-empty)
    - `negative_prompt: str = "blurry, distorted, low quality, text overlay, watermark, static frame"`
    - `width: int = TARGET_WIDTH` (must equal `720`)
    - `height: int = TARGET_HEIGHT` (must equal `1280`)
    - `num_inference_steps: int = DEFAULT_INFERENCE_STEPS` (must satisfy `30 <= v <= 50`)
    - `num_frames: int = DEFAULT_NUM_FRAMES` (must satisfy `v >= 17` and `(v - 1) % 4 == 0`)
    - `fps: int = DEFAULT_FPS` (must satisfy `8 <= v <= 60`)
    - `guidance_scale: float = DEFAULT_GUIDANCE_SCALE` (must be `> 0.0` and finite)
    - `seed: int = Field(default=42, ge=0)`
    - `precision: Literal["bf16", "fp8"] = "bf16"`
    - `force_regenerate: bool = False`
    - `lora_weights: str | None = None` (validator rejects any non-empty string: step-distillation LoRAs are prohibited)
    - `progress_interval_sec: float = DEFAULT_PROGRESS_INTERVAL_SEC` (must satisfy `0.0 < v <= 15.0`)
    - `inputs: VideoInputs`
    - `outputs: VideoOutputs`
    - `brand_tokens: dict[str, Any] = Field(default_factory=dict)`
  - Method `resolved_model_id(self) -> str`: returns `self.model_id` if non-empty else `default_model_id_for_tier(self.model_tier)`.
- `OutputArtifactMeta(BaseModel)`:
  - `key: str`, `sha256: str`, `size_bytes: int`
- `StageResultManifest(BaseModel)`:
  - `exit_code: int`, `duration_seconds: float`, `peak_memory_gib: float`, `model_used: str`, `checkpoint_hit: bool = False`, `outputs: dict[str, OutputArtifactMeta]`

### 4.4 Object Store, Image Prep & MP4 Encoding

- `ObjectStore(Protocol)`:
  - `head_object(self, key: str) -> OutputArtifactMeta | None`
  - `get_bytes(self, key: str) -> bytes`
  - `put_bytes(self, key: str, data: bytes, content_type: str, metadata: Mapping[str, str] | None = None) -> OutputArtifactMeta`
- `Boto3ObjectStore`:
  - Uses path-style `s3v4` boto3 client (`Config(signature_version="s3v4", s3={"addressing_style": "path"}, ...)`).
  - `head_object`: returns `None` if object does not exist (`NoSuchKey`, `404`, `NotFound`), raises `VideoUnavailableError(69)` on transport/auth/endpoint errors; returns `OutputArtifactMeta(key=key, sha256=metadata.get("sha256", ""), size_bytes=content_length)`.
  - `get_bytes`: maps missing key -> `VideoDataError(65)` and S3/network failures -> `VideoUnavailableError(69)`.
  - `put_bytes`: computes SHA-256 hex digest of `data`, includes `sha256` in S3 object metadata, uploads, and returns `OutputArtifactMeta`. Maps failures -> `VideoUnavailableError(69)`. Never logs credentials.
- `prepare_keyframe_image(png_bytes: bytes, target_width: int = TARGET_WIDTH, target_height: int = TARGET_HEIGHT) -> Image.Image`:
  - **Pre-conditions:** `png_bytes` is non-empty encoded image bytes; `target_width == 720`, `target_height == 1280`.
  - **Post-conditions:** Decodes image via Pillow (`Image.open`), calls `.load()`, converts to `"RGB"`, scales preserving aspect ratio to cover `(target_width, target_height)` with `Resampling.LANCZOS` and center-crops to exact `(720, 1280)`. Raises `VideoDataError(65)` on empty/corrupt image bytes.
- `encode_frames_to_mp4(frames: Sequence[npt.NDArray[np.uint8]], output_path: Path, fps: int = DEFAULT_FPS, ffmpeg_bin: str = "ffmpeg") -> bytes`:
  - **Pre-conditions:** `frames` is non-empty; every frame is a `uint8` `np.ndarray` of shape `(TARGET_HEIGHT, TARGET_WIDTH, 3)` (`(1280, 720, 3)`); `fps > 0`.
  - **Post-conditions:** Invokes `[ffmpeg_bin, "-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-f", "rawvideo", "-vcodec", "rawvideo", "-pix_fmt", "rgb24", "-s", f"{TARGET_WIDTH}x{TARGET_HEIGHT}", "-r", str(fps), "-i", "pipe:0", "-an", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "18", "-preset", "medium", "-movflags", "+faststart", str(output_path)]` writing concatenated raw bytes to `stdin`. Reads and returns non-empty `.mp4` bytes. Missing `ffmpeg` binary (`FileNotFoundError`) -> `VideoUnavailableError(69)`; empty/invalid frames or ffmpeg non-zero exit -> `VideoDataError(65)`.

### 4.5 Wan2.2 Backend & Pipeline Execution

- `VideoBackend(Protocol)`:
  - `@property def model_id(self) -> str: ...`
  - `def animate(self, keyframe: Image.Image, spec: VideoStageSpec, reporter: ProgressReporter) -> list[npt.NDArray[np.uint8]]: ...`
  - `def peak_memory_gib(self) -> float: ...`
- `Wan22DiffusersBackend`:
  - Lazily imports `torch` and `diffusers` (`AutoencoderKLWan`, `WanImageToVideoPipeline`) inside `animate(...)` only.
  - Loads model from `spec.resolved_model_id()` with `cache_dir=env_cfg.hf_home`, `local_files_only=env_cfg.hf_hub_offline`, `torch_dtype=torch.bfloat16` (and handles `precision == "fp8"` if supported).
  - Runs inference with `image=keyframe`, `prompt=spec.prompt`, `negative_prompt=spec.negative_prompt`, `height=spec.height` (`1280`), `width=spec.width` (`720`), `num_frames=spec.num_frames`, `num_inference_steps=spec.num_inference_steps` (`30..50`), `guidance_scale=spec.guidance_scale`, `generator=torch.Generator(device=device).manual_seed(spec.seed)`, `callback_on_step_end=reporter.make_diffusers_callback(spec.num_inference_steps)`, `output_type="np"`.
  - Normalizes output frames to `list[np.ndarray]` of `uint8` shape `(1280, 720, 3)`.
  - Wraps execution in `try ... except Exception as exc`: if `is_oom_error(exc)`, attempts `torch.cuda.empty_cache()` defensively and raises `VideoOOMError(..., exit_code=EXIT_OOM)`. Missing local weights or runtime load failure -> `VideoUnavailableError(EXIT_UNAVAILABLE)`.
- `VideoAnimatorPipeline`:
  - Constructor accepts `store: ObjectStore`, `backend_factory: Callable[[VideoStageSpec, ContainerEnvConfig], VideoBackend]`, `ffmpeg_bin: str = "ffmpeg"`, `stream: TextIO | None = None`, `clock: Callable[[], float] | None = None`.
  - `run(self, env_cfg: ContainerEnvConfig, spec: VideoStageSpec, work_dir: Path) -> StageResultManifest`:
    1. Creates and enters `ProgressReporter(scene=spec.scene_number, interval_sec=spec.progress_interval_sec, stream=self._stream, clock=self._clock)` (with background heartbeat active).
    2. **S3 Scene Checkpointing:** If `not spec.force_regenerate`, checks `existing = self._store.head_object(spec.outputs.clip_s3_key)`. If `existing is not None and existing.size_bytes > 0`:
       - If `existing.sha256` is not a valid 64-char hex digest, downloads `self._store.get_bytes(spec.outputs.clip_s3_key)` and computes exact `sha256` and `size_bytes`.
       - Emits forced progress (`step=spec.num_inference_steps, total_steps=spec.num_inference_steps, message="scene checkpoint hit"`, `force=True`).
       - Builds `StageResultManifest(exit_code=EXIT_OK, duration_seconds=..., peak_memory_gib=reporter.peak_memory_gib, model_used=spec.resolved_model_id(), checkpoint_hit=True, outputs={"clip": verified_meta})`, uploads it to `env_cfg.stage_result_s3_key`, and returns WITHOUT invoking `backend_factory` or `animate()`.
    3. Downloads `spec.inputs.keyframe_s3_key`, calls `prepare_keyframe_image(...)`, emits forced progress (`step=0, total_steps=spec.num_inference_steps, message="keyframe prepared"`, `force=True`).
    4. Instantiates `backend = self._backend_factory(spec, env_cfg)` and calls `frames = backend.animate(keyframe, spec, reporter)` (converting any `is_oom_error(exc)` to `VideoOOMError`).
    5. Encodes `frames` with `encode_frames_to_mp4(frames, work_dir / f"scene_{spec.scene_number:02d}.mp4", fps=spec.fps, ffmpeg_bin=self._ffmpeg_bin)`.
    6. Uploads `.mp4` clip to `spec.outputs.clip_s3_key` FIRST (`content_type="video/mp4"`, `metadata={"sha256": sha256_hex}`).
    7. Builds `StageResultManifest(exit_code=EXIT_OK, duration_seconds=..., peak_memory_gib=max(reporter.peak_memory_gib, backend.peak_memory_gib()), model_used=backend.model_id, checkpoint_hit=False, outputs={"clip": clip_meta})` and uploads JSON to `env_cfg.stage_result_s3_key` LAST.
    8. Emits final forced progress (`step=spec.num_inference_steps, total_steps=spec.num_inference_steps, message="scene video complete"`, `force=True`) and returns the manifest.
- `run_from_env(...) -> int` and `main(argv: Sequence[str] | None = None) -> int`:
  - Loads `ContainerEnvConfig.from_env(...)`, constructs `Boto3ObjectStore` (or uses injected store/backend factory in tests), fetches and validates `VideoStageSpec` from `stage_spec_s3_key`, runs `VideoAnimatorPipeline` inside a `tempfile.TemporaryDirectory()`.
  - Returns exact exit codes:
    - `0` on success
    - `75` on `VideoOOMError` or `is_oom_error(exc)`
    - `65` on `VideoDataError`, `ConfigValidationError`, `ValidationError`, or invalid JSON
    - `69` on `VideoUnavailableError` or unexpected infrastructure errors (writing secret-free diagnostic line to `stderr`).

---

## 5. Unit Test Suite (`ml/video/tests/test_animator.py`)

Fast (`< 5s`), deterministic CPU-only `pytest` suite covering:
1. **Static AST & Hygiene Guards:**
   - AST scan of `ml/video/src/yt_video/*.py` and `ml/video/tests/test_animator.py` verifying zero relative imports (`level > 0`) and zero top-level imports of `torch`, `diffusers`, `transformers`, `accelerate`, `safetensors`, `einops`, `ftfy`, `imageio`, `imageio_ffmpeg`.
   - Zero emojis across `ml/video/src/` and `ml/video/tests/`.
   - `ml/video/Dockerfile.arm64` checks (`FROM ghcr.io/paulojauregui/youtube-factory-ml-base:cuda13.0-arm64`, `USER 10001:10001`, `HF_HUB_OFFLINE=1`, `ENTRYPOINT ["python3", "-m", "yt_video.animator"]`).
2. **Progress Reporter (`yt_video/progress.py`):**
   - `ProgressEvent` serializes single-line JSON with exact Go-compatible fields (`type`, `stage`, `scene`, `step`, `total_steps`, `mem_gib`, `elapsed_sec`, `message`) and strips newlines/tabs.
   - `interval_sec > 15.0` or `<= 0.0` raises `ValueError`.
   - Throttling suppresses intermediate calls inside interval while forcing step 1, final step, and elapsed `>= interval_sec`.
   - Background heartbeat thread emits JSON progress automatically when idle longer than a short test interval (e.g., `0.05s`) and stops cleanly on context exit.
   - `make_diffusers_callback` drives step progress accurately and passes through `callback_kwargs`.
3. **Config & Spec Validation:**
   - `ContainerEnvConfig.from_env` validates env vars and never leaks `S3_ACCESS_KEY` or `S3_SECRET_KEY` in errors.
   - `VideoStageSpec` enforces `width == 720`, `height == 1280`, `30 <= num_inference_steps <= 50`, `(num_frames - 1) % 4 == 0`, rejects `lora_weights`, rejects `FORBIDDEN_SPEC_KEYS`, and resolves both `Wan2.2-A14B` and `Wan2.2-TI2V-5B`.
4. **Keyframe Prep & Real `ffmpeg` Encoding:**
   - Converts `1080x1920` PNG to exact `(720, 1280)` RGB `Image.Image`; corrupt PNG raises `VideoDataError` (`65`).
   - Encodes synthetic `(1280, 720, 3)` frames via real `ffmpeg` into `.mp4`, verifies `ffprobe` reports `width=720`, `height=1280`, `codec_name=h264`; missing `ffmpeg` raises `VideoUnavailableError` (`69`).
5. **S3 Scene Checkpointing & Upload Order:**
   - Miss path invokes backend (`Wan2.2-A14B` and `Wan2.2-TI2V-5B`), uploads `.mp4` clip BEFORE `stage_result.json`, verifies SHA-256 checksum & `size_bytes`, and emits JSON progress records.
   - Checkpoint hit skips backend (`animate` call count == 0), uploads `stage_result.json` with `checkpoint_hit=True` and verified SHA-256.
   - `force_regenerate=True` ignores existing clip and re-renders.
6. **OOM Classification & Standardized Exit Codes:**
   - Synthetic `class OutOfMemoryError(RuntimeError): pass` raised inside `animate()` causes `run_from_env` / `main` to return `75` without uploading `stage_result.json`.
   - Chained `RuntimeError("CUDA out of memory")` returns `75`.
   - Invalid spec (`num_inference_steps=20` or `lora_weights="fast.safetensors"`) or corrupt PNG returns `65`.
   - S3 transport error returns `69`.
   - Secret credentials never appear in stdout, stderr, or uploaded manifests.
