"""Unit tests for the thumbnail generator: scrim, headline layout, branding.

Pre-conditions: no network, no object store and no torch/transformers weights are
    required; every external dependency is replaced by an in-module double.
Post-conditions: each test asserts a single documented behaviour of the image
    stage (geometry, branding, key ordering, progress events, exit codes and
    secret hygiene) and leaves no files, sockets or global state behind.
"""

from __future__ import annotations

import hashlib
import io
import json
import sys
import types
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import pytest
from PIL import Image
from pydantic import SecretStr

from yt_image.generator import (
    DEFAULT_MODEL_FLUX2_KLEIN,
    EXIT_DATA_ERROR,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    ContainerEnvConfig,
    FluxDiffusersBackend,
    ImageBackend,
    ImageDataError,
    ImageOutOfMemoryError,
    ImageStageSpec,
    ImageTransientError,
    ObjectStore,
    OutputArtifactMeta,
    ProgressEvent,
    StageResultPayload,
    compose_flux_prompt,
    is_oom_error,
    resolve_hf_cache_dir,
    run_cli,
)
from yt_image.thumbnail import (
    BADGE_MAX_HEIGHT,
    BADGE_X,
    BADGE_Y,
    CANVAS_HEIGHT,
    CANVAS_WIDTH,
    FONT_SIZE_MAX,
    FONT_SIZE_MIN,
    SAFE_BOX_X_MAX,
    SAFE_BOX_X_MIN,
    SAFE_BOX_Y_MAX,
    SAFE_BOX_Y_MIN,
    SCRIM_END_Y,
    SCRIM_MAX_ALPHA,
    SCRIM_START_Y,
    ThumbnailBrandStyle,
    apply_dark_gradient_scrim,
    build_scrim_overlay,
    layout_headline,
    render_thumbnail,
    render_thumbnail_bytes,
)

# Mirrors the seven brand blocks declared in config/channels.yaml.
CHANNEL_BRAND_TOKENS: dict[str, dict[str, str]] = {
    "history": {
        "font_family": "Cinzel",
        "font_file": "Cinzel-Bold.ttf",
        "primary_color": "#F5E6C8",
        "active_word_color": "#D4AF37",
        "series_badge_label": "ARCHIVES",
        "flux_style_anchor": (
            "35mm archival celluloid film grain, chiaroscuro candlelight, "
            "museum oil painting realism, warm sepia shadows"
        ),
    },
    "tech-news": {
        "font_family": "Space Grotesk",
        "font_file": "SpaceGrotesk-Bold.ttf",
        "primary_color": "#F4F4F6",
        "active_word_color": "#38BDF8",
        "series_badge_label": "SILICON BRIEF",
        "flux_style_anchor": (
            "clean studio product macro photography, anodized aluminum and glass "
            "reflections, crisp cyan rim lighting"
        ),
    },
    "stock-market": {
        "font_family": "IBM Plex Sans",
        "font_file": "IBMPlexSans-Bold.ttf",
        "primary_color": "#F4F4F6",
        "active_word_color": "#4ADE80",
        "series_badge_label": "MARKET DESK",
        "flux_style_anchor": (
            "editorial financial photography, trading floor glass architecture, "
            "high-contrast neutral daylight, sharp depth of field"
        ),
    },
    "celebrity": {
        "font_family": "Outfit",
        "font_file": "Outfit-ExtraBold.ttf",
        "primary_color": "#FFF7ED",
        "active_word_color": "#FB7185",
        "series_badge_label": "SPOTLIGHT",
        "flux_style_anchor": (
            "high-contrast editorial flash photography, red carpet bokeh "
            "spotlights, glossy magazine aesthetic"
        ),
    },
    "politics-laws": {
        "font_family": "Libre Baskerville",
        "font_file": "LibreBaskerville-Bold.ttf",
        "primary_color": "#F8FAFC",
        "active_word_color": "#FBBF24",
        "series_badge_label": "CIVIC DOCKET",
        "flux_style_anchor": (
            "photojournalistic documentary lens, neoclassical marble courthouse "
            "lighting, muted desaturated contrast"
        ),
    },
    "science": {
        "font_family": "Plus Jakarta Sans",
        "font_file": "PlusJakartaSans-ExtraBold.ttf",
        "primary_color": "#F0FDFA",
        "active_word_color": "#2DD4BF",
        "series_badge_label": "LAB SIGNAL",
        "flux_style_anchor": (
            "JWST deep-space astrophotography and electron microscope macro "
            "realism, bioluminescent cyan accents, obsidian blacks"
        ),
    },
    "true-crime": {
        "font_family": "Oswald",
        "font_file": "Oswald-Bold.ttf",
        "primary_color": "#F4F4F5",
        "active_word_color": "#EF4444",
        "series_badge_label": "CASE FILE",
        "flux_style_anchor": (
            "16mm crime documentary bleach-bypass, harsh sodium-vapor streetlight "
            "shadows, rain-slicked asphalt"
        ),
    },
}

CANVAS_SIZE: tuple[int, int] = (CANVAS_WIDTH, CANVAS_HEIGHT)
SAFE_WIDTH: int = SAFE_BOX_X_MAX - SAFE_BOX_X_MIN
SAFE_HEIGHT: int = SAFE_BOX_Y_MAX - SAFE_BOX_Y_MIN
EXTREME_HEADLINE: str = " ".join(f"OVERWHELMINGLYLONGWORD{i:02d}" for i in range(25))
UNBREAKABLE_TOKEN: str = "U" * 45
MEDIUM_HEADLINE: str = "THE FED JUST MOVED RATE MARKETS IN A WAY NOBODY SAW COMING"


def _alpha_at(scrim: Image.Image, y: int) -> int:
    """Read the scrim alpha for row ``y`` at the left edge.

    Pre-conditions: ``scrim`` is RGBA and ``0 <= y < scrim.height``.
    Post-conditions: returns an int in ``[0, 255]``.
    """

    pixel = cast("tuple[int, ...]", scrim.getpixel((0, y)))
    return int(pixel[3])


def _rgba_at(image: Image.Image, y: int) -> tuple[int, int, int, int]:
    """Read the RGBA pixel at the left edge of row ``y``.

    Pre-conditions: ``image`` is RGBA and ``0 <= y < image.height``.
    Post-conditions: returns a 4-tuple of ints in ``[0, 255]``.
    """

    pixel = cast("tuple[int, ...]", image.getpixel((0, y)))
    return (int(pixel[0]), int(pixel[1]), int(pixel[2]), int(pixel[3]))


def test_scrim_overlay_alpha_profile_and_white_image_darkening() -> None:
    """Verify the scrim ramp profile and its darkening of a white canvas.

    Pre-conditions: scrim constants are exported and describe a 1080x1920 ramp.
    Post-conditions: rows up to SCRIM_START_Y are transparent, the ramp is
    monotonic and saturates at SCRIM_MAX_ALPHA; white stays white above it.
    """

    scrim = build_scrim_overlay()
    assert scrim.mode == "RGBA"
    assert scrim.size == CANVAS_SIZE
    assert SCRIM_MAX_ALPHA == 219

    for y in (0, SCRIM_START_Y - 1, SCRIM_START_Y):
        assert _alpha_at(scrim, y) == 0

    ramp = [_alpha_at(scrim, y) for y in range(SCRIM_START_Y, SCRIM_END_Y + 1)]
    pairs = zip(ramp, ramp[1:], strict=False)
    assert all(later >= earlier for earlier, later in pairs)
    assert _alpha_at(scrim, SCRIM_END_Y) == SCRIM_MAX_ALPHA
    assert _alpha_at(scrim, CANVAS_SIZE[1] - 1) == SCRIM_MAX_ALPHA

    white = Image.new("RGB", CANVAS_SIZE, (255, 255, 255))
    darkened = apply_dark_gradient_scrim(white)
    assert _rgba_at(darkened, 100) == (255, 255, 255, 255)
    assert max(_rgba_at(darkened, 1700)[:3]) <= 48

    tiny = Image.new("RGB", (720, 1280), (255, 255, 255))
    try:
        apply_dark_gradient_scrim(tiny)
    except ValueError:
        pass
    else:
        raise AssertionError("apply_dark_gradient_scrim must reject 720x1280 input")


def test_layout_headline_greedy_wrap_and_overflow_clamping() -> None:
    """Verify greedy wrapping, font-size clamping and overflow truncation.

    Pre-conditions: layout constants are exported from yt_image.thumbnail.
    Post-conditions: every layout fits the safe box in at most 3 lines and
    pathological input is truncated with a trailing ellipsis.
    """

    style = ThumbnailBrandStyle.model_validate(CHANNEL_BRAND_TOKENS["stock-market"])

    short = layout_headline("FED RATE SHOCK", style)
    assert short.font_size == FONT_SIZE_MAX
    assert short.truncated is False
    assert len(short.lines) <= 3

    medium = layout_headline(MEDIUM_HEADLINE, style)
    assert len(medium.lines) <= 3
    assert FONT_SIZE_MIN <= medium.font_size <= FONT_SIZE_MAX
    assert medium.total_width <= SAFE_WIDTH
    assert medium.total_height <= SAFE_HEIGHT

    for headline in (EXTREME_HEADLINE, UNBREAKABLE_TOKEN):
        layout = layout_headline(headline, style)
        assert layout.truncated is True
        assert len(layout.lines) <= 3
        assert "..." in layout.lines[-1]
        assert layout.total_width <= 888
        assert layout.total_height <= 320


def test_render_thumbnail_safe_zones_and_series_badge() -> None:
    """Verify headline and badge geometry stay inside the declared safe boxes.

    Pre-conditions: a valid brand style with emphasis words and a badge label.
    Post-conditions: the headline bbox sits in the safe box, the badge bbox is
    anchored at BADGE_X/BADGE_Y, and it is suppressed for a blank label.
    """

    tokens = CHANNEL_BRAND_TOKENS["stock-market"]
    style = ThumbnailBrandStyle.model_validate(tokens)
    base = Image.new("RGB", CANVAS_SIZE, (30, 40, 60))

    _, report = render_thumbnail(
        base,
        "MARKETS CRASH AS YIELD SPIKE",
        style,
        emphasis_words=["CRASH"],
    )
    x0, y0, x1, y1 = report.headline_bbox
    assert x0 >= SAFE_BOX_X_MIN
    assert x1 <= SAFE_BOX_X_MAX
    assert y0 >= SAFE_BOX_Y_MIN
    assert y1 <= SAFE_BOX_Y_MAX

    badge = report.badge_bbox
    assert badge is not None
    badge_x0, badge_y0, badge_x1, badge_y1 = badge
    assert badge_x0 == BADGE_X
    assert badge_y0 == BADGE_Y
    assert badge_y1 - badge_y0 <= BADGE_MAX_HEIGHT
    assert badge_x0 >= 72
    assert badge_y0 >= 220
    assert badge_x1 <= SAFE_BOX_X_MAX

    bare_style = style.model_copy(update={"series_badge_label": ""})
    _, bare = render_thumbnail(
        base,
        "MARKETS CRASH AS YIELD SPIKE",
        bare_style,
        emphasis_words=["CRASH"],
    )
    assert bare.badge_bbox is None


def test_all_seven_channels_distinct_tokens_and_thumbnail_render() -> None:
    """Verify the seven channels are distinct and each renders a valid PNG.

    Pre-conditions: CHANNEL_BRAND_TOKENS holds the seven config/channels.yaml ids.
    Post-conditions: tokens are unique per channel, the Flux anchor is injected
    once, and PNG bytes decode to a 1080x1920 RGB thumbnail.
    """

    assert len(CHANNEL_BRAND_TOKENS) == 7
    for key in (
        "flux_style_anchor",
        "font_file",
        "active_word_color",
        "series_badge_label",
    ):
        values = [tokens[key] for tokens in CHANNEL_BRAND_TOKENS.values()]
        assert len(set(values)) == 7

    base = Image.new("RGB", CANVAS_SIZE, (24, 28, 36))
    for channel, tokens in CHANNEL_BRAND_TOKENS.items():
        style = ThumbnailBrandStyle.model_validate(tokens)
        anchor = tokens["flux_style_anchor"]

        composed = compose_flux_prompt("a lone figure before an ancient ruin", anchor)
        assert anchor in composed
        assert compose_flux_prompt(composed, anchor).count(anchor) == 1

        payload, report = render_thumbnail_bytes(
            base,
            f"{channel.upper()} SIGNAL DETECTED",
            style,
            emphasis_words=[],
        )
        assert payload[:8] == b"\x89PNG\r\n\x1a\n"
        decoded = Image.open(io.BytesIO(payload))
        decoded.load()
        assert decoded.size == CANVAS_SIZE
        assert decoded.mode == "RGB"
        assert report.width == CANVAS_WIDTH
        assert report.height == CANVAS_HEIGHT


_SPEC_KEY: str = "runs/r1/spec.json"
_RESULT_KEY: str = "runs/r1/result.json"
_SCRIPT_KEY: str = "runs/r1/script.json"
_ACCESS_KEY: str = "AKIA_SUPER_SECRET_TEST"
_SECRET_KEY: str = "SECRET_KEY_MUST_NOT_LEAK"
_KEYFRAME_01: str = "keyframes/scene_01_v1.png"
_KEYFRAME_02: str = "keyframes/scene_02_v1.png"
_THUMBNAIL_KEY: str = "thumbnail_v1.png"


class _InMemoryObjectStore:
    """Deterministic ObjectStore double that records every upload.

    Pre-conditions: callers seed `objects` before running the stage.
    Post-conditions: `put_order` mirrors upload sequencing and `fail_put_keys`
        forces retryable faults without touching real storage.
    """

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.put_order: list[str] = []
        self.fail_put_keys: set[str] = set()

    def get_bytes(self, key: str) -> bytes:
        """Read one object payload.

        Pre-conditions: `key` is a relative object key.
        Post-conditions: returns the stored bytes, or raises ImageDataError when
            the object is absent.
        """

        try:
            return self.objects[key]
        except KeyError as exc:
            raise ImageDataError(f"missing object: {key}") from exc

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Store one payload and record its integrity metadata.

        Pre-conditions: `data` is the final serialised artifact and
            `content_type` is a valid MIME type.
        Post-conditions: raises ImageTransientError for `fail_put_keys` without
            storing; otherwise stores, appends to `put_order` and returns the meta.
        """

        if key in self.fail_put_keys:
            raise ImageTransientError(f"transient upload fault for {key}")
        self.objects[key] = data
        self.put_order.append(key)
        return OutputArtifactMeta(
            key=key,
            sha256=hashlib.sha256(data).hexdigest(),
            size_bytes=len(data),
        )


class _FakeImageBackend:
    """Backend double returning solid canvases and reporting fixed memory.

    Pre-conditions: `size` matches the requested geometry unless a mismatch is
        being asserted; `error` is None for the happy path.
    Post-conditions: `calls` records every generation request in call order.
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.size: tuple[int, int] = CANVAS_SIZE
        self.error: Exception | None = None

    @property
    def model_id(self) -> str:
        """Return the pinned FLUX.2 [klein] identifier.

        Pre-conditions: none.
        Post-conditions: returns `DEFAULT_MODEL_FLUX2_KLEIN` unchanged and records
            no call.
        """

        return DEFAULT_MODEL_FLUX2_KLEIN

    def generate_image(
        self,
        prompt: str,
        width: int,
        height: int,
        seed: int,
        num_inference_steps: int,
        guidance_scale: float,
    ) -> Image.Image:
        """Produce a deterministic RGB canvas.

        Pre-conditions: `prompt` is non-empty and width/height are the spec geometry.
        Post-conditions: appends the request to `calls`, raises `self.error` when
            set, else returns a CANVAS_SIZE RGB image filled with a constant colour.
        """

        self.calls.append(
            {
                "prompt": prompt,
                "width": width,
                "height": height,
                "seed": seed,
                "num_inference_steps": num_inference_steps,
                "guidance_scale": guidance_scale,
            }
        )
        if self.error is not None:
            raise self.error
        return Image.new("RGB", self.size, (32, 64, 96))

    def peak_memory_gib(self) -> float:
        """Report a stable peak allocation figure.

        Pre-conditions: none.
        Post-conditions: returns the fixed 12.8 GiB figure without recording a call.
        """

        return 12.8

    def current_memory_gib(self) -> float:
        """Report a stable current allocation figure.

        Pre-conditions: none.
        Post-conditions: returns the fixed 11.4 GiB figure without recording a call.
        """

        return 11.4


class OutOfMemoryError(Exception):
    """Vendor-shaped OOM type recognised only by its class name.

    Pre-conditions: raised only inside the fake backend, and named exactly like
        `torch.cuda.OutOfMemoryError`.
    Post-conditions: `is_oom_error` classifies it without message matching.
    """


def _base_env() -> dict[str, str]:
    """Build the minimal container environment mapping.

    Pre-conditions: none.
    Post-conditions: returns all six required variables with test credentials that
        the secret-hygiene assertions scan for.
    """

    return {
        "STAGE_SPEC_S3_KEY": _SPEC_KEY,
        "STAGE_RESULT_S3_KEY": _RESULT_KEY,
        "S3_ENDPOINT": "http://127.0.0.1:8333",
        "S3_BUCKET": "youtube-factory",
        "S3_ACCESS_KEY": _ACCESS_KEY,
        "S3_SECRET_KEY": _SECRET_KEY,
    }


def _base_spec(**overrides: Any) -> dict[str, Any]:
    """Build a runnable stage spec document.

    Pre-conditions: overrides are top-level spec field names.
    Post-conditions: returns a JSON-ready spec for run r1 with the history brand
        tokens and versioned keyframe output keys.
    """

    spec: dict[str, Any] = {
        "run_id": "r1",
        "stage": "image",
        "attempt": 1,
        "inputs": {"script_s3_key": _SCRIPT_KEY},
        "outputs": {
            "thumbnail_s3_key": _THUMBNAIL_KEY,
            "keyframes_prefix_s3_key": "keyframes",
            "keyframe_version": 1,
        },
        "model_tier": "flux2_klein",
        "seed": 42,
        "brand_tokens": dict(CHANNEL_BRAND_TOKENS["history"]),
    }
    spec.update(overrides)
    return spec


def _base_script() -> dict[str, Any]:
    """Build the upstream short script document.

    Pre-conditions: none.
    Post-conditions: returns two numbered scenes plus hook and thumbnail prompt.
    """

    return {
        "title": "THE SILENT ARCHIVE",
        "hook": "THE ARCHIVE WENT SILENT",
        "thumbnail_prompt": "a dust-covered ledger opened under candlelight",
        "scenes": [
            {
                "scene_number": 1,
                "visual_prompt": "a lone curator unlocking a brass gate",
                "narration": "Someone sealed the vault in nineteen sixty-one.",
                "duration_sec": 6,
            },
            {
                "scene_number": 2,
                "visual_prompt": "rows of reel-to-reel tape inside a concrete vault",
                "narration": "Every reel still carries a voice nobody played back.",
                "duration_sec": 7,
            },
        ],
    }


def _seed(store: _InMemoryObjectStore, spec: dict[str, Any], script: dict[str, Any]) -> None:
    """Publish the spec and script documents the runner must read.

    Pre-conditions: `store` is freshly constructed; both payloads are JSON-ready.
    Post-conditions: the spec sits at `_SPEC_KEY` and the script at the spec's
        declared `inputs.script_s3_key`.
    """

    store.objects[_SPEC_KEY] = json.dumps(spec).encode("utf-8")
    script_key = str(spec["inputs"]["script_s3_key"])
    store.objects[script_key] = json.dumps(script).encode("utf-8")


def _invoke(
    store: _InMemoryObjectStore,
    backend: _FakeImageBackend,
    env: Mapping[str, str] | None = None,
) -> tuple[int, str, str]:
    """Run the CLI against the doubles and capture both streams.

    Pre-conditions: `store` holds every object the stage reads.
    Post-conditions: returns (exit_code, stdout_text, stderr_text) without ever
        constructing a boto3 client or loading torch.
    """

    out = io.StringIO()
    err = io.StringIO()
    def store_factory(_cfg: ContainerEnvConfig) -> ObjectStore:
        """Build the object store for this run.

        Pre-conditions: none.
        Post-conditions: returns the seeded `store` double regardless of config.
        """

        return store

    def backend_factory(_spec: ImageStageSpec, _cfg: ContainerEnvConfig) -> ImageBackend:
        """Build the image backend for this run.

        Pre-conditions: none.
        Post-conditions: returns the scripted `backend` double regardless of spec.
        """

        return backend

    code = run_cli(
        env=_base_env() if env is None else env,
        store_factory=store_factory,
        backend_factory=backend_factory,
        stdout=out,
        stderr=err,
    )
    return code, out.getvalue(), err.getvalue()


def _assert_no_secrets(stdout_text: str, stderr_text: str, objects: Mapping[str, bytes]) -> None:
    """Assert credential values never leak into logs or stored artifacts.

    Pre-conditions: `objects` maps keys to their exact uploaded payloads.
    Post-conditions: raises AssertionError if either test credential appears in
        the streams or in any object bytes.
    """

    for secret in (_ACCESS_KEY, _SECRET_KEY):
        assert secret not in stdout_text
        assert secret not in stderr_text
        for key, payload in objects.items():
            assert secret.encode("utf-8") not in payload, key


def test_runner_and_cli_end_to_end_uploads_and_progress() -> None:
    """Verify a full two-scene plus thumbnail run, upload order and progress.

    Pre-conditions: the store holds a valid spec and two-scene script.
    Post-conditions: EXIT_OK with empty stderr, three PNGs then the result
        document uploaded last, matching integrity records, and three parseable
        ProgressEvent lines ending with the thumbnail step at scene 0.
    """

    store = _InMemoryObjectStore()
    backend = _FakeImageBackend()
    _seed(store, _base_spec(), _base_script())

    code, out, err = _invoke(store, backend)
    assert code == EXIT_OK
    assert err == ""

    anchor = CHANNEL_BRAND_TOKENS["history"]["flux_style_anchor"]
    assert len(backend.calls) == 3
    assert all(anchor in call["prompt"] for call in backend.calls)
    assert all(call["width"] == CANVAS_WIDTH for call in backend.calls)
    assert all(call["height"] == CANVAS_HEIGHT for call in backend.calls)

    assert store.put_order == [_KEYFRAME_01, _KEYFRAME_02, _THUMBNAIL_KEY, _RESULT_KEY]
    assert store.put_order[-1] == _RESULT_KEY

    result_document = json.loads(store.objects[_RESULT_KEY].decode("utf-8"))
    payload = StageResultPayload.model_validate(result_document)
    assert payload.exit_code == EXIT_OK
    assert payload.model_used == backend.model_id == DEFAULT_MODEL_FLUX2_KLEIN
    assert payload.peak_memory_gib == 12.8
    assert set(payload.outputs) == {"keyframe_01", "keyframe_02", "thumbnail"}
    for meta in payload.outputs.values():
        assert meta.key in store.objects
        blob = store.objects[meta.key]
        assert meta.sha256 == hashlib.sha256(blob).hexdigest()
        assert meta.size_bytes == len(blob)
        decoded = Image.open(io.BytesIO(blob))
        decoded.load()
        assert decoded.size == CANVAS_SIZE
        assert decoded.mode == "RGB"

    lines = [line for line in out.splitlines() if line.strip()]
    assert len(lines) == 3
    events = [ProgressEvent.model_validate(json.loads(line)) for line in lines]
    assert [event.step for event in events] == [1, 2, 3]
    assert [event.scene for event in events] == [1, 2, 0]
    for event in events:
        assert event.type == "progress"
        assert event.stage == "image"
        assert event.total_steps == 3
        assert 1 <= event.step <= 3
        assert event.mem_gib == 11.4
    assert events[-1].scene == 0


def test_surgical_single_scene_regeneration_without_thumbnail() -> None:
    """Verify a surgical regeneration renders only the requested scene.

    Pre-conditions: the spec selects scene 2 and disables thumbnail rendering.
    Post-conditions: only the scene 02 keyframe and the result document are
        uploaded and the backend is invoked exactly once.
    """

    store = _InMemoryObjectStore()
    backend = _FakeImageBackend()
    _seed(store, _base_spec(scene_numbers=[2], render_thumbnail=False), _base_script())

    code, out, err = _invoke(store, backend)
    assert code == EXIT_OK
    assert err == ""
    assert store.put_order == [_KEYFRAME_02, _RESULT_KEY]
    assert _KEYFRAME_01 not in store.objects
    assert _THUMBNAIL_KEY not in store.objects
    assert len(backend.calls) == 1

    result_document = json.loads(store.objects[_RESULT_KEY].decode("utf-8"))
    payload = StageResultPayload.model_validate(result_document)
    assert set(payload.outputs) == {"keyframe_02"}

    lines = [line for line in out.splitlines() if line.strip()]
    assert len(lines) == 1
    event = ProgressEvent.model_validate(json.loads(lines[0]))
    assert event.scene == 2
    assert event.step == 1
    assert event.total_steps == 1


def test_cuda_oom_returns_exit_75() -> None:
    """Verify every OOM flavour maps to EXIT_OOM without uploading artifacts.

    Pre-conditions: the backend is primed with a message-based, vendor-typed,
        typed-error and chained-cause allocation failure in turn.
    Post-conditions: each run returns EXIT_OOM (75) and stores nothing.
    """

    chained = RuntimeError("pipeline step failed")
    chained.__cause__ = RuntimeError("CUDA out of memory. Tried to allocate 2.00 GiB")
    failures: list[Exception] = [
        RuntimeError("CUDA out of memory"),
        OutOfMemoryError("allocator refused the tensor"),
        ImageOutOfMemoryError("denoising exhausted the device"),
        chained,
    ]
    assert is_oom_error(chained) is True

    for failure in failures:
        store = _InMemoryObjectStore()
        backend = _FakeImageBackend()
        backend.error = failure
        _seed(store, _base_spec(), _base_script())

        code, _out, err = _invoke(store, backend)
        assert code == EXIT_OOM == 75, failure
        assert store.put_order == []
        assert _RESULT_KEY not in store.objects
        assert err != ""


def test_data_and_transient_error_exit_codes_and_secret_hygiene() -> None:
    """Verify data faults exit 65, transient faults 69, and secrets never leak.

    Pre-conditions: the store holds a valid spec and script; each branch injects
        one fault (missing env var, smuggled credential, bad geometry, S3 fault).
    Post-conditions: exit codes match the typed fault and no credential value
        reaches stdout, stderr or any uploaded object bytes.
    """

    missing_env = {name: value for name, value in _base_env().items() if name != "S3_SECRET_KEY"}
    store = _InMemoryObjectStore()
    code, out, err = _invoke(store, _FakeImageBackend(), env=missing_env)
    assert code == EXIT_DATA_ERROR == 65
    assert "S3_SECRET_KEY" in err
    assert out == ""
    _assert_no_secrets(out, err, store.objects)

    smuggled = _base_spec(brand_tokens=dict(CHANNEL_BRAND_TOKENS["history"], s3_secret_key="nope"))
    store = _InMemoryObjectStore()
    _seed(store, smuggled, _base_script())
    code, out, err = _invoke(store, _FakeImageBackend())
    assert code == EXIT_DATA_ERROR == 65
    assert out == ""
    _assert_no_secrets(out, err, store.objects)

    store = _InMemoryObjectStore()
    undersized = _FakeImageBackend()
    undersized.size = (512, 512)
    _seed(store, _base_spec(), _base_script())
    code, out, err = _invoke(store, undersized)
    assert code == EXIT_DATA_ERROR == 65
    assert out == ""
    assert store.put_order == []
    _assert_no_secrets(out, err, store.objects)

    store = _InMemoryObjectStore()
    store.fail_put_keys = {_RESULT_KEY}
    _seed(store, _base_spec(), _base_script())
    code, out, err = _invoke(store, _FakeImageBackend())
    assert code == EXIT_UNAVAILABLE == 69
    assert store.put_order == [_KEYFRAME_01, _KEYFRAME_02, _THUMBNAIL_KEY]
    _assert_no_secrets(out, err, store.objects)

    store = _InMemoryObjectStore()
    _seed(store, _base_spec(), _base_script())
    code, out, err = _invoke(store, _FakeImageBackend())
    assert code == EXIT_OK
    _assert_no_secrets(out, err, store.objects)


def test_lazy_gpu_imports_absent_on_cpu() -> None:
    """Verify the contract module stays importable without the GPU extras.

    Pre-conditions: the test process never imported torch or diffusers.
    Post-conditions: neither package nor any submodule appears in sys.modules.
    """

    heavy = [
        name
        for name in sys.modules
        if name == "torch"
        or name.startswith("torch.")
        or name == "diffusers"
        or name.startswith("diffusers.")
    ]
    assert heavy == []
    assert "torch" not in sys.modules
    assert "diffusers" not in sys.modules



def test_resolve_hf_cache_dir_and_flux2_klein_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Flux2KleinPipeline selection and <hf_home>/hub cache_dir resolution.

    Pre-conditions: fake torch and diffusers modules injected into sys.modules.
    Post-conditions: Flux2KleinPipeline is preferred for flux2_klein and cache_dir points to hub/.
    """
    assert resolve_hf_cache_dir(str(tmp_path)) == str(tmp_path)
    hub_dir = tmp_path / "hub"
    hub_dir.mkdir()
    assert resolve_hf_cache_dir(str(tmp_path)) == str(hub_dir)

    captured: dict[str, Any] = {}

    class _FakeFlux2KleinPipeline:
        @classmethod
        def from_pretrained(cls, model_id: str, **kwargs: Any) -> _FakeFlux2KleinPipeline:
            captured["model_id"] = model_id
            captured["kwargs"] = dict(kwargs)
            return cls()

        def to(self, _device: str) -> _FakeFlux2KleinPipeline:
            return self

    fake_torch = types.ModuleType("torch")
    fake_torch.bfloat16 = "bfloat16"  # type: ignore[attr-defined]
    fake_torch.cuda = types.SimpleNamespace(  # type: ignore[attr-defined]
        is_available=lambda: False,
        empty_cache=lambda: None,
    )
    fake_diffusers = types.ModuleType("diffusers")
    fake_diffusers.Flux2KleinPipeline = _FakeFlux2KleinPipeline  # type: ignore[attr-defined]
    fake_diffusers.Flux2Pipeline = object  # type: ignore[attr-defined]
    fake_diffusers.FluxPipeline = object  # type: ignore[attr-defined]
    fake_diffusers.DiffusionPipeline = object  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "torch", fake_torch)
    monkeypatch.setitem(sys.modules, "diffusers", fake_diffusers)

    env_cfg = ContainerEnvConfig(
        stage_spec_s3_key="runs/r/stage_spec.json",
        stage_result_s3_key="runs/r/stage_result.json",
        s3_endpoint="http://s3.local:8333",
        s3_bucket="yt",
        s3_access_key=SecretStr("ak"),
        s3_secret_key=SecretStr("sk"),
        hf_home=str(tmp_path),
    )
    spec = ImageStageSpec.model_validate(_base_spec())
    backend = FluxDiffusersBackend(spec, env_cfg)
    backend._ensure_loaded()

    assert captured["model_id"] == DEFAULT_MODEL_FLUX2_KLEIN
    assert captured["kwargs"]["cache_dir"] == str(hub_dir)
def test_flux_backend_aligns_width_to_16_and_fits_exact_canvas(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[dict[str, Any]] = []
    returned_sizes: list[tuple[int, int]] = [(1088, 1920), (1072, 1920)]

    class _NoGrad:
        def __enter__(self) -> None:
            return None

        def __exit__(self, *_args: Any) -> None:
            return None

    class _FakeFlux2KleinPipeline:
        @classmethod
        def from_pretrained(cls, _model_id: str, **_kwargs: Any) -> _FakeFlux2KleinPipeline:
            return cls()

        def to(self, _device: str) -> _FakeFlux2KleinPipeline:
            return self

        def __call__(self, **kwargs: Any) -> Any:
            calls.append(dict(kwargs))
            out_w, out_h = returned_sizes.pop(0)
            return types.SimpleNamespace(
                images=[Image.new("RGB", (out_w, out_h), color=(24, 48, 72))]
            )

    fake_torch = types.ModuleType("torch")
    fake_torch.bfloat16 = "bfloat16"  # type: ignore[attr-defined]
    fake_torch.cuda = types.SimpleNamespace(  # type: ignore[attr-defined]
        is_available=lambda: False,
        empty_cache=lambda: None,
    )
    fake_torch.Generator = lambda device="cpu": types.SimpleNamespace(  # type: ignore[attr-defined]
        manual_seed=lambda _seed: f"gen:{device}"
    )
    fake_torch.no_grad = lambda: _NoGrad()  # type: ignore[attr-defined]

    fake_diffusers = types.ModuleType("diffusers")
    fake_diffusers.Flux2KleinPipeline = _FakeFlux2KleinPipeline  # type: ignore[attr-defined]
    fake_diffusers.Flux2Pipeline = object  # type: ignore[attr-defined]
    fake_diffusers.FluxPipeline = object  # type: ignore[attr-defined]
    fake_diffusers.DiffusionPipeline = object  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "torch", fake_torch)
    monkeypatch.setitem(sys.modules, "diffusers", fake_diffusers)

    env_cfg = ContainerEnvConfig(
        stage_spec_s3_key="runs/r/stage_spec.json",
        stage_result_s3_key="runs/r/stage_result.json",
        s3_endpoint="http://s3.local:8333",
        s3_bucket="yt",
        s3_access_key=SecretStr("ak"),
        s3_secret_key=SecretStr("sk"),
        hf_home=str(tmp_path),
    )
    spec = ImageStageSpec.model_validate(_base_spec())
    backend = FluxDiffusersBackend(spec, env_cfg)

    first = backend.generate_image(
        prompt="dramatic portrait",
        width=1080,
        height=1920,
        seed=42,
        num_inference_steps=4,
        guidance_scale=1.0,
    )
    second = backend.generate_image(
        prompt="dramatic portrait",
        width=1080,
        height=1920,
        seed=43,
        num_inference_steps=4,
        guidance_scale=1.0,
    )

    assert calls[0]["width"] == 1088
    assert calls[0]["height"] == 1920
    assert calls[1]["width"] == 1088
    assert calls[1]["height"] == 1920
    assert first.size == (1080, 1920)
    assert first.mode == "RGB"
    assert second.size == (1080, 1920)
    assert second.mode == "RGB"
