"""Stage runner and CLI entry point for the headless image stage.

Composes the typed contract (:mod:`yt_image.models`), typed faults
(:mod:`yt_image.errors`), object storage (:mod:`yt_image.storage`), the
generation backend contract (:mod:`yt_image.backend`) and thumbnail rendering
(:mod:`yt_image.thumbnail`) into a single-responsibility runner plus container
entry point. Every symbol previously defined here stays importable from this
module through the explicit ``__all__`` re-export list.

Pre-conditions:
    Callers supply validated environment mappings and object stores; injected
    factories keep the runner testable without network, GPU or credentials.
Post-conditions:
    Importing pulls in neither ``torch`` nor ``diffusers``, mutates no global
    state, and exposes the runner, the CLI wrapper and the re-exported contract
    symbols exactly as declared in ``__all__``.
"""

from __future__ import annotations

import json
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, TextIO

from botocore.exceptions import BotoCoreError
from PIL import Image
from pydantic import ValidationError

from yt_image.backend import (
    _GIB,
    STATM_PATH,
    FluxDiffusersBackend,
    ImageBackend,
    _align_up_to_multiple,
    _encode_png_bytes,
    _host_memory_gib,
    create_backend,
)
from yt_image.errors import (
    _OOM_MESSAGE_MARKERS,
    EXIT_DATA_ERROR,
    EXIT_OK,
    EXIT_OOM,
    EXIT_UNAVAILABLE,
    ConfigValidationError,
    ImageDataError,
    ImageOutOfMemoryError,
    ImageStageError,
    ImageTransientError,
    _is_oom_exception,
    is_oom_error,
    resolve_hf_cache_dir,
)
from yt_image.models import (
    _FALSE_LITERALS,
    _FLUX_ASPECT_SUFFIX,
    _MODEL_TIER_ALIASES,
    _TRUE_LITERALS,
    DEFAULT_GUIDANCE_SCALE,
    DEFAULT_MODEL_FLUX1_SCHNELL,
    DEFAULT_MODEL_FLUX2_KLEIN,
    DEFAULT_NUM_INFERENCE_STEPS,
    FORBIDDEN_SPEC_KEYS,
    ContainerEnvConfig,
    ImageBackendKind,
    ImageStageInputs,
    ImageStageOutputs,
    ImageStageSpec,
    OutputArtifactMeta,
    ProgressEvent,
    ScriptScene,
    ShortScriptPayload,
    StageResultPayload,
    _assert_no_forbidden_keys,
    _StrictModel,
    compose_flux_prompt,
    validate_s3_key,
)
from yt_image.storage import (
    _MISSING_OBJECT_CODES,
    Boto3ObjectStore,
    ObjectStore,
)
from yt_image.thumbnail import render_thumbnail_bytes

__all__ = [
    "DEFAULT_GUIDANCE_SCALE",
    "DEFAULT_MODEL_FLUX1_SCHNELL",
    "DEFAULT_MODEL_FLUX2_KLEIN",
    "DEFAULT_NUM_INFERENCE_STEPS",
    "EXIT_DATA_ERROR",
    "EXIT_OK",
    "EXIT_OOM",
    "EXIT_UNAVAILABLE",
    "FORBIDDEN_SPEC_KEYS",
    "JSON_CONTENT_TYPE",
    "PNG_CONTENT_TYPE",
    "STATM_PATH",
    "Boto3ObjectStore",
    "ConfigValidationError",
    "ContainerEnvConfig",
    "FluxDiffusersBackend",
    "ImageBackend",
    "ImageBackendKind",
    "ImageDataError",
    "ImageOutOfMemoryError",
    "ImageStageError",
    "ImageStageInputs",
    "ImageStageOutputs",
    "ImageStageRunner",
    "ImageStageSpec",
    "ImageTransientError",
    "ObjectStore",
    "OutputArtifactMeta",
    "ProgressEvent",
    "ScriptScene",
    "ShortScriptPayload",
    "StageResultPayload",
    "_DEFAULT_HEADLINE",
    "_FALSE_LITERALS",
    "_FLUX_ASPECT_SUFFIX",
    "_GIB",
    "_MISSING_OBJECT_CODES",
    "_MODEL_TIER_ALIASES",
    "_OOM_MESSAGE_MARKERS",
    "_StrictModel",
    "_TRUE_LITERALS",
    "_align_up_to_multiple",
    "_assert_no_forbidden_keys",
    "_encode_png_bytes",
    "_host_memory_gib",
    "_is_oom_exception",
    "_write_line",
    "compose_flux_prompt",
    "create_backend",
    "emit_progress",
    "is_oom_error",
    "main",
    "resolve_hf_cache_dir",
    "run_cli",
    "validate_s3_key",
]

PNG_CONTENT_TYPE: str = "image/png"
JSON_CONTENT_TYPE: str = "application/json"

_DEFAULT_HEADLINE: str = "WATCH NOW"


def emit_progress(event: ProgressEvent, stream: TextIO) -> None:
    """Write one flushed JSON-lines progress record.

    Pre-conditions: `stream` is a writable text stream.
    Post-conditions: exactly one newline-terminated JSON line is flushed.
    """
    stream.write(event.model_dump_json() + "\n")
    stream.flush()


def _write_line(stream: TextIO, message: str) -> None:
    """Write one flushed text line.

    Pre-conditions: `stream` is a writable text stream.
    Post-conditions: `message` plus a newline is flushed; message is never
        truncated or redacted here.
    """
    stream.write(message + "\n")
    stream.flush()


class ImageStageRunner:
    """Drive one image stage attempt end to end against an object store.

    Pre-conditions: `store` exposes the upstream script and writable output keys.
    Post-conditions: keyframes and the optional thumbnail are uploaded before the
        stage result document, and a progress line is emitted per completed step.
    """

    def __init__(
        self,
        store: ObjectStore,
        backend_factory: (
            Callable[[ImageStageSpec, ContainerEnvConfig], ImageBackend] | None
        ) = None,
        stdout: TextIO | None = None,
        clock: Callable[[], float] | None = None,
        fonts_dir: Path | None = None,
    ) -> None:
        """Bind the runner to a store, backend factory and output streams.

        Pre-conditions: `store` satisfies the ObjectStore protocol; injected
            factories and streams are either callable/writable or omitted.
        Post-conditions: defaults fill in create_backend, sys.stdout and
            time.monotonic; no I/O happens until `execute` is called.
        """
        self._store = store
        self._backend_factory: Callable[[ImageStageSpec, ContainerEnvConfig], ImageBackend] = (
            backend_factory if backend_factory is not None else create_backend
        )
        self._stdout: TextIO = stdout if stdout is not None else sys.stdout
        self._clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self._fonts_dir = fonts_dir

    def execute(self, env_cfg: ContainerEnvConfig) -> StageResultPayload:
        """Run the stage and publish its result document.

        Pre-conditions: env configuration is validated and the script artifact is
            reachable at `spec.inputs.script_s3_key`.
        Post-conditions: returns a StageResultPayload with exit_code EXIT_OK whose
            document was the last object uploaded; contract breaches raise
            ImageDataError, backend faults raise ImageStageError subclasses.
        """
        started = self._clock()
        spec = self._load_spec(env_cfg)
        script = self._load_script(spec)
        brand_style = spec.resolved_brand_style()
        target_scenes = self._select_scenes(spec, script)
        try:
            backend = self._backend_factory(spec, env_cfg)
        except ImageStageError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                raise ImageOutOfMemoryError(
                    f"backend creation exhausted memory for tier '{spec.model_tier.value}'"
                ) from exc
            raise exc
        total_steps = len(target_scenes) + (1 if spec.render_thumbnail else 0)
        outputs: dict[str, OutputArtifactMeta] = {}
        rendered: dict[int, Image.Image] = {}

        for index, scene in enumerate(target_scenes, start=1):
            prompt = compose_flux_prompt(scene.visual_prompt, brand_style.flux_style_anchor)
            image = self._generate(
                backend,
                spec,
                prompt,
                seed=spec.seed + scene.scene_number,
                scene_number=scene.scene_number,
            )
            rendered[scene.scene_number] = image
            key = spec.outputs.resolve_keyframe_key(scene.scene_number)
            outputs[f"keyframe_{scene.scene_number:02d}"] = self._store.put_bytes(
                key, _encode_png_bytes(image), PNG_CONTENT_TYPE
            )
            self._emit(
                backend,
                scene=scene.scene_number,
                step=index,
                total=total_steps,
                started=started,
            )

        if spec.render_thumbnail:
            cached = (
                rendered.get(spec.thumbnail_scene_number)
                if spec.thumbnail_scene_number is not None
                else None
            )
            base_image = cached if cached is not None else self._generate(
                backend,
                spec,
                compose_flux_prompt(
                    script.thumbnail_prompt or target_scenes[0].visual_prompt,
                    brand_style.flux_style_anchor,
                ),
                seed=spec.seed + 1000,
                scene_number=0,
            )
            headline = script.hook or script.title or _DEFAULT_HEADLINE
            thumbnail: tuple[bytes, Any] = render_thumbnail_bytes(
                base_image, headline, brand_style, fonts_dir=self._fonts_dir
            )
            outputs["thumbnail"] = self._store.put_bytes(
                spec.outputs.thumbnail_s3_key, thumbnail[0], PNG_CONTENT_TYPE
            )
            self._emit(backend, scene=0, step=total_steps, total=total_steps, started=started)

        result = StageResultPayload(
            exit_code=EXIT_OK,
            duration_seconds=max(0.0, self._clock() - started),
            peak_memory_gib=max(0.0, backend.peak_memory_gib()),
            model_used=backend.model_id,
            outputs=outputs,
        )
        self._store.put_bytes(
            env_cfg.stage_result_s3_key,
            result.model_dump_json().encode("utf-8"),
            JSON_CONTENT_TYPE,
            metadata={"stage": "image", "run_id": spec.run_id, "attempt": str(spec.attempt)},
        )
        return result

    def _load_spec(self, env_cfg: ContainerEnvConfig) -> ImageStageSpec:
        """Load and validate the stage spec document.

        Pre-conditions: `env_cfg.stage_spec_s3_key` resolves to a JSON document.
        Post-conditions: returns a validated spec, or raises ImageDataError.
        """
        raw = self._store.get_bytes(env_cfg.stage_spec_s3_key)
        try:
            document: Any = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ImageDataError("stage spec is not valid JSON") from exc
        try:
            return ImageStageSpec.model_validate(document)
        except (ValidationError, ValueError) as exc:
            raise ImageDataError("stage spec is not a valid ImageStageSpec") from exc

    def _load_script(self, spec: ImageStageSpec) -> ShortScriptPayload:
        """Load and validate the upstream short script document.

        Pre-conditions: `spec.inputs.script_s3_key` resolves to a JSON document.
        Post-conditions: returns a validated payload, or raises ImageDataError.
        """
        raw = self._store.get_bytes(spec.inputs.script_s3_key)
        try:
            document: Any = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else str(raw))
        except (UnicodeDecodeError, ValueError) as exc:
            raise ImageDataError("script payload is not valid JSON") from exc
        try:
            return ShortScriptPayload.model_validate(document)
        except (ValidationError, ValueError) as exc:
            raise ImageDataError("script payload is not a valid ShortScriptPayload") from exc

    @staticmethod
    def _select_scenes(spec: ImageStageSpec, script: ShortScriptPayload) -> list[ScriptScene]:
        """Resolve the scenes to render for this attempt.

        Pre-conditions: `script.scenes` is non-empty with unique numbers.
        Post-conditions: returns scenes in `spec.scene_numbers` order without
            duplicates, or every scene sorted by number; unknown or empty
            selections raise ImageDataError.
        """
        by_number: dict[int, ScriptScene] = {scene.scene_number: scene for scene in script.scenes}
        if spec.scene_numbers is None:
            return sorted(script.scenes, key=lambda scene: scene.scene_number)
        ordered: list[int] = []
        seen: set[int] = set()
        for number in spec.scene_numbers:
            if number in seen:
                continue
            seen.add(number)
            ordered.append(number)
        if not ordered:
            raise ImageDataError("scene_numbers must not be empty")
        missing = [number for number in ordered if number not in by_number]
        if missing:
            raise ImageDataError(f"scene_numbers not present in script: {missing}")
        return [by_number[number] for number in ordered]

    @staticmethod
    def _generate(
        backend: ImageBackend,
        spec: ImageStageSpec,
        prompt: str,
        seed: int,
        scene_number: int,
    ) -> Image.Image:
        """Generate one image and assert the requested geometry.

        Pre-conditions: `prompt` is non-empty.
        Post-conditions: returns an RGB image of exactly (spec.width,
            spec.height), or raises ImageDataError on a geometry mismatch;
            allocation failures raise ImageOutOfMemoryError and other typed
            backend faults propagate unchanged.
        """
        try:
            image = backend.generate_image(
                prompt=prompt,
                width=spec.width,
                height=spec.height,
                seed=seed,
                num_inference_steps=spec.num_inference_steps,
                guidance_scale=spec.guidance_scale,
            )
        except ImageStageError:
            raise
        except Exception as exc:
            if is_oom_error(exc):
                raise ImageOutOfMemoryError(
                    f"image generation exhausted memory for scene {scene_number}"
                ) from exc
            raise exc
        if image.size != (spec.width, spec.height):
            raise ImageDataError(
                f"backend returned size {image.size} for scene {scene_number}, "
                f"expected {(spec.width, spec.height)}"
            )
        return image

    def _emit(
        self,
        backend: ImageBackend,
        scene: int,
        step: int,
        total: int,
        started: float,
    ) -> None:
        """Publish one progress line for a completed step.

        Pre-conditions: `step` counts completed work, `total` is >= 1.
        Post-conditions: a flushed ProgressEvent is written to the stdout stream.
        """
        emit_progress(
            ProgressEvent(
                scene=scene,
                step=step,
                total_steps=max(1, total),
                mem_gib=max(0.0, float(backend.current_memory_gib())),
                elapsed_sec=max(0.0, self._clock() - started),
            ),
            self._stdout,
        )


def run_cli(
    env: Mapping[str, str] | None = None,
    store_factory: Callable[[ContainerEnvConfig], ObjectStore] | None = None,
    backend_factory: Callable[[ImageStageSpec, ContainerEnvConfig], ImageBackend] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Container entry point: run the stage and map faults to exit codes.

    Pre-conditions: environment supplies the required container variables unless
        `env` is injected; injected factories keep the process testable.
    Post-conditions: `stdout` carries only ProgressEvent JSON lines, diagnostics
        go to `stderr`, and the returned code matches the typed fault
        (EXIT_OK/65/69/75); memory exhaustion reports EXIT_OOM.
    """
    out: TextIO = stdout if stdout is not None else sys.stdout
    err: TextIO = stderr if stderr is not None else sys.stderr
    try:
        env_cfg = ContainerEnvConfig.from_env(env)
    except ConfigValidationError as exc:
        _write_line(err, f"image stage configuration error: {exc}")
        return EXIT_DATA_ERROR

    resolved_store_factory: Callable[[ContainerEnvConfig], ObjectStore] = (
        store_factory if store_factory is not None else Boto3ObjectStore
    )
    try:
        store = resolved_store_factory(env_cfg)
    except ImageStageError as exc:
        _write_line(err, f"object store unavailable: {exc.message}")
        return exc.exit_code
    except (BotoCoreError, OSError, ValueError) as exc:
        _write_line(err, f"object store unavailable: {type(exc).__name__}")
        return EXIT_UNAVAILABLE

    runner = ImageStageRunner(
        store=store,
        backend_factory=backend_factory,
        stdout=out,
        clock=time.monotonic,
    )
    try:
        result = runner.execute(env_cfg)
    except ImageStageError as exc:
        _write_line(err, f"image stage failed: {exc.message}")
        return exc.exit_code
    except Exception as exc:
        if is_oom_error(exc):
            _write_line(err, f"image stage out of memory: {type(exc).__name__}")
            return EXIT_OOM
        _write_line(err, f"image stage crashed: {type(exc).__name__}")
        return EXIT_UNAVAILABLE
    return result.exit_code


def main() -> None:
    """Console-script wrapper around run_cli.

    Pre-conditions: the container environment is populated.
    Post-conditions: exits the process with the stage exit code.
    """
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
