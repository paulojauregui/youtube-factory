"""JSON progress reporting primitives for the ``video`` ML stage.

This module is consumed by :mod:`yt_video.animator` and must stay importable on
CPU-only machines: it performs ZERO top-level GPU imports (``torch``,
``diffusers``, ``transformers``, ``accelerate``, ...) and only inspects
``sys.modules`` for an already-imported ``torch``. Wire format is exactly
compatible with ``internal/gpuexec/runner.go`` (``ProgressEvent``): one compact
JSON object per ``stdout`` line.

Pre-conditions:
    - Python 3.12+ with ``pydantic`` installed (the only runtime dependency of
      this module).
    - No CUDA toolkit, ``torch``, or Hugging Face weights are required to
      import this module.

Post-conditions:
    - Importing this module has no side effects beyond defining constants,
      :class:`ProgressEvent`, the memory probe helpers, and
      :class:`ProgressReporter`.
    - Every emitted progress record is a single line of compact JSON containing
      the keys ``type``, ``stage``, ``scene``, ``step``, ``total_steps``,
      ``mem_gib``, ``elapsed_sec`` and ``message``.
"""

from __future__ import annotations

import json
import resource
import sys
import threading
import time
from collections.abc import Callable
from types import TracebackType
from typing import Any, Final, Literal, TextIO

from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "DEFAULT_PROGRESS_INTERVAL_SEC",
    "MAX_PROGRESS_INTERVAL_SEC",
    "STAGE_NAME",
    "ProgressEvent",
    "ProgressReporter",
    "read_current_memory_gib",
    "read_peak_memory_gib",
]

STAGE_NAME: str = "video"
MAX_PROGRESS_INTERVAL_SEC: float = 15.0
DEFAULT_PROGRESS_INTERVAL_SEC: float = 10.0

_BYTES_PER_GIB: Final[float] = float(1024**3)
_KIB_PER_GIB: Final[float] = 1024.0**2
_HEARTBEAT_THREAD_NAME: Final[str] = "yt-video-heartbeat"
_HEARTBEAT_JOIN_TIMEOUT_SEC: Final[float] = 2.0
_PROC_SELF_STATUS_PATH: Final[str] = "/proc/self/status"
_PROBE_EXCEPTIONS: Final[tuple[type[BaseException], ...]] = (
    ArithmeticError,
    AttributeError,
    OSError,
    RuntimeError,
    TypeError,
    ValueError,
)


def _sanitize_text(value: str) -> str:
    """Return ``value`` with all line/tab control characters replaced by spaces.

    Pre-conditions:
        - ``value`` is a ``str``.

    Post-conditions:
        - The result contains no ``"\\r"``, ``"\\n"`` or ``"\\t"`` characters, so
          it can be embedded in a single-line JSON record.
    """

    return value.replace("\r", " ").replace("\n", " ").replace("\t", " ")


def _round_gib(byte_count: float) -> float:
    """Convert a byte count to GiB rounded to 3 decimals, clamped at zero.

    Pre-conditions:
        - ``byte_count`` is a finite, non-negative ``float``.

    Post-conditions:
        - Returns a ``float`` ``>= 0.0`` with at most 3 decimal places.
    """

    return round(max(0.0, float(byte_count)) / _BYTES_PER_GIB, 3)


def _cuda_memory_allocated(attribute: str) -> float | None:
    """Read a CUDA allocator counter through an already-imported ``torch``.

    Pre-conditions:
        - ``attribute`` is the name of a zero-argument ``torch.cuda`` counter
          such as ``"memory_allocated"`` or ``"max_memory_allocated"``.

    Post-conditions:
        - Returns the raw byte count when ``"torch"`` is already present in
          ``sys.modules`` and ``torch.cuda.is_available()`` is truthy.
        - Returns ``None`` when ``torch`` was never imported, CUDA is
          unavailable, or the counter raises. This helper NEVER imports
          ``torch`` itself.
    """

    torch_module: Any = sys.modules.get("torch")
    if torch_module is None:
        return None
    try:
        cuda_module: Any = getattr(torch_module, "cuda", None)
        if cuda_module is None or not bool(cuda_module.is_available()):
            return None
        counter: Any = getattr(cuda_module, attribute)
        return float(counter())
    except _PROBE_EXCEPTIONS:
        return None


def _read_vm_rss_kib() -> float | None:
    """Read the current resident set size from ``/proc/self/status``.

    Pre-conditions:
        - None; safe on any Linux build and returns ``None`` elsewhere.

    Post-conditions:
        - Returns the ``VmRSS`` value in KiB, or ``None`` when the file or the
          field is unavailable/unparsable.
    """

    try:
        with open(_PROC_SELF_STATUS_PATH, encoding="ascii") as handle:
            for line in handle:
                if not line.startswith("VmRSS:"):
                    continue
                fields = line.split()
                if len(fields) < 2:
                    return None
                return float(int(fields[1]))
    except _PROBE_EXCEPTIONS:
        return None
    return None


def _read_rusage_maxrss_kib() -> float:
    """Read peak resident set size of the current process.

    Pre-conditions:
        - None; ``resource.getrusage`` is available on POSIX platforms.

    Post-conditions:
        - Returns ``ru_maxrss`` interpreted as KiB (Linux semantics) as a
          ``float`` ``>= 0.0``; ``0.0`` when the call is unavailable.
    """

    try:
        return float(max(0, int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))
    except _PROBE_EXCEPTIONS:
        return 0.0


def read_current_memory_gib() -> float:
    """Return current process memory usage in GiB without importing ``torch``.

    Pre-conditions:
        - None; safe in both CPU-only and CUDA environments.

    Post-conditions:
        - When ``"torch"`` is already in ``sys.modules`` and
          ``torch.cuda.is_available()`` is truthy, returns
          ``round(float(torch.cuda.memory_allocated()) / 1024**3, 3)``.
        - Otherwise returns Linux ``/proc/self/status`` ``VmRSS`` converted from
          KiB to GiB rounded to 3 decimals, or ``0.0`` when unavailable.
        - The result is always a ``float`` ``>= 0.0`` and ``torch`` is never
          imported as a side effect.
    """

    cuda_bytes = _cuda_memory_allocated("memory_allocated")
    if cuda_bytes is not None:
        return _round_gib(cuda_bytes)
    vm_rss_kib = _read_vm_rss_kib()
    if vm_rss_kib is None:
        return 0.0
    return round(max(0.0, vm_rss_kib) / _KIB_PER_GIB, 3)


def read_peak_memory_gib() -> float:
    """Return peak process memory usage in GiB without importing ``torch``.

    Pre-conditions:
        - None; safe in both CPU-only and CUDA environments.

    Post-conditions:
        - When ``"torch"`` is already in ``sys.modules`` and
          ``torch.cuda.is_available()`` is truthy, returns
          ``round(float(torch.cuda.max_memory_allocated()) / 1024**3, 3)``.
        - Otherwise returns ``resource.getrusage(resource.RUSAGE_SELF).ru_maxrss``
          (KiB on Linux) converted to GiB.
        - The result is always a ``float`` ``>= 0.0`` and ``torch`` is never
          imported as a side effect.
    """

    cuda_bytes = _cuda_memory_allocated("max_memory_allocated")
    if cuda_bytes is not None:
        return _round_gib(cuda_bytes)
    return round(_read_rusage_maxrss_kib() / _KIB_PER_GIB, 3)


class ProgressEvent(BaseModel):
    """Single machine-readable progress record, one JSON object per line.

    Field names and types are frozen to match ``internal/gpuexec/runner.go``
    (``ProgressEvent``) so the Go runner can parse every ``stdout`` line.

    Pre-conditions:
        - Callers provide non-negative ``scene``, ``step``, ``total_steps``,
          ``mem_gib`` and ``elapsed_sec`` values, and ``stage`` is text.

    Post-conditions:
        - The model is immutable (``frozen=True``) and rejects unknown keys
          (``extra="forbid"``).
        - :meth:`to_json_line` yields exactly one physical line of compact JSON
          carrying the Go-compatible keys.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    type: Literal["progress"] = "progress"
    stage: str = STAGE_NAME
    scene: int = Field(default=0, ge=0)
    step: int = Field(default=0, ge=0)
    total_steps: int = Field(default=0, ge=0)
    mem_gib: float = Field(default=0.0, ge=0.0)
    elapsed_sec: float = Field(default=0.0, ge=0.0)
    message: str = ""

    def to_json_line(self) -> str:
        """Serialize the event as one compact, single-line JSON record.

        Pre-conditions:
            - Model fields are valid (enforced by Pydantic validation).

        Post-conditions:
            - ``"\\r"``, ``"\\n"`` and ``"\\t"`` in ``message`` are replaced with
              spaces, so the output never spans multiple lines.
            - Returns ``json.dumps(..., separators=(",", ":"))`` containing the
              keys ``type``, ``stage``, ``scene``, ``step``, ``total_steps``,
              ``mem_gib``, ``elapsed_sec`` and ``message``.
        """

        payload: dict[str, Any] = dict(self.model_dump())
        payload["message"] = _sanitize_text(self.message)
        return json.dumps(payload, separators=(",", ":"))


class ProgressReporter:
    """Thread-safe, throttled JSON progress emitter with a heartbeat thread.

    The reporter guarantees that ``stdout`` keeps receiving JSON progress lines
    at least every ``interval_sec`` (never more than
    :data:`MAX_PROGRESS_INTERVAL_SEC`) even while a single denoising step or a
    long model load blocks the calling thread.

    Pre-conditions:
        - ``scene >= 0``, ``stage.strip() != ""`` and
          ``0.0 < interval_sec <= MAX_PROGRESS_INTERVAL_SEC``.
        - ``stream`` exposes ``write(str)`` and ``flush()``; ``clock`` is a
          zero-argument callable returning monotonically increasing seconds;
          ``memory_probe`` is a zero-argument callable returning GiB as
          ``float``.

    Post-conditions:
        - All state transitions happen under a private ``threading.Lock``, so
          ``emit`` is safe to call from the pipeline thread and the heartbeat
          thread concurrently.
        - Every successful emission appends exactly one JSON line (terminated by
          ``"\\n"``) to ``stream`` and flushes it.
    """

    def __init__(
        self,
        scene: int,
        stage: str = STAGE_NAME,
        interval_sec: float = DEFAULT_PROGRESS_INTERVAL_SEC,
        stream: TextIO | None = None,
        clock: Callable[[], float] | None = None,
        memory_probe: Callable[[], float] | None = None,
    ) -> None:
        """Initialize progress state for one scene.

        Pre-conditions:
            - ``scene >= 0``.
            - ``stage.strip() != ""``.
            - ``0.0 < interval_sec <= MAX_PROGRESS_INTERVAL_SEC``.

        Post-conditions:
            - ``_start_time`` equals ``clock()``, ``_last_emit_time`` is
              ``None``, ``_latest_step``/``_latest_total_steps``/``_emit_count``
              are ``0``, ``_latest_message`` is ``"initialized"``,
              ``_peak_mem_gib`` is ``0.0`` and no heartbeat thread is running.
            - Defaults: ``stream = sys.stdout``, ``clock = time.monotonic``,
              ``memory_probe = read_current_memory_gib``.
            - Raises ``ValueError`` when a pre-condition is violated.
        """

        if scene < 0:
            raise ValueError(f"scene must be >= 0, got {scene}")
        if not isinstance(stage, str) or not stage.strip():
            raise ValueError("stage must be a non-empty string")
        if not (0.0 < interval_sec <= MAX_PROGRESS_INTERVAL_SEC):
            raise ValueError(
                "interval_sec must satisfy 0.0 < interval_sec <= "
                f"{MAX_PROGRESS_INTERVAL_SEC}, got {interval_sec}",
            )

        resolved_clock: Callable[[], float] = time.monotonic if clock is None else clock
        resolved_probe: Callable[[], float] = (
            read_current_memory_gib if memory_probe is None else memory_probe
        )

        self._scene: int = scene
        self._stage: str = stage.strip()
        self._interval_sec: float = interval_sec
        self._stream: TextIO = sys.stdout if stream is None else stream
        self._clock: Callable[[], float] = resolved_clock
        self._memory_probe: Callable[[], float] = resolved_probe

        self._lock: threading.Lock = threading.Lock()
        self._start_time: float = resolved_clock()
        self._last_emit_time: float | None = None
        self._latest_step: int = 0
        self._latest_total_steps: int = 0
        self._latest_message: str = "initialized"
        self._emit_count: int = 0
        self._peak_mem_gib: float = 0.0

        self._stop_event: threading.Event = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

    @property
    def scene(self) -> int:
        """Return the scene index attached to every emitted event.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns the immutable non-negative scene value given to the
              constructor.
        """

        return self._scene

    @property
    def stage(self) -> str:
        """Return the stage name attached to every emitted event.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns a non-empty ``str`` (the stripped constructor ``stage``).
        """

        return self._stage

    @property
    def interval_sec(self) -> float:
        """Return the configured throttle interval in seconds.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns a ``float`` satisfying
              ``0.0 < value <= MAX_PROGRESS_INTERVAL_SEC``.
        """

        return self._interval_sec

    @property
    def emit_count(self) -> int:
        """Return how many JSON progress lines have been written.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns a non-negative ``int`` read under the internal lock.
        """

        with self._lock:
            return self._emit_count

    @property
    def peak_memory_gib(self) -> float:
        """Return the highest observed memory usage in GiB.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns ``max(self._peak_mem_gib, read_peak_memory_gib())``, i.e.
              the maximum of tracked emissions and the process-wide peak.
            - The result is a ``float`` ``>= 0.0``.
        """

        with self._lock:
            tracked = self._peak_mem_gib
        return max(tracked, read_peak_memory_gib())

    @property
    def elapsed_sec(self) -> float:
        """Return seconds elapsed since reporter construction.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns ``max(0.0, clock() - _start_time)`` as a ``float``.
        """

        return max(0.0, float(self._clock()) - self._start_time)

    def _sample_memory_gib(self) -> float:
        """Sample memory through the injected probe, defending against errors.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns ``float(self._memory_probe())`` clamped to ``>= 0.0``, or
              ``0.0`` when the probe raises or yields a non-numeric value.
        """

        try:
            return max(0.0, float(self._memory_probe()))
        except _PROBE_EXCEPTIONS:
            return 0.0

    def emit(
        self,
        step: int,
        total_steps: int,
        message: str = "",
        *,
        force: bool = False,
    ) -> bool:
        """Emit one throttled JSON progress line unless suppressed by throttle.

        Pre-conditions:
            - ``step >= 0`` and ``total_steps >= 0``.
            - ``message`` is a ``str`` (``""`` keeps the previous message).

        Post-conditions:
            - ``_latest_step``, ``_latest_total_steps``, ``_latest_message``
              (when ``message`` is non-empty) and ``_peak_mem_gib`` are updated
              under the internal lock.
            - Exactly one JSON line is written and flushed when ``force`` is
              ``True``, this is the first emit (``_last_emit_time is None``),
              ``total_steps > 0 and step >= total_steps``, or
              ``now - _last_emit_time >= self._interval_sec``.
            - Returns ``True`` when a line was written, ``False`` when throttled
              or when the stream rejected the write (the throttle window still
              advances so a broken stream cannot spin the heartbeat thread).
            - Raises ``ValueError`` on violated pre-conditions.
        """

        if step < 0:
            raise ValueError(f"step must be >= 0, got {step}")
        if total_steps < 0:
            raise ValueError(f"total_steps must be >= 0, got {total_steps}")

        now = float(self._clock())
        with self._lock:
            self._latest_step = step
            self._latest_total_steps = total_steps
            if message:
                self._latest_message = message

            mem_gib = self._sample_memory_gib()
            if mem_gib > self._peak_mem_gib:
                self._peak_mem_gib = mem_gib

            last_emit_time = self._last_emit_time
            should_emit = (
                force
                or last_emit_time is None
                or (total_steps > 0 and step >= total_steps)
                or (now - last_emit_time) >= self._interval_sec
            )
            if not should_emit:
                return False

            self._last_emit_time = now
            self._emit_count += 1
            event = ProgressEvent(
                stage=self._stage,
                scene=self._scene,
                step=step,
                total_steps=total_steps,
                mem_gib=mem_gib,
                elapsed_sec=max(0.0, now - self._start_time),
                message=_sanitize_text(self._latest_message),
            )
            line = event.to_json_line()
            try:
                self._stream.write(line + "\n")
                self._stream.flush()
            except _PROBE_EXCEPTIONS:
                return False
            return True

    def _heartbeat_loop(self) -> None:
        """Body of the daemon heartbeat thread.

        Pre-conditions:
            - Invoked only by the thread created in :meth:`start_heartbeat`.

        Post-conditions:
            - Re-emits the latest progress state whenever
              ``_stop_event.wait(timeout=self._interval_sec)`` returns without
              the stop flag being set, guaranteeing stdout JSON progress every
              ``<= interval_sec`` (``<= 15s``) while idle.
        """

        while not self._stop_event.wait(timeout=self._interval_sec):
            with self._lock:
                step = self._latest_step
                total_steps = self._latest_total_steps
                message = self._latest_message
            self.emit(
                step=step,
                total_steps=total_steps,
                message=message or "heartbeat",
                force=False,
            )

    def start_heartbeat(self) -> None:
        """Start the daemon heartbeat thread (idempotent).

        Pre-conditions:
            - None; calling it repeatedly is safe.

        Post-conditions:
            - A daemon ``threading.Thread`` named ``"yt-video-heartbeat"`` is
              alive and flushing JSON progress at least every
              ``min(self._interval_sec, MAX_PROGRESS_INTERVAL_SEC)``.
            - The thread is never joined by this method, so no deadlock with
              :meth:`emit` is possible.
        """

        with self._lock:
            existing = self._heartbeat_thread
            if existing is not None and existing.is_alive():
                return
            self._stop_event.clear()
            thread = threading.Thread(
                target=self._heartbeat_loop,
                name=_HEARTBEAT_THREAD_NAME,
                daemon=True,
            )
            self._heartbeat_thread = thread
        thread.start()

    def stop_heartbeat(self) -> None:
        """Stop and join the heartbeat thread (idempotent).

        Pre-conditions:
            - None; calling it without a running heartbeat is safe.

        Post-conditions:
            - ``_stop_event`` is set, the thread is joined with
              ``timeout=2.0`` and the internal thread reference is cleared, so a
              later :meth:`start_heartbeat` starts a fresh thread.
        """

        self._stop_event.set()
        with self._lock:
            thread = self._heartbeat_thread
            self._heartbeat_thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=_HEARTBEAT_JOIN_TIMEOUT_SEC)

    def __enter__(self) -> ProgressReporter:
        """Enter the context manager and start the heartbeat.

        Pre-conditions:
            - None.

        Post-conditions:
            - Returns ``self`` with the heartbeat thread running.
        """

        self.start_heartbeat()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Exit the context manager and deterministically stop the heartbeat.

        Pre-conditions:
            - Standard context-manager arguments (all may be ``None``).

        Post-conditions:
            - The heartbeat thread is stopped and joined; exceptions are not
              suppressed.
        """

        self.stop_heartbeat()

    def make_diffusers_callback(self, total_steps: int) -> Callable[..., dict[str, Any]]:
        """Build a ``callback_on_step_end`` callable for Diffusers pipelines.

        Pre-conditions:
            - ``total_steps >= 1``.

        Post-conditions:
            - Returns a callable accepting Diffusers'
              ``callback_on_step_end(pipe, step_index, timestep, callback_kwargs)``
              signature (positionally or by keyword).
            - Each invocation computes ``step = min(max(int(step_index) + 1, 1),
              total_steps)``, calls
              ``self.emit(step=step, total_steps=total_steps,
              message=f"denoising step {step}/{total_steps}",
              force=(step == 1 or step >= total_steps))`` and returns the
              received ``callback_kwargs`` dict unchanged (``{}`` when absent),
              so the diffusion loop keeps its latent state.
            - Raises ``ValueError`` when ``total_steps < 1``.
        """

        if total_steps < 1:
            raise ValueError(f"total_steps must be >= 1, got {total_steps}")

        def _callback(*args: Any, **kwargs: Any) -> dict[str, Any]:
            step_index = _extract_callback_value(args, kwargs, "step_index", position=1)
            raw_kwargs = _extract_callback_value(args, kwargs, "callback_kwargs", position=3)
            try:
                index = int(step_index) if step_index is not None else 0
            except _PROBE_EXCEPTIONS:
                index = 0
            step = min(max(index + 1, 1), total_steps)
            self.emit(
                step=step,
                total_steps=total_steps,
                message=f"denoising step {step}/{total_steps}",
                force=(step == 1 or step >= total_steps),
            )
            if isinstance(raw_kwargs, dict):
                return raw_kwargs
            return {}

        return _callback


def _extract_callback_value(
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    name: str,
    *,
    position: int,
) -> Any:
    """Extract a Diffusers callback argument by keyword or positional index.

    Pre-conditions:
        - ``args``/``kwargs`` are the raw arguments received by the callback and
          ``position`` is the positional slot used by Diffusers for ``name``.

    Post-conditions:
        - Returns the keyword value when present, otherwise the positional value
          when available, otherwise ``None``.
    """

    if name in kwargs:
        return kwargs[name]
    if len(args) > position:
        return args[position]
    return None
