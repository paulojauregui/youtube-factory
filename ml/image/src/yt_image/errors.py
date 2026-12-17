"""Exit codes, Hugging Face cache resolution, and typed stage errors.

This module is a zero-internal-dependency leaf: it imports only the standard
library and never pulls in ``torch``/``diffusers`` or third-party packages.

Pre-conditions:
    Callers supply plain data (strings, exceptions) only. No secret values
    (tokens, credentials, absolute private paths containing secrets) may be
    embedded in exception messages; use field or variable names instead.
Post-conditions:
    Exit code constants are stable process termination codes, cache resolution
    returns an existing directory path or the input verbatim, and the typed
    exception hierarchy plus OOM classifiers behave deterministically for any
    ``BaseException`` instance handed to them.
"""

from __future__ import annotations

import os
from collections import deque

__all__ = [
    "EXIT_DATA_ERROR",
    "EXIT_OK",
    "EXIT_OOM",
    "EXIT_UNAVAILABLE",
    "ConfigValidationError",
    "ImageDataError",
    "ImageOutOfMemoryError",
    "ImageStageError",
    "ImageTransientError",
    "_OOM_MESSAGE_MARKERS",
    "_is_oom_exception",
    "is_oom_error",
    "resolve_hf_cache_dir",
]

EXIT_OK: int = 0
EXIT_DATA_ERROR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75

_OOM_MESSAGE_MARKERS: tuple[str, ...] = ("out of memory", "cudnn_status_alloc_failed")


def resolve_hf_cache_dir(hf_home: str) -> str:
    """Resolve the effective Hugging Face cache directory for a home path.

    Pre-conditions:
        ``hf_home`` is a non-empty filesystem path string describing the
        configured Hugging Face home directory. It is never mutated.
    Post-conditions:
        Returns ``os.path.join(hf_home, "hub")`` when that subdirectory
        already exists on disk, otherwise returns ``hf_home`` verbatim. The
        filesystem is only read, never created or modified.
    """
    hub_dir = os.path.join(hf_home, "hub")
    if os.path.isdir(hub_dir):
        return hub_dir
    return hf_home


class ConfigValidationError(ValueError):
    """Raised when a stage configuration or spec payload is invalid.

    Pre-conditions:
        The caller detected an invalid stage configuration or spec payload
        (missing key, wrong type, contradictory values) and built a message
        naming the offending field or variable.
    Post-conditions:
        The instance is a ``ValueError`` whose message identifies field or
        variable names only and never contains secret values such as tokens,
        credentials, or model repository secrets.
    """


class ImageStageError(Exception):
    """Base class for typed image stage failures carrying an exit code.

    Pre-conditions:
        ``message`` is a human-readable, non-secret description of the
        failure that names the relevant field or variable rather than any
        sensitive value.
    Post-conditions:
        ``Exception`` is initialised with ``message``, ``self.message`` equals
        the supplied ``message``, and ``self.exit_code`` exposes the process
        exit code for the error category (``EXIT_UNAVAILABLE`` by default).
    """

    exit_code: int = EXIT_UNAVAILABLE

    def __init__(self, message: str) -> None:
        """Store the message and delegate to ``Exception``.

        Pre-conditions:
            ``message`` is a string describing the failure without secrets.
        Post-conditions:
            ``str(instance) == message`` and ``instance.message == message``.
        """
        super().__init__(message)
        self.message = message


class ImageDataError(ImageStageError):
    """Raised for unrecoverable input or data problems.

    Pre-conditions:
        The caller hit a permanent data fault (missing asset, unreadable
        payload, invalid schema) that retrying cannot resolve.
    Post-conditions:
        ``exit_code`` is ``EXIT_DATA_ERROR`` so callers can terminate with the
        data-error status.
    """

    exit_code: int = EXIT_DATA_ERROR


class ImageTransientError(ImageStageError):
    """Raised for retryable, environment-related failures.

    Pre-conditions:
        The caller hit a temporary fault (network hiccup, service busy) that
        a later retry may clear.
    Post-conditions:
        ``exit_code`` is ``EXIT_UNAVAILABLE`` so callers can signal a
        retryable service-unavailable condition.
    """

    exit_code: int = EXIT_UNAVAILABLE


class ImageOutOfMemoryError(ImageStageError):
    """Raised when an image stage exhausted available memory.

    Pre-conditions:
        The caller detected an allocation failure or an explicit out-of-memory
        signal from the runtime.
    Post-conditions:
        ``exit_code`` is ``EXIT_OOM`` so callers can terminate with the
        out-of-memory status.
    """

    exit_code: int = EXIT_OOM


def _is_oom_exception(exc: BaseException) -> bool:
    """Classify a single exception as out-of-memory.

    Pre-conditions:
        ``exc`` is a ``BaseException`` instance. The exception graph is not
        inspected here; only ``exc`` itself is considered.
    Post-conditions:
        Returns ``True`` when ``exc`` is an ``ImageOutOfMemoryError`` or
        ``MemoryError``, when its type name is exactly ``OutOfMemoryError``,
        or when it is a ``RuntimeError`` whose lowercased message contains one
        of ``_OOM_MESSAGE_MARKERS``. Returns ``False`` otherwise. No exception
        attributes are mutated.
    """
    if isinstance(exc, ImageOutOfMemoryError | MemoryError):
        return True
    if type(exc).__name__ == "OutOfMemoryError":
        return True
    if isinstance(exc, RuntimeError):
        text = str(exc).lower()
        return any(marker in text for marker in _OOM_MESSAGE_MARKERS)
    return False


def is_oom_error(exc: BaseException) -> bool:
    """Report whether ``exc`` or any linked cause/context is out-of-memory.

    Pre-conditions:
        ``exc`` is a ``BaseException`` instance. Its ``__cause__`` and
        ``__context__`` chain may be cyclic or self-referential.
    Post-conditions:
        Traverses the ``__cause__``/``__context__`` graph iteratively, visiting
        each distinct exception at most once, and returns ``True`` as soon as a
        node classifies as out-of-memory, else ``False``. The exception graph
        is read-only and always terminates, even on cycles.
    """
    pending: deque[BaseException] = deque([exc])
    seen: set[int] = set()
    while pending:
        current = pending.popleft()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if _is_oom_exception(current):
            return True
        cause = current.__cause__
        if cause is not None and id(cause) not in seen:
            pending.append(cause)
        context = current.__context__
        if context is not None and id(context) not in seen:
            pending.append(context)
    return False
