"""Typed errors, exit codes, and shared model token constants for the TTS pipeline.

This module centralises the failure taxonomy used by the TTS stages (data,
transient, out-of-memory), the process exit codes they map onto, Hugging Face
cache directory resolution, and the Orpheus/SNAC special token identifiers
shared by generation and decoding code paths.

It is intentionally free of heavy runtime dependencies: importing this module
must never pull in torch, transformers, snac, or any other GPU package.
"""

from __future__ import annotations

import os

from yt_tts.config import EXIT_DATA_ERROR, EXIT_OK, EXIT_OOM, EXIT_UNAVAILABLE

_OOM_MARKERS: tuple[str, ...] = ("out of memory", "cudnn_status_alloc_failed")

ORPHEUS_BEGIN_OF_TEXT: int = 128000
ORPHEUS_START_OF_HUMAN: int = 128259
ORPHEUS_END_OF_TEXT: int = 128009
ORPHEUS_END_OF_HUMAN: int = 128260
ORPHEUS_START_OF_AI: int = 128261
ORPHEUS_START_OF_SPEECH: int = 128257
ORPHEUS_END_OF_SPEECH: int = 128258
ORPHEUS_AUDIO_TOKENS_START: int = 128266
ORPHEUS_SNAC_CODEBOOK_SIZE: int = 4096
ORPHEUS_SNAC_TOKENS_PER_FRAME: int = 7
ORPHEUS_PAD_TOKEN_ID: int = 128263
DEFAULT_SNAC_MODEL_ID: str = "hubertsiuzdak/snac_24khz"


def resolve_hf_cache_dir(hf_home: str) -> str:
    """Resolve the effective Hugging Face cache directory.

    Pre-conditions:
        hf_home: An filesystem path string naming the configured Hugging Face
            home directory. The path need not exist.
    Post-conditions:
        Returns ``os.path.join(hf_home, "hub")`` when that directory exists,
        otherwise returns ``hf_home`` unchanged. No directories are created and
        no exception is raised for missing paths.
    """
    hub_dir = os.path.join(hf_home, "hub")
    if os.path.isdir(hub_dir):
        return hub_dir
    return hf_home


class TTSStageError(Exception):
    """Base class for failures raised by a TTS pipeline stage.

    Pre-conditions:
        Subclasses must not assume any particular ``exit_code`` unless they set
        one explicitly or receive one via ``__init__``.
    Post-conditions:
        Instances carry a human-readable ``message``, a usable ``exit_code``
        for process termination, and behave as standard exceptions.
    """

    exit_code: int = EXIT_UNAVAILABLE

    def __init__(self, message: str, exit_code: int | None = None) -> None:
        """Store the message and optional exit code override.

        Pre-conditions:
            message: Non-empty description of the failure.
            exit_code: Either ``None`` (keep the class default) or an int
                suitable for process termination.
        Post-conditions:
            ``self.message`` equals ``message``; ``self.exit_code`` equals
            ``exit_code`` when provided, otherwise the class attribute value;
            the message is passed to :class:`Exception`.
        """
        self.message = message
        if exit_code is not None:
            self.exit_code = exit_code
        super().__init__(message)


class TTSDataError(TTSStageError):
    """Invalid, missing, or unreadable input data for a TTS stage.

    Pre-conditions:
        Raised only for user-correctable input problems, not infrastructure
        faults.
    Post-conditions:
        ``exit_code`` defaults to ``EXIT_DATA_ERROR`` unless overridden via
        ``__init__``.
    """

    exit_code: int = EXIT_DATA_ERROR


class TTSTransientError(TTSStageError):
    """Retryable infrastructure failure such as a network or service blip.

    Pre-conditions:
        Raised only when retrying the same operation could plausibly succeed.
    Post-conditions:
        ``exit_code`` defaults to ``EXIT_UNAVAILABLE`` unless overridden via
        ``__init__``.
    """

    exit_code: int = EXIT_UNAVAILABLE


class TTSOutOfMemoryError(TTSStageError):
    """Device or host memory exhaustion during synthesis.

    Pre-conditions:
        Raised when an allocation failed and reducing workload is the only
        viable remediation.
    Post-conditions:
        ``exit_code`` defaults to ``EXIT_OOM`` unless overridden via
        ``__init__``.
    """

    exit_code: int = EXIT_OOM


def is_oom_error(exc: BaseException) -> bool:
    """Classify an exception chain as an out-of-memory failure.

    Pre-conditions:
        exc: Any exception instance; its ``__cause__`` and ``__context__``
            chain may be arbitrarily deep or cyclic.
    Post-conditions:
        Returns ``True`` if any exception in the chain is a
        :class:`TTSOutOfMemoryError`, a :class:`MemoryError`, a class named
        ``OutOfMemoryError`` (for example from torch), or a :class:`RuntimeError`
        whose message contains an OOM marker. Cycles are visited once and
        ``False`` is returned when no match is found.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None:
        fingerprint = id(current)
        if fingerprint in seen:
            break
        seen.add(fingerprint)
        if isinstance(current, TTSOutOfMemoryError | MemoryError):
            return True
        if type(current).__name__ == "OutOfMemoryError":
            return True
        if isinstance(current, RuntimeError):
            text = str(current).lower()
            if any(marker in text for marker in _OOM_MARKERS):
                return True
        current = current.__cause__ or current.__context__
    return False


__all__ = [
    "EXIT_OK",
    "EXIT_DATA_ERROR",
    "EXIT_UNAVAILABLE",
    "EXIT_OOM",
    "ORPHEUS_BEGIN_OF_TEXT",
    "ORPHEUS_START_OF_HUMAN",
    "ORPHEUS_END_OF_TEXT",
    "ORPHEUS_END_OF_HUMAN",
    "ORPHEUS_START_OF_AI",
    "ORPHEUS_START_OF_SPEECH",
    "ORPHEUS_END_OF_SPEECH",
    "ORPHEUS_AUDIO_TOKENS_START",
    "ORPHEUS_SNAC_CODEBOOK_SIZE",
    "ORPHEUS_SNAC_TOKENS_PER_FRAME",
    "ORPHEUS_PAD_TOKEN_ID",
    "DEFAULT_SNAC_MODEL_ID",
    "TTSStageError",
    "TTSDataError",
    "TTSTransientError",
    "TTSOutOfMemoryError",
    "is_oom_error",
    "resolve_hf_cache_dir",
]
