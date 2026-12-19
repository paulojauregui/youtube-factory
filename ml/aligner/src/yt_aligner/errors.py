"""Exit codes, tuning constants and error taxonomy for the aligner stage.

This module is the single source of truth for the aligner's process contract
(stage exit codes), its model/audio constants, and the ``AlignerError``
exception hierarchy used to map failures onto those exit codes. It also
provides cycle-safe CUDA out-of-memory detection for exception chains.

The module is deliberately dependency free: it must stay importable in
environments where PyAV (``av``) or ``pyannote`` are unavailable, so imports of
those packages are forbidden here.

Pre-conditions:
    None. Importing this module has no side effects, allocates no resources and
    performs no I/O. Callers must not mutate the module-level constants.
Post-conditions:
    All exit-code constants hold the sysexits-compatible values ``EXIT_OK`` = 0,
    ``EXIT_DATAERR`` = 65, ``EXIT_UNAVAILABLE`` = 69 and ``EXIT_OOM`` = 75. The
    audio/model constants expose the fixed values used by the transcription and
    forced-alignment stages. Every ``AlignerError`` subclass carries a
    ``message: str`` and an ``exit_code: int``, and ``_is_cuda_oom`` returns a
    ``bool`` for any ``BaseException`` without raising or looping forever.
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# Stage exit codes (sysexits-compatible)
# ---------------------------------------------------------------------------

EXIT_OK: int = 0
EXIT_DATAERR: int = 65
EXIT_UNAVAILABLE: int = 69
EXIT_OOM: int = 75

# ---------------------------------------------------------------------------
# Audio and thresholds
# ---------------------------------------------------------------------------

TARGET_SAMPLE_RATE: int = 16000
DEFAULT_WER_THRESHOLD: float = 0.08

# ---------------------------------------------------------------------------
# Model identifiers
# ---------------------------------------------------------------------------

PRIMARY_TRANSCRIBE_MODEL: str = "large-v3-turbo"
CPU_FALLBACK_TRANSCRIBE_MODEL: str = "small.en"
FORCED_ALIGN_MODEL: str = "WAV2VEC2_ASR_LARGE_LV60K_960H"


class AlignerError(Exception):
    """Base class for every recoverable aligner failure.

    An ``AlignerError`` couples a human-readable message with the process exit
    code the CLI should report, so error handling stays a single ``except``
    plus ``sys.exit(exc.exit_code)`` at the boundary.

    Pre-conditions:
        ``message`` must be a ``str`` intended for logs or the terminal; it is
        stored verbatim and is never truncated. ``exit_code`` must be an ``int``
        suitable for ``sys.exit`` (0-255 in practice).
    Post-conditions:
        The instance is a valid ``Exception`` whose ``args`` are ``(message,)``,
        ``self.message`` equals ``message`` and ``self.exit_code`` equals
        ``exit_code``.
    """

    def __init__(self, message: str, exit_code: int) -> None:
        """Store the message and the exit code to report for the failure.

        Pre-conditions:
            ``message`` is a ``str``; ``exit_code`` is an ``int`` exit code.
        Post-conditions:
            ``super().__init__(message)`` has run, ``self.message == message``
            and ``self.exit_code == exit_code``.
        """
        super().__init__(message)
        self.message = message
        self.exit_code = exit_code


class AlignerDataError(AlignerError):
    """Input, media or alignment data is invalid, missing or unparseable.

    Maps to ``EXIT_DATAERR`` so callers can distinguish unusable inputs from
    transient infrastructure problems.

    Pre-conditions:
        ``message`` is a ``str`` describing the offending input. ``exit_code``
        is an ``int``; when omitted it defaults to ``EXIT_DATAERR``.
    Post-conditions:
        The instance is an ``AlignerError`` with ``self.message == message`` and
        ``self.exit_code == exit_code`` (``EXIT_DATAERR`` by default).
    """

    def __init__(self, message: str, exit_code: int = EXIT_DATAERR) -> None:
        """Initialise a data error with the data-error exit code.

        Pre-conditions:
            ``message`` is a ``str``; ``exit_code`` is an ``int`` exit code.
        Post-conditions:
            ``self.message == message`` and ``self.exit_code == exit_code``,
            defaulting to ``EXIT_DATAERR``.
        """
        super().__init__(message, exit_code)


class AlignerUnavailableError(AlignerError):
    """A required dependency, model, device or external service is missing.

    Covers missing binaries, unloadable models and unreachable services; these
    failures are retryable once the environment is repaired.

    Pre-conditions:
        ``message`` is a ``str`` naming the unavailable dependency or service.
        ``exit_code`` is an ``int``; when omitted it defaults to
        ``EXIT_UNAVAILABLE``.
    Post-conditions:
        The instance is an ``AlignerError`` with ``self.message == message`` and
        ``self.exit_code == exit_code`` (``EXIT_UNAVAILABLE`` by default).
    """

    def __init__(self, message: str, exit_code: int = EXIT_UNAVAILABLE) -> None:
        """Initialise an availability error with the unavailable exit code.

        Pre-conditions:
            ``message`` is a ``str``; ``exit_code`` is an ``int`` exit code.
        Post-conditions:
            ``self.message == message`` and ``self.exit_code == exit_code``,
            defaulting to ``EXIT_UNAVAILABLE``.
        """
        super().__init__(message, exit_code)


class AlignerOOMError(AlignerError):
    """GPU or host memory was exhausted while transcribing or aligning.

    Raised when :func:`_is_cuda_oom` recognises a backend out-of-memory failure,
    which lets the CLI fall back to a smaller model or the CPU.

    Pre-conditions:
        ``message`` is a ``str`` describing the memory-exhaustion context.
        ``exit_code`` is an ``int``; when omitted it defaults to ``EXIT_OOM``.
    Post-conditions:
        The instance is an ``AlignerError`` with ``self.message == message`` and
        ``self.exit_code == exit_code`` (``EXIT_OOM`` by default).
    """

    def __init__(self, message: str, exit_code: int = EXIT_OOM) -> None:
        """Initialise an out-of-memory error with the OOM exit code.

        Pre-conditions:
            ``message`` is a ``str``; ``exit_code`` is an ``int`` exit code.
        Post-conditions:
            ``self.message == message`` and ``self.exit_code == exit_code``,
            defaulting to ``EXIT_OOM``.
        """
        super().__init__(message, exit_code)


def _is_cuda_oom(exc: BaseException) -> bool:
    """Return whether ``exc`` or anything in its chain is a CUDA out-of-memory error.

    Detection is twofold: an exception type literally named
    ``OutOfMemoryError`` (torch reports ``torch.cuda.OutOfMemoryError``) or a
    message containing ``"out of memory"``. Both ``__cause__`` (explicit
    ``raise ... from ...``) and ``__context__`` (implicit chaining during
    handling) are followed, because wrappers frequently keep the backend error
    only in the implicit context.

    Traversal is cycle-safe: each exception identity is visited at most once, so
    self-referential or mutually referential chains terminate.

    Pre-conditions:
        ``exc`` is a ``BaseException``. Exceptions with raising ``__str__``
        implementations are outside the contract, since ``str(exc)`` is
        evaluated for every visited node.
    Post-conditions:
        Returns ``True`` if a visited exception is named ``OutOfMemoryError`` or
        its lower-cased string contains ``"out of memory"``; otherwise ``False``.
        No exception is raised and the traversal always terminates.
    """
    pending: list[BaseException] = [exc]
    seen: set[int] = {id(exc)}

    while pending:
        current = pending.pop()
        if current.__class__.__name__ == "OutOfMemoryError":
            return True
        if "out of memory" in str(current).lower():
            return True

        for linked in (current.__cause__, current.__context__):
            if linked is not None and id(linked) not in seen:
                seen.add(id(linked))
                pending.append(linked)

    return False
