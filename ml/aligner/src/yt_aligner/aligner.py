"""Backward-compatible public facade for the aligner stage.

Pre-conditions:
    All stage definitions live in their focused submodules: ``yt_aligner.errors``,
    ``yt_aligner.models``, ``yt_aligner.wer``, ``yt_aligner.audio`` and
    ``yt_aligner.backends``.  Importing this module must stay dependency-free:
    it never loads optional heavy packages at import time.
Post-conditions:
    ``yt_aligner.aligner`` re-exports every stage contract, error, model, audio
    decoding helper, WER scoring utility and inference backend from those
    submodules, and lazily re-exports ``yt_aligner.pipeline`` and
    ``yt_aligner.reconcile`` symbols via ``__getattr__`` to avoid circular
    imports.  Legacy callers importing ``yt_aligner.aligner`` keep working
    unchanged.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

from yt_aligner.audio import (
    build_alignment_segments as build_alignment_segments,
)
from yt_aligner.audio import (
    decode_audio_to_16khz_mono as decode_audio_to_16khz_mono,
)
from yt_aligner.backends import (
    FasterWhisperTranscriber as FasterWhisperTranscriber,
)
from yt_aligner.backends import (
    ForcedAligner as ForcedAligner,
)
from yt_aligner.backends import (
    Transcriber as Transcriber,
)
from yt_aligner.backends import (
    WhisperXForcedAligner as WhisperXForcedAligner,
)
from yt_aligner.backends import (
    _ctranslate2_cuda_available as _ctranslate2_cuda_available,
)
from yt_aligner.backends import (
    _is_ctranslate2_cuda_unsupported as _is_ctranslate2_cuda_unsupported,
)
from yt_aligner.errors import (
    CPU_FALLBACK_TRANSCRIBE_MODEL as CPU_FALLBACK_TRANSCRIBE_MODEL,
)
from yt_aligner.errors import (
    DEFAULT_WER_THRESHOLD as DEFAULT_WER_THRESHOLD,
)
from yt_aligner.errors import (
    EXIT_DATAERR as EXIT_DATAERR,
)
from yt_aligner.errors import (
    EXIT_OK as EXIT_OK,
)
from yt_aligner.errors import (
    EXIT_OOM as EXIT_OOM,
)
from yt_aligner.errors import (
    EXIT_UNAVAILABLE as EXIT_UNAVAILABLE,
)
from yt_aligner.errors import (
    FORCED_ALIGN_MODEL as FORCED_ALIGN_MODEL,
)
from yt_aligner.errors import (
    PRIMARY_TRANSCRIBE_MODEL as PRIMARY_TRANSCRIBE_MODEL,
)
from yt_aligner.errors import (
    TARGET_SAMPLE_RATE as TARGET_SAMPLE_RATE,
)
from yt_aligner.errors import (
    AlignerDataError as AlignerDataError,
)
from yt_aligner.errors import (
    AlignerError as AlignerError,
)
from yt_aligner.errors import (
    AlignerOOMError as AlignerOOMError,
)
from yt_aligner.errors import (
    AlignerUnavailableError as AlignerUnavailableError,
)
from yt_aligner.errors import (
    _is_cuda_oom as _is_cuda_oom,
)
from yt_aligner.models import (
    AlignerInputs as AlignerInputs,
)
from yt_aligner.models import (
    AlignerOutputs as AlignerOutputs,
)
from yt_aligner.models import (
    AlignmentSegment as AlignmentSegment,
)
from yt_aligner.models import (
    ArtifactChecksum as ArtifactChecksum,
)
from yt_aligner.models import (
    BrandTokens as BrandTokens,
)
from yt_aligner.models import (
    ScriptScene as ScriptScene,
)
from yt_aligner.models import (
    SentenceTimingHint as SentenceTimingHint,
)
from yt_aligner.models import (
    ShortScript as ShortScript,
)
from yt_aligner.models import (
    StageResult as StageResult,
)
from yt_aligner.models import (
    StageSpec as StageSpec,
)
from yt_aligner.models import (
    WERReport as WERReport,
)
from yt_aligner.wer import (
    _SCALE_WORDS as _SCALE_WORDS,
)
from yt_aligner.wer import (
    _TEEN_WORDS as _TEEN_WORDS,
)
from yt_aligner.wer import (
    _TENS_WORDS as _TENS_WORDS,
)
from yt_aligner.wer import (
    _UNIT_WORDS as _UNIT_WORDS,
)
from yt_aligner.wer import (
    _WER_TOKEN_RE as _WER_TOKEN_RE,
)
from yt_aligner.wer import (
    _EditOps as _EditOps,
)
from yt_aligner.wer import (
    _levenshtein_ops as _levenshtein_ops,
)
from yt_aligner.wer import (
    _normalize_number_tokens as _normalize_number_tokens,
)
from yt_aligner.wer import (
    _parse_cardinal_number as _parse_cardinal_number,
)
from yt_aligner.wer import (
    _parse_spoken_year as _parse_spoken_year,
)
from yt_aligner.wer import (
    _parse_two_digit_word as _parse_two_digit_word,
)
from yt_aligner.wer import (
    _parse_under_thousand as _parse_under_thousand,
)
from yt_aligner.wer import (
    compute_wer as compute_wer,
)
from yt_aligner.wer import (
    normalize_wer_tokens as normalize_wer_tokens,
)

if TYPE_CHECKING:
    from yt_aligner.pipeline import (  # noqa: I001
        AlignerPipeline as AlignerPipeline,
        Boto3S3ArtifactStore as Boto3S3ArtifactStore,
        S3ArtifactStore as S3ArtifactStore,
        emit_progress as emit_progress,
        main as main,
        run_from_env as run_from_env,
    )
    from yt_aligner.reconcile import (
        reconcile_lexical_timings as reconcile_lexical_timings,
    )

_LAZY_PIPELINE_EXPORTS: frozenset[str] = frozenset(
    {
        "AlignerPipeline",
        "Boto3S3ArtifactStore",
        "S3ArtifactStore",
        "emit_progress",
        "main",
        "run_from_env",
    }
)


def __getattr__(name: str) -> Any:
    """Lazily re-export pipeline and reconcile symbols without circular imports.

    Pre-conditions:
        ``name`` is an attribute lookup on ``yt_aligner.aligner``.
    Post-conditions:
        Resolves re-exported pipeline/reconcile symbols after module
        initialisation completes, or raises ``AttributeError``.
    """
    if name in _LAZY_PIPELINE_EXPORTS:
        import yt_aligner.pipeline as pipeline_mod

        return getattr(pipeline_mod, name)
    if name == "reconcile_lexical_timings":
        import yt_aligner.reconcile as reconcile_mod

        return reconcile_mod.reconcile_lexical_timings
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


if __name__ == "__main__":
    sys.modules.setdefault("yt_aligner.aligner", sys.modules[__name__])
    from yt_aligner.pipeline import main as _cli_main

    raise SystemExit(_cli_main())
