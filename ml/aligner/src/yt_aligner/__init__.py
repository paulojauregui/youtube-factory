"""Public package surface for the ``yt_aligner`` ML stage.

This module is intentionally lightweight: it declares package metadata only and
performs no imports of heavy runtime dependencies (numpy, soundfile, boto3,
pydantic, torch, faster_whisper, whisperx). Importing ``yt_aligner`` in tests,
CLI shims, or container smoke checks must never trigger model loading, GPU
discovery, or network access; consumers import concrete symbols directly from
their defining modules, for example ``from yt_aligner.aligner import main`` or
``from yt_aligner.ass_writer import render_ass_subtitles``.

Pre-conditions:
    - No caller-side state is required; this module has no runtime inputs.
    - The package must be importable from ``src`` (absolute imports only;
      relative imports are banned repository-wide by Ruff ``TID252``).

Post-conditions:
    - ``__version__`` is the semantic version string of the installed stage
      package and stays in sync with ``[tool.poetry].version`` in
      ``pyproject.toml``.
    - ``__all__`` advertises exactly the lightweight metadata symbols exported
      here, keeping the import side effects of ``import yt_aligner`` at zero.
    - No submodule of this package may import ``av`` (PyAV) or ``pyannote``;
      audio decoding uses the ``ffmpeg`` CLI plus ``soundfile``, and forced
      alignment uses ``whisperx.load_align_model`` / ``whisperx.align`` only.
"""

from __future__ import annotations

__version__ = "0.1.0"

__all__ = ["__version__"]
