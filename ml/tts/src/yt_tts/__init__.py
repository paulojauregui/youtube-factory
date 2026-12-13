"""Headless YouTube Shorts Factory narration TTS ML stage.

Package entry point for the ``yt_tts`` ML stage that renders narration audio
with Orpheus-3B or Qwen3-TTS backends and publishes normalized WAV payloads to
S3-compatible object storage. This module intentionally performs no heavy or
third-party imports so that importing the package stays cheap on CPU-only
machines and inside container build steps.

Pre-conditions:
    None. Importing this module has no runtime, environment, or network
    requirements and triggers no lazy GPU imports.

Post-conditions:
    The ``yt_tts`` package namespace is initialized and exposes the public
    ``__version__`` string ("0.1.0") plus ``__all__``. No modules under
    ``yt_tts`` other than this one are imported, and no GPU dependencies
    (``torch``, ``transformers``, ``accelerate``, ``safetensors``, ``einops``,
    ``snac``, ``orpheus_tts``, ``qwen_tts``) are loaded.
"""

__version__ = "0.1.0"

__all__ = ["__version__"]
