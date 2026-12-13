"""Package entry point for the YouTube Shorts Factory image ML stage.

Exposes the package version only. This module performs zero third-party or GPU
imports so that importing ``yt_image`` never pulls in ``torch``, ``diffusers``,
``transformers``, ``accelerate``, ``safetensors`` or ``sentencepiece``. Heavy
CUDA/model dependencies are imported lazily inside GPU backend methods only.

Pre-conditions:
    None. Importing this module has no runtime, filesystem, network or
    environment requirements.

Post-conditions:
    ``yt_image.__version__`` is the string ``"0.1.0"`` and
    ``yt_image.__all__`` is ``["__version__"]``. No third-party module has been
    imported as a side effect of this import.
"""

__version__ = "0.1.0"

__all__ = ["__version__"]
