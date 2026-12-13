"""Package entry point for the headless YouTube Shorts Factory Wan2.2 video stage.

This package hosts the per-scene image-to-video (I2V) ML stage that renders
Wan2.2 clips, emits single-line JSON progress records on stdout, and reports
standardized exit codes for data, availability, and out-of-memory failures.

This module is intentionally import-light: it exposes only package metadata so
that importing ``yt_video`` never pulls heavy GPU/network dependencies
(``torch``, ``diffusers``, ``transformers``, ``accelerate``, ``safetensors``,
``einops``, ``ftfy``, ``imageio``, ``imageio_ffmpeg``). Those libraries are
imported lazily inside GPU backend methods by the submodules that need them.

Pre-conditions:
    None. Importing this module requires only the Python standard library and a
    Python interpreter satisfying ``>=3.12,<3.15``. No environment variables,
    credentials, network access, CUDA devices, or model weights are required.

Post-conditions:
    The ``yt_video`` package object is initialized with ``__version__`` set to
    ``"0.1.0"`` and ``__all__`` set to ``["__version__"]``. Zero relative
    imports are performed, zero heavy ML/CUDA/network dependencies are imported,
    no files are created or deleted, and no emojis appear in this module.
"""

__version__ = "0.1.0"

__all__ = ["__version__"]
