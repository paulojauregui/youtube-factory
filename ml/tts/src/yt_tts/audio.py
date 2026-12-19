"""Audio post-processing helpers for Orpheus TTS output.

This module owns three narrow responsibilities that were previously embedded in
``yt_tts.synthesizer``:

* Unpacking Orpheus SNAC audio tokens into the three codebook layers expected by
  the SNAC decoder.
* Validating and normalising a single generated audio chunk to float32 mono.
* Encoding normalised float samples as 16-bit mono PCM WAV bytes.

The code is deliberately free of torch/transformers/snac imports so it can be
exercised in unit tests without loading any model machinery.
"""

from __future__ import annotations

import io
import wave
from collections.abc import Sequence

import numpy as np
import numpy.typing as npt

from yt_tts.errors import (
    ORPHEUS_AUDIO_TOKENS_START,
    ORPHEUS_END_OF_SPEECH,
    ORPHEUS_SNAC_CODEBOOK_SIZE,
    ORPHEUS_SNAC_TOKENS_PER_FRAME,
    ORPHEUS_START_OF_SPEECH,
    TTSDataError,
    TTSTransientError,
)

__all__ = ["decode_orpheus_snac_tokens", "encode_pcm16_wav", "normalize_chunk_audio"]


def decode_orpheus_snac_tokens(
    token_ids: Sequence[int],
) -> tuple[list[int], list[int], list[int]]:
    """Unpack Orpheus audio tokens into SNAC codebook layers.

    Pre-conditions:
        token_ids: Iterable of raw generated token ids, in generation order.
            Every element must be integral and convertible via ``int()``.

    Post-conditions:
        Returns three lists of codebook indices ``(layer_1, layer_2, layer_3)``.
        Audio tokens emitted before the final start-of-speech marker are
        discarded, decoding stops at the first end-of-speech marker, each code
        is offset by its layer's codebook base and clamped to
        ``[0, ORPHEUS_SNAC_CODEBOOK_SIZE - 1]``, and only whole frames of
        ``ORPHEUS_SNAC_TOKENS_PER_FRAME`` codes are decoded.

    Raises:
        TTSTransientError: No complete SNAC frame could be decoded.
    """
    ints = [int(raw_tok) for raw_tok in token_ids]

    last_sos = -1
    for idx, tok in enumerate(ints):
        if tok == ORPHEUS_START_OF_SPEECH:
            last_sos = idx
    if last_sos >= 0:
        ints = ints[last_sos + 1 :]

    codes: list[int] = []
    for tok in ints:
        if tok == ORPHEUS_END_OF_SPEECH:
            break
        if tok >= ORPHEUS_AUDIO_TOKENS_START:
            codes.append(tok - ORPHEUS_AUDIO_TOKENS_START)

    n_frames = len(codes) // ORPHEUS_SNAC_TOKENS_PER_FRAME
    if n_frames <= 0:
        raise TTSTransientError("orpheus generation yielded no decodable SNAC frames")

    limit = ORPHEUS_SNAC_CODEBOOK_SIZE - 1
    layer_1: list[int] = []
    layer_2: list[int] = []
    layer_3: list[int] = []

    for frame_idx in range(n_frames):
        base = frame_idx * ORPHEUS_SNAC_TOKENS_PER_FRAME
        t0, t1, t2, t3, t4, t5, t6 = codes[base : base + ORPHEUS_SNAC_TOKENS_PER_FRAME]
        layer_1.append(max(0, min(limit, t0)))
        layer_2.append(max(0, min(limit, t1 - ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t2 - 2 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t3 - 3 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_2.append(max(0, min(limit, t4 - 4 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t5 - 5 * ORPHEUS_SNAC_CODEBOOK_SIZE)))
        layer_3.append(max(0, min(limit, t6 - 6 * ORPHEUS_SNAC_CODEBOOK_SIZE)))

    return layer_1, layer_2, layer_3


def normalize_chunk_audio(samples: npt.NDArray[np.float32]) -> npt.NDArray[np.float32]:
    """Validate and normalise one generated audio chunk.

    Pre-conditions:
        samples: Numeric sample buffer, either 1-D or 2-D with a singleton
            dimension (for example ``(1, N)`` or ``(N, 1)``).

    Post-conditions:
        Returns a contiguous 1-D float32 array whose values are clipped to
        ``[-1.0, 1.0]``. Singleton dimensions are squeezed away before
        validation.

    Raises:
        TTSDataError: The chunk is not 1-D after squeezing, is empty, or
            contains non-finite samples.
    """
    arr = np.asarray(samples, dtype=np.float32)
    if arr.ndim == 2 and 1 in arr.shape:
        arr = np.squeeze(arr)
    if arr.ndim != 1:
        raise TTSDataError(f"audio chunk must be 1-D, got shape {arr.shape}")
    if arr.size == 0:
        raise TTSDataError("audio chunk is empty")
    if not bool(np.all(np.isfinite(arr))):
        raise TTSDataError("audio chunk contains non-finite samples")
    return np.clip(arr, -1.0, 1.0).astype(np.float32)


def encode_pcm16_wav(samples: npt.NDArray[np.float32], sample_rate_hz: int) -> bytes:
    """Encode normalised float samples as 16-bit mono PCM WAV bytes.

    Pre-conditions:
        samples: Audio buffer accepted by :func:`normalize_chunk_audio`.
        sample_rate_hz: Strictly positive WAV frame rate in hertz.

    Post-conditions:
        Returns WAV container bytes for a single-channel, 2-byte sample width,
        ``int(sample_rate_hz)`` frame-rate PCM stream. Input validation and
        clipping are delegated to :func:`normalize_chunk_audio`.

    Raises:
        TTSDataError: ``sample_rate_hz`` is not positive, or the chunk fails
            normalisation.
    """
    if sample_rate_hz <= 0:
        raise TTSDataError("sample_rate_hz must be > 0")

    arr = normalize_chunk_audio(samples)
    frames = np.round(np.clip(arr, -1.0, 1.0) * 32767.0).astype("<i2")

    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(int(sample_rate_hz))
        wav_file.writeframes(frames.tobytes())
    return buffer.getvalue()
