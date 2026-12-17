"""Lazy TTS inference backends for the Orpheus and Qwen3-TTS tiers.

Pre-conditions:
    Importable in a bare image: this module performs no top-level ``torch``,
    ``transformers``, ``snac``, ``orpheus_tts`` or ``qwen_tts`` import, and no
    weight download is triggered by constructing a backend.

Post-conditions:
    Exposes the :class:`TTSBackend` protocol, the concrete
    :class:`OrpheusTTSBackend` and :class:`Qwen3TTSBackend` implementations and
    the :func:`create_backend` factory; every heavy dependency is imported only
    inside the method that needs it, and memory exhaustion surfaces as
    :class:`~yt_tts.errors.TTSOutOfMemoryError`.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

import numpy as np
import numpy.typing as npt

from yt_tts.audio import decode_orpheus_snac_tokens, normalize_chunk_audio
from yt_tts.config import ContainerEnvConfig, TTSBackendKind, TTSStageSpec
from yt_tts.errors import (
    DEFAULT_SNAC_MODEL_ID,
    ORPHEUS_BEGIN_OF_TEXT,
    ORPHEUS_END_OF_HUMAN,
    ORPHEUS_END_OF_SPEECH,
    ORPHEUS_END_OF_TEXT,
    ORPHEUS_PAD_TOKEN_ID,
    ORPHEUS_START_OF_HUMAN,
    TTSDataError,
    TTSOutOfMemoryError,
    TTSStageError,
    TTSTransientError,
    is_oom_error,
    resolve_hf_cache_dir,
)


class TTSBackend(Protocol):
    """Lazy inference backend contract; model loading stays out of this module.

    Pre-conditions: implementations defer heavy imports and weight loading until first use.
    Post-conditions: all members are callable in any order and are safe to query repeatedly.
    """

    @property
    def model_id(self) -> str:
        """Identifier of the model actually loaded.

        Pre-conditions: queryable before and after loading without triggering a download.
        Post-conditions: returns a non-empty, cache-safe identifier that never changes.
        """
        ...

    @property
    def sample_rate_hz(self) -> int:
        """Native sample rate produced by the backend in hertz.

        Pre-conditions: must be reported without loading weights when the value is static.
        Post-conditions: returns a positive integral hertz value matching synthesize_chunk
        output, so downstream resampling and timing math stay consistent.
        """
        ...

    def synthesize_chunk(self, text: str, voice_preset: str, seed: int) -> npt.NDArray[np.float32]:
        """Synthesise one narration chunk to mono float32 PCM samples.

        Pre-conditions: text is a non-empty validated chunk, voice_preset is an allowed
        preset, seed is deterministic; the same arguments must yield the same audio.
        Post-conditions: returns a 1-D contiguous float32 array in [-1.0, 1.0] at
        sample_rate_hz, and raises TTSOutOfMemoryError on exhaustion instead of crashing.
        """
        ...

    def peak_memory_gib(self) -> float:
        """Peak device/host memory observed so far in GiB.

        Pre-conditions: may be called before any synthesis; no reset is performed.
        Post-conditions: returns a non-negative value that is never lower than a previously
        reported peak for this instance.
        """
        ...

    def current_memory_gib(self) -> float:
        """Current device/host memory usage in GiB.

        Pre-conditions: may be called at any point in the instance lifetime.
        Post-conditions: returns a non-negative instantaneous reading, at most
        peak_memory_gib, and never raises for an unloaded model.
        """
        ...

_GIB: float = float(1024**3)


def _host_memory_gib() -> float:
    """Read the process resident set size in GiB from procfs, or 0.0 when unavailable."""
    try:
        with open("/proc/self/statm", encoding="utf-8") as handle:
            fields = handle.read().split()
        resident_pages = float(fields[1])
        page_size = float(os.sysconf("SC_PAGE_SIZE"))
    except (OSError, ValueError, IndexError):
        return 0.0
    return max(0.0, resident_pages * page_size / _GIB)


class _BaseTransformersTTSBackend:
    """Shared lazy transformers backend: deferred import, bf16 load, OOM mapping.

    Pre-conditions: subclasses are constructed with a TTSStageSpec and ContainerEnvConfig.
    Post-conditions: torch and transformers are imported only inside methods, never at module
    import time; every memory-exhaustion failure surfaces as TTSOutOfMemoryError.
    """

    def __init__(self, spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration without touching torch, transformers, or the GPU.

        Pre-conditions: spec and env_cfg are validated models.
        Post-conditions: the instance is unloaded and safe to construct on a CPU-only host.
        """
        self._spec = spec
        self._env_cfg = env_cfg
        self._model: Any = None
        self._processor: Any = None
        self._tokenizer: Any = None
        self._loaded: bool = False
        self._peak_gib: float = 0.0

    @property
    def model_id(self) -> str:
        """Identifier of the model actually loaded."""
        return self._spec.resolved_model_id

    @property
    def sample_rate_hz(self) -> int:
        """Native sample rate produced by the backend in hertz."""
        return int(self._spec.sample_rate_hz)

    @property
    def backend_kind(self) -> TTSBackendKind:
        """Backend tier this instance serves."""
        raise NotImplementedError

    @staticmethod
    def _torch() -> Any:
        """Import torch lazily so this module stays importable without the gpu extra."""
        import torch

        return torch

    @classmethod
    def _cuda_available(cls, torch: Any) -> bool:
        """Report whether a usable CUDA device exists for the lazily imported torch."""
        return bool(torch.cuda.is_available())

    def _release_memory(self, torch: Any) -> None:
        """Ask the CUDA allocator to drop cached blocks when CUDA is in use."""
        if self._cuda_available(torch):
            torch.cuda.empty_cache()

    def _load_kwargs(self, torch: Any) -> dict[str, Any]:
        """Return the shared from_pretrained options for an offline bf16 load."""
        return {
            "torch_dtype": torch.bfloat16,
            "local_files_only": self._env_cfg.hf_hub_offline,
            "cache_dir": resolve_hf_cache_dir(self._env_cfg.hf_home),
        }

    def _uses_processor(self) -> bool:
        """Whether this backend loads an AutoProcessor instead of a bare tokenizer."""
        return False

    def _ensure_loaded(self) -> None:
        """Load tokenizer/processor and model once, mapping OOM to a typed stage error.

        Pre-conditions: the model weights are reachable from the HF cache or hub.
        Post-conditions: model and tokenizer attributes are populated and _loaded is True;
        memory exhaustion raises TTSOutOfMemoryError after the allocator cache is released.
        """
        if self._loaded:
            return
        torch = self._torch()
        try:
            from transformers import AutoModelForCausalLM, AutoProcessor, AutoTokenizer
        except ImportError as exc:
            raise TTSTransientError("transformers is not installed in this image") from exc
        model_id = self.model_id
        try:
            os.makedirs(self._env_cfg.hf_home, exist_ok=True)
        except OSError as exc:
            raise TTSTransientError(
                f"cannot prepare model cache at {self._env_cfg.hf_home}"
            ) from exc
        torch.manual_seed(int(self._spec.seed))
        kwargs = self._load_kwargs(torch)
        try:
            if self._uses_processor():
                self._processor = AutoProcessor.from_pretrained(
                    model_id,
                    cache_dir=kwargs["cache_dir"],
                    local_files_only=kwargs["local_files_only"],
                )
                self._tokenizer = getattr(self._processor, "tokenizer", None)
            if self._tokenizer is None:
                self._tokenizer = AutoTokenizer.from_pretrained(
                    model_id,
                    cache_dir=kwargs["cache_dir"],
                    local_files_only=kwargs["local_files_only"],
                )
            self._model = AutoModelForCausalLM.from_pretrained(model_id, **kwargs)
            if hasattr(self._model, "eval"):
                self._model.eval()
            if self._cuda_available(torch) and hasattr(self._model, "to"):
                self._model = self._model.to("cuda")
        except Exception as exc:
            self._release_memory(torch)
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    f"{self.backend_kind.value} model load exhausted memory"
                ) from exc
            raise TTSTransientError(
                f"{self.backend_kind.value} model load failed: {type(exc).__name__}"
            ) from exc
        self._loaded = True

    def _format_prompt(self, text: str, voice_preset: str) -> str:
        """Render the model-specific prompt for one narration chunk."""
        raise NotImplementedError

    def _fast_path_waveform(self, prompt: str, seed: int) -> npt.NDArray[np.float32] | None:
        """Optional dedicated-library fast path; return None to use transformers."""
        return None

    @staticmethod
    def _model_device(model: Any) -> Any:
        """Resolve the execution device from a loaded model module."""
        if hasattr(model, "device"):
            return model.device
        params = getattr(model, "parameters", None)
        if callable(params):
            return next(params()).device
        return "cpu"

    def _encode_inputs(
        self,
        torch: Any,
        tokenizer: Any,
        text: str,
        voice_preset: str,
        device: Any,
    ) -> dict[str, Any]:
        """Encode one chunk into model input tensors placed on ``device``."""
        prompt = self._format_prompt(text, voice_preset)
        encoded: Any = tokenizer(prompt, return_tensors="pt")
        return {
            name: value.to(device) if hasattr(value, "to") else value
            for name, value in encoded.items()
        }

    def _generate_kwargs(self, prompt: str, encoded: Mapping[str, Any]) -> dict[str, Any]:
        """Build Hugging Face ``model.generate`` keyword arguments."""
        del encoded
        return {
            "do_sample": True,
            "max_new_tokens": self._max_new_tokens(prompt),
        }

    @staticmethod
    def _extract_generated_tokens(generated: Any, encoded: Mapping[str, Any]) -> Any:
        """Strip prompt prefix tokens when ``generated`` is a 2-D token batch."""
        input_ids = encoded.get("input_ids")
        if (
            input_ids is not None
            and hasattr(generated, "ndim")
            and getattr(generated, "ndim", 0) == 2
            and hasattr(input_ids, "shape")
            and len(input_ids.shape) == 2
        ):
            prompt_len = int(input_ids.shape[1])
            if int(generated.shape[1]) > prompt_len:
                return generated[:, prompt_len:]
        return generated

    def _max_new_tokens(self, prompt: str) -> int:
        """Bound generation length from the prompt size and output sample rate."""
        estimate = int(len(prompt) * max(8, self.sample_rate_hz // 40))
        return int(max(64, min(4096, estimate)))

    @staticmethod
    def _to_float32_array(candidate: Any) -> npt.NDArray[np.float32]:
        """Convert a tensor, ndarray, or nested sequence into a float32 ndarray."""
        value: Any = candidate
        if isinstance(value, list | tuple) and value:
            value = value[0]
        if hasattr(value, "detach"):
            value = value.detach().float().cpu().numpy()
        elif hasattr(value, "tolist"):
            value = value.tolist()
        return np.asarray(value, dtype=np.float32)

    def _decode_waveform(self, torch: Any, generated: Any) -> npt.NDArray[np.float32]:
        """Decode generated ids into a waveform via the model's audio decoder path.

        Pre-conditions: generated is the output of generate() and the model exposes an audio
        decoder, vocoder, or processor decode entry point.
        Post-conditions: returns a raw float32 waveform array; raises TTSTransientError when
        the model offers no decode path.
        """
        model = self._model
        for attr in ("audio_decoder", "decoder", "vocoder"):
            component = getattr(model, attr, None)
            if component is None:
                continue
            with torch.no_grad():
                if hasattr(component, "decode"):
                    decoded: Any = component.decode(generated)
                else:
                    try:
                        decoded = component(generated, output_type="np")
                    except TypeError:
                        decoded = component(generated)
            return self._to_float32_array(decoded)
        processor = self._processor
        if processor is not None and hasattr(processor, "decode"):
            try:
                decoded = processor.decode(generated, output_type="np")
            except TypeError:
                decoded = processor.decode(generated)
            return self._to_float32_array(decoded)
        raise TTSTransientError(f"{self.backend_kind.value} model exposes no audio decode path")

    def synthesize_chunk(self, text: str, voice_preset: str, seed: int) -> npt.NDArray[np.float32]:
        """Synthesise one narration chunk to mono float32 PCM samples.

        Pre-conditions: text is non-empty narration; seed is a non-negative integer.
        Post-conditions: returns a normalised 1-D float32 array; raises TTSDataError for empty
        text and TTSOutOfMemoryError after releasing the allocator cache on OOM.
        """
        if not text.strip():
            raise TTSDataError("chunk text must not be empty")
        self._ensure_loaded()
        torch = self._torch()
        prompt = self._format_prompt(text, voice_preset)
        try:
            fast = self._fast_path_waveform(prompt, seed)
            if fast is not None:
                return normalize_chunk_audio(fast)
            tokenizer = self._tokenizer
            model = self._model
            if tokenizer is None or model is None:
                raise TTSTransientError("backend is missing a tokenizer or model")
            device = self._model_device(model)
            encoded = self._encode_inputs(torch, tokenizer, text, voice_preset, device)
            torch.manual_seed(int(seed))
            if self._cuda_available(torch) and hasattr(torch, "cuda"):
                cuda_mod = torch.cuda
                if hasattr(cuda_mod, "manual_seed_all"):
                    cuda_mod.manual_seed_all(int(seed))
            with torch.no_grad():
                generated = model.generate(
                    **encoded,
                    **self._generate_kwargs(prompt, encoded),
                )
            generated_tokens = self._extract_generated_tokens(generated, encoded)
            waveform = self._decode_waveform(torch, generated_tokens)
        except TTSStageError:
            raise
        except Exception as exc:
            self._release_memory(torch)
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    f"{self.backend_kind.value} synthesis exhausted memory"
                ) from exc
            raise TTSTransientError(
                f"{self.backend_kind.value} synthesis failed: {type(exc).__name__}"
            ) from exc
        return normalize_chunk_audio(waveform)

    def _track_peak(self, observed_gib: float) -> float:
        """Remember and return the largest memory figure observed so far."""
        self._peak_gib = max(self._peak_gib, max(0.0, observed_gib))
        return self._peak_gib

    def peak_memory_gib(self) -> float:
        """Peak device or host memory observed so far in GiB.

        Pre-conditions: safe to call before or after loading the model.
        Post-conditions: returns a non-negative GiB figure and records it as the running peak,
        falling back to the procfs reading when the optional gpu extra is absent.
        """
        try:
            torch = self._torch()
        except ImportError:
            return self._track_peak(_host_memory_gib())
        if self._cuda_available(torch):
            return self._track_peak(float(torch.cuda.max_memory_allocated()) / _GIB)
        return self._track_peak(_host_memory_gib())

    def current_memory_gib(self) -> float:
        """Current device or host memory usage in GiB.

        Pre-conditions: safe to call before or after loading the model.
        Post-conditions: returns a non-negative GiB figure without mutating the recorded peak,
        falling back to the procfs reading when the optional gpu extra is absent.
        """
        try:
            torch = self._torch()
        except ImportError:
            return max(0.0, _host_memory_gib())
        if self._cuda_available(torch):
            return max(0.0, float(torch.cuda.memory_allocated()) / _GIB)
        return max(0.0, _host_memory_gib())


class OrpheusTTSBackend(_BaseTransformersTTSBackend):
    """Orpheus-3B causal-LM backend with an optional orpheus_tts fast path.

    Pre-conditions: spec selects the Orpheus tier and env_cfg is validated; the optional
    orpheus_tts package may be absent, which must not break construction.
    Post-conditions: satisfies TTSBackend, prefers the fast path when importable and
    otherwise falls back to transformers, surfacing OOM rather than swallowing it.
    """

    def __init__(self, spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration and leave the optional orpheus_tts engine unset.

        Pre-conditions: spec and env_cfg are validated models.
        Post-conditions: no torch, transformers, snac, or orpheus_tts import has happened yet.
        """
        super().__init__(spec, env_cfg)
        self._orpheus_engine: Any = None
        self._snac_model: Any = None

    def _encode_inputs(
        self,
        torch: Any,
        tokenizer: Any,
        text: str,
        voice_preset: str,
        device: Any,
    ) -> dict[str, Any]:
        """Format the Orpheus-3B prompt token sequence around text tokens.

        Pre-conditions: ``tokenizer`` is a loaded tokenizer; ``device`` matches model placement.
        Post-conditions: returns ``input_ids`` and ``attention_mask`` tensors on ``device``,
            wrapped with Orpheus control tokens when ``tokenizer.encode`` is available.
        """
        if not callable(getattr(tokenizer, "encode", None)):
            return super()._encode_inputs(torch, tokenizer, text, voice_preset, device)
        voice_name = (
            voice_preset.split(":", 1)[-1].strip() or self._spec.resolved_voice_name
        )
        prompt_text = f"{voice_name}: {text}"
        encoded_ids = [
            int(tok)
            for tok in tokenizer.encode(prompt_text, add_special_tokens=False)
        ]
        prompt_ids = [
            ORPHEUS_START_OF_HUMAN,
            ORPHEUS_BEGIN_OF_TEXT,
            *encoded_ids,
            ORPHEUS_END_OF_TEXT,
            ORPHEUS_END_OF_HUMAN,
        ]
        input_ids = torch.tensor([prompt_ids], dtype=torch.long, device=device)
        attention_mask = torch.ones_like(input_ids)
        return {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
        }

    def _generate_kwargs(self, prompt: str, encoded: Mapping[str, Any]) -> dict[str, Any]:
        """Return Orpheus-3B sampling parameters bounded by EOS audio token."""
        del encoded
        return {
            "do_sample": True,
            "temperature": 0.6,
            "top_p": 0.95,
            "repetition_penalty": 1.1,
            "eos_token_id": ORPHEUS_END_OF_SPEECH,
            "pad_token_id": ORPHEUS_PAD_TOKEN_ID,
            "max_new_tokens": self._max_new_tokens(prompt),
        }

    def _ensure_snac_loaded(self, torch: Any, device: Any) -> Any:
        """Lazily load and cache the 24 kHz SNAC audio codec onto ``device``."""
        if self._snac_model is not None:
            return self._snac_model
        os.environ.setdefault("HF_HOME", self._env_cfg.hf_home)
        if self._env_cfg.hf_hub_offline:
            os.environ.setdefault("HF_HUB_OFFLINE", "1")
        try:
            from snac import SNAC
        except ImportError as exc:
            raise TTSTransientError("snac is not installed in this image") from exc
        try:
            snac_model: Any = SNAC.from_pretrained(DEFAULT_SNAC_MODEL_ID)
            if hasattr(snac_model, "eval"):
                snac_model.eval()
            if hasattr(snac_model, "to"):
                snac_model = snac_model.to(device)
            self._snac_model = snac_model
            return snac_model
        except Exception as exc:
            self._release_memory(torch)
            if is_oom_error(exc):
                raise TTSOutOfMemoryError(
                    "orpheus snac decoder load exhausted memory"
                ) from exc
            raise TTSTransientError(
                f"orpheus snac decoder load failed: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _token_sequence(generated: Any) -> list[int]:
        """Flatten a 1-D or batch-1 generated token tensor/sequence to ints."""
        value: Any = generated
        if hasattr(value, "detach"):
            value = value.detach().cpu().tolist()
        elif hasattr(value, "tolist"):
            value = value.tolist()
        if isinstance(value, list) and value and isinstance(value[0], list):
            value = value[0]
        if not isinstance(value, Sequence) or isinstance(value, str | bytes):
            raise TTSTransientError("orpheus generation did not return a token sequence")
        return [int(item) for item in value]

    def _decode_waveform(self, torch: Any, generated: Any) -> npt.NDArray[np.float32]:
        """Decode Orpheus-3B tokens using SNAC 24 kHz unless the model has a built-in decoder.

        Pre-conditions: ``generated`` holds newly generated tokens from ``model.generate``.
        Post-conditions: returns a 1-D float32 mono waveform array; raises ``TTSTransientError``
            when no frames can be unpacked or the SNAC decoder fails.
        """
        model = self._model
        has_builtin_decoder = any(
            getattr(model, attr, None) is not None
            for attr in ("audio_decoder", "decoder", "vocoder")
        )
        if has_builtin_decoder:
            return super()._decode_waveform(torch, generated)
        if self._processor is not None and hasattr(self._processor, "decode"):
            return super()._decode_waveform(torch, generated)
        layer_1, layer_2, layer_3 = decode_orpheus_snac_tokens(self._token_sequence(generated))
        device = self._model_device(model)
        snac_model = self._ensure_snac_loaded(torch, device)
        codes = [
            torch.tensor([layer_1], dtype=torch.int32, device=device),
            torch.tensor([layer_2], dtype=torch.int32, device=device),
            torch.tensor([layer_3], dtype=torch.int32, device=device),
        ]
        with torch.no_grad():
            decoded = snac_model.decode(codes)
        arr = self._to_float32_array(decoded)
        if arr.ndim > 1 and all(dim == 1 for dim in arr.shape[:-1]):
            arr = arr.reshape(-1)
        return arr

    @property
    def backend_kind(self) -> TTSBackendKind:
        """Backend tier this instance serves.

        Pre-conditions: callable on an uninitialised instance; loads no weights or imports.
        Post-conditions: always returns TTSBackendKind.ORPHEUS for this class.
        """
        return TTSBackendKind.ORPHEUS

    def _format_prompt(self, text: str, voice_preset: str) -> str:
        """Render the Orpheus instruct prompt wrapped in its speaker header."""
        return f"<|start_header_id|>{voice_preset}<|end_header_id|>\n\n{text}\n"

    def _fast_path_waveform(self, prompt: str, seed: int) -> npt.NDArray[np.float32] | None:
        """Use the orpheus_tts package when installed, else None for the transformers path."""
        try:
            from orpheus_tts import OrpheusModel
        except ImportError:
            return None
        try:
            if self._orpheus_engine is None:
                torch = self._torch()
                self._orpheus_engine = OrpheusModel(
                    self.model_id,
                    dtype="bfloat16",
                    device="cuda" if self._cuda_available(torch) else "cpu",
                    local_files_only=self._env_cfg.hf_hub_offline,
                    models_dir=self._env_cfg.hf_home,
                )
            samples: Any = self._orpheus_engine.synthesize(
                self._spec.resolved_voice_name, prompt, seed=int(seed)
            )
        except Exception as exc:
            if is_oom_error(exc):
                raise
            return None
        return self._to_float32_array(samples)


class Qwen3TTSBackend(_BaseTransformersTTSBackend):
    """Qwen3-TTS backend driven by AutoProcessor with an optional qwen_tts fast path.

    Pre-conditions: spec selects the Qwen3-TTS tier and env_cfg is validated; the optional
    qwen_tts package may be absent, which must not break construction.
    Post-conditions: satisfies TTSBackend, routes audio through the multimodal processor,
    prefers the fast path when importable and re-raises OOM instead of falling back.
    """

    def __init__(self, spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> None:
        """Store configuration and leave the optional qwen_tts engine unset.

        Pre-conditions: spec and env_cfg are validated models.
        Post-conditions: no torch, transformers, or qwen_tts import has happened yet.
        """
        super().__init__(spec, env_cfg)
        self._qwen_engine: Any = None

    @property
    def backend_kind(self) -> TTSBackendKind:
        """Backend tier this instance serves.

        Pre-conditions: callable on an uninitialised instance; loads no weights or imports.
        Post-conditions: always returns TTSBackendKind.QWEN3_TTS for this class.
        """
        return TTSBackendKind.QWEN3_TTS

    def _uses_processor(self) -> bool:
        """Qwen3-TTS is driven through its multimodal processor."""
        return True

    def _format_prompt(self, text: str, voice_preset: str) -> str:
        """Render the Qwen3-TTS voice-clone prompt for one chunk."""
        return f"voice: {voice_preset}\ntext: {text}\n"

    def _fast_path_waveform(self, prompt: str, seed: int) -> npt.NDArray[np.float32] | None:
        """Use the qwen_tts package when installed, else None for the transformers path."""
        try:
            from qwen_tts import QwenTTS
        except ImportError:
            return None
        try:
            if self._qwen_engine is None:
                torch = self._torch()
                self._qwen_engine = QwenTTS(
                    model_name_or_path=self.model_id,
                    model_type="base",
                    device="cuda" if self._cuda_available(torch) else "cpu",
                    model_root=self._env_cfg.hf_home,
                )
            samples: Any = self._qwen_engine.generate_voice_clone(
                text=prompt,
                language="auto",
                x_vector_only_mode=True,
                seed=int(seed),
            )
        except Exception as exc:
            if is_oom_error(exc):
                raise
            return None
        return self._to_float32_array(samples)


def create_backend(spec: TTSStageSpec, env_cfg: ContainerEnvConfig) -> TTSBackend:
    """Create the inference backend named by the stage spec.

    Pre-conditions: spec and env_cfg are validated; no torch import has happened yet.
    Post-conditions: returns OrpheusTTSBackend for the orpheus tier and Qwen3TTSBackend
    otherwise; construction-time memory exhaustion raises TTSOutOfMemoryError.
    """
    try:
        if spec.model_tier == TTSBackendKind.ORPHEUS:
            return OrpheusTTSBackend(spec, env_cfg)
        return Qwen3TTSBackend(spec, env_cfg)
    except Exception as exc:
        if is_oom_error(exc):
            raise TTSOutOfMemoryError(
                f"backend construction exhausted memory: {spec.model_tier.value}"
            ) from exc
        raise

__all__ = [
    "OrpheusTTSBackend",
    "Qwen3TTSBackend",
    "TTSBackend",
    "create_backend",
]
