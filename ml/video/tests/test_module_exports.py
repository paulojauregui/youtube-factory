"""Import, re-export identity and adapter contract tests for the split modules.

The video stage was refactored out of a single ``animator`` module into
``yt_video.errors``, ``yt_video.models``, ``yt_video.storage``,
``yt_video.media`` and ``yt_video.backend``, with ``yt_video.animator`` kept as
a thin re-export facade. These tests pin that boundary: every split-module
public symbol must still be reachable from ``animator`` as the very same object,
the facade must stay free of GPU imports, the storage adapter must honour its
error/redaction contract, and the CLI must map argparse outcomes onto the
standardized exit codes.

Pre-conditions:
    The CPU-only runtime set (``pydantic``, ``boto3``, ``numpy``, ``pillow``)
    is importable and no ``torch``/``diffusers`` wheel is required.
Post-conditions:
    Every assertion below is deterministic and side-effect free: no network
    calls, no filesystem writes, and no heavy ML module is imported.
"""

from __future__ import annotations

import hashlib
import io
import sys
from types import ModuleType
from typing import Any

import pytest
from botocore.exceptions import ClientError
from pydantic import SecretStr

from yt_video import animator, backend, errors, media, models, storage

_ACCESS_KEY: str = "SECRET_AK"
_SECRET_KEY: str = "SECRET_SK"
_BUCKET: str = "youtube-factory"
_PAYLOAD: bytes = b"\x00\x01\x02wan2.2 clip payload"
_SPLIT_MODULES: tuple[ModuleType, ...] = (errors, models, storage, media, backend)
_PRIVATE_HELPERS: tuple[tuple[str, ModuleType], ...] = (
    ("_align_up_to_multiple", media),
    ("_resolve_spatial_multiple", media),
    ("_is_oom_exception", errors),
    ("_sha256_hex", models),
    ("_is_sha256_hex", models),
    ("_reject_forbidden_keys", models),
    ("_redact", models),
    ("_parse_bool", models),
)


class _FakeS3Client:
    """Minimal boto3 S3 client double covering the ``head``/``get``/``put`` verbs.

    Pre-conditions:
        Callers use only the keyword arguments declared below; the injected
        error codes are the only failure mode and are keyed by
        ``(operation, key)``.
    Post-conditions:
        Registered keys raise :class:`botocore.exceptions.ClientError` carrying
        the mapped error code plus a secret-bearing message; every other key is
        served from ``self.objects`` and uploads are recorded in ``self.puts``.
    """

    def __init__(self) -> None:
        """Seed one readable object and three injected fault keys.

        Pre-conditions:
            None.
        Post-conditions:
            ``self.objects`` holds exactly ``_PAYLOAD`` under the readable key
            and ``self.puts`` is empty.
        """
        self.objects: dict[str, bytes] = {"clips/scene-1.mp4": _PAYLOAD}
        self.puts: dict[str, dict[str, Any]] = {}
        self._error_codes: dict[tuple[str, str], str] = {
            ("head_object", "clips/missing.mp4"): "404",
            ("get_object", "clips/gone.mp4"): "NoSuchKey",
            ("get_object", "clips/locked.mp4"): "AccessDenied",
        }

    def _raise_for(self, operation: str, key: str) -> None:
        """Raise the injected ``ClientError`` for ``operation``/``key``, if any.

        Pre-conditions:
            ``operation`` names one of the three implemented verbs.
        Post-conditions:
            Returns ``None`` for unregistered pairs; otherwise raises a
            ``ClientError`` whose ``Message`` embeds both plaintext secrets so
            redaction can be observed.
        """
        code: str | None = self._error_codes.get((operation, key))
        if code is None:
            return
        message = f"denied {_ACCESS_KEY} {_SECRET_KEY}" if code == "AccessDenied" else code
        raise ClientError({"Error": {"Code": code, "Message": message}}, operation)

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        """Describe a stored object the way botocore would.

        Pre-conditions:
            ``Bucket`` equals the configured bucket; ``Key`` is a known key or
            an injected fault key.
        Post-conditions:
            Returns ``Metadata.sha256``/``ContentLength`` for readable keys and
            asserts the bucket so a mis-wired adapter cannot pass silently.
        """
        assert Bucket == _BUCKET
        self._raise_for("head_object", Key)
        payload: bytes = self.objects[Key]
        return {
            "Metadata": {"sha256": hashlib.sha256(payload).hexdigest()},
            "ContentLength": len(payload),
        }

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        """Stream a stored object body behind a ``read()``-capable wrapper.

        Pre-conditions:
            ``Bucket`` equals the configured bucket; ``Key`` is readable or an
            injected fault key.
        Post-conditions:
            Returns a mapping whose ``Body`` yields the exact stored bytes.
        """
        assert Bucket == _BUCKET
        self._raise_for("get_object", Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        Metadata: dict[str, str],
    ) -> dict[str, Any]:
        """Record an upload exactly as submitted by the adapter.

        Pre-conditions:
            ``Bucket`` equals the configured bucket and ``Body`` is the payload.
        Post-conditions:
            ``self.puts[Key]`` stores the submitted body, content type and
            metadata, and ``self.objects[Key]`` equals ``Body``.
        """
        assert Bucket == _BUCKET
        self.puts[Key] = {
            "body": bytes(Body),
            "content_type": ContentType,
            "metadata": dict(Metadata),
        }
        self.objects[Key] = bytes(Body)
        return {"ETag": '"fake-etag"'}


def _env_config() -> models.ContainerEnvConfig:
    """Build a container environment carrying fake credentials.

    Pre-conditions:
        None; the values are synthetic and never sent anywhere.
    Post-conditions:
        Returns a frozen :class:`~yt_video.models.ContainerEnvConfig` whose
        plaintext secrets are exactly ``_ACCESS_KEY`` and ``_SECRET_KEY``.
    """
    return models.ContainerEnvConfig(
        stage_spec_s3_key="runs/r1/spec.json",
        stage_result_s3_key="runs/r1/result.json",
        s3_endpoint="http://seaweedfs-s3:8333",
        s3_bucket=_BUCKET,
        s3_access_key=SecretStr(_ACCESS_KEY),
        s3_secret_key=SecretStr(_SECRET_KEY),
    )


def test_split_module_reexport_identity() -> None:
    """The ``animator`` facade must re-export every split symbol by identity.

    Pre-conditions:
        ``yt_video.animator`` and the five split modules import without GPU
        dependencies installed.
    Post-conditions:
        Each split-module ``__all__`` entry is listed in ``animator.__all__``
        and resolves to the identical object; the private test-consumed helpers
        match too; ``torch`` never entered :data:`sys.modules`.
    """
    animator_names: set[str] = set(animator.__all__)
    for module in _SPLIT_MODULES:
        for name in module.__all__:
            assert name in animator_names, f"animator.__all__ missing {name}"
            assert getattr(animator, name) is getattr(module, name)

    for name, owner in _PRIVATE_HELPERS:
        assert getattr(animator, name) is getattr(owner, name)

    assert "torch" not in sys.modules
    assert "diffusers" not in sys.modules


def test_errors_tier_resolution_and_cyclic_oom() -> None:
    """Tier aliases resolve and OOM detection survives cyclic cause chains.

    Pre-conditions:
        ``yt_video.errors`` is importable on its own (no model loading).
    Post-conditions:
        ``primary``/``fallback`` map to the A14B/5B tiers, unknown tokens raise
        :class:`~yt_video.errors.VideoDataError` with ``EXIT_DATA_ERROR``, and
        :func:`~yt_video.errors.is_oom_error` terminates on a self-referential
        ``__cause__`` graph, reporting ``False`` without OOM and ``True`` with.
    """
    assert errors.resolve_model_tier("primary") is errors.VideoModelTier.WAN22_A14B
    assert errors.resolve_model_tier("fallback") is errors.VideoModelTier.WAN22_TI2V_5B

    with pytest.raises(errors.VideoDataError) as unknown:
        errors.resolve_model_tier("gpt-forced-march")
    assert unknown.value.exit_code == errors.EXIT_DATA_ERROR

    plain: RuntimeError = RuntimeError("ffmpeg exited with 1")
    linked: ValueError = ValueError("bad frame")
    plain.__cause__ = linked
    linked.__cause__ = plain
    assert errors.is_oom_error(plain) is False

    oom: RuntimeError = RuntimeError("CUDA out of memory")
    outer: ValueError = ValueError("wrapped")
    oom.__cause__ = outer
    outer.__cause__ = oom
    assert errors.is_oom_error(outer) is True


def test_boto3_object_store_contract_and_redaction() -> None:
    """``Boto3ObjectStore`` maps botocore faults and redacts credential leaks.

    Pre-conditions:
        :class:`_FakeS3Client` serves one readable key and three injected
        faults (404, ``NoSuchKey``, ``AccessDenied`` with secrets in its
        message).
    Post-conditions:
        The adapter satisfies the :class:`~yt_video.storage.ObjectStore`
        protocol, returns ``None`` for a 404 head, raises ``VideoDataError`` on
        ``NoSuchKey`` and a secret-free ``VideoUnavailableError`` on
        ``AccessDenied``, and stamps a matching ``sha256`` on every upload.
    """
    client = _FakeS3Client()
    store = storage.Boto3ObjectStore(_env_config(), client=client)
    assert isinstance(store, storage.ObjectStore)

    assert store.head_object("clips/missing.mp4") is None
    head = store.head_object("clips/scene-1.mp4")
    assert head is not None
    assert head.key == "clips/scene-1.mp4"
    assert head.sha256 == hashlib.sha256(_PAYLOAD).hexdigest()
    assert head.size_bytes == len(_PAYLOAD)

    assert store.get_bytes("clips/scene-1.mp4") == _PAYLOAD

    with pytest.raises(errors.VideoDataError) as missing:
        store.get_bytes("clips/gone.mp4")
    assert missing.value.exit_code == errors.EXIT_DATA_ERROR

    with pytest.raises(errors.VideoUnavailableError) as denied:
        store.get_bytes("clips/locked.mp4")
    detail: str = str(denied.value)
    assert _ACCESS_KEY not in detail and _SECRET_KEY not in detail
    assert models._REDACTED in detail

    meta = store.put_bytes("clips/out.mp4", _PAYLOAD, "video/mp4", {"stage": "video"})
    expected_digest: str = hashlib.sha256(_PAYLOAD).hexdigest()
    assert meta.key == "clips/out.mp4"
    assert meta.sha256 == expected_digest
    assert meta.size_bytes == len(_PAYLOAD)
    recorded: dict[str, Any] = client.puts["clips/out.mp4"]
    assert recorded["metadata"]["sha256"] == expected_digest
    assert recorded["metadata"]["stage"] == "video"
    assert recorded["body"] == _PAYLOAD
    assert client.objects["clips/out.mp4"] == _PAYLOAD


def test_cli_main_help_and_invalid_args(capsys: pytest.CaptureFixture[str]) -> None:
    """The CLI maps argparse outcomes onto the standardized exit codes.

    Pre-conditions:
        :func:`yt_video.animator.main` is called with explicit ``argv`` so no
        container environment is consulted.
    Post-conditions:
        ``--help`` returns ``EXIT_OK`` after printing usage, and an unknown
        option returns ``EXIT_INVALID_ARGS`` without raising.
    """
    assert animator.main(["--help"]) == errors.EXIT_OK
    assert "usage: yt-video" in capsys.readouterr().out

    assert animator.main(["--definitely-invalid-option"]) == errors.EXIT_INVALID_ARGS
    assert "unrecognized arguments" in capsys.readouterr().err
