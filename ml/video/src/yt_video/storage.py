"""Object storage abstraction for generated video artifacts.

This module owns the boundary between the video pipeline and the S3-compatible
object store used to persist rendered outputs. It exposes a structural
`ObjectStore` protocol so pipeline stages can depend on behaviour rather than
on `boto3`, plus a concrete `Boto3ObjectStore` adapter that translates
botocore failures into the domain error hierarchy.

Pre-conditions:
    Callers must supply keys that are valid S3 object keys (non-empty, no
    leading slash required) and must construct `Boto3ObjectStore` from a fully
    populated `ContainerEnvConfig` whose endpoint, region, bucket, and
    credentials are set.

Post-conditions:
    Every public method either returns a value consistent with the object
    store's current state or raises `VideoDataError` / `VideoUnavailableError`.
    No botocore exception type escapes this module, and no secret material is
    interpolated into an error message: all exception text is redacted against
    `ContainerEnvConfig.plaintext_secrets()`.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final, Protocol, runtime_checkable

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from yt_video.errors import VideoDataError, VideoUnavailableError
from yt_video.models import ContainerEnvConfig, OutputArtifactMeta, _redact, _sha256_hex

__all__ = [
    "Boto3ObjectStore",
    "ObjectStore",
]

_MISSING_ERROR_CODES: Final[frozenset[str]] = frozenset({"nosuchkey", "404", "notfound"})


@runtime_checkable
class ObjectStore(Protocol):
    """Structural contract for artifact persistence backends.

    Pre-conditions:
        Implementations must be safe to share across pipeline stages and must
        treat `key` as the sole identity of an object.

    Post-conditions:
        `head_object` returns `None` only for genuinely absent keys; `get_bytes`
        returns the complete, unmodified object payload; `put_bytes` stores the
        exact bytes given and reports a `sha256` matching `_sha256_hex(data)`.
    """

    def head_object(self, key: str) -> OutputArtifactMeta | None:
        """Describe an object without downloading its body.

        Pre-conditions:
            `key` names an object location within the configured bucket.

        Post-conditions:
            Returns `None` if the object does not exist, otherwise an
            `OutputArtifactMeta` whose `key` equals the argument.
        """
        ...

    def get_bytes(self, key: str) -> bytes:
        """Read an entire object into memory.

        Pre-conditions:
            `key` is expected to reference an existing object; callers reading
            untrusted keys should call `head_object` first.

        Post-conditions:
            Returns the full payload. Raises `VideoDataError` when the object
            is missing and `VideoUnavailableError` for transport or service
            failures.
        """
        ...

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Write bytes, stamping a content-addressed `sha256` metadata entry.

        Pre-conditions:
            `data` is the complete payload to store and `content_type` is a
            valid MIME type. `metadata` keys and values must be translatable to
            ASCII-safe strings for S3 user metadata.

        Post-conditions:
            The object at `key` contains exactly `data`; the returned metadata
            reports `sha256 == _sha256_hex(data)` and
            `size_bytes == len(data)`.
        """
        ...


class Boto3ObjectStore:
    """S3-compatible `ObjectStore` implemented on top of a boto3 client.

    Pre-conditions:
        `env_cfg` must carry a reachable `s3_endpoint`, `s3_region`,
        `s3_bucket`, and usable `s3_access_key` / `s3_secret_key` secrets. When
        `client` is provided it must implement the `s3` client verbs
        `head_object`, `get_object`, and `put_object` using keyword arguments.

    Post-conditions:
        Instances are immutable after construction, never raise botocore
        errors, and never leak plaintext secrets into messages because every
        exception string passes through `_redact` with the configuration's
        plaintext secrets.
    """

    def __init__(self, env_cfg: ContainerEnvConfig, client: Any = None) -> None:
        """Bind the adapter to a bucket and (optionally) an injected client.

        Pre-conditions:
            `env_cfg` is fully populated; `client`, when supplied, is already
            configured for the target endpoint.

        Post-conditions:
            `self._client` is a usable S3 client, `self._bucket` equals
            `env_cfg.s3_bucket`, and `self._secrets` holds every plaintext
            secret eligible for redaction.
        """
        self._env_cfg: ContainerEnvConfig = env_cfg
        self._bucket: str = env_cfg.s3_bucket
        self._secrets: tuple[str, ...] = env_cfg.plaintext_secrets()
        self._client: Any = client if client is not None else self._build_client(env_cfg)

    @staticmethod
    def _build_client(env_cfg: ContainerEnvConfig) -> Any:
        """Build a path-style, SigV4-signed S3 client for `env_cfg`.

        Pre-conditions:
            `env_cfg.s3_access_key` and `env_cfg.s3_secret_key` expose working
            secrets and `env_cfg.s3_endpoint` / `env_cfg.s3_region` are set.

        Post-conditions:
            Returns a boto3 `s3` client pinned to `signature_version="s3v4"`
            with path-style addressing so self-hosted endpoints resolve.
        """
        return boto3.client(
            "s3",
            endpoint_url=env_cfg.s3_endpoint,
            aws_access_key_id=env_cfg.s3_access_key.get_secret_value(),
            aws_secret_access_key=env_cfg.s3_secret_key.get_secret_value(),
            region_name=env_cfg.s3_region,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    @staticmethod
    def _error_code(exc: ClientError) -> str:
        """Return the lowercased botocore error code for `exc`.

        Pre-conditions:
            `exc` is a `ClientError`; its `response` attribute may be missing
            or partially populated.

        Post-conditions:
            Returns a lowercased code string, or `""` when the service omitted
            `Error.Code`, so callers can compare against `_MISSING_ERROR_CODES`
            without guarding for `None`.
        """
        response: Mapping[str, Any] = getattr(exc, "response", None) or {}
        error: Mapping[str, Any] = response.get("Error") or {}
        return str(error.get("Code", "")).lower()

    def head_object(self, key: str) -> OutputArtifactMeta | None:
        """Look up an artifact's metadata, mapping absence to `None`.

        Pre-conditions:
            `key` is a non-empty object key within `self._bucket`.

        Post-conditions:
            Returns `None` for missing-key error codes, otherwise an
            `OutputArtifactMeta` carrying the stored `sha256` metadata and the
            reported `ContentLength`. Missing metadata degrades to an empty
            digest and zero size rather than raising. Transport and service
            errors surface as a redacted `VideoUnavailableError`.
        """
        try:
            resp: Mapping[str, Any] = self._client.head_object(Bucket=self._bucket, Key=key)
        except ClientError as exc:
            if self._error_code(exc) in _MISSING_ERROR_CODES:
                return None
            raise VideoUnavailableError(
                f"object store head failed for {key!r}: {_redact(str(exc), self._secrets)}"
            ) from None
        except BotoCoreError as exc:
            raise VideoUnavailableError(
                f"object store transport failed for {key!r}: "
                f"{_redact(str(exc), self._secrets)}"
            ) from None

        metadata: Mapping[str, Any] = resp.get("Metadata", {}) or {}
        return OutputArtifactMeta(
            key=key,
            sha256=str(metadata.get("sha256", "")),
            size_bytes=int(resp.get("ContentLength", 0)),
        )

    def get_bytes(self, key: str) -> bytes:
        """Read an object body, distinguishing missing from unavailable.

        Pre-conditions:
            `key` is a non-empty object key within `self._bucket`; the object
            is expected to be small enough to hold in memory.

        Post-conditions:
            Returns the full payload. A missing-key error code raises
            `VideoDataError`, any other `ClientError` raises
            `VideoUnavailableError`, and transport failures raise
            `VideoUnavailableError`; all messages are redacted.
        """
        try:
            resp: Mapping[str, Any] = self._client.get_object(Bucket=self._bucket, Key=key)
            body = resp["Body"]
            data: bytes = body.read()
        except ClientError as exc:
            code = self._error_code(exc)
            detail = _redact(str(exc), self._secrets)
            if code in _MISSING_ERROR_CODES:
                raise VideoDataError(
                    f"object not found in bucket {self._bucket!r}: {key!r}: {detail}"
                ) from None
            raise VideoUnavailableError(
                f"object store read failed for {key!r}: {detail}"
            ) from None
        except BotoCoreError as exc:
            raise VideoUnavailableError(
                f"object store transport failed for {key!r}: "
                f"{_redact(str(exc), self._secrets)}"
            ) from None

        return data

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Upload `data` to `key` and return its computed artifact metadata.

        Pre-conditions:
            `data` is the complete payload, `content_type` is a valid MIME
            type, and any caller-supplied `metadata` must not rely on its own
            `sha256` entry surviving: the computed digest always wins.

        Post-conditions:
            The stored object equals `data`, its user metadata contains
            `sha256 == _sha256_hex(data)`, and the returned `OutputArtifactMeta`
            reports that digest and `size_bytes == len(data)`. Write and
            transport failures raise a redacted `VideoUnavailableError`.
        """
        digest: str = _sha256_hex(data)
        object_metadata: dict[str, str] = {str(k): str(v) for k, v in (metadata or {}).items()}
        object_metadata["sha256"] = digest

        try:
            self._client.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
                Metadata=object_metadata,
            )
        except ClientError as exc:
            raise VideoUnavailableError(
                f"object store write failed for {key!r}: {_redact(str(exc), self._secrets)}"
            ) from None
        except BotoCoreError as exc:
            raise VideoUnavailableError(
                f"object store transport failed for {key!r}: "
                f"{_redact(str(exc), self._secrets)}"
            ) from None

        return OutputArtifactMeta(key=key, sha256=digest, size_bytes=len(data))
