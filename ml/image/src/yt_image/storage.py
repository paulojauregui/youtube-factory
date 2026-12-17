"""Object storage access for the image stage.

Provides the :class:`ObjectStore` protocol and a boto3-backed implementation
that talks to a path-style S3 endpoint.

Pre-conditions:
    Callers supply a validated :class:`~yt_image.models.ContainerEnvConfig`.
Post-conditions:
    Reads return raw bytes; writes return a populated
    :class:`~yt_image.models.OutputArtifactMeta` for the stored object.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any, Protocol

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from yt_image.errors import ConfigValidationError, ImageDataError, ImageTransientError
from yt_image.models import ContainerEnvConfig, OutputArtifactMeta, validate_s3_key

_MISSING_OBJECT_CODES: frozenset[str] = frozenset(
    {"NoSuchKey", "404", "NotFound", "NoSuchBucket"}
)


class ObjectStore(Protocol):
    """Minimal object-storage contract used by the image pipeline.

    Pre-conditions:
        Implementations accept already-normalised S3 object keys.
    Post-conditions:
        ``get_bytes`` returns the full object payload; ``put_bytes`` stores the
        payload and reports its key, sha256 and size.
    """

    def get_bytes(self, key: str) -> bytes:
        """Fetch an object body.

        Pre-conditions:
            ``key`` is a non-empty, valid S3 object key.
        Post-conditions:
            Returns the complete object bytes.
        """
        ...

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Store an object body.

        Pre-conditions:
            ``key`` is a valid S3 object key and ``data`` is the payload.
        Post-conditions:
            Returns metadata describing the stored object, including sha256.
        """
        ...


class Boto3ObjectStore:
    """Path-style S3 :class:`ObjectStore` implementation backed by boto3.

    Pre-conditions:
        ``env_cfg`` carries endpoint, bucket, region and credentials; an
        injected ``s3_client`` must expose ``get_object``/``put_object``.
    Post-conditions:
        Missing objects surface as :class:`ImageDataError`; transport failures
        surface as :class:`ImageTransientError`.
    """

    def __init__(self, env_cfg: ContainerEnvConfig, s3_client: Any = None) -> None:
        """Create the store.

        Pre-conditions:
            ``env_cfg`` is a valid configuration; ``s3_client`` is ``None`` or a
            boto3-compatible S3 client.
        Post-conditions:
            ``self._client`` holds the client used for every S3 operation.
        """
        self._env_cfg = env_cfg
        self._client: Any = (
            s3_client if s3_client is not None else self._build_client(env_cfg)
        )

    @staticmethod
    def _build_client(env_cfg: ContainerEnvConfig) -> Any:
        """Build a path-style S3 client.

        Pre-conditions:
            ``env_cfg`` exposes endpoint, region and both secret credentials.
        Post-conditions:
            Returns a boto3 S3 client using signature v4, path addressing and
            bounded timeouts/retries; checksum options are applied when the
            installed botocore supports them.
        """
        config = Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=60,
            retries={"max_attempts": 3, "mode": "standard"},
        )
        base_kwargs: dict[str, Any] = {
            "service_name": "s3",
            "endpoint_url": env_cfg.s3_endpoint,
            "region_name": env_cfg.s3_region,
            "aws_access_key_id": env_cfg.s3_access_key.get_secret_value(),
            "aws_secret_access_key": env_cfg.s3_secret_key.get_secret_value(),
            "config": config,
        }
        checksum_kwargs: dict[str, Any] = {
            "request_checksum_calculation": "when_required",
            "response_checksum_validation": "when_required",
        }
        try:
            return boto3.client(**base_kwargs, **checksum_kwargs)
        except TypeError:
            return boto3.client(**base_kwargs)

    def get_bytes(self, key: str) -> bytes:
        """Read an object from the configured bucket.

        Pre-conditions:
            ``key`` must satisfy :func:`validate_s3_key`.
        Post-conditions:
            Returns the object bytes; raises :class:`ImageDataError` for an
            invalid or missing key and :class:`ImageTransientError` for
            transport-level failures.
        """
        try:
            validated = validate_s3_key(key, field_name="key")
        except ConfigValidationError as exc:
            raise ImageDataError(f"invalid S3 key for read: {exc}") from exc

        try:
            response: Any = self._client.get_object(
                Bucket=self._env_cfg.s3_bucket, Key=validated
            )
            body = response["Body"]
            payload: bytes = bytes(body.read())
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in _MISSING_OBJECT_CODES:
                raise ImageDataError(
                    f"S3 object is missing for key '{validated}'"
                ) from exc
            raise ImageTransientError(f"S3 read failed for key '{validated}'") from exc
        except (BotoCoreError, OSError, KeyError, TypeError) as exc:
            raise ImageTransientError(
                f"S3 read unavailable for key '{validated}'"
            ) from exc

        return payload

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> OutputArtifactMeta:
        """Write an object to the configured bucket.

        Pre-conditions:
            ``key`` must satisfy :func:`validate_s3_key`; ``data`` is the full
            payload and ``content_type`` a MIME type string.
        Post-conditions:
            The object is stored with a ``sha256`` metadata entry and the
            returned metadata matches the payload digest and size.
        """
        try:
            validated = validate_s3_key(key, field_name="key")
        except ConfigValidationError as exc:
            raise ImageDataError(f"invalid S3 key for write: {exc}") from exc

        sha256_hex = hashlib.sha256(data).hexdigest()
        object_metadata: dict[str, str] = {
            str(name): str(value) for name, value in (metadata or {}).items()
        }
        object_metadata["sha256"] = sha256_hex

        try:
            self._client.put_object(
                Bucket=self._env_cfg.s3_bucket,
                Key=validated,
                Body=data,
                ContentType=content_type,
                Metadata=object_metadata,
            )
        except (ClientError, BotoCoreError, OSError) as exc:
            raise ImageTransientError(f"S3 write failed for key '{validated}'") from exc

        return OutputArtifactMeta(
            key=validated, sha256=sha256_hex, size_bytes=len(data)
        )


__all__ = [
    "Boto3ObjectStore",
    "ObjectStore",
    "_MISSING_OBJECT_CODES",
]
