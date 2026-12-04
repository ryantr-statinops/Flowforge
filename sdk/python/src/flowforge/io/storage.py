"""Content-addressed local artifact store and URI helpers."""

from __future__ import annotations

import importlib
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from flowforge.io.columnar import sha256_file


@dataclass(frozen=True)
class ArtifactRef:
    """Metadata describing a stored content-addressed artifact."""

    name: str
    uri: str
    size_bytes: int
    checksum: str


class LocalArtifactStore:
    """Stores immutable task outputs keyed by SHA-256 content checksum."""

    def __init__(self, root_dir: Path) -> None:
        self.root_dir = root_dir
        self.root_dir.mkdir(parents=True, exist_ok=True)

    def put_file(self, name: str, source_path: Path) -> ArtifactRef:
        """Store a file under its SHA-256 content address and return its ArtifactRef."""
        checksum = sha256_file(source_path)
        dest = self._path_for_checksum(checksum, suffix=source_path.suffix)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if not dest.exists():
            shutil.copy2(source_path, dest)
        return ArtifactRef(
            name=name,
            uri=dest.resolve().as_uri(),
            size_bytes=dest.stat().st_size,
            checksum=checksum,
        )

    def exists(self, checksum: str, suffix: str = "") -> bool:
        """Check whether an artifact with the given checksum is already stored."""
        return self._path_for_checksum(checksum, suffix=suffix).exists()

    def _path_for_checksum(self, checksum: str, *, suffix: str = "") -> Path:
        prefix = checksum[:2] if len(checksum) >= 2 else "00"
        return self.root_dir / prefix / f"{checksum}{suffix}"


class S3ArtifactStore:
    """Content-addressed artifact store backed by S3 or MinIO-compatible object storage."""

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "flowforge/artifacts",
        endpoint_url: str | None = None,
        client: Any | None = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.endpoint_url = endpoint_url
        if client is not None:
            self._client: Any = client
        else:
            try:
                boto3 = importlib.import_module("boto3")
            except ModuleNotFoundError as exc:
                raise ImportError(
                    "S3ArtifactStore requires 'boto3' when no client is provided"
                ) from exc
            self._client = boto3.client("s3", endpoint_url=endpoint_url)

    def put_file(self, name: str, source_path: Path) -> ArtifactRef:
        """Upload source_path under its SHA-256 content key if not already present."""
        checksum = sha256_file(source_path)
        key = self._key_for_checksum(checksum, suffix=source_path.suffix)
        if not self.exists(checksum, suffix=source_path.suffix):
            self._client.upload_file(str(source_path), self.bucket, key)
        return ArtifactRef(
            name=name,
            uri=f"s3://{self.bucket}/{key}",
            size_bytes=source_path.stat().st_size,
            checksum=checksum,
        )

    def get_file(self, checksum: str, dest_path: Path, suffix: str = "") -> Path:
        """Download an artifact by checksum to dest_path."""
        key = self._key_for_checksum(checksum, suffix=suffix)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        self._client.download_file(self.bucket, key, str(dest_path))
        return dest_path

    def exists(self, checksum: str, suffix: str = "") -> bool:
        """Check via head_object whether the content-addressed object exists."""
        key = self._key_for_checksum(checksum, suffix=suffix)
        try:
            self._client.head_object(Bucket=self.bucket, Key=key)
            return True
        except Exception:
            return False

    def _key_for_checksum(self, checksum: str, *, suffix: str = "") -> str:
        shard = checksum[:2] if len(checksum) >= 2 else "00"
        base = (
            f"{self.prefix}/{shard}/{checksum}{suffix}"
            if self.prefix
            else f"{shard}/{checksum}{suffix}"
        )
        return base
