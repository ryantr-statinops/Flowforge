"""Content-addressed local artifact store and URI helpers."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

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
