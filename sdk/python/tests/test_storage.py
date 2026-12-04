"""Unit tests for LocalArtifactStore and S3ArtifactStore."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from flowforge.io import LocalArtifactStore, S3ArtifactStore


class _FakeS3Client:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.uploads = 0

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        if (Bucket, Key) not in self.objects:
            raise KeyError(Key)
        return {"ContentLength": len(self.objects[(Bucket, Key)])}

    def upload_file(self, filename: str, bucket: str, key: str) -> None:
        self.objects[(bucket, key)] = Path(filename).read_bytes()
        self.uploads += 1

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        Path(filename).write_bytes(self.objects[(bucket, key)])


def test_s3_artifact_store_deduplicates_by_sha256(tmp_path: Path) -> None:
    src = tmp_path / "ticks.parquet"
    src.write_bytes(b"PAR1-quant-ticks")

    fake_s3 = _FakeS3Client()
    store = S3ArtifactStore("flowforge-bucket", prefix="prod", client=fake_s3)

    ref1 = store.put_file("ticks", src)
    ref2 = store.put_file("ticks", src)

    assert ref1.uri.startswith("s3://flowforge-bucket/prod/")
    assert ref1.checksum == ref2.checksum
    assert fake_s3.uploads == 1
    assert store.exists(ref1.checksum, suffix=".parquet")

    dest = tmp_path / "downloaded.parquet"
    store.get_file(ref1.checksum, dest, suffix=".parquet")
    assert dest.read_bytes() == b"PAR1-quant-ticks"


def test_local_artifact_store_roundtrip(tmp_path: Path) -> None:
    src = tmp_path / "prices.bin"
    src.write_bytes(b"abc123")
    store = LocalArtifactStore(tmp_path / "store")
    ref = store.put_file("prices", src)
    assert store.exists(ref.checksum, suffix=".bin")
