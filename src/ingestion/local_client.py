"""Local filesystem adapter matching the SharePoint Graph connector interface."""

from __future__ import annotations

import hashlib
import shutil
from datetime import datetime, timezone
from pathlib import Path

from src.ingestion.base import BaseSourceConnector, SourceFileMeta


def compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 content hash for reliable change detection."""
    digest = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class LocalFolderConnector(BaseSourceConnector):
    """Discovers `.xlsx` files from a local folder for zero-credential development & testing."""

    def __init__(self, incoming_dir: Path) -> None:
        self.incoming_dir = incoming_dir

    def list_files(self) -> list[SourceFileMeta]:
        if not self.incoming_dir.exists():
            return []

        discovered: list[SourceFileMeta] = []
        for path in sorted(self.incoming_dir.glob("*.xlsx")):
            # Ignore Excel temporary lock files (~$file.xlsx)
            if path.name.startswith("~$"):
                continue
            stat = path.stat()
            modified_at = datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc)
            synthetic_etag = f"local:{stat.st_size}:{stat.st_mtime_ns}"
            discovered.append(
                SourceFileMeta(
                    filename=path.name,
                    source_uri=str(path.resolve()),
                    size_bytes=stat.st_size,
                    modified_at=modified_at,
                    content_hash=None,  # Computed lazily only after metadata check triggers fetch
                    local_path=path.resolve(),
                    item_id=path.name,
                    etag=synthetic_etag,
                )
            )
        return discovered

    def fetch_file(self, meta: SourceFileMeta, destination_dir: Path) -> Path:
        if meta.local_path and meta.local_path.exists():
            return meta.local_path
        destination_dir.mkdir(parents=True, exist_ok=True)
        dest = destination_dir / meta.filename
        shutil.copy2(Path(meta.source_uri), dest)
        return dest
