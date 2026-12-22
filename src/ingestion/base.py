"""Source connector abstractions."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True)
class SourceFileMeta:
    """Metadata describing a discovered spreadsheet."""

    filename: str
    source_uri: str
    size_bytes: int
    modified_at: datetime
    content_hash: str | None = None
    local_path: Path | None = None
    item_id: str | None = None
    etag: str | None = None
    ctag: str | None = None
    download_url: str | None = None


class BaseSourceConnector(ABC):
    """Strategy interface implemented by local folder and SharePoint Graph connectors."""

    @abstractmethod
    def list_files(self) -> list[SourceFileMeta]:
        """Discover candidate Excel spreadsheets from the configured source."""

    @abstractmethod
    def fetch_file(self, meta: SourceFileMeta, destination_dir: Path) -> Path:
        """Ensure the file is available locally for parsing and validation."""
