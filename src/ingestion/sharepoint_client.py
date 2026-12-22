"""Microsoft Graph API connector for SharePoint document libraries.

Uses MSAL client-credentials flow (App Registration with Sites.Selected or Sites.Read.All)
and supports incremental change detection via Graph eTags/delta endpoints plus SHA-256 hashing.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import msal
import requests

from src.ingestion.base import BaseSourceConnector, SourceFileMeta

logger = logging.getLogger(__name__)

GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0"
GRAPH_SCOPES = ["https://graph.microsoft.com/.default"]


class SharePointGraphConnector(BaseSourceConnector):
    """Production SharePoint Excel ingestion client backed by Microsoft Graph API."""

    def __init__(
        self,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        site_id: str | None = None,
        drive_id: str | None = None,
        folder_path: str | None = None,
        staging_download_dir: Path = Path("data/incoming"),
        max_retries: int = 3,
    ) -> None:
        self.tenant_id = tenant_id or os.getenv("AZURE_TENANT_ID", "")
        self.client_id = client_id or os.getenv("AZURE_CLIENT_ID", "")
        self.client_secret = client_secret or os.getenv("AZURE_CLIENT_SECRET", "")
        self.site_id = site_id or os.getenv("SHAREPOINT_SITE_ID", "")
        self.drive_id = drive_id or os.getenv("SHAREPOINT_DRIVE_ID", "")
        self.folder_path = (folder_path or os.getenv("SHAREPOINT_FOLDER_PATH", "")).strip("/")
        self.staging_download_dir = staging_download_dir
        self.max_retries = max_retries
        self._access_token: str | None = None

        missing = [
            name
            for name, val in {
                "AZURE_TENANT_ID": self.tenant_id,
                "AZURE_CLIENT_ID": self.client_id,
                "AZURE_CLIENT_SECRET": self.client_secret,
                "SHAREPOINT_DRIVE_ID": self.drive_id,
            }.items()
            if not val
        ]
        if missing:
            raise ValueError(
                f"Missing required SharePoint Graph configuration: {', '.join(missing)}. "
                "Set these in .env or use SOURCE_MODE=local."
            )

    def _get_token(self) -> str:
        if self._access_token:
            return self._access_token
        authority = f"https://login.microsoftonline.com/{self.tenant_id}"
        app = msal.ConfidentialClientApplication(
            self.client_id,
            authority=authority,
            client_credential=self.client_secret,
        )
        result = app.acquire_token_for_client(scopes=GRAPH_SCOPES)
        if "access_token" not in result:
            raise RuntimeError(
                f"Failed to acquire Microsoft Graph token: {result.get('error_description', result)}"
            )
        self._access_token = result["access_token"]
        return self._access_token

    def _request_with_retry(self, method: str, url: str, **kwargs) -> requests.Response:
        headers = kwargs.pop("headers", {})
        headers["Authorization"] = f"Bearer {self._get_token()}"
        last_exc: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            try:
                resp = requests.request(method, url, headers=headers, timeout=30, **kwargs)
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = int(resp.headers.get("Retry-After", 2**attempt))
                    logger.warning(
                        "Graph API returned %s; retrying in %ss (attempt %s/%s)",
                        resp.status_code,
                        retry_after,
                        attempt,
                        self.max_retries,
                    )
                    time.sleep(retry_after)
                    continue
                resp.raise_for_status()
                return resp
            except requests.RequestException as exc:
                last_exc = exc
                if attempt == self.max_retries:
                    break
                time.sleep(2**attempt)

        raise RuntimeError(f"Microsoft Graph request failed after {self.max_retries} attempts: {last_exc}")

    def _folder_children_url(self) -> str:
        if self.folder_path:
            return f"{GRAPH_BASE_URL}/drives/{self.drive_id}/root:/{self.folder_path}:/children"
        return f"{GRAPH_BASE_URL}/drives/{self.drive_id}/root/children"

    def list_files(self) -> list[SourceFileMeta]:
        """List `.xlsx` file metadata from SharePoint WITHOUT downloading content first."""
        url: str | None = self._folder_children_url()
        metas: list[SourceFileMeta] = []

        while url:
            data = self._request_with_retry("GET", url).json()
            for item in data.get("value", []):
                name = item.get("name", "")
                if "file" not in item or not name.lower().endswith(".xlsx") or name.startswith("~$"):
                    continue
                item_id = item.get("id")
                modified_str = item.get("lastModifiedDateTime", "")
                modified_at = (
                    datetime.fromisoformat(modified_str.replace("Z", "+00:00"))
                    if modified_str
                    else datetime.now(timezone.utc)
                )
                download_url = item.get("@microsoft.graph.downloadUrl")
                if not download_url:
                    logger.warning(
                        "Skipping file without download URL (filename=%s, item_id=%s)",
                        name,
                        item_id,
                    )
                    continue
                metas.append(
                    SourceFileMeta(
                        filename=name,
                        source_uri=item.get("webUrl", f"sharepoint://{self.drive_id}/{item_id}"),
                        size_bytes=int(item.get("size", 0)),
                        modified_at=modified_at,
                        content_hash=None,  # Computed only after downloading changed files
                        local_path=None,
                        item_id=item_id,
                        etag=item.get("eTag"),
                        ctag=item.get("cTag"),
                        download_url=download_url,
                    )
                )
            url = data.get("@odata.nextLink")

        return metas

    def _download(self, download_url: str, destination: Path) -> Path:
        resp = requests.get(download_url, stream=True, timeout=60)
        resp.raise_for_status()
        with destination.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=65536):
                if chunk:
                    f.write(chunk)
        return destination

    def fetch_file(self, meta: SourceFileMeta, destination_dir: Path) -> Path:
        if meta.local_path and meta.local_path.exists():
            return meta.local_path
        if not meta.download_url:
            raise ValueError(
                f"No download URL available for SharePoint file '{meta.filename}' (item_id={meta.item_id})"
            )
        destination_dir.mkdir(parents=True, exist_ok=True)
        dest = destination_dir / meta.filename
        return self._download(meta.download_url, dest)
