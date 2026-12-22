"""Microsoft Graph API connector for SharePoint document libraries.

Uses MSAL client-credentials flow (App Registration with Sites.Selected or Sites.Read.All),
performs metadata-first change detection (eTag/cTag/lastModifiedDateTime/size) before
downloading, refreshes expired tokens automatically (retry once on 401), retries downloads
separately with exponential backoff + Retry-After handling, and verifies downloaded file
sizes to detect truncated or interrupted transfers.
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
TOKEN_EXPIRY_BUFFER_SECONDS = 60


def _parse_retry_after(header_value: str | None, default_seconds: int) -> int:
    if not header_value:
        return default_seconds
    try:
        return max(0, int(header_value))
    except ValueError:
        return default_seconds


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
        request_timeout: int = 30,
        download_timeout: int = 60,
    ) -> None:
        self.tenant_id = tenant_id or os.getenv("AZURE_TENANT_ID", "")
        self.client_id = client_id or os.getenv("AZURE_CLIENT_ID", "")
        self.client_secret = client_secret or os.getenv("AZURE_CLIENT_SECRET", "")
        self.site_id = site_id or os.getenv("SHAREPOINT_SITE_ID", "")
        self.drive_id = drive_id or os.getenv("SHAREPOINT_DRIVE_ID", "")
        self.folder_path = (folder_path or os.getenv("SHAREPOINT_FOLDER_PATH", "")).strip("/")
        self.staging_download_dir = staging_download_dir
        self.max_retries = max_retries
        self.request_timeout = request_timeout
        self.download_timeout = download_timeout
        self._access_token: str | None = None
        self._token_expires_at: float = 0.0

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

    def _is_token_expired(self) -> bool:
        return (not self._access_token) or (time.time() >= self._token_expires_at)

    def _get_token(self, force_refresh: bool = False) -> str:
        """Acquire or return a cached MSAL token, refreshing when expired or forced."""
        if not force_refresh and not self._is_token_expired() and self._access_token:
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
        expires_in = int(result.get("expires_in", 3600))
        self._token_expires_at = time.time() + max(0, expires_in - TOKEN_EXPIRY_BUFFER_SECONDS)
        return self._access_token

    def _request_with_retry(
        self,
        method: str,
        url: str,
        context_label: str = "graph_api",
        **kwargs,
    ) -> requests.Response:
        """Execute a Graph API call with 401 token-refresh (once) and 429/5xx/timeout retries."""
        headers = dict(kwargs.pop("headers", {}))
        refreshed_after_401 = False
        last_exc: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            headers["Authorization"] = f"Bearer {self._get_token()}"
            try:
                resp = requests.request(
                    method,
                    url,
                    headers=headers,
                    timeout=self.request_timeout,
                    **kwargs,
                )
                if resp.status_code == 401 and not refreshed_after_401:
                    refreshed_after_401 = True
                    logger.warning(
                        "Graph API returned 401 (%s); refreshing access token and retrying once.",
                        context_label,
                    )
                    self._get_token(force_refresh=True)
                    headers["Authorization"] = f"Bearer {self._access_token}"
                    resp = requests.request(
                        method,
                        url,
                        headers=headers,
                        timeout=self.request_timeout,
                        **kwargs,
                    )
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = _parse_retry_after(
                        resp.headers.get("Retry-After"),
                        2**attempt,
                    )
                    last_exc = requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
                    logger.warning(
                        "Graph API returned %s (%s); retrying in %ss (attempt %s/%s)",
                        resp.status_code,
                        context_label,
                        retry_after,
                        attempt,
                        self.max_retries,
                    )
                    if attempt < self.max_retries:
                        time.sleep(retry_after)
                        continue
                    resp.raise_for_status()
                resp.raise_for_status()
                return resp
            except requests.RequestException as exc:
                last_exc = exc
                logger.warning(
                    "Graph API request error (%s, attempt %s/%s): %s",
                    context_label,
                    attempt,
                    self.max_retries,
                    exc,
                )
                if attempt == self.max_retries:
                    break
                time.sleep(2**attempt)

        raise RuntimeError(
            f"Microsoft Graph request failed after {self.max_retries} attempts "
            f"({context_label}): {last_exc}"
        )

    def _folder_children_url(self) -> str:
        if self.folder_path:
            return f"{GRAPH_BASE_URL}/drives/{self.drive_id}/root:/{self.folder_path}:/children"
        return f"{GRAPH_BASE_URL}/drives/{self.drive_id}/root/children"

    def list_files(self) -> list[SourceFileMeta]:
        """List `.xlsx` file metadata from SharePoint WITHOUT downloading content first."""
        url: str | None = self._folder_children_url()
        metas: list[SourceFileMeta] = []

        while url:
            data = self._request_with_retry("GET", url, context_label=f"list_files:{url}").json()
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

    def _download(
        self,
        download_url: str,
        destination: Path,
        filename: str = "",
        item_id: str | None = None,
        expected_size: int | None = None,
    ) -> Path:
        """Download a file with its own retry/backoff logic and truncation verification."""
        file_label = f"filename={filename or destination.name}, item_id={item_id}"
        temp_part = destination.with_suffix(destination.suffix + ".part")
        last_exc: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            try:
                resp = requests.get(download_url, stream=True, timeout=self.download_timeout)
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = _parse_retry_after(
                        resp.headers.get("Retry-After"),
                        2**attempt,
                    )
                    last_exc = requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
                    logger.warning(
                        "Download returned %s (%s); retrying in %ss (attempt %s/%s)",
                        resp.status_code,
                        file_label,
                        retry_after,
                        attempt,
                        self.max_retries,
                    )
                    if attempt < self.max_retries:
                        time.sleep(retry_after)
                        continue
                    resp.raise_for_status()
                resp.raise_for_status()

                bytes_written = 0
                with temp_part.open("wb") as f:
                    for chunk in resp.iter_content(chunk_size=65536):
                        if chunk:
                            f.write(chunk)
                            bytes_written += len(chunk)

                # Detect interrupted or truncated downloads against expected metadata size
                header_len = resp.headers.get("Content-Length")
                target_size = expected_size if (expected_size and expected_size > 0) else (
                    int(header_len) if header_len and header_len.isdigit() else None
                )
                if target_size is not None and bytes_written != target_size:
                    raise IOError(
                        f"Truncated or interrupted download ({file_label}): "
                        f"received {bytes_written} bytes, expected {target_size} bytes."
                    )

                temp_part.replace(destination)
                return destination
            except (requests.RequestException, OSError) as exc:
                last_exc = exc
                if temp_part.exists():
                    temp_part.unlink(missing_ok=True)
                logger.warning(
                    "Download failed (%s, attempt %s/%s): %s",
                    file_label,
                    attempt,
                    self.max_retries,
                    exc,
                )
                if attempt == self.max_retries:
                    break
                time.sleep(2**attempt)

        raise RuntimeError(
            f"SharePoint download failed after {self.max_retries} attempts "
            f"({file_label}): {last_exc}"
        )

    def fetch_file(self, meta: SourceFileMeta, destination_dir: Path) -> Path:
        if meta.local_path and meta.local_path.exists():
            return meta.local_path
        if not meta.download_url:
            raise ValueError(
                f"No download URL available for SharePoint file "
                f"(filename={meta.filename}, item_id={meta.item_id})"
            )
        destination_dir.mkdir(parents=True, exist_ok=True)
        dest = destination_dir / meta.filename
        return self._download(
            meta.download_url,
            dest,
            filename=meta.filename,
            item_id=meta.item_id,
            expected_size=meta.size_bytes,
        )
