"""Alerting utilities for contract breaches, pipeline failures, and QA summaries."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

logger = logging.getLogger(__name__)

SEVERITY_RANK = {"INFO": 10, "WARNING": 20, "ERROR": 30, "CRITICAL": 40}


class AlertNotifier:
    """Writes structured JSONL alerts and optionally posts to a Slack/Teams webhook."""

    def __init__(
        self,
        alerts_dir: Path,
        webhook_url_env: str = "ALERT_WEBHOOK_URL",
        min_severity: str = "WARNING",
        write_jsonl: bool = True,
    ) -> None:
        self.alerts_dir = alerts_dir
        self.webhook_url = os.getenv(webhook_url_env, "").strip()
        self.min_severity = min_severity.upper()
        self.write_jsonl = write_jsonl
        if self.write_jsonl:
            self.alerts_dir.mkdir(parents=True, exist_ok=True)
        self.alerts_file = self.alerts_dir / "alerts.jsonl"

    def emit(
        self,
        run_id: str,
        severity: str,
        category: str,
        message: str,
        source_file: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        sev = severity.upper()
        event: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
            "severity": sev,
            "category": category,
            "source_file": source_file,
            "message": message,
            "details": details or {},
        }

        if SEVERITY_RANK.get(sev, 0) < SEVERITY_RANK.get(self.min_severity, 0):
            return event

        if self.write_jsonl:
            with self.alerts_file.open("a", encoding="utf-8") as f:
                f.write(json.dumps(event) + "\n")

        if self.webhook_url:
            self._post_webhook(event)

        log_fn = logger.error if sev in {"ERROR", "CRITICAL"} else logger.warning
        log_fn("[%s][%s] %s", sev, category, message)
        return event

    def _post_webhook(self, event: dict[str, Any]) -> None:
        payload = {
            "text": (
                f"[{event['severity']}] {event['category']} | "
                f"file={event.get('source_file') or 'pipeline'} | {event['message']}"
            )
        }
        try:
            resp = requests.post(self.webhook_url, json=payload, timeout=5)
            resp.raise_for_status()
        except Exception as exc:  # pragma: no cover - external network call
            logger.warning("Failed to deliver webhook alert: %s", exc)
