"""Configuration and schema contract models."""

from __future__ import annotations

import fnmatch
import os
from pathlib import Path
from typing import Any, Literal

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field

load_dotenv()

ROOT_DIR = Path(__file__).resolve().parent.parent


class ColumnContract(BaseModel):
    name: str
    type: Literal["string", "integer", "float", "date", "boolean"]
    required: bool = True
    nullable: bool = True
    unique: bool = False
    max_null_rate: float = 0.25
    min_value: float | None = None
    max_value: float | None = None
    aliases: list[str] = Field(default_factory=list)
    accepted_values: list[str] | None = None
    pattern: str | None = None


class SchemaContract(BaseModel):
    dataset: str
    description: str = ""
    file_pattern: str
    target_raw_table: str
    expected_sheet: str
    header_anchor_columns: list[str] = Field(default_factory=list)
    primary_key: list[str] = Field(default_factory=list)
    max_null_rate_overall: float = 0.25
    columns: list[ColumnContract]

    def matches_filename(self, filename: str) -> bool:
        return fnmatch.fnmatch(filename.lower(), self.file_pattern.lower())

    def column_map(self) -> dict[str, ColumnContract]:
        return {c.name: c for c in self.columns}

    def alias_lookup(self) -> dict[str, str]:
        """Map normalized column names and aliases to canonical contract column names."""
        lookup: dict[str, str] = {}
        for col in self.columns:
            lookup[normalize_header(col.name)] = col.name
            for alias in col.aliases:
                lookup[normalize_header(alias)] = col.name
        return lookup


class PipelineSettings(BaseModel):
    name: str = "sharepoint_to_warehouse"
    version: str = "1.0.0"
    source_mode: Literal["local", "sharepoint"] = "local"
    incoming_dir: Path = Path("data/incoming")
    quarantine_dir: Path = Path("data/quarantine")
    alerts_dir: Path = Path("data/alerts")
    reports_dir: Path = Path("reports")
    warehouse_path: Path = Path("warehouse/analytics.duckdb")
    contracts_dir: Path = Path("config/contracts")
    dbt_project_dir: Path = Path("dbt_project")
    error_manifest_path: Path = Path("data/injected_errors_manifest.json")
    revenue_tolerance: float = 0.01
    max_file_null_rate: float = 0.25
    require_zero_unexplained_rows: bool = True
    write_jsonl_alerts: bool = True
    webhook_url_env: str = "ALERT_WEBHOOK_URL"
    alert_min_severity: str = "WARNING"

    def resolve(self, path: Path) -> Path:
        return path if path.is_absolute() else ROOT_DIR / path


def normalize_header(value: Any) -> str:
    """Normalize messy spreadsheet header names for deterministic alias matching."""
    text = str(value or "").strip().lower()
    for ch in ("-", "/", "\\", ".", "(", ")", "$", "%", "#"):
        text = text.replace(ch, " ")
    return "_".join(text.split())


def load_settings(config_path: Path | None = None) -> PipelineSettings:
    """Load pipeline settings from YAML and override with environment variables."""
    cfg_file = config_path or (ROOT_DIR / "config" / "pipeline_config.yml")
    raw: dict[str, Any] = {}
    if cfg_file.exists():
        with cfg_file.open("r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}

    pipe = raw.get("pipeline", {})
    recon = raw.get("reconciliation", {})
    alert = raw.get("alerting", {})

    merged = {
        **pipe,
        "revenue_tolerance": recon.get("revenue_tolerance", 0.01),
        "max_file_null_rate": recon.get("max_file_null_rate", 0.25),
        "require_zero_unexplained_rows": recon.get("require_zero_unexplained_rows", True),
        "write_jsonl_alerts": alert.get("write_jsonl", True),
        "webhook_url_env": alert.get("webhook_url_env", "ALERT_WEBHOOK_URL"),
        "alert_min_severity": alert.get("min_severity", "WARNING"),
    }

    if env_mode := os.getenv("SOURCE_MODE"):
        merged["source_mode"] = env_mode.lower()
    if env_incoming := os.getenv("LOCAL_INCOMING_DIR"):
        merged["incoming_dir"] = env_incoming
    if env_db := os.getenv("DUCKDB_PATH"):
        merged["warehouse_path"] = env_db

    return PipelineSettings(**merged)


def load_contracts(contracts_dir: Path | None = None) -> list[SchemaContract]:
    """Load all YAML schema contracts sorted deterministically by filename."""
    target = contracts_dir or (ROOT_DIR / "config" / "contracts")
    contracts: list[SchemaContract] = []
    for path in sorted(target.glob("*.yml")):
        with path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        contracts.append(SchemaContract(**data))
    return contracts


def match_contract(filename: str, contracts: list[SchemaContract]) -> SchemaContract | None:
    for contract in contracts:
        if contract.matches_filename(filename):
            return contract
    return None
