"""Schema contract validation and quarantine handling for messy Excel files."""

from __future__ import annotations

import json
import re
import shutil
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from src.config import ColumnContract, SchemaContract
from src.ingestion.excel_parser import ParseResult


@dataclass
class ValidationIssue:
    severity: str  # ERROR (triggers file quarantine) | WARNING (flagged for row-level QA/dbt)
    code: str
    message: str
    column: str | None = None
    affected_rows: int = 0
    sample_values: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "severity": self.severity,
            "code": self.code,
            "column": self.column,
            "message": self.message,
            "affected_rows": self.affected_rows,
            "sample_values": self.sample_values,
        }


@dataclass
class ValidationReport:
    filename: str
    dataset: str
    passed: bool
    quarantine_reason: str | None
    issues: list[ValidationIssue] = field(default_factory=list)
    row_count: int = 0
    overall_null_rate: float = 0.0
    duplicate_pk_rows: int = 0
    column_null_rates: dict[str, float] = field(default_factory=dict)
    unexpected_columns: list[str] = field(default_factory=list)
    missing_columns: list[str] = field(default_factory=list)
    quarantined_path: str | None = None

    @property
    def error_count(self) -> int:
        return sum(1 for i in self.issues if i.severity == "ERROR")

    @property
    def warning_count(self) -> int:
        return sum(1 for i in self.issues if i.severity == "WARNING")

    def to_dict(self) -> dict[str, Any]:
        return {
            "filename": self.filename,
            "dataset": self.dataset,
            "passed": self.passed,
            "quarantine_reason": self.quarantine_reason,
            "row_count": self.row_count,
            "overall_null_rate": round(self.overall_null_rate, 4),
            "duplicate_pk_rows": self.duplicate_pk_rows,
            "error_count": self.error_count,
            "warning_count": self.warning_count,
            "missing_columns": self.missing_columns,
            "unexpected_columns": self.unexpected_columns,
            "column_null_rates": {k: round(v, 4) for k, v in self.column_null_rates.items()},
            "issues": [i.to_dict() for i in self.issues],
            "quarantined_path": self.quarantined_path,
        }


def _strip_numeric_formatting(value: Any) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value
    text = str(value).strip()
    if text == "":
        return None
    cleaned = text.replace("$", "").replace("€", "").replace("£", "").replace(",", "").strip()
    if cleaned.endswith("%"):
        cleaned = cleaned[:-1].strip()
        try:
            return float(cleaned) / 100.0
        except ValueError:
            return value
    return cleaned


def _can_parse_value(value: Any, expected_type: str) -> bool:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return True
    text = str(value).strip()
    if text == "" or text.lower() in {"nan", "none", "null", "n/a", "na"}:
        return True

    if expected_type == "string":
        return True
    if expected_type == "integer":
        cleaned = _strip_numeric_formatting(value)
        try:
            num = float(cleaned)
            return num.is_integer()
        except (ValueError, TypeError):
            return False
    if expected_type == "float":
        cleaned = _strip_numeric_formatting(value)
        try:
            float(cleaned)
            return True
        except (ValueError, TypeError):
            return False
    if expected_type == "boolean":
        return text.lower() in {"true", "false", "1", "0", "yes", "no", "y", "n"}
    if expected_type == "date":
        if isinstance(value, (datetime, pd.Timestamp)):
            return True
        parsed = pd.to_datetime(text, errors="coerce", format="mixed")
        return not pd.isna(parsed)
    return True


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and pd.isna(value):
        return True
    text = str(value).strip().lower()
    return text in {"", "nan", "none", "null", "n/a", "na"}


def _validate_column(df: pd.DataFrame, col_contract: ColumnContract) -> tuple[float, list[ValidationIssue]]:
    issues: list[ValidationIssue] = []
    series = df[col_contract.name]
    total = len(series)
    if total == 0:
        return 0.0, issues

    missing_mask = series.apply(_is_missing)
    null_count = int(missing_mask.sum())
    null_rate = null_count / total

    # File-level null rate breach triggers quarantine; smaller null counts are flagged as WARNING
    # so raw data stays auditable and row-level quarantine + dbt tests catch every individual row.
    if null_rate > col_contract.max_null_rate:
        issues.append(
            ValidationIssue(
                severity="ERROR",
                code="EXCESSIVE_NULL_RATE",
                column=col_contract.name,
                message=(
                    f"Null rate {null_rate:.1%} exceeds contract threshold "
                    f"{col_contract.max_null_rate:.1%} ({null_count}/{total} rows)."
                ),
                affected_rows=null_count,
            )
        )
    elif not col_contract.nullable and null_count > 0:
        issues.append(
            ValidationIssue(
                severity="WARNING",
                code="NULL_IN_NON_NULLABLE",
                column=col_contract.name,
                message=f"Found {null_count} null value(s) in non-nullable column '{col_contract.name}'.",
                affected_rows=null_count,
            )
        )

    non_null_vals = series[~missing_mask]

    # Type check
    bad_type_vals = [v for v in non_null_vals if not _can_parse_value(v, col_contract.type)]
    if bad_type_vals:
        bad_rate = len(bad_type_vals) / max(len(non_null_vals), 1)
        severity = "ERROR" if bad_rate > 0.20 else "WARNING"
        issues.append(
            ValidationIssue(
                severity=severity,
                code="INVALID_DATA_TYPE",
                column=col_contract.name,
                message=(
                    f"{len(bad_type_vals)} value(s) cannot parse as {col_contract.type} "
                    f"({bad_rate:.1%} of non-null rows)."
                ),
                affected_rows=len(bad_type_vals),
                sample_values=[str(x) for x in bad_type_vals[:5]],
            )
        )

    # Numeric bounds check
    if col_contract.type in {"integer", "float"} and (
        col_contract.min_value is not None or col_contract.max_value is not None
    ):
        oob_vals: list[Any] = []
        for v in non_null_vals:
            try:
                num = float(_strip_numeric_formatting(v))
            except (ValueError, TypeError):
                continue
            if (col_contract.min_value is not None and num < col_contract.min_value) or (
                col_contract.max_value is not None and num > col_contract.max_value
            ):
                oob_vals.append(v)
        if oob_vals:
            issues.append(
                ValidationIssue(
                    severity="WARNING",
                    code="OUT_OF_RANGE",
                    column=col_contract.name,
                    message=(
                        f"{len(oob_vals)} value(s) outside allowed bounds "
                        f"[{col_contract.min_value}, {col_contract.max_value}]."
                    ),
                    affected_rows=len(oob_vals),
                    sample_values=[str(x) for x in oob_vals[:5]],
                )
            )

    # Accepted values check (case-insensitive normalized comparison)
    if col_contract.accepted_values:
        allowed_norm = {v.strip().lower() for v in col_contract.accepted_values}
        bad_enum = [v for v in non_null_vals if str(v).strip().lower() not in allowed_norm]
        if bad_enum:
            issues.append(
                ValidationIssue(
                    severity="WARNING",
                    code="UNEXPECTED_DOMAIN_VALUE",
                    column=col_contract.name,
                    message=(
                        f"{len(bad_enum)} value(s) not in accepted values "
                        f"{col_contract.accepted_values}."
                    ),
                    affected_rows=len(bad_enum),
                    sample_values=[str(x) for x in bad_enum[:5]],
                )
            )

    # Regex pattern check
    if col_contract.pattern:
        regex = re.compile(col_contract.pattern)
        bad_pattern = [v for v in non_null_vals if not regex.match(str(v).strip())]
        if bad_pattern:
            issues.append(
                ValidationIssue(
                    severity="WARNING",
                    code="PATTERN_MISMATCH",
                    column=col_contract.name,
                    message=f"{len(bad_pattern)} value(s) do not match pattern '{col_contract.pattern}'.",
                    affected_rows=len(bad_pattern),
                    sample_values=[str(x) for x in bad_pattern[:5]],
                )
            )

    return null_rate, issues


def validate_parsed_file(
    filename: str,
    parse_result: ParseResult,
    contract: SchemaContract,
) -> ValidationReport:
    """Validate a parsed Excel dataframe against its YAML schema contract."""
    issues: list[ValidationIssue] = []

    if parse_result.parse_error:
        issues.append(
            ValidationIssue(
                severity="ERROR",
                code="MISSING_SHEET" if not parse_result.sheet_found else "PARSE_ERROR",
                message=parse_result.parse_error,
            )
        )
        return ValidationReport(
            filename=filename,
            dataset=contract.dataset,
            passed=False,
            quarantine_reason=parse_result.parse_error,
            issues=issues,
        )

    df = parse_result.df
    if df.empty:
        msg = "Workbook contains zero data rows after header detection."
        issues.append(ValidationIssue(severity="ERROR", code="EMPTY_FILE", message=msg))
        return ValidationReport(
            filename=filename,
            dataset=contract.dataset,
            passed=False,
            quarantine_reason=msg,
            issues=issues,
        )

    data_cols = [c for c in df.columns if not c.startswith("_")]
    required_cols = [c.name for c in contract.columns if c.required]
    expected_cols = {c.name for c in contract.columns}

    missing_cols = [c for c in required_cols if c not in data_cols]
    unexpected_cols = [c for c in data_cols if c not in expected_cols]

    if missing_cols:
        msg = f"Missing required column(s): {missing_cols}"
        issues.append(
            ValidationIssue(
                severity="ERROR",
                code="MISSING_REQUIRED_COLUMNS",
                message=msg,
                sample_values=missing_cols,
            )
        )

    if unexpected_cols:
        issues.append(
            ValidationIssue(
                severity="WARNING",
                code="SCHEMA_DRIFT_EXTRA_COLUMNS",
                message=f"Unexpected extra column(s) detected: {unexpected_cols}",
                sample_values=unexpected_cols,
            )
        )

    # Return early if required structural columns are missing
    if missing_cols:
        return ValidationReport(
            filename=filename,
            dataset=contract.dataset,
            passed=False,
            quarantine_reason=f"Missing required column(s): {missing_cols}",
            issues=issues,
            row_count=len(df),
            missing_columns=missing_cols,
            unexpected_columns=unexpected_cols,
        )

    column_null_rates: dict[str, float] = {}
    for col_contract in contract.columns:
        if col_contract.name in df.columns:
            null_rate, col_issues = _validate_column(df, col_contract)
            column_null_rates[col_contract.name] = null_rate
            issues.extend(col_issues)

    overall_null_rate = (
        sum(column_null_rates.values()) / len(column_null_rates) if column_null_rates else 0.0
    )
    if overall_null_rate > contract.max_null_rate_overall:
        issues.append(
            ValidationIssue(
                severity="ERROR",
                code="OVERALL_NULL_RATE_EXCEEDED",
                message=(
                    f"Overall null rate {overall_null_rate:.1%} exceeds "
                    f"contract limit {contract.max_null_rate_overall:.1%}."
                ),
            )
        )

    # Primary key duplicate detection
    duplicate_pk_rows = 0
    if contract.primary_key and all(pk in df.columns for pk in contract.primary_key):
        pk_df = df[contract.primary_key].copy()
        for c in contract.primary_key:
            pk_df[c] = pk_df[c].apply(lambda v: None if _is_missing(v) else str(v).strip().upper())
        non_null_pk = pk_df.dropna(how="any")
        dup_mask = non_null_pk.duplicated(keep="first")
        duplicate_pk_rows = int(dup_mask.sum())
        if duplicate_pk_rows > 0:
            dup_samples = non_null_pk.loc[dup_mask, contract.primary_key[0]].head(5).tolist()
            issues.append(
                ValidationIssue(
                    severity="WARNING",
                    code="DUPLICATE_PRIMARY_KEY",
                    column=",".join(contract.primary_key),
                    message=f"Found {duplicate_pk_rows} duplicate primary key row(s).",
                    affected_rows=duplicate_pk_rows,
                    sample_values=[str(x) for x in dup_samples],
                )
            )

    errors = [i for i in issues if i.severity == "ERROR"]
    passed = len(errors) == 0
    reason = "; ".join(e.message for e in errors) if errors else None

    return ValidationReport(
        filename=filename,
        dataset=contract.dataset,
        passed=passed,
        quarantine_reason=reason,
        issues=issues,
        row_count=len(df),
        overall_null_rate=overall_null_rate,
        duplicate_pk_rows=duplicate_pk_rows,
        column_null_rates=column_null_rates,
        missing_columns=missing_cols,
        unexpected_columns=unexpected_cols,
    )


def quarantine_file(
    source_path: Path,
    quarantine_root: Path,
    run_id: str,
    report: ValidationReport,
) -> Path:
    """Copy a contract-violating file to quarantine with a structured JSON rejection report."""
    dest_dir = quarantine_root / run_id
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / source_path.name
    shutil.copy2(source_path, dest_file)

    rejection_meta = {
        "quarantined_at": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "original_path": str(source_path),
        "quarantined_file": str(dest_file),
        **report.to_dict(),
    }
    report_file = dest_dir / f"{source_path.name}.rejection.json"
    with report_file.open("w", encoding="utf-8") as f:
        json.dump(rejection_meta, f, indent=2)

    report.quarantined_path = str(dest_file)
    return dest_file
