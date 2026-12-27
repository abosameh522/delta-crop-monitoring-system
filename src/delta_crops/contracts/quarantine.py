"""Row-level contract validation, partitioned Parquet quarantine, and circuit breaker."""

from __future__ import annotations

import json
import math
import os
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pandera.pandas as pda
import pyarrow as pa
import pyarrow.parquet as pq

from delta_crops.contracts.audit import dq_audit_log_path, write_dq_audit_log
from delta_crops.contracts.schemas import (
    REASON_DUPLICATE_COMPOSITE_KEY,
    REASON_NULL_PRIMARY_KEY,
    REASON_SCHEMA_MISMATCH,
    TableContract,
)
from delta_crops.errors import QualityFailure

DEFAULT_MAX_QUARANTINE_RATIO = 0.25

QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("row_seq", pa.int64(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("quarantine_reason", pa.string(), nullable=False),
        pa.field("contract_name", pa.string(), nullable=False),
        pa.field("contract_version", pa.string(), nullable=False),
        pa.field("quarantined_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("raw_record_json", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True)
class DQMetrics:
    """Summary metrics produced by validating one batch against a contract."""

    run_id: str
    dataset: str
    layer: str
    table: str
    partition_key: str
    year: int
    contract_name: str
    contract_version: str
    total_rows: int
    valid_rows: int
    quarantined_rows: int
    duplicate_rows: int
    quarantine_ratio: float
    max_quarantine_ratio: float
    reason_counts: dict[str, int]
    alert_count: int
    status: str
    quarantine_path: str | None = None
    delta_version: int | None = None
    error_message: str | None = None

    def to_audit_entry(self) -> dict[str, Any]:
        """Convert metrics into an ``audit/dq_audit_log`` row dictionary."""
        return {
            "run_id": self.run_id,
            "dataset": self.dataset,
            "partition_key": self.partition_key,
            "year": self.year,
            "contract_name": self.contract_name,
            "contract_version": self.contract_version,
            "total_rows": self.total_rows,
            "passed_rows": self.valid_rows,
            "quarantined_rows": self.quarantined_rows,
            "duplicate_rows": self.duplicate_rows,
            "alert_count": self.alert_count,
            "quarantine_ratio": self.quarantine_ratio,
            "max_quarantine_ratio": self.max_quarantine_ratio,
            "reason_counts": dict(self.reason_counts),
            "status": self.status,
            "quarantine_path": self.quarantine_path,
            "delta_version": self.delta_version,
            "error_message": self.error_message,
        }

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def empty_quarantine_table() -> pa.Table:
    """Return a zero-row quarantine table with the explicit Arrow schema."""
    return pa.Table.from_pylist([], schema=QUARANTINE_SCHEMA)


def empty_contract_table(contract: TableContract) -> pa.Table:
    """Return a zero-row table matching ``contract.arrow_schema``."""
    return pa.Table.from_pylist([], schema=contract.arrow_schema)


def _json_safe_value(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _json_safe_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe_value(v) for v in value]
    return value


def _serialize_row(row: dict[str, Any]) -> str:
    return json.dumps(_json_safe_value(row), sort_keys=True, allow_nan=False, default=str)


def _extract_row_year(row: dict[str, Any], contract: TableContract, default_year: int) -> int:
    year_val = row.get("year")
    if year_val is not None:
        try:
            year_int = int(year_val)
            if 1 <= year_int <= 9999:
                return year_int
        except (TypeError, ValueError):
            pass
    if contract.date_column is not None:
        day_val = row.get(contract.date_column)
        if isinstance(day_val, (datetime, date)):
            return int(day_val.year)
        if isinstance(day_val, str) and len(day_val) >= 4 and day_val[:4].isdigit():
            return int(day_val[:4])
    return int(default_year)


def _check_structural_schema(table: pa.Table, contract: TableContract) -> list[str]:
    """Compare column names and Arrow dtypes; return human-readable mismatches."""
    expected = {field.name: field.type for field in contract.arrow_schema}
    actual = {field.name: field.type for field in table.schema}
    issues: list[str] = []
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    mismatched = sorted(name for name in set(expected) & set(actual) if actual[name] != expected[name])
    if missing:
        issues.append(f"missing columns={missing}")
    if extra:
        issues.append(f"unexpected columns={extra}")
    if mismatched:
        details = {name: f"{actual[name]} != {expected[name]}" for name in mismatched}
        issues.append(f"type mismatches={details}")
    return issues


def _infer_reason_code(check_name: str, column: str | None, contract: TableContract) -> str:
    if check_name in {
        "NDVI_OUT_OF_BOUNDS",
        "NON_FINITE_VALUE",
        "INVALID_PIXEL_COUNTS",
        "STATUS_NDVI_MISMATCH",
        "NULL_PRIMARY_KEY",
        "INVALID_DATE_RANGE",
        "INVALID_COORDINATES",
        "WEATHER_RANGE_VIOLATION",
        "DUPLICATE_COMPOSITE_KEY",
        "SCHEMA_MISMATCH",
    }:
        return check_name
    if check_name == "not_nullable":
        if column is not None and column in contract.primary_key:
            return REASON_NULL_PRIMARY_KEY
        return REASON_NULL_PRIMARY_KEY
    return REASON_SCHEMA_MISMATCH


def _collect_pandera_failures(
    error: pda.errors.SchemaErrors,
    contract: TableContract,
    reasons_by_row: dict[int, set[str]],
    structural_issues: list[str],
) -> None:
    cases = error.failure_cases
    for record in cases.to_dict(orient="records"):
        raw_index = record.get("index")
        check_name = str(record.get("check", ""))
        column = record.get("column")
        column_name = str(column) if column is not None and not pd.isna(column) else None
        if raw_index is None or pd.isna(raw_index):
            structural_issues.append(f"{column_name or '<table'}: {check_name} ({record.get('failure_case')})")
            continue
        row_idx = int(raw_index)
        code = _infer_reason_code(check_name, column_name, contract)
        reasons_by_row.setdefault(row_idx, set()).add(code)


def _find_duplicate_rows(df: pd.DataFrame, contract: TableContract, candidate_mask: np.ndarray) -> set[int]:
    """Identify duplicate composite keys among content-valid rows, keeping the first occurrence."""
    if not contract.primary_key or not np.any(candidate_mask):
        return set()
    candidates = df.loc[candidate_mask, list(contract.primary_key)]
    dup_series = candidates.duplicated(keep="first")
    return {int(idx) for idx in dup_series.index[dup_series.to_numpy(dtype=bool)]}


def _build_quarantine_table(
    rows: list[dict[str, Any]],
    reasons_by_row: dict[int, set[str]],
    contract: TableContract,
    *,
    run_id: str,
    default_year: int,
    quarantined_at: datetime,
) -> pa.Table:
    if not reasons_by_row:
        return empty_quarantine_table()
    records: list[dict[str, Any]] = []
    for row_seq, row_idx in enumerate(sorted(reasons_by_row)):
        row = rows[row_idx]
        codes = sorted(reasons_by_row[row_idx])
        records.append(
            {
                "run_id": run_id,
                "row_seq": row_seq,
                "year": _extract_row_year(row, contract, default_year),
                "quarantine_reason": ";".join(codes),
                "contract_name": contract.name,
                "contract_version": contract.contract_version,
                "quarantined_at_utc": quarantined_at,
                "raw_record_json": _serialize_row(row),
            }
        )
    return pa.Table.from_pylist(records, schema=QUARANTINE_SCHEMA)


def _build_structural_quarantine(
    table: pa.Table,
    contract: TableContract,
    *,
    run_id: str,
    default_year: int,
    quarantined_at: datetime,
    issues: list[str],
) -> pa.Table:
    rows = table.to_pylist()
    if not rows:
        return empty_quarantine_table()
    reason = f"{REASON_SCHEMA_MISMATCH}"
    records: list[dict[str, Any]] = []
    for row_seq, row in enumerate(rows):
        payload = dict(row)
        payload["_schema_issues"] = issues
        records.append(
            {
                "run_id": run_id,
                "row_seq": row_seq,
                "year": _extract_row_year(row, contract, default_year),
                "quarantine_reason": reason,
                "contract_name": contract.name,
                "contract_version": contract.contract_version,
                "quarantined_at_utc": quarantined_at,
                "raw_record_json": _serialize_row(payload),
            }
        )
    return pa.Table.from_pylist(records, schema=QUARANTINE_SCHEMA)


def _resolve_default_year(table: pa.Table, contract: TableContract, year: int | None) -> int:
    if year is not None:
        return int(year)
    if "year" in table.column_names and table.num_rows > 0:
        for value in table["year"].to_pylist():
            if value is not None:
                return int(value)
    if contract.date_column and contract.date_column in table.column_names and table.num_rows > 0:
        for value in table[contract.date_column].to_pylist():
            if isinstance(value, (datetime, date)):
                return int(value.year)
    return datetime.now(timezone.utc).year


def validate_and_split(
    table: pa.Table,
    contract: TableContract,
    *,
    run_id: str,
    year: int | None = None,
    partition_key: str | None = None,
    max_quarantine_ratio: float = DEFAULT_MAX_QUARANTINE_RATIO,
    alert_count: int = 0,
    quarantined_at: datetime | None = None,
) -> tuple[pa.Table, pa.Table, DQMetrics]:
    """Validate a PyArrow table lazily and split into ``(valid_table, quarantine_table, dq_metrics)``.

    Content checks run before composite-key deduplication so a corrupt row with the
    same key never evicts a valid row. On structural schema mismatch (missing/extra
    columns or incompatible Arrow dtypes), all incoming rows are routed to quarantine
    with ``SCHEMA_MISMATCH`` and ``dq_metrics.status`` is set to ``"failed"``.
    """
    if not isinstance(table, pa.Table):
        raise TypeError(f"table must be a pyarrow.Table, got {type(table).__name__}")
    if not (0.0 <= max_quarantine_ratio <= 1.0):
        raise ValueError(f"max_quarantine_ratio must be in [0.0, 1.0], got {max_quarantine_ratio}")

    now = quarantined_at or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    default_year = _resolve_default_year(table, contract, year)
    resolved_partition = partition_key or f"year={default_year}"
    total_rows = table.num_rows

    structural_issues = _check_structural_schema(table, contract)
    if structural_issues:
        error_msg = f"Structural schema mismatch for {contract.name}: {'; '.join(structural_issues)}"
        quarantine_table = _build_structural_quarantine(
            table,
            contract,
            run_id=run_id,
            default_year=default_year,
            quarantined_at=now,
            issues=structural_issues,
        )
        ratio = 1.0 if total_rows > 0 else 0.0
        reason_counts = {REASON_SCHEMA_MISMATCH: total_rows} if total_rows > 0 else {REASON_SCHEMA_MISMATCH: 1}
        metrics = DQMetrics(
            run_id=run_id,
            dataset=contract.name,
            layer=contract.layer,
            table=contract.table,
            partition_key=resolved_partition,
            year=default_year,
            contract_name=contract.name,
            contract_version=contract.contract_version,
            total_rows=total_rows,
            valid_rows=0,
            quarantined_rows=quarantine_table.num_rows,
            duplicate_rows=0,
            quarantine_ratio=ratio,
            max_quarantine_ratio=max_quarantine_ratio,
            reason_counts=reason_counts,
            alert_count=alert_count,
            status="failed",
            error_message=error_msg,
        )
        return empty_contract_table(contract), quarantine_table, metrics

    # Reorder columns to match the canonical contract schema when column sets are identical.
    ordered_table = table.select(contract.arrow_schema.names)
    if total_rows == 0:
        metrics = DQMetrics(
            run_id=run_id,
            dataset=contract.name,
            layer=contract.layer,
            table=contract.table,
            partition_key=resolved_partition,
            year=default_year,
            contract_name=contract.name,
            contract_version=contract.contract_version,
            total_rows=0,
            valid_rows=0,
            quarantined_rows=0,
            duplicate_rows=0,
            quarantine_ratio=0.0,
            max_quarantine_ratio=max_quarantine_ratio,
            reason_counts={},
            alert_count=alert_count,
            status="passed",
        )
        return empty_contract_table(contract), empty_quarantine_table(), metrics

    df = ordered_table.to_pandas(types_mapper=pd.ArrowDtype)
    df.index = pd.RangeIndex(start=0, stop=total_rows, step=1)
    reasons_by_row: dict[int, set[str]] = {}
    pandera_structural: list[str] = []

    try:
        contract.pandera_schema.validate(df, lazy=True)
    except pda.errors.SchemaErrors as error:
        _collect_pandera_failures(error, contract, reasons_by_row, pandera_structural)

    if pandera_structural:
        error_msg = f"Contract validation structural error for {contract.name}: {'; '.join(pandera_structural)}"
        quarantine_table = _build_structural_quarantine(
            ordered_table,
            contract,
            run_id=run_id,
            default_year=default_year,
            quarantined_at=now,
            issues=pandera_structural,
        )
        metrics = DQMetrics(
            run_id=run_id,
            dataset=contract.name,
            layer=contract.layer,
            table=contract.table,
            partition_key=resolved_partition,
            year=default_year,
            contract_name=contract.name,
            contract_version=contract.contract_version,
            total_rows=total_rows,
            valid_rows=0,
            quarantined_rows=quarantine_table.num_rows,
            duplicate_rows=0,
            quarantine_ratio=1.0,
            max_quarantine_ratio=max_quarantine_ratio,
            reason_counts={REASON_SCHEMA_MISMATCH: total_rows},
            alert_count=alert_count,
            status="failed",
            error_message=error_msg,
        )
        return empty_contract_table(contract), quarantine_table, metrics

    for reason_code, check_fn in contract.row_checks:
        ok_series = check_fn(df)
        bad_mask = ~ok_series.fillna(False).to_numpy(dtype=bool)
        for row_idx in np.flatnonzero(bad_mask):
            reasons_by_row.setdefault(int(row_idx), set()).add(reason_code)

    content_valid_mask = np.ones(total_rows, dtype=bool)
    for row_idx in reasons_by_row:
        content_valid_mask[row_idx] = False

    duplicate_indices = _find_duplicate_rows(df, contract, content_valid_mask)
    for row_idx in duplicate_indices:
        reasons_by_row.setdefault(row_idx, set()).add(REASON_DUPLICATE_COMPOSITE_KEY)

    valid_mask = np.ones(total_rows, dtype=bool)
    for row_idx in reasons_by_row:
        valid_mask[row_idx] = False

    valid_table = ordered_table.filter(pa.array(valid_mask, type=pa.bool_())).cast(contract.arrow_schema)
    rows = ordered_table.to_pylist()
    quarantine_table = _build_quarantine_table(
        rows,
        reasons_by_row,
        contract,
        run_id=run_id,
        default_year=default_year,
        quarantined_at=now,
    )

    reason_counter: Counter[str] = Counter()
    for codes in reasons_by_row.values():
        for code in codes:
            reason_counter[code] += 1

    quarantined_rows = quarantine_table.num_rows
    ratio = quarantined_rows / total_rows if total_rows else 0.0
    exceeded = ratio > max_quarantine_ratio
    if exceeded:
        status = "failed"
        error_message = (
            f"Quarantine ratio {ratio:.4f} exceeded max_quarantine_ratio {max_quarantine_ratio:.4f} "
            f"for {contract.name} ({quarantined_rows}/{total_rows} rows quarantined)"
        )
    elif quarantined_rows > 0:
        status = "quarantined"
        error_message = None
    else:
        status = "passed"
        error_message = None

    metrics = DQMetrics(
        run_id=run_id,
        dataset=contract.name,
        layer=contract.layer,
        table=contract.table,
        partition_key=resolved_partition,
        year=default_year,
        contract_name=contract.name,
        contract_version=contract.contract_version,
        total_rows=total_rows,
        valid_rows=valid_table.num_rows,
        quarantined_rows=quarantined_rows,
        duplicate_rows=len(duplicate_indices),
        quarantine_ratio=ratio,
        max_quarantine_ratio=max_quarantine_ratio,
        reason_counts=dict(sorted(reason_counter.items())),
        alert_count=alert_count,
        status=status,
        error_message=error_message,
    )
    return valid_table, quarantine_table, metrics


def quarantine_partition_dir(data_root: str | Path, layer: str, table: str, year: int, run_id: str) -> Path:
    """Return ``<data_root>/quarantine/<layer>/<table>/year=YYYY/run_id=<id>``."""
    return Path(data_root) / "quarantine" / layer / table / f"year={int(year)}" / f"run_id={run_id}"


def _atomic_write_parquet(target: Path, table: pa.Table) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".parquet.tmp")
    try:
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, target)
    finally:
        tmp.unlink(missing_ok=True)


def write_quarantine_parquet(
    data_root: str | Path,
    quarantine_table: pa.Table,
    *,
    layer: str,
    table: str,
    run_id: str,
    default_year: int | None = None,
    write_empty: bool = False,
) -> list[Path]:
    """Write quarantined rows atomically as partitioned Parquet under ``quarantine/<layer>/<table>/``."""
    if not isinstance(quarantine_table, pa.Table):
        raise TypeError(f"quarantine_table must be a pyarrow.Table, got {type(quarantine_table).__name__}")
    if quarantine_table.num_rows == 0:
        if not write_empty:
            return []
        yr = int(default_year if default_year is not None else datetime.now(timezone.utc).year)
        target = quarantine_partition_dir(data_root, layer, table, yr, run_id) / "part-00000.parquet"
        _atomic_write_parquet(target, empty_quarantine_table())
        return [target]

    years_col = quarantine_table["year"].to_pylist()
    unique_years = sorted({int(y) for y in years_col})
    written: list[Path] = []
    for yr in unique_years:
        mask = pa.array([int(y) == yr for y in years_col], type=pa.bool_())
        slice_table = quarantine_table.filter(mask).cast(QUARANTINE_SCHEMA)
        target = quarantine_partition_dir(data_root, layer, table, yr, run_id) / "part-00000.parquet"
        _atomic_write_parquet(target, slice_table)
        written.append(target)
    return written


def enforce_contract(
    table: pa.Table,
    contract: TableContract,
    *,
    data_root: str | Path,
    run_id: str,
    year: int | None = None,
    partition_key: str | None = None,
    max_quarantine_ratio: float = DEFAULT_MAX_QUARANTINE_RATIO,
    alert_count: int = 0,
    delta_version: int | None = None,
    write_empty_quarantine: bool = False,
) -> tuple[pa.Table, pa.Table, DQMetrics]:
    """Validate, persist quarantine + Delta audit log, and trip the circuit breaker when required.

    When ``max_quarantine_ratio`` is exceeded or a structural schema mismatch occurs,
    quarantine Parquet files and the ``audit/dq_audit_log`` row are always committed
    before raising :class:`delta_crops.errors.QualityFailure` (exit code ``10``).
    """
    valid_table, quarantine_table, metrics = validate_and_split(
        table,
        contract,
        run_id=run_id,
        year=year,
        partition_key=partition_key,
        max_quarantine_ratio=max_quarantine_ratio,
        alert_count=alert_count,
    )
    written_paths = write_quarantine_parquet(
        data_root,
        quarantine_table,
        layer=contract.layer,
        table=contract.table,
        run_id=run_id,
        default_year=metrics.year,
        write_empty=write_empty_quarantine,
    )
    quarantine_location = str(written_paths[0].parent) if written_paths else None
    final_metrics = DQMetrics(
        **{
            **metrics.to_dict(),
            "quarantine_path": quarantine_location,
            "delta_version": delta_version,
        }
    )
    write_dq_audit_log(data_root, final_metrics.to_audit_entry(), contract_version=contract.contract_version)

    if final_metrics.status == "failed":
        exc = QualityFailure(
            final_metrics.error_message
            or f"Data contract gate failed for {contract.name}. Audit log: {dq_audit_log_path(data_root)}"
        )
        exc.dq_metrics = final_metrics  # type: ignore[attr-defined]
        exc.quarantine_paths = written_paths  # type: ignore[attr-defined]
        raise exc

    return valid_table, quarantine_table, final_metrics
