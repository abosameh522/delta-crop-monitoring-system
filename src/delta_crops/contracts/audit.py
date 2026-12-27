"""ACID Delta Lake writers and readers for DQ audit logs and pipeline runs."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from delta_crops.contracts.schemas import CONTRACT_VERSION
from delta_crops.engine.delta_io import (
    is_delta_table,
    read_delta_version,
    write_delta_replace_where,
)

DQ_AUDIT_LOG_RELPATH = Path("audit") / "dq_audit_log"
PIPELINE_RUNS_RELPATH = Path("audit") / "pipeline_runs"

DQ_AUDIT_LOG_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("dataset", pa.string(), nullable=False),
        pa.field("partition_key", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("contract_name", pa.string(), nullable=False),
        pa.field("contract_version", pa.string(), nullable=False),
        pa.field("total_rows", pa.int64(), nullable=False),
        pa.field("passed_rows", pa.int64(), nullable=False),
        pa.field("quarantined_rows", pa.int64(), nullable=False),
        pa.field("duplicate_rows", pa.int64(), nullable=False),
        pa.field("alert_count", pa.int64(), nullable=False),
        pa.field("quarantine_ratio", pa.float64(), nullable=False),
        pa.field("max_quarantine_ratio", pa.float64(), nullable=False),
        pa.field("reason_counts_json", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("quarantine_path", pa.string(), nullable=True),
        pa.field("delta_version", pa.int64(), nullable=True),
        pa.field("error_message", pa.string(), nullable=True),
        pa.field("recorded_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

PIPELINE_RUNS_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("flow_name", pa.string(), nullable=False),
        pa.field("mode", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("started_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("finished_at_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("duration_s", pa.float64(), nullable=True),
        pa.field("years_json", pa.string(), nullable=False),
        pa.field("as_of_json", pa.string(), nullable=False),
        pa.field("tasks_json", pa.string(), nullable=False),
        pa.field("config_name", pa.string(), nullable=False),
        pa.field("contract_version", pa.string(), nullable=False),
        pa.field("error_message", pa.string(), nullable=True),
    ]
)


def dq_audit_log_path(data_root: str | Path) -> Path:
    """Return the Delta table path for ``audit/dq_audit_log``."""
    return Path(data_root) / DQ_AUDIT_LOG_RELPATH


def pipeline_runs_path(data_root: str | Path) -> Path:
    """Return the Delta table path for ``audit/pipeline_runs``."""
    return Path(data_root) / PIPELINE_RUNS_RELPATH


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _json_safe(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def _to_json(value: Any) -> str:
    if isinstance(value, str):
        return value
    return json.dumps(_json_safe(value), sort_keys=True, allow_nan=False, default=str)


def _ensure_utc(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        parsed = value
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _normalize_dq_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    reason_counts = entry.get("reason_counts_json")
    if reason_counts is None:
        reason_counts = entry.get("reason_counts", {})
    delta_ver = entry.get("delta_version")
    quarantine_path = entry.get("quarantine_path")
    error_message = entry.get("error_message")
    return {
        "run_id": str(entry["run_id"]),
        "dataset": str(entry["dataset"]),
        "partition_key": str(entry["partition_key"]),
        "year": int(entry["year"]),
        "contract_name": str(entry.get("contract_name", entry["dataset"])),
        "contract_version": str(entry.get("contract_version", CONTRACT_VERSION)),
        "total_rows": int(entry.get("total_rows", 0)),
        "passed_rows": int(entry.get("passed_rows", entry.get("valid_rows", 0))),
        "quarantined_rows": int(entry.get("quarantined_rows", 0)),
        "duplicate_rows": int(entry.get("duplicate_rows", 0)),
        "alert_count": int(entry.get("alert_count", 0)),
        "quarantine_ratio": float(entry.get("quarantine_ratio", 0.0)),
        "max_quarantine_ratio": float(entry.get("max_quarantine_ratio", 0.25)),
        "reason_counts_json": _to_json(reason_counts),
        "status": str(entry.get("status", "passed")),
        "quarantine_path": str(quarantine_path) if quarantine_path is not None else None,
        "delta_version": int(delta_ver) if delta_ver is not None else None,
        "error_message": str(error_message) if error_message is not None else None,
        "recorded_at_utc": _ensure_utc(entry.get("recorded_at_utc")) or now,
    }


def _normalize_run_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    started = _ensure_utc(entry.get("started_at_utc") or entry.get("start_utc")) or datetime.now(timezone.utc)
    finished = _ensure_utc(entry.get("finished_at_utc") or entry.get("end_utc"))
    raw_years = entry.get("years_json")
    if raw_years is None:
        raw_years = entry.get("years", [])
    raw_as_of = entry.get("as_of_json")
    if raw_as_of is None:
        raw_as_of = entry.get("as_of", {})
    raw_tasks = entry.get("tasks_json")
    if raw_tasks is None:
        raw_tasks = entry.get("tasks", {})
    duration = entry.get("duration_s")
    year_val = entry.get("year")
    if year_val is None:
        years_list = raw_years if isinstance(raw_years, (list, tuple)) else []
        year_val = int(years_list[0]) if years_list else started.year
    error_message = entry.get("error_message")
    return {
        "run_id": str(entry["run_id"]),
        "year": int(year_val),
        "flow_name": str(entry.get("flow_name", "delta-crop-lakehouse")),
        "mode": str(entry.get("mode", "incremental")),
        "status": str(entry.get("status", "running")),
        "started_at_utc": started,
        "finished_at_utc": finished,
        "duration_s": float(duration) if duration is not None else None,
        "years_json": _to_json(raw_years),
        "as_of_json": _to_json(raw_as_of),
        "tasks_json": _to_json(raw_tasks),
        "config_name": str(entry.get("config_name", entry.get("config", "default"))),
        "contract_version": str(entry.get("contract_version", CONTRACT_VERSION)),
        "error_message": str(error_message) if error_message is not None else None,
    }


def write_dq_audit_log(
    data_root: str | Path,
    entries: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    contract_version: str = CONTRACT_VERSION,
) -> int:
    """Idempotently upsert one or more records into ``audit/dq_audit_log``.

    Uses Delta ``replaceWhere`` keyed on ``(year, run_id, dataset, partition_key)``
    so replaying a slice replaces its previous audit record without creating duplicates.
    """
    raw_list = [entries] if isinstance(entries, Mapping) else list(entries)
    if not raw_list:
        raise ValueError("entries must contain at least one DQ audit record")

    path = dq_audit_log_path(data_root)
    grouped: dict[tuple[int, str, str, str], list[dict[str, Any]]] = {}
    for raw in raw_list:
        row = _normalize_dq_entry(raw)
        key = (row["year"], row["run_id"], row["dataset"], row["partition_key"])
        # Last entry wins within a single batch for the same composite key.
        grouped[key] = [row]

    version = -1
    for (year, run_id, dataset, partition_key), rows in grouped.items():
        table = pa.Table.from_pylist(rows, schema=DQ_AUDIT_LOG_SCHEMA)
        predicate = (
            f"year = {year} AND run_id = {_sql_quote(run_id)} "
            f"AND dataset = {_sql_quote(dataset)} AND partition_key = {_sql_quote(partition_key)}"
        )
        version = write_delta_replace_where(
            path,
            table,
            predicate=predicate,
            partition_by=["year"],
            schema=DQ_AUDIT_LOG_SCHEMA,
            run_id=run_id,
            contract_version=contract_version,
            metadata={"dataset": dataset, "partition_key": partition_key},
        )
    return version


def read_dq_audit_log(
    data_root: str | Path,
    *,
    year: int | None = None,
    run_id: str | None = None,
    dataset: str | None = None,
    version: int | None = None,
) -> pa.Table:
    """Read ``audit/dq_audit_log`` as PyArrow with optional slice filters."""
    path = dq_audit_log_path(data_root)
    if not is_delta_table(path):
        return pa.Table.from_pylist([], schema=DQ_AUDIT_LOG_SCHEMA)
    # DataFusion returns string_view columns; cast back to canonical schema before PyArrow filtering.
    table = read_delta_version(path, version=version).cast(DQ_AUDIT_LOG_SCHEMA)
    mask: pa.Array | None = None
    for col, value in (("year", year), ("run_id", run_id), ("dataset", dataset)):
        if value is not None:
            cond = pc.equal(table[col], value)
            mask = cond if mask is None else pc.and_(mask, cond)
    return table.filter(mask) if mask is not None else table


def write_pipeline_run(
    data_root: str | Path,
    entry: Mapping[str, Any],
    *,
    contract_version: str = CONTRACT_VERSION,
) -> int:
    """Idempotently upsert one run record into ``audit/pipeline_runs``."""
    row = _normalize_run_entry(entry)
    path = pipeline_runs_path(data_root)
    table = pa.Table.from_pylist([row], schema=PIPELINE_RUNS_SCHEMA)
    predicate = f"year = {row['year']} AND run_id = {_sql_quote(row['run_id'])}"
    return write_delta_replace_where(
        path,
        table,
        predicate=predicate,
        partition_by=["year"],
        schema=PIPELINE_RUNS_SCHEMA,
        run_id=row["run_id"],
        contract_version=contract_version,
        metadata={"flow_name": row["flow_name"], "status": row["status"]},
    )


def read_pipeline_runs(
    data_root: str | Path,
    *,
    year: int | None = None,
    run_id: str | None = None,
    version: int | None = None,
) -> pa.Table:
    """Read ``audit/pipeline_runs`` as PyArrow with optional slice filters."""
    path = pipeline_runs_path(data_root)
    if not is_delta_table(path):
        return pa.Table.from_pylist([], schema=PIPELINE_RUNS_SCHEMA)
    table = read_delta_version(path, version=version).cast(PIPELINE_RUNS_SCHEMA)
    mask: pa.Array | None = None
    for col, value in (("year", year), ("run_id", run_id)):
        if value is not None:
            cond = pc.equal(table[col], value)
            mask = cond if mask is None else pc.and_(mask, cond)
    return table.filter(mask) if mask is not None else table
