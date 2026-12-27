"""Delta Lake maintenance flow: OPTIMIZE, Z-ORDER, VACUUM, and health summary.

Uses :mod:`delta_crops.engine.delta_io` across Bronze, Silver, Gold, and Audit
Delta tables, skips missing or empty tables gracefully, respects
``config.lakehouse.vacuum_retention_hours`` by default, and logs every run into
``audit/pipeline_runs``.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from prefect import task

from delta_crops.config import load_config
from delta_crops.contracts.audit import (
    dq_audit_log_path,
    pipeline_runs_path,
    read_dq_audit_log,
    read_pipeline_runs,
)
from delta_crops.contracts.schemas import CONTRACT_VERSION
from delta_crops.engine.delta_io import (
    is_delta_table,
    optimize_table,
    table_files,
    table_version,
    vacuum_table,
)
from delta_crops.gold.orbits import orbits_table_path
from delta_crops.gold.weekly import (
    anomaly_table_path,
    features_table_path,
    summary_table_path,
    weather_table_path_gold,
    weekly_table_path,
)
from delta_crops.ingestion.bronze import ingestion_log_path
from delta_crops.orchestration.flow import (
    ELT_FLOW_NAME,
    finish_run_record,
    new_run_record,
)
from delta_crops.orchestration.steps import record_pipeline_run
from delta_crops.transform.cells import cells_path
from delta_crops.transform.silver import ndvi_table_path
from delta_crops.transform.weather import weather_table_path

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ManagedTable:
    """One Delta Lake table managed by scheduled maintenance."""

    name: str
    rel_resolver: Any
    z_order_keys: tuple[str, ...] = ()


MANAGED_TABLES: tuple[ManagedTable, ...] = (
    ManagedTable("bronze/ingestion_log", ingestion_log_path),
    ManagedTable("silver/cells", cells_path, ("cell_id",)),
    ManagedTable("silver/ndvi", ndvi_table_path, ("cell_id", "date")),
    ManagedTable("silver/weather", weather_table_path),
    ManagedTable("silver/orbits", orbits_table_path),
    ManagedTable("gold/weekly_ndvi", weekly_table_path, ("cell_id", "week_start")),
    ManagedTable("gold/ndvi_anomaly", anomaly_table_path, ("cell_id", "week_start")),
    ManagedTable("gold/weekly_weather", weather_table_path_gold),
    ManagedTable("gold/crop_stress_features", features_table_path, ("cell_id", "week_start")),
    ManagedTable("gold/regional_seasonal_summary", summary_table_path),
    ManagedTable("audit/dq_audit_log", dq_audit_log_path),
    ManagedTable("audit/pipeline_runs", pipeline_runs_path),
)


def _table_count_metrics(metrics: dict[str, Any]) -> tuple[int, int]:
    """Extract added/removed file counts from delta-rs optimize metrics."""
    added = int(metrics.get("numFilesAdded", 0) or 0)
    removed = int(metrics.get("numFilesRemoved", 0) or 0)
    return added, removed


@task(name="optimize_tables", retries=0)
def optimize_tables_task(
    data_dir: str,
    *,
    run_id: str,
    target_file_size: int | None = None,
) -> dict[str, dict[str, Any]]:
    """Run ``OPTIMIZE`` compaction (and ``Z-ORDER`` where configured) across Delta tables."""
    root = Path(data_dir)
    results: dict[str, dict[str, Any]] = {}
    for spec in MANAGED_TABLES:
        path = spec.rel_resolver(root)
        if not is_delta_table(path):
            results[spec.name] = {"status": "skipped", "reason": "missing"}
            continue
        active_before = len(table_files(path))
        version_before = table_version(path)
        if active_before == 0:
            results[spec.name] = {
                "status": "skipped",
                "reason": "empty",
                "version_before": version_before,
                "version_after": version_before,
                "files_before": 0,
                "files_after": 0,
                "z_order_columns": list(spec.z_order_keys),
            }
            continue
        metrics = optimize_table(
            path,
            z_order_columns=spec.z_order_keys or None,
            target_size=target_file_size,
            run_id=run_id,
            contract_version=CONTRACT_VERSION,
            metadata={"table": spec.name, "maintenance_action": "optimize"},
        )
        added, removed = _table_count_metrics(metrics)
        results[spec.name] = {
            "status": "ok",
            "version_before": version_before,
            "version_after": table_version(path),
            "files_before": active_before,
            "files_after": len(table_files(path)),
            "num_files_added": added,
            "num_files_removed": removed,
            "z_order_columns": list(spec.z_order_keys),
        }
    return results


@task(name="vacuum_tables", retries=0)
def vacuum_tables_task(
    data_dir: str,
    *,
    run_id: str,
    retention_hours: int,
    dry_run: bool = False,
    enforce_retention_duration: bool = True,
) -> dict[str, dict[str, Any]]:
    """Run ``VACUUM`` across existing Delta tables using the configured retention window."""
    root = Path(data_dir)
    results: dict[str, dict[str, Any]] = {}
    for spec in MANAGED_TABLES:
        path = spec.rel_resolver(root)
        if not is_delta_table(path):
            results[spec.name] = {"status": "skipped", "reason": "missing"}
            continue
        removed = vacuum_table(
            path,
            retention_hours=retention_hours,
            dry_run=dry_run,
            enforce_retention_duration=enforce_retention_duration,
            run_id=run_id,
            contract_version=CONTRACT_VERSION,
            metadata={"table": spec.name, "maintenance_action": "vacuum"},
        )
        results[spec.name] = {
            "status": "ok",
            "retention_hours": retention_hours,
            "dry_run": dry_run,
            "deleted_files_count": len(removed),
        }
    return results


def _latest_audit_run(root: Path) -> dict[str, Any] | None:
    runs = read_pipeline_runs(root)
    if runs.num_rows == 0:
        return None
    rows = runs.to_pylist()
    latest = max(
        rows,
        key=lambda row: (
            row.get("finished_at_utc") or row.get("started_at_utc"),
            str(row.get("run_id", "")),
        ),
    )
    return {
        "run_id": latest.get("run_id"),
        "flow_name": latest.get("flow_name"),
        "mode": latest.get("mode"),
        "status": latest.get("status"),
        "started_at_utc": latest["started_at_utc"].isoformat() if latest.get("started_at_utc") else None,
        "finished_at_utc": latest["finished_at_utc"].isoformat() if latest.get("finished_at_utc") else None,
    }


@task(name="lakehouse_health_summary", retries=0)
def health_summary_task(data_dir: str) -> dict[str, Any]:
    """Collect table versions, active file counts, and latest audit status."""
    root = Path(data_dir)
    tables: dict[str, dict[str, Any]] = {}
    for spec in MANAGED_TABLES:
        path = spec.rel_resolver(root)
        if not is_delta_table(path):
            tables[spec.name] = {"exists": False, "version": None, "active_files": 0}
            continue
        tables[spec.name] = {
            "exists": True,
            "version": table_version(path),
            "active_files": len(table_files(path)),
        }
    dq_table = read_dq_audit_log(root)
    return {
        "tables": tables,
        "existing_table_count": sum(1 for info in tables.values() if info["exists"]),
        "total_active_files": sum(info["active_files"] for info in tables.values()),
        "dq_audit_rows": dq_table.num_rows,
        "latest_audit_run": _latest_audit_run(root),
    }


def run_maintenance(
    data_dir: str,
    config_path: str | None = None,
    retention_hours: int | None = None,
    dry_run_vacuum: bool = False,
    enforce_retention_duration: bool = True,
    target_file_size: int | None = None,
) -> dict[str, Any]:
    """Run compaction, Z-ORDER clustering, VACUUM, and health checks; log to ``audit/pipeline_runs``."""
    root = Path(data_dir)
    config = load_config(config_path)
    effective_retention = (
        int(config.lakehouse.vacuum_retention_hours) if retention_hours is None else int(retention_hours)
    )
    if effective_retention < 0:
        raise ValueError(f"retention_hours must be >= 0, got {effective_retention!r}")

    started = time.monotonic()
    record = new_run_record([], config, flow_name=ELT_FLOW_NAME, mode="maintenance")
    record["scheduled"] = True
    audit_path = str(pipeline_runs_path(root))

    current = "optimize"
    try:
        record["tasks"]["optimize"] = {"status": "running", "exit_code": None}
        optimize_results = optimize_tables_task(
            data_dir,
            run_id=record["run_id"],
            target_file_size=target_file_size,
        )
        record["tasks"]["optimize"] = {"status": "ok", "exit_code": 0}

        current = "vacuum"
        record["tasks"]["vacuum"] = {"status": "running", "exit_code": None}
        vacuum_results = vacuum_tables_task(
            data_dir,
            run_id=record["run_id"],
            retention_hours=effective_retention,
            dry_run=dry_run_vacuum,
            enforce_retention_duration=enforce_retention_duration,
        )
        record["tasks"]["vacuum"] = {"status": "ok", "exit_code": 0}

        current = "health"
        record["tasks"]["health"] = {"status": "running", "exit_code": None}
        health = health_summary_task(data_dir)
        record["tasks"]["health"] = {"status": "ok", "exit_code": 0}

        finish_run_record(record, "ok", started)
        return {
            "status": "ok",
            "mode": "maintenance",
            "run_id": record["run_id"],
            "retention_hours": effective_retention,
            "dry_run_vacuum": dry_run_vacuum,
            "optimize": optimize_results,
            "vacuum": vacuum_results,
            "health": health,
            "audit_table": audit_path,
            "record": record,
        }
    except Exception as error:  # noqa: BLE001 - record failed state, then re-raise
        record["tasks"][current] = {"status": "failed", "exit_code": 1}
        finish_run_record(record, "failed", started, error_message=f"{type(error).__name__}: {error}")
        logger.error("Maintenance failed in %s: %s: %s", current, type(error).__name__, error)
        raise
    finally:
        if record.get("finished_at_utc") is None:
            finish_run_record(record, record.get("status", "failed"), started)
        record_pipeline_run(root, record)
