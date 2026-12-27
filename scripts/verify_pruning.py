#!/usr/bin/env python3
"""Verify Delta Lake partition pruning and Z-ORDER file-level data skipping.

Builds a multi-year, multi-zone ``silver/ndvi`` Delta table partitioned by
``["year", "zone"]``, compacts and Z-orders it on the configured Silver Z-ORDER
columns ``("cell_id", "date")``, compares three real DuckDB ``delta_scan``
queries (full scan, partition-filtered scan, and partition + Z-ORDER selective
scan) plus an unpartitioned Parquet baseline via ``EXPLAIN (ANALYZE, FORMAT
JSON)`` and Delta log add-action statistics, and asserts strict pruning and
file-skipping reductions.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from contextlib import nullcontext
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable

from delta_crops.contracts.schemas import (
    CONTRACT_VERSION,
    SILVER_NDVI_ARROW,
    SILVER_NDVI_CONTRACT,
    VALID_ZONES,
)
from delta_crops.engine.delta_io import (
    delta_scan_sql,
    make_run_id,
    optimize_table,
    table_files,
    table_version,
    write_delta,
)
from delta_crops.engine.duckdb_engine import open_duckdb

DEFAULT_YEARS = 3
DEFAULT_ZONES = 4
DEFAULT_ROWS_PER_PARTITION = 60_000
DEFAULT_BATCHES_PER_PARTITION = 12
DEFAULT_TARGET_FILE_SIZE_KB = 48
DEFAULT_DATES_PER_YEAR = 60
START_YEAR = 2021
Z_ORDER_COLUMNS: tuple[str, ...] = SILVER_NDVI_CONTRACT.z_order_keys  # ("cell_id", "date")

_SCANNING_FILES_RE = re.compile(r"(\d+)\s*/\s*(\d+)")


def _parse_date_stat(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, date):
        return value
    if isinstance(value, int):
        return date(1970, 1, 1) + timedelta(days=value)
    text = str(value).strip()
    if len(text) >= 10:
        return date.fromisoformat(text[:10])
    return None


def _add_actions_rows(table_path: Path) -> list[dict[str, Any]]:
    """Extract active Delta log add-actions with flattened min/max and partition stats."""
    dt = DeltaTable(str(table_path.resolve()))
    raw = dt.get_add_actions(flatten=True)
    if isinstance(raw, (pa.Table, pa.RecordBatch)):
        return raw.to_pylist()
    if hasattr(raw, "__arrow_c_stream__"):
        return pa.RecordBatchReader.from_stream(raw).read_all().to_pylist()
    if hasattr(raw, "__arrow_c_array__"):
        return pa.record_batch(raw).to_pylist()
    return list(raw.to_pylist())


def _extract_stat(row: dict[str, Any], prefix: str, col: str) -> Any:
    """Read either flattened (``min.cell_id``) or nested (``min['cell_id']``) stats."""
    dotted = f"{prefix}.{col}"
    if dotted in row:
        return row[dotted]
    nested = row.get(prefix)
    if isinstance(nested, dict):
        return nested.get(col)
    if prefix == "partition":
        pv = row.get("partition_values")
        if isinstance(pv, dict):
            return pv.get(col)
    return None


def _parquet_fallback_stats(table_path: Path, rel_path: str) -> dict[str, Any]:
    """Read min/max bounds for ``cell_id`` and ``date`` from Parquet footers if absent in Delta stats."""
    file_path = table_path / rel_path
    if not file_path.is_file():
        return {}
    pf = pq.ParquetFile(file_path)
    meta = pf.metadata
    schema = pf.schema_arrow
    col_indices = {name: schema.get_field_index(name) for name in ("cell_id", "date") if name in schema.names}
    mins: dict[str, Any] = {}
    maxs: dict[str, Any] = {}
    for rg_idx in range(meta.num_row_groups):
        rg = meta.row_group(rg_idx)
        for name, col_idx in col_indices.items():
            stats = rg.column(col_idx).statistics
            if stats is None or not stats.has_min_max:
                continue
            lo, hi = stats.min, stats.max
            if name not in mins or lo < mins[name]:
                mins[name] = lo
            if name not in maxs or hi > maxs[name]:
                maxs[name] = hi
    return {
        "min_cell_id": mins.get("cell_id"),
        "max_cell_id": maxs.get("cell_id"),
        "min_date": _parse_date_stat(mins.get("date")),
        "max_date": _parse_date_stat(maxs.get("date")),
        "num_records": meta.num_rows,
    }


def evaluate_delta_metadata_pruning(
    table_path: Path,
    *,
    target_year: int,
    target_zone: str,
    lo_cell: int,
    hi_cell: int,
    lo_date: date,
    hi_date: date,
) -> dict[str, Any]:
    """Count total, partition-surviving, and Z-ORDER min/max-surviving files from the Delta log."""
    actions = _add_actions_rows(table_path)
    total_files = len(actions)
    partitions_seen: set[tuple[int, str]] = set()
    partition_files: list[dict[str, Any]] = []
    zorder_surviving = 0

    for row in actions:
        part_year_raw = _extract_stat(row, "partition", "year")
        part_zone_raw = _extract_stat(row, "partition", "zone")
        rel_path = str(row.get("path", ""))
        if part_year_raw is None:
            match_y = re.search(r"year=(\d+)", rel_path)
            part_year = int(match_y.group(1)) if match_y else -1
        else:
            part_year = int(part_year_raw)
        if part_zone_raw is None:
            match_z = re.search(r"zone=([^/]+)", rel_path)
            part_zone = match_z.group(1) if match_z else ""
        else:
            part_zone = str(part_zone_raw)

        partitions_seen.add((part_year, part_zone))
        if part_year != target_year or part_zone != target_zone:
            continue

        min_cell = _extract_stat(row, "min", "cell_id")
        max_cell = _extract_stat(row, "max", "cell_id")
        min_dt = _parse_date_stat(_extract_stat(row, "min", "date"))
        max_dt = _parse_date_stat(_extract_stat(row, "max", "date"))

        if min_cell is None or max_cell is None or min_dt is None or max_dt is None:
            fb = _parquet_fallback_stats(table_path, rel_path)
            min_cell = fb.get("min_cell_id", min_cell)
            max_cell = fb.get("max_cell_id", max_cell)
            min_dt = fb.get("min_date", min_dt)
            max_dt = fb.get("max_date", max_dt)

        cell_overlaps = (
            True if (min_cell is None or max_cell is None) else (int(min_cell) <= hi_cell and int(max_cell) >= lo_cell)
        )
        date_overlaps = True if (min_dt is None or max_dt is None) else (min_dt <= hi_date and max_dt >= lo_date)
        overlaps = cell_overlaps and date_overlaps
        if overlaps:
            zorder_surviving += 1

        partition_files.append(
            {
                "path": rel_path,
                "num_records": int(row.get("num_records") or 0),
                "min_cell_id": int(min_cell) if min_cell is not None else None,
                "max_cell_id": int(max_cell) if max_cell is not None else None,
                "min_date": min_dt.isoformat() if min_dt is not None else None,
                "max_date": max_dt.isoformat() if max_dt is not None else None,
                "overlaps_selective_predicate": overlaps,
            }
        )

    partition_surviving_files = len(partition_files)
    partition_pruned_files = total_files - partition_surviving_files
    stats_skipped_files = partition_surviving_files - zorder_surviving
    total_partitions = len(partitions_seen)
    partition_surviving_rows = sum(f["num_records"] for f in partition_files)
    zorder_surviving_rows = sum(f["num_records"] for f in partition_files if f["overlaps_selective_predicate"])
    return {
        "total_files": total_files,
        "total_partitions": total_partitions,
        "partition_surviving_partitions": 1 if partition_surviving_files > 0 else 0,
        "partition_surviving_files": partition_surviving_files,
        "partition_pruned_files": partition_pruned_files,
        "zorder_surviving_files": zorder_surviving,
        "stats_skipped_files": stats_skipped_files,
        "total_skipped_files": total_files - zorder_surviving,
        "partition_surviving_rows": partition_surviving_rows,
        "zorder_surviving_rows": zorder_surviving_rows,
        "target_partition_files": partition_files,
    }


def _walk_plan_nodes(node: Any, collector: list[dict[str, Any]]) -> None:
    if isinstance(node, dict):
        collector.append(node)
        for key in ("operator", "children"):
            children = node.get(key)
            if children:
                _walk_plan_nodes(children, collector)
    elif isinstance(node, list):
        for item in node:
            _walk_plan_nodes(item, collector)


def _safe_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        match = re.search(r"\d+", str(value))
        return int(match.group(0)) if match else None


def _extract_file_metrics_from_extra(extra_info: Any) -> tuple[int | None, tuple[int, int] | None, str | None]:
    """Extract ``(files_read, (scanned, total), file_filters)`` from DuckDB scan ``extra_info``."""
    files_read: int | None = None
    scanning_files: tuple[int, int] | None = None
    file_filters: str | None = None

    if isinstance(extra_info, dict):
        for key, value in extra_info.items():
            key_lower = str(key).lower()
            if key_lower == "total files read":
                files_read = _safe_int(value)
            elif key_lower == "scanning files":
                match = _SCANNING_FILES_RE.search(str(value))
                if match:
                    scanning_files = (int(match.group(1)), int(match.group(2)))
            elif key_lower == "file filters":
                file_filters = str(value)
            elif isinstance(value, (dict, list)):
                sub_read, sub_scan, sub_filter = _extract_file_metrics_from_extra(value)
                if files_read is None:
                    files_read = sub_read
                if scanning_files is None:
                    scanning_files = sub_scan
                if file_filters is None:
                    file_filters = sub_filter
    elif isinstance(extra_info, str):
        match = _SCANNING_FILES_RE.search(extra_info)
        if match:
            scanning_files = (int(match.group(1)), int(match.group(2)))

    if files_read is None and scanning_files is not None:
        files_read = scanning_files[0]
    return files_read, scanning_files, file_filters


def analyze_query(con, sql: str) -> dict[str, Any]:
    """Execute a query under ``EXPLAIN (ANALYZE, FORMAT JSON)`` and extract real scan metrics."""
    started = time.perf_counter()
    explain_rows = con.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}").fetchall()
    explain_wall_s = time.perf_counter() - started

    plan_json_str: str | None = None
    for row in explain_rows:
        for cell in row:
            if isinstance(cell, str) and cell.lstrip().startswith("{"):
                plan_json_str = cell
                break
        if plan_json_str is not None:
            break
    if plan_json_str is None:
        raise RuntimeError(f"DuckDB EXPLAIN (ANALYZE, FORMAT JSON) did not return a JSON plan: {explain_rows!r}")

    plan = json.loads(plan_json_str)
    root_operators = plan.get("operator")
    if isinstance(root_operators, list):
        search_root: Any = root_operators
    elif isinstance(plan.get("children"), list):
        search_root = plan["children"]
    else:
        search_root = plan

    all_nodes: list[dict[str, Any]] = []
    _walk_plan_nodes(search_root, all_nodes)

    scan_nodes: list[dict[str, Any]] = []
    for node in all_nodes:
        op_type = str(node.get("type", node.get("operator_type", ""))).upper()
        op_name = str(node.get("name", node.get("operator_name", ""))).upper()
        if op_type == "TABLE_SCAN" or any(
            tok in op_name for tok in ("DELTA_SCAN", "PARQUET_SCAN", "READ_PARQUET", "SCAN")
        ):
            scan_nodes.append(node)

    query_meta = plan.get("query") if isinstance(plan.get("query"), dict) else {}
    io_meta = plan.get("io") if isinstance(plan.get("io"), dict) else {}

    node_rows_scanned = 0
    node_row_groups_scanned = 0
    node_total_row_groups_to_scan = 0
    total_scan_cardinality = 0
    files_read_total = 0
    saw_files_read = False
    scanning_files_reported: tuple[int, int] | None = None
    file_filters: str | None = None
    scan_operator_names: list[str] = []

    for node in scan_nodes:
        scan_operator_names.append(str(node.get("name", node.get("operator_name", node.get("type", "")))))
        rows_scanned = _safe_int(node.get("rows_scanned", node.get("operator_rows_scanned")))
        if rows_scanned is not None:
            node_rows_scanned += rows_scanned
        rg_scanned = _safe_int(node.get("row_groups_scanned"))
        if rg_scanned is not None:
            node_row_groups_scanned += rg_scanned
        rg_total = _safe_int(node.get("total_row_groups_to_scan"))
        if rg_total is not None:
            node_total_row_groups_to_scan += rg_total
        cardinality = _safe_int(node.get("operator_cardinality", node.get("cardinality")))
        if cardinality is not None:
            total_scan_cardinality += cardinality

        node_files_read, node_scanning_files, node_file_filters = _extract_file_metrics_from_extra(
            node.get("extra_info")
        )
        if node_files_read is not None:
            files_read_total += node_files_read
            saw_files_read = True
        if scanning_files_reported is None and node_scanning_files is not None:
            scanning_files_reported = node_scanning_files
        if file_filters is None and node_file_filters is not None:
            file_filters = node_file_filters

    query_rows_scanned = _safe_int(query_meta.get("total_rows_scanned"))
    effective_scanned_rows = (
        query_rows_scanned
        if query_rows_scanned is not None
        else (node_rows_scanned if node_rows_scanned > 0 else total_scan_cardinality)
    )
    row_groups_scanned = _safe_int(query_meta.get("total_row_groups_scanned"))
    if row_groups_scanned is None:
        row_groups_scanned = node_row_groups_scanned
    total_row_groups_to_scan = _safe_int(query_meta.get("total_row_groups_to_scan"))
    if total_row_groups_to_scan is None:
        total_row_groups_to_scan = node_total_row_groups_to_scan
    bytes_read = _safe_int(io_meta.get("total_bytes_read"))
    if bytes_read is None:
        bytes_read = 0
    plan_latency = query_meta.get("total_time", plan.get("latency", explain_wall_s))

    # Run the aggregate query once to capture exact matched row count and average NDVI.
    run_started = time.perf_counter()
    agg_row = con.execute(sql).fetchall()[0]
    exec_wall_s = time.perf_counter() - run_started

    return {
        "matched_rows": int(agg_row[0]),
        "mean_ndvi": float(agg_row[1]) if agg_row[1] is not None else None,
        "plan_latency_s": round(float(plan_latency), 4),
        "wall_time_s": round(exec_wall_s, 4),
        "explain_wall_time_s": round(explain_wall_s, 4),
        "scan_operators": scan_operator_names,
        "operator_rows_scanned": node_rows_scanned,
        "operator_cardinality": total_scan_cardinality,
        "effective_scanned_rows": effective_scanned_rows,
        "files_read": files_read_total if saw_files_read else None,
        "row_groups_scanned": row_groups_scanned,
        "total_row_groups_to_scan": total_row_groups_to_scan,
        "bytes_read": bytes_read,
        "file_filters": file_filters,
        "scanning_files_reported": (
            {"scanned": scanning_files_reported[0], "total": scanning_files_reported[1]}
            if scanning_files_reported is not None
            else None
        ),
    }


def _build_pruning_dataset(
    table_path: Path,
    baseline_parquet_path: Path,
    *,
    years: list[int],
    zones: list[str],
    rows_per_partition: int,
    batches_per_partition: int,
    run_id: str,
) -> dict[str, Any]:
    """Write an unclustered multi-batch Delta ``silver/ndvi`` table and an unpartitioned Parquet baseline."""
    n_dates = min(DEFAULT_DATES_PER_YEAR, max(10, rows_per_partition // 100))
    n_cells = max(1, rows_per_partition // n_dates)
    actual_rows_per_partition = n_cells * n_dates
    epoch_ordinal = date(1970, 1, 1).toordinal()

    rng = np.random.default_rng(42)
    baseline_writer: pq.ParquetWriter | None = None
    first_write = True
    started = time.perf_counter()

    try:
        baseline_parquet_path.parent.mkdir(parents=True, exist_ok=True)
        baseline_writer = pq.ParquetWriter(
            baseline_parquet_path,
            SILVER_NDVI_ARROW,
            compression="zstd",
        )
        for year_idx, year in enumerate(years):
            start_day = date(year, 5, 1)
            day_ordinals = np.array(
                [(start_day + timedelta(days=offset)).toordinal() - epoch_ordinal for offset in range(n_dates)],
                dtype=np.int32,
            )
            for zone_idx, zone in enumerate(zones):
                cell_grid = np.repeat(np.arange(n_cells, dtype=np.int32), n_dates)
                date_grid = np.tile(day_ordinals, n_cells)
                # Shuffle rows across small batches so pre-Z-ORDER files span the full (cell_id, date) range.
                perm = rng.permutation(actual_rows_per_partition)
                cell_shuffled = cell_grid[perm]
                date_shuffled = date_grid[perm]
                ndvi_shuffled = (0.20 + 0.55 * rng.random(actual_rows_per_partition, dtype=np.float64)).astype(
                    np.float32
                )
                valid_px = rng.integers(55, 101, size=actual_rows_per_partition, dtype=np.int16)
                masked_px = (100 - valid_px).astype(np.int16)
                valid_frac = (valid_px.astype(np.float32) / 100.0).astype(np.float32)
                masked_pct = (masked_px.astype(np.float32) + rng.random(actual_rows_per_partition) * 0.5).astype(
                    np.float32
                )
                masked_pct = np.clip(masked_pct, 0.0, 100.0).astype(np.float32)

                split_indices = np.array_split(np.arange(actual_rows_per_partition), batches_per_partition)
                for batch_idx, indices in enumerate(split_indices):
                    n = len(indices)
                    if n == 0:
                        continue
                    batch_table = pa.Table.from_arrays(
                        [
                            pa.array(cell_shuffled[indices], type=pa.int32()),
                            pa.array(date_shuffled[indices], type=pa.date32()),
                            pa.array(np.full(n, year, dtype=np.int32()), type=pa.int32()),
                            pa.array([zone] * n, type=pa.string()),
                            pa.array(ndvi_shuffled[indices], type=pa.float32()),
                            pa.array(valid_px[indices], type=pa.int16()),
                            pa.array(np.full(n, 100, dtype=np.int16()), type=pa.int16()),
                            pa.array(masked_px[indices], type=pa.int16()),
                            pa.array(valid_frac[indices], type=pa.float32()),
                            pa.array(masked_pct[indices], type=pa.float32()),
                            pa.array(["ok"] * n, type=pa.string()),
                            pa.array(["36RTV"] * n, type=pa.string()),
                        ],
                        schema=SILVER_NDVI_ARROW,
                    )
                    write_delta(
                        table_path,
                        batch_table,
                        mode="overwrite" if first_write else "append",
                        partition_by=["year", "zone"],
                        schema=SILVER_NDVI_ARROW,
                        run_id=run_id,
                        contract_version=CONTRACT_VERSION,
                        metadata={
                            "year": str(year),
                            "zone": zone,
                            "batch_index": str(batch_idx),
                            "seed_partition": f"{year_idx}_{zone_idx}",
                        },
                    )
                    first_write = False
                    baseline_writer.write_table(batch_table)
    finally:
        if baseline_writer is not None:
            baseline_writer.close()

    return {
        "years": years,
        "zones": zones,
        "n_partitions": len(years) * len(zones),
        "n_cells_per_partition": n_cells,
        "n_dates_per_year": n_dates,
        "rows_per_partition": actual_rows_per_partition,
        "total_rows": actual_rows_per_partition * len(years) * len(zones),
        "files_before_optimize": len(table_files(table_path)),
        "generation_seconds": round(time.perf_counter() - started, 3),
    }


def run_verification(
    *,
    years: int = DEFAULT_YEARS,
    zones: int = DEFAULT_ZONES,
    rows_per_partition: int = DEFAULT_ROWS_PER_PARTITION,
    batches_per_partition: int = DEFAULT_BATCHES_PER_PARTITION,
    target_file_size_kb: int = DEFAULT_TARGET_FILE_SIZE_KB,
    work_dir: Path | None = None,
) -> dict[str, Any]:
    """Run partition pruning and Z-ORDER file-skipping verification end to end."""
    if years < 2:
        raise ValueError(f"years must be >= 2 to verify partition pruning, got {years}")
    if not (1 <= zones <= len(VALID_ZONES)):
        raise ValueError(f"zones must be between 1 and {len(VALID_ZONES)}, got {zones}")
    if rows_per_partition < 10_000:
        raise ValueError(
            f"rows_per_partition must be >= 10000 for multi-file Z-ORDER skipping, got {rows_per_partition}"
        )

    year_list = [START_YEAR + idx for idx in range(years)]
    zone_list = list(VALID_ZONES[:zones])
    target_year = year_list[len(year_list) // 2]
    target_zone = zone_list[0]

    ctx = TemporaryDirectory(prefix="verify_pruning_") if work_dir is None else nullcontext(str(work_dir.resolve()))
    with ctx as root_str:
        root = Path(root_str)
        root.mkdir(parents=True, exist_ok=True)
        table_path = root / "silver" / "ndvi"
        baseline_path = root / "baseline" / "unpartitioned_ndvi.parquet"
        spill_dir = root / "_tmp" / "duckdb"

        run_id = make_run_id()
        ds = _build_pruning_dataset(
            table_path,
            baseline_path,
            years=year_list,
            zones=zone_list,
            rows_per_partition=rows_per_partition,
            batches_per_partition=batches_per_partition,
            run_id=run_id,
        )

        # Narrow lower-corner Z-curve window inside the target partition.
        lo_cell = 0
        hi_cell = max(4, ds["n_cells_per_partition"] // 10 - 1)
        lo_date = date(target_year, 5, 1)
        hi_date = lo_date + timedelta(days=max(2, ds["n_dates_per_year"] // 10 - 1))

        pre_optimize_meta = evaluate_delta_metadata_pruning(
            table_path,
            target_year=target_year,
            target_zone=target_zone,
            lo_cell=lo_cell,
            hi_cell=hi_cell,
            lo_date=lo_date,
            hi_date=hi_date,
        )

        opt_started = time.perf_counter()
        optimize_metrics = optimize_table(
            table_path,
            z_order_columns=list(Z_ORDER_COLUMNS),
            target_size=int(target_file_size_kb) * 1024,
            run_id=run_id,
            contract_version=CONTRACT_VERSION,
            metadata={"maintenance_action": "verify_pruning_zorder"},
        )
        opt_seconds = round(time.perf_counter() - opt_started, 3)

        post_optimize_meta = evaluate_delta_metadata_pruning(
            table_path,
            target_year=target_year,
            target_zone=target_zone,
            lo_cell=lo_cell,
            hi_cell=hi_cell,
            lo_date=lo_date,
            hi_date=hi_date,
        )

        scan_expr = delta_scan_sql(table_path)
        escaped_baseline = str(baseline_path.resolve()).replace("'", "''")
        q1_full_sql = f"SELECT count(*) AS n_rows, avg(ndvi) AS mean_ndvi FROM {scan_expr}"
        q2_partition_sql = (
            f"SELECT count(*) AS n_rows, avg(ndvi) AS mean_ndvi FROM {scan_expr} "
            f"WHERE year = {target_year} AND zone = '{target_zone}'"
        )
        q3_zorder_sql = (
            f"SELECT count(*) AS n_rows, avg(ndvi) AS mean_ndvi FROM {scan_expr} "
            f"WHERE year = {target_year} AND zone = '{target_zone}' "
            f"AND cell_id BETWEEN {lo_cell} AND {hi_cell} "
            f"AND date BETWEEN DATE '{lo_date.isoformat()}' AND DATE '{hi_date.isoformat()}'"
        )
        q4_baseline_sql = (
            f"SELECT count(*) AS n_rows, avg(ndvi) AS mean_ndvi FROM read_parquet('{escaped_baseline}') "
            f"WHERE year = {target_year} AND zone = '{target_zone}' "
            f"AND cell_id BETWEEN {lo_cell} AND {hi_cell} "
            f"AND date BETWEEN DATE '{lo_date.isoformat()}' AND DATE '{hi_date.isoformat()}'"
        )

        con = open_duckdb(
            memory_limit="512MB",
            threads=2,
            temp_directory=spill_dir,
            preserve_insertion_order=False,
            load_delta=True,
        )
        try:
            q1 = analyze_query(con, q1_full_sql)
            q2 = analyze_query(con, q2_partition_sql)
            q3 = analyze_query(con, q3_zorder_sql)
            q4 = analyze_query(con, q4_baseline_sql)
        finally:
            con.close()

        expected_partition_ratio = 1.0 / (years * zones)
        actual_partition_ratio = (
            post_optimize_meta["partition_surviving_partitions"] / post_optimize_meta["total_partitions"]
            if post_optimize_meta["total_partitions"]
            else 1.0
        )

        checks = {
            "exact_partition_ratio": abs(actual_partition_ratio - expected_partition_ratio) < 1e-9,
            "partition_pruned_files_positive": post_optimize_meta["partition_pruned_files"] > 0,
            "partition_fewer_files_than_total": (
                post_optimize_meta["partition_surviving_files"] < post_optimize_meta["total_files"]
            ),
            "partition_scan_fewer_rows_than_full": q2["effective_scanned_rows"] < q1["effective_scanned_rows"],
            "partition_scan_fewer_row_groups_than_full": q2["row_groups_scanned"] < q1["row_groups_scanned"],
            "partition_scan_fewer_bytes_than_full": q2["bytes_read"] < q1["bytes_read"],
            "partition_exact_row_match": q2["matched_rows"] == ds["rows_per_partition"],
            "multiple_zorder_files_in_partition": post_optimize_meta["partition_surviving_files"] >= 2,
            "zorder_stats_skipped_files_positive": post_optimize_meta["stats_skipped_files"] > 0,
            "zorder_surviving_rows_below_partition": (
                post_optimize_meta["zorder_surviving_rows"] < post_optimize_meta["partition_surviving_rows"]
            ),
            "zorder_improved_over_unclustered": (
                post_optimize_meta["stats_skipped_files"] > pre_optimize_meta["stats_skipped_files"]
            ),
            "zorder_scan_fewer_rows_than_partition": q3["effective_scanned_rows"] < q2["effective_scanned_rows"],
            "zorder_scan_fewer_row_groups_than_partition": q3["row_groups_scanned"] < q2["row_groups_scanned"],
            "zorder_scan_fewer_bytes_than_partition": q3["bytes_read"] < q2["bytes_read"],
            "zorder_matched_rows_positive": q3["matched_rows"] > 0,
            "zorder_matches_unpartitioned_baseline": q3["matched_rows"] == q4["matched_rows"],
            "delta_zorder_fewer_row_groups_than_parquet_baseline": (
                q3["row_groups_scanned"] < q4["row_groups_scanned"]
            ),
            "delta_zorder_fewer_bytes_than_parquet_baseline": q3["bytes_read"] < q4["bytes_read"],
        }
        failures = [name for name, passed in checks.items() if not passed]

        return {
            "status": "passed" if not failures else "failed",
            "config": {
                "years": years,
                "zones": zones,
                "rows_per_partition": rows_per_partition,
                "batches_per_partition": batches_per_partition,
                "target_file_size_kb": target_file_size_kb,
                "z_order_columns": list(Z_ORDER_COLUMNS),
                "target_predicate": {
                    "year": target_year,
                    "zone": target_zone,
                    "cell_id_range": [lo_cell, hi_cell],
                    "date_range": [lo_date.isoformat(), hi_date.isoformat()],
                },
            },
            "dataset": {
                **ds,
                "delta_version_after_optimize": table_version(table_path),
                "optimize_seconds": opt_seconds,
                "optimize_files_added": int(optimize_metrics.get("numFilesAdded", 0) or 0),
                "optimize_files_removed": int(optimize_metrics.get("numFilesRemoved", 0) or 0),
            },
            "delta_metadata": {
                "before_zorder": {k: v for k, v in pre_optimize_meta.items() if k != "target_partition_files"},
                "after_zorder": {k: v for k, v in post_optimize_meta.items() if k != "target_partition_files"},
                "partition_fraction_expected": expected_partition_ratio,
                "partition_fraction_actual": actual_partition_ratio,
            },
            "queries": {
                "full_scan": q1,
                "partition_filtered": q2,
                "partition_and_zorder": q3,
                "unpartitioned_parquet_baseline": q4,
            },
            "checks": checks,
            "failures": failures,
        }


def _fmt_files(q: dict[str, Any]) -> str:
    rep = q.get("scanning_files_reported")
    if isinstance(rep, dict):
        return f"{rep['scanned']}/{rep['total']}"
    if q.get("files_read") is not None:
        return str(q["files_read"])
    return "-"


def _print_summary(report: dict[str, Any]) -> None:
    meta_pre = report["delta_metadata"]["before_zorder"]
    meta_post = report["delta_metadata"]["after_zorder"]
    q1 = report["queries"]["full_scan"]
    q2 = report["queries"]["partition_filtered"]
    q3 = report["queries"]["partition_and_zorder"]
    q4 = report["queries"]["unpartitioned_parquet_baseline"]

    lines = [
        "Delta Lake Partition Pruning & Z-ORDER Data Skipping Verification",
        "=" * 102,
        f"Z-ORDER columns: {', '.join(report['config']['z_order_columns'])} | "
        f"Partitions: {meta_post['total_partitions']} | "
        f"Total files (post-Z-ORDER): {meta_post['total_files']}",
        f"Delta metadata pruning: "
        f"partition_pruned_files={meta_post['partition_pruned_files']}/{meta_post['total_files']}, "
        f"stats_skipped_files={meta_post['stats_skipped_files']}/{meta_post['partition_surviving_files']} "
        f"(before Z-ORDER: {meta_pre['stats_skipped_files']}/{meta_pre['partition_surviving_files']})",
        "-" * 102,
        f"{'Query':<33} {'Scanned':>11} {'Matched':>10} {'Files':>8} {'RowGrps':>8} {'Bytes':>11} {'Wall (s)':>10}",
        "-" * 102,
        f"{'1. Full Delta scan':<33} {q1['effective_scanned_rows']:>11,} {q1['matched_rows']:>10,} "
        f"{_fmt_files(q1):>8} {q1['row_groups_scanned']:>8,} {q1['bytes_read']:>11,} {q1['wall_time_s']:>10.4f}",
        f"{'2. Partition-filtered Delta':<33} {q2['effective_scanned_rows']:>11,} {q2['matched_rows']:>10,} "
        f"{_fmt_files(q2):>8} {q2['row_groups_scanned']:>8,} {q2['bytes_read']:>11,} {q2['wall_time_s']:>10.4f}",
        f"{'3. Partition + Z-ORDER Delta':<33} {q3['effective_scanned_rows']:>11,} {q3['matched_rows']:>10,} "
        f"{_fmt_files(q3):>8} {q3['row_groups_scanned']:>8,} {q3['bytes_read']:>11,} {q3['wall_time_s']:>10.4f}",
        f"{'4. Unpartitioned Parquet baseline':<33} {q4['effective_scanned_rows']:>11,} {q4['matched_rows']:>10,} "
        f"{_fmt_files(q4):>8} {q4['row_groups_scanned']:>8,} {q4['bytes_read']:>11,} {q4['wall_time_s']:>10.4f}",
        "-" * 102,
        f"Status: {report['status'].upper()}",
        "=" * 102,
    ]
    print("\n".join(lines))
    if report["failures"]:
        print(f"FAILED CHECKS: {', '.join(report['failures'])}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--years",
        type=int,
        default=DEFAULT_YEARS,
        help=f"Number of season years to generate (default: {DEFAULT_YEARS})",
    )
    parser.add_argument(
        "--zones",
        type=int,
        default=DEFAULT_ZONES,
        help=f"Number of spatial quadrant zones 1..4 (default: {DEFAULT_ZONES})",
    )
    parser.add_argument(
        "--rows-per-partition",
        type=int,
        default=DEFAULT_ROWS_PER_PARTITION,
        help=f"Rows per (year, zone) partition (default: {DEFAULT_ROWS_PER_PARTITION})",
    )
    parser.add_argument(
        "--batches-per-partition",
        type=int,
        default=DEFAULT_BATCHES_PER_PARTITION,
        help=f"Unclustered batches written per partition before Z-ORDER (default: {DEFAULT_BATCHES_PER_PARTITION})",
    )
    parser.add_argument(
        "--target-file-size-kb",
        type=int,
        default=DEFAULT_TARGET_FILE_SIZE_KB,
        help=f"Target Parquet file size in KiB during Z-ORDER compaction (default: {DEFAULT_TARGET_FILE_SIZE_KB})",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Optional working directory (defaults to an isolated TemporaryDirectory)",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write structured JSON results",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    report = run_verification(
        years=args.years,
        zones=args.zones,
        rows_per_partition=args.rows_per_partition,
        batches_per_partition=args.batches_per_partition,
        target_file_size_kb=args.target_file_size_kb,
        work_dir=args.work_dir,
    )
    _print_summary(report)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
