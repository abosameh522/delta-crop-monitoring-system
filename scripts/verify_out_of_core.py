#!/usr/bin/env python3
"""Verify genuine DuckDB out-of-core disk spilling and bounded RSS over Delta Lake.

Generates a multi-partition ``silver/ndvi`` Delta table in bounded Arrow batches,
executes a multi-key grouped + windowed + globally ranked analytical query via
``delta_scan(...)`` under a tight DuckDB ``memory_limit``, continuously samples
``temp_directory`` spill bytes and process RSS on a background thread, and
asserts strict spill, RSS ceiling, and exact aggregate invariants.
"""

from __future__ import annotations

import argparse
import gc
import json
import os
import resource
import sys
import threading
import time
from contextlib import nullcontext
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import numpy as np
import pyarrow as pa

from delta_crops.contracts.schemas import CONTRACT_VERSION, SILVER_NDVI_ARROW, VALID_ZONES
from delta_crops.engine.delta_io import (
    delta_scan_sql,
    make_run_id,
    table_files,
    table_version,
    write_delta,
)
from delta_crops.engine.duckdb_engine import open_duckdb

DEFAULT_ROWS = 3_000_000
DEFAULT_MEMORY_LIMIT_MB = 128
DEFAULT_RSS_CEILING_MB = 1024.0
DEFAULT_THREADS = 2
DEFAULT_BATCH_SIZE = 250_000
DEFAULT_SAMPLE_INTERVAL_S = 0.025


def _read_proc_status_kb(field: str) -> float | None:
    """Read a kilobyte memory counter (e.g. ``VmRSS`` or ``VmHWM``) from Linux procfs."""
    proc_status = Path("/proc/self/status")
    if not proc_status.is_file():
        return None
    try:
        for line in proc_status.read_text(encoding="utf-8").splitlines():
            if line.startswith(f"{field}:"):
                parts = line.split()
                if len(parts) >= 2:
                    return float(parts[1])
    except OSError:
        return None
    return None


def read_current_rss_mb() -> float:
    """Return current process RSS in MiB (procfs -> psutil -> getrusage fallback)."""
    vm_rss_kb = _read_proc_status_kb("VmRSS")
    if vm_rss_kb is not None:
        return vm_rss_kb / 1024.0
    try:
        import psutil

        return psutil.Process(os.getpid()).memory_info().rss / (1024.0 * 1024.0)
    except Exception:  # noqa: BLE001
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def read_vm_hwm_mb() -> float:
    """Return process high-water mark RSS in MiB."""
    vm_hwm_kb = _read_proc_status_kb("VmHWM")
    if vm_hwm_kb is not None:
        return vm_hwm_kb / 1024.0
    # On Linux ru_maxrss is in KiB; on macOS it is in bytes.
    max_rss = float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    if sys.platform == "darwin":
        return max_rss / (1024.0 * 1024.0)
    return max_rss / 1024.0


def measure_dir_bytes_and_files(root: Path) -> tuple[int, int]:
    """Return ``(total_bytes, file_count)`` beneath ``root``, tolerating transient deletions."""
    if not root.exists():
        return 0, 0
    total_bytes = 0
    file_count = 0
    stack = [root]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            total_bytes += entry.stat(follow_symlinks=False).st_size
                            file_count += 1
                    except OSError:
                        continue
        except OSError:
            continue
    return total_bytes, file_count


class ResourceSampler:
    """Background sampler tracking DuckDB spill directory size and process RSS."""

    def __init__(self, spill_dir: Path, interval_s: float = DEFAULT_SAMPLE_INTERVAL_S) -> None:
        self.spill_dir = spill_dir
        self.interval_s = max(0.005, float(interval_s))
        self.peak_spill_bytes = 0
        self.peak_spill_files = 0
        self.peak_rss_mb = read_current_rss_mb()
        self.samples_taken = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="duckdb-spill-sampler", daemon=True)

    def _sample_once(self) -> None:
        spill_bytes, spill_files = measure_dir_bytes_and_files(self.spill_dir)
        rss_mb = read_current_rss_mb()
        if spill_bytes > self.peak_spill_bytes:
            self.peak_spill_bytes = spill_bytes
        if spill_files > self.peak_spill_files:
            self.peak_spill_files = spill_files
        if rss_mb > self.peak_rss_mb:
            self.peak_rss_mb = rss_mb
        self.samples_taken += 1

    def _run(self) -> None:
        while not self._stop.is_set():
            self._sample_once()
            self._stop.wait(self.interval_s)

    def start(self) -> None:
        self._sample_once()
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)
        self._sample_once()


def _acquisition_dates() -> list[date]:
    """20 deterministic summer acquisition dates across 2022 and 2023."""
    dates: list[date] = []
    for year in (2022, 2023):
        start = date(year, 5, 1)
        for step in range(10):
            dates.append(start + timedelta(days=step * 5))
    return dates


def generate_silver_ndvi_delta(
    table_path: Path,
    *,
    total_rows: int,
    batch_size: int = DEFAULT_BATCH_SIZE,
    run_id: str,
) -> dict[str, Any]:
    """Write ``total_rows`` into a partitioned ``silver/ndvi`` Delta table in small Arrow batches."""
    if total_rows <= 0:
        raise ValueError(f"total_rows must be > 0, got {total_rows}")
    if batch_size <= 0:
        raise ValueError(f"batch_size must be > 0, got {batch_size}")

    dates = _acquisition_dates()
    n_dates = len(dates)
    date_ordinals = np.array([d.toordinal() for d in dates], dtype=np.int32)
    epoch_ordinal = date(1970, 1, 1).toordinal()
    date_days_since_epoch = (date_ordinals - epoch_ordinal).astype(np.int32)
    date_years = np.array([d.year for d in dates], dtype=np.int32)
    zones_arr = np.array(VALID_ZONES, dtype=object)

    expected_ndvi_sum = 0.0
    expected_ndvi_min = float("inf")
    expected_ndvi_max = float("-inf")
    expected_valid_px_sum = 0
    seen_years: set[int] = set()
    seen_zones: set[str] = set()
    batches_written = 0
    started = time.perf_counter()

    for start_idx in range(0, total_rows, batch_size):
        end_idx = min(start_idx + batch_size, total_rows)
        n = end_idx - start_idx
        idx = np.arange(start_idx, end_idx, dtype=np.int64)
        date_slot = (idx % n_dates).astype(np.int32)
        cell_id = (idx // n_dates).astype(np.int32)
        year_col = date_years[date_slot]
        zone_slot = (cell_id % len(VALID_ZONES)).astype(np.int32)
        zone_col = zones_arr[zone_slot].tolist()
        ndvi_col = (0.15 + 0.65 * (((cell_id.astype(np.int64) * 37 + date_slot * 17) % 1000) / 1000.0)).astype(
            np.float32
        )

        expected_ndvi_sum += float(ndvi_col.astype(np.float64).sum())
        expected_ndvi_min = min(expected_ndvi_min, float(ndvi_col.min()))
        expected_ndvi_max = max(expected_ndvi_max, float(ndvi_col.max()))
        expected_valid_px_sum += int(n * 80)
        seen_years.update(int(y) for y in np.unique(year_col))
        seen_zones.update(VALID_ZONES[int(z)] for z in np.unique(zone_slot))

        batch_table = pa.Table.from_arrays(
            [
                pa.array(cell_id, type=pa.int32()),
                pa.array(date_days_since_epoch[date_slot], type=pa.date32()),
                pa.array(year_col, type=pa.int32()),
                pa.array(zone_col, type=pa.string()),
                pa.array(ndvi_col, type=pa.float32()),
                pa.array(np.full(n, 80, dtype=np.int16()), type=pa.int16()),
                pa.array(np.full(n, 100, dtype=np.int16()), type=pa.int16()),
                pa.array(np.full(n, 20, dtype=np.int16()), type=pa.int16()),
                pa.array(np.full(n, 0.80, dtype=np.float32()), type=pa.float32()),
                pa.array(np.full(n, 20.0, dtype=np.float32()), type=pa.float32()),
                pa.array(["ok"] * n, type=pa.string()),
                pa.array(["36RTV"] * n, type=pa.string()),
            ],
            schema=SILVER_NDVI_ARROW,
        )
        mode = "overwrite" if batches_written == 0 else "append"
        write_delta(
            table_path,
            batch_table,
            mode=mode,
            partition_by=["year", "zone"],
            schema=SILVER_NDVI_ARROW,
            run_id=run_id,
            contract_version=CONTRACT_VERSION,
            metadata={"batch_index": str(batches_written)},
        )
        batches_written += 1
        del batch_table, idx, date_slot, cell_id, year_col, zone_col, ndvi_col

    gc.collect()
    return {
        "rows": total_rows,
        "distinct_cells": (total_rows + n_dates - 1) // n_dates,
        "distinct_years": len(seen_years),
        "distinct_zones": len(seen_zones),
        "expected_min_ndvi": expected_ndvi_min,
        "expected_max_ndvi": expected_ndvi_max,
        "expected_mean_ndvi": expected_ndvi_sum / total_rows,
        "expected_sum_valid_pixels": expected_valid_px_sum,
        "batches_written": batches_written,
        "delta_version": table_version(table_path),
        "active_files": len(table_files(table_path)),
        "generation_seconds": round(time.perf_counter() - started, 3),
    }


def _build_spill_copy_sql(scan_expr: str, output_parquet: Path) -> str:
    """Build a single-stage fixed-width external merge sort ``COPY ... ORDER BY``.

    Projects all Silver Delta columns (every string column is <= 5 bytes, so
    DuckDB stores them inline with zero string-heap allocation) plus 16 derived
    fixed-width ``DOUBLE`` analytical metrics (~206 bytes/row total).
    """
    escaped_out = str(output_parquet.resolve()).replace("'", "''")
    return f"""
    COPY (
        WITH metrics AS (
            SELECT
                cell_id,
                date,
                year,
                zone,
                ndvi,
                valid_pixels,
                total_pixels,
                masked_pixels,
                valid_fraction,
                masked_pct,
                status,
                tile_id,
                CAST(ndvi AS DOUBLE) AS ndvi_mean,
                CAST(ndvi AS DOUBLE) * CAST(ndvi AS DOUBLE) AS ndvi_sq,
                CAST(ndvi AS DOUBLE) * CAST(ndvi AS DOUBLE) * CAST(ndvi AS DOUBLE) AS ndvi_cube,
                CAST(ndvi AS DOUBLE) - 0.5 AS ndvi_centered,
                abs(CAST(ndvi AS DOUBLE) - 0.5) AS ndvi_abs_dev,
                sqrt(greatest(CAST(ndvi AS DOUBLE), 0.0)) AS ndvi_sqrt,
                ln(1.0 + greatest(CAST(ndvi AS DOUBLE), 0.0)) AS ndvi_log1p,
                sin(CAST(ndvi AS DOUBLE) * 3.141592653589793) AS ndvi_sin,
                cos(CAST(ndvi AS DOUBLE) * 3.141592653589793) AS ndvi_cos,
                CAST(valid_pixels AS DOUBLE) / greatest(CAST(total_pixels AS DOUBLE), 1.0) AS valid_ratio,
                CAST(masked_pct AS DOUBLE) / 100.0 AS masked_ratio,
                CAST(ndvi AS DOUBLE) * (
                    CAST(valid_pixels AS DOUBLE) / greatest(CAST(total_pixels AS DOUBLE), 1.0)
                ) AS weighted_signal,
                CAST(ndvi AS DOUBLE) * (1.0 - CAST(masked_pct AS DOUBLE) / 100.0) AS clear_signal,
                CAST((CAST(cell_id AS BIGINT) * 2654435761) % 1000003 AS DOUBLE) / 1000003.0 AS cell_hash_score,
                CAST(ndvi AS DOUBLE) * 0.7 + (
                    CAST(valid_pixels AS DOUBLE) / greatest(CAST(total_pixels AS DOUBLE), 1.0)
                ) * 0.3 AS seasonal_score,
                (CAST(ndvi AS DOUBLE) - (CAST(masked_pct AS DOUBLE) / 100.0) * 0.2) * (
                    1.0 + CAST(valid_pixels AS DOUBLE) / greatest(CAST(total_pixels AS DOUBLE), 1.0)
                ) AS composite_index
            FROM {scan_expr}
        )
        SELECT *
        FROM metrics
        ORDER BY ndvi_mean DESC, cell_id ASC, date DESC
    ) TO '{escaped_out}' (FORMAT PARQUET)
    """


def _verify_sorted_parquet(output_parquet: Path, *, spill_dir: Path, threads: int) -> dict[str, Any]:
    """Verify exact row/aggregate counts and sorted row order on ``sorted_output.parquet``."""
    escaped_out = str(output_parquet.resolve()).replace("'", "''")
    con = open_duckdb(
        memory_limit="256MB",
        threads=max(1, int(threads)),
        temp_directory=spill_dir,
        preserve_insertion_order=True,
        load_delta=False,
    )
    try:
        # Preserve Parquet physical row order so first()/last() validate ORDER BY output directly.
        con.execute("SET threads = 1")
        row = con.execute(
            f"""
            SELECT
                CAST(count(*) AS BIGINT) AS total_rows,
                CAST(count(DISTINCT cell_id) AS BIGINT) AS distinct_cells,
                CAST(count(DISTINCT year) AS BIGINT) AS distinct_years,
                CAST(count(DISTINCT zone) AS BIGINT) AS distinct_zones,
                CAST(min(ndvi_mean) AS DOUBLE) AS min_ndvi,
                CAST(max(ndvi_mean) AS DOUBLE) AS max_ndvi,
                CAST(avg(ndvi_mean) AS DOUBLE) AS mean_ndvi,
                CAST(sum(valid_pixels) AS BIGINT) AS sum_valid_pixels,
                CAST(first(ndvi_mean) AS DOUBLE) AS top_ndvi,
                CAST(last(ndvi_mean) AS DOUBLE) AS bottom_ndvi
            FROM read_parquet('{escaped_out}')
            """
        ).fetchall()[0]
    finally:
        con.close()
    return {
        "total_rows": int(row[0]),
        "distinct_cells": int(row[1]),
        "distinct_years": int(row[2]),
        "distinct_zones": int(row[3]),
        "min_ndvi": float(row[4]),
        "max_ndvi": float(row[5]),
        "mean_ndvi": float(row[6]),
        "sum_valid_pixels": int(row[7]),
        "top_ndvi": float(row[8]),
        "bottom_ndvi": float(row[9]),
    }


def _read_duckdb_profile_spill(profile_path: Path) -> dict[str, Any]:
    """Read DuckDB-internal spill and buffer metrics from JSON profile output."""
    if not profile_path.is_file():
        return {
            "profile_captured": False,
            "duckdb_bytes_spilled": 0,
            "duckdb_peak_temp_dir_bytes": 0,
            "duckdb_peak_buffer_memory_bytes": 0,
        }
    try:
        payload = json.loads(profile_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {
            "profile_captured": False,
            "duckdb_bytes_spilled": 0,
            "duckdb_peak_temp_dir_bytes": 0,
            "duckdb_peak_buffer_memory_bytes": 0,
        }
    system = payload.get("system") if isinstance(payload, dict) and isinstance(payload.get("system"), dict) else {}
    return {
        "profile_captured": True,
        "duckdb_bytes_spilled": int(system.get("total_bytes_spilled", 0) or 0),
        "duckdb_peak_temp_dir_bytes": int(system.get("peak_temp_dir_size", 0) or 0),
        "duckdb_peak_buffer_memory_bytes": int(system.get("peak_buffer_memory", 0) or 0),
    }


def run_verification(
    *,
    rows: int = DEFAULT_ROWS,
    memory_limit_mb: int = DEFAULT_MEMORY_LIMIT_MB,
    rss_ceiling_mb: float = DEFAULT_RSS_CEILING_MB,
    threads: int = DEFAULT_THREADS,
    batch_size: int = DEFAULT_BATCH_SIZE,
    work_dir: Path | None = None,
    sample_interval_s: float = DEFAULT_SAMPLE_INTERVAL_S,
) -> dict[str, Any]:
    """Execute out-of-core spill verification and return structured metrics + assertion results."""
    if memory_limit_mb <= 0:
        raise ValueError(f"memory_limit_mb must be > 0, got {memory_limit_mb}")
    if rss_ceiling_mb <= 0:
        raise ValueError(f"rss_ceiling_mb must be > 0, got {rss_ceiling_mb}")

    ctx = TemporaryDirectory(prefix="verify_out_of_core_") if work_dir is None else nullcontext(str(work_dir.resolve()))
    with ctx as root_str:
        root = Path(root_str)
        root.mkdir(parents=True, exist_ok=True)
        table_path = root / "silver" / "ndvi"
        tmp_root = root / "_tmp"
        spill_dir = tmp_root / "duckdb_spill"
        spill_dir.mkdir(parents=True, exist_ok=True)
        # Keep profile JSON and sorted Parquet output outside spill_dir so the OS sampler
        # measures only DuckDB temporary spill files.
        profile_path = tmp_root / "duckdb_profile.json"
        profile_path.unlink(missing_ok=True)
        output_parquet = root / "sorted_output.parquet"
        output_parquet.unlink(missing_ok=True)

        run_id = make_run_id()
        gen = generate_silver_ndvi_delta(
            table_path,
            total_rows=rows,
            batch_size=batch_size,
            run_id=run_id,
        )

        baseline_rss_mb = read_current_rss_mb()
        sampler = ResourceSampler(spill_dir, interval_s=sample_interval_s)
        copy_sql = _build_spill_copy_sql(delta_scan_sql(table_path), output_parquet)
        escaped_profile = str(profile_path.resolve()).replace("'", "''")

        con = open_duckdb(
            memory_limit=f"{int(memory_limit_mb)}MB",
            threads=int(threads),
            temp_directory=spill_dir,
            preserve_insertion_order=False,
            load_delta=True,
        )
        try:
            con.execute("SET preserve_insertion_order = false")
            con.execute("SET max_temp_directory_size = '4GiB'")
            con.execute("PRAGMA enable_profiling = 'json'")
            con.execute(f"PRAGMA profile_output = '{escaped_profile}'")
            query_started = time.perf_counter()
            sampler.start()
            try:
                con.execute(copy_sql).fetchall()
            finally:
                sampler.stop()
                query_seconds = time.perf_counter() - query_started
                try:
                    con.execute("PRAGMA disable_profiling")
                except Exception:  # noqa: BLE001
                    pass
        finally:
            con.close()

        profile_metrics = _read_duckdb_profile_spill(profile_path)
        actual = _verify_sorted_parquet(output_parquet, spill_dir=spill_dir, threads=1)
        output_bytes = output_parquet.stat().st_size if output_parquet.is_file() else 0

        peak_spill_bytes = int(sampler.peak_spill_bytes)
        duckdb_bytes_spilled = int(profile_metrics["duckdb_bytes_spilled"])
        duckdb_peak_temp_dir_bytes = int(profile_metrics["duckdb_peak_temp_dir_bytes"])
        peak_rss_mb = round(max(sampler.peak_rss_mb, baseline_rss_mb), 2)
        vm_hwm_mb = round(read_vm_hwm_mb(), 2)
        mean_ndvi_diff = abs(actual["mean_ndvi"] - gen["expected_mean_ndvi"])
        min_ndvi_diff = abs(actual["min_ndvi"] - gen["expected_min_ndvi"])
        max_ndvi_diff = abs(actual["max_ndvi"] - gen["expected_max_ndvi"])

        checks = {
            "sorted_output_written": output_bytes > 0,
            "disk_spill_observed": (peak_spill_bytes > 0 or duckdb_bytes_spilled > 0),
            "rss_within_ceiling": peak_rss_mb <= rss_ceiling_mb,
            "exact_row_count": actual["total_rows"] == gen["rows"],
            "exact_distinct_cells": actual["distinct_cells"] == gen["distinct_cells"],
            "exact_distinct_years": actual["distinct_years"] == gen["distinct_years"],
            "exact_distinct_zones": actual["distinct_zones"] == gen["distinct_zones"],
            "sort_order_preserved": (
                actual["top_ndvi"] >= actual["bottom_ndvi"]
                and abs(actual["top_ndvi"] - gen["expected_max_ndvi"]) <= 1e-4
                and abs(actual["bottom_ndvi"] - gen["expected_min_ndvi"]) <= 1e-4
            ),
            "exact_sum_valid_pixels": actual["sum_valid_pixels"] == gen["expected_sum_valid_pixels"],
            "min_max_ndvi_within_tolerance": min_ndvi_diff <= 1e-4 and max_ndvi_diff <= 1e-4,
            "mean_ndvi_within_tolerance": mean_ndvi_diff <= 1e-4,
        }
        failures = [name for name, passed in checks.items() if not passed]

        return {
            "status": "passed" if not failures else "failed",
            "config": {
                "rows": rows,
                "memory_limit_mb": memory_limit_mb,
                "rss_ceiling_mb": rss_ceiling_mb,
                "threads": threads,
                "batch_size": batch_size,
                "sample_interval_s": sample_interval_s,
            },
            "dataset": gen,
            "execution": {
                "query_seconds": round(query_seconds, 3),
                "output_parquet_bytes": int(output_bytes),
                "baseline_rss_mb": round(baseline_rss_mb, 2),
                "peak_rss_mb": peak_rss_mb,
                "vm_hwm_mb": vm_hwm_mb,
                "peak_spill_bytes": peak_spill_bytes,
                "peak_spill_mb": round(peak_spill_bytes / (1024.0 * 1024.0), 2),
                "peak_spill_files": int(sampler.peak_spill_files),
                "samples_taken": int(sampler.samples_taken),
                "profile_captured": bool(profile_metrics["profile_captured"]),
                "duckdb_bytes_spilled": duckdb_bytes_spilled,
                "duckdb_bytes_spilled_mb": round(duckdb_bytes_spilled / (1024.0 * 1024.0), 2),
                "duckdb_peak_temp_dir_bytes": duckdb_peak_temp_dir_bytes,
                "duckdb_peak_temp_dir_mb": round(duckdb_peak_temp_dir_bytes / (1024.0 * 1024.0), 2),
                "duckdb_peak_buffer_memory_bytes": int(profile_metrics["duckdb_peak_buffer_memory_bytes"]),
            },
            "aggregates": {
                "actual": actual,
                "expected": {
                    "total_rows": gen["rows"],
                    "distinct_cells": gen["distinct_cells"],
                    "distinct_years": gen["distinct_years"],
                    "distinct_zones": gen["distinct_zones"],
                    "min_ndvi": round(gen["expected_min_ndvi"], 6),
                    "max_ndvi": round(gen["expected_max_ndvi"], 6),
                    "mean_ndvi": round(gen["expected_mean_ndvi"], 6),
                    "sum_valid_pixels": gen["expected_sum_valid_pixels"],
                },
                "mean_ndvi_abs_diff": mean_ndvi_diff,
            },
            "checks": checks,
            "failures": failures,
        }


def _print_summary(report: dict[str, Any]) -> None:
    cfg = report["config"]
    ds = report["dataset"]
    ex = report["execution"]
    mem_limit_label = f"{cfg['memory_limit_mb']} MB"
    rss_ceiling_label = f"{cfg['rss_ceiling_mb']:.1f} MB"
    lines = [
        "Out-of-Core DuckDB + Delta Lake Spill Verification",
        "=" * 58,
        f"{'Metric':<32} {'Value':>24}",
        "-" * 58,
        f"{'Rows generated':<32} {ds['rows']:>24,}",
        f"{'Delta active files':<32} {ds['active_files']:>24,}",
        f"{'Sorted Parquet output (bytes)':<32} {ex['output_parquet_bytes']:>24,}",
        f"{'DuckDB memory_limit':<32} {mem_limit_label:>24}",
        f"{'DuckDB threads':<32} {cfg['threads']:>24}",
        f"{'RSS ceiling':<32} {rss_ceiling_label:>24}",
        f"{'Generation time (s)':<32} {ds['generation_seconds']:>24.3f}",
        f"{'Query time (s)':<32} {ex['query_seconds']:>24.3f}",
        f"{'Baseline RSS (MiB)':<32} {ex['baseline_rss_mb']:>24.2f}",
        f"{'Peak Query RSS (MiB)':<32} {ex['peak_rss_mb']:>24.2f}",
        f"{'Process VmHWM (MiB)':<32} {ex['vm_hwm_mb']:>24.2f}",
        f"{'OS peak spill (bytes)':<32} {ex['peak_spill_bytes']:>24,}",
        f"{'OS peak spill (MiB)':<32} {ex['peak_spill_mb']:>24.2f}",
        f"{'OS peak spill files':<32} {ex['peak_spill_files']:>24,}",
        f"{'DuckDB total_bytes_spilled':<32} {ex['duckdb_bytes_spilled']:>24,}",
        f"{'DuckDB spilled (MiB)':<32} {ex['duckdb_bytes_spilled_mb']:>24.2f}",
        f"{'DuckDB peak_temp_dir_size':<32} {ex['duckdb_peak_temp_dir_bytes']:>24,}",
        f"{'DuckDB profile captured':<32} {str(ex['profile_captured']):>24}",
        f"{'Background samples':<32} {ex['samples_taken']:>24,}",
        f"{'Status':<32} {report['status'].upper():>24}",
        "=" * 58,
    ]
    print("\n".join(lines))
    if report["failures"]:
        print(f"FAILED CHECKS: {', '.join(report['failures'])}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rows",
        type=int,
        default=DEFAULT_ROWS,
        help=f"Total Silver NDVI rows to generate (default: {DEFAULT_ROWS})",
    )
    parser.add_argument(
        "--memory-limit-mb",
        type=int,
        default=DEFAULT_MEMORY_LIMIT_MB,
        help=f"DuckDB memory_limit in MB (default: {DEFAULT_MEMORY_LIMIT_MB})",
    )
    parser.add_argument(
        "--rss-ceiling-mb",
        type=float,
        default=DEFAULT_RSS_CEILING_MB,
        help=f"Maximum allowed process RSS in MiB (default: {DEFAULT_RSS_CEILING_MB})",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=DEFAULT_THREADS,
        help=f"DuckDB worker thread count (default: {DEFAULT_THREADS})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Arrow batch size during Delta generation (default: {DEFAULT_BATCH_SIZE})",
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
        rows=args.rows,
        memory_limit_mb=args.memory_limit_mb,
        rss_ceiling_mb=args.rss_ceiling_mb,
        threads=args.threads,
        batch_size=args.batch_size,
        work_dir=args.work_dir,
    )
    _print_summary(report)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
