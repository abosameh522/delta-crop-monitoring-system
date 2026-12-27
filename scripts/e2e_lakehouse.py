#!/usr/bin/env python3
"""Unmocked end-to-end Delta Lakehouse verification harness.

Runs the full medallion pipeline (Bronze COGs + Delta ledger -> Silver Delta
tables -> Quality contracts & quarantine -> all five Gold Delta marts ->
Prefect 3 flow orchestration & maintenance -> Delta audit tables) against an
isolated local workspace with synthetic Sentinel-2 and Open-Meteo fixtures.

Verifies the complete idempotency, slice-isolation, time-travel, quarantine,
audit, and maintenance sequence:
  1. Slice 1 (2022 complete baseline + 2023 weeks 19-21)
  2. Slice 2 (2023 week 22 non-overlapping append, leaving Slice 1 untouched)
  3. Replay Slice 1 Run A (forced replaceWhere replay -> identical hashes)
  4. Replay Slice 1 Run B (second forced replay -> identical hashes, zero dupes)
  5. Time Travel check via ``read_delta_version()`` (casting ``string_view``)
  6. Quarantine & Audit check (isolated Parquet quarantine + Delta audit tables)
  7. Lakehouse Maintenance (``OPTIMIZE``, ``Z-ORDER``, ``VACUUM``, health audit)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import rasterio
import yaml
from prefect import flow, task
from prefect.testing.utilities import prefect_test_harness

from delta_crops.config import Config, load_config
from delta_crops.contracts.audit import read_dq_audit_log, read_pipeline_runs
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import (
    GOLD_CROP_STRESS_FEATURES_CONTRACT,
    GOLD_NDVI_ANOMALY_CONTRACT,
    GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
    GOLD_WEEKLY_NDVI_CONTRACT,
    GOLD_WEEKLY_WEATHER_CONTRACT,
    REASON_DUPLICATE_COMPOSITE_KEY,
    REASON_INVALID_PIXEL_COUNTS,
    REASON_NDVI_OUT_OF_BOUNDS,
    REASON_NON_FINITE_VALUE,
    SILVER_CELLS_CONTRACT,
    SILVER_NDVI_ARROW,
    SILVER_NDVI_CONTRACT,
    SILVER_ORBITS_ARROW,
    SILVER_ORBITS_CONTRACT,
    SILVER_WEATHER_CONTRACT,
    TableContract,
)
from delta_crops.engine.delta_io import (
    is_delta_table,
    make_run_id,
    read_delta_version,
    table_version,
    write_delta_replace_where,
)
from delta_crops.gold import cli as gold_cli
from delta_crops.gold import orbits
from delta_crops.gold.orbits import orbits_table_path
from delta_crops.gold.weekly import (
    anomaly_table_path,
    features_table_path,
    summary_table_path,
    weather_table_path_gold,
    weekly_table_path,
)
from delta_crops.ingestion import bronze
from delta_crops.ingestion.earth_search import Scene
from delta_crops.ingestion.raster import nodata_pct
from delta_crops.orchestration.flow import (
    ELT_FLOW_NAME,
    finish_run_record,
    lakehouse_maintenance_flow,
    new_run_record,
    read_summary,
    summary_path,
)
from delta_crops.orchestration.steps import record_pipeline_run
from delta_crops.quality import cli as quality_cli
from delta_crops.transform import cli as transform_cli
from delta_crops.transform.cells import cells_path
from delta_crops.transform.grid import Grid, load_or_build
from delta_crops.transform.silver import ndvi_table_path
from delta_crops.transform.weather import weather_table_path

BASELINE_YEAR = 2022
FOCUS_YEAR = 2023

# ISO weeks 19..22 of 2022 (complete baseline season)
BASELINE_2022_DATES: tuple[date, ...] = (
    date(2022, 5, 10),
    date(2022, 5, 12),
    date(2022, 5, 17),
    date(2022, 5, 19),
    date(2022, 5, 24),
    date(2022, 5, 26),
    date(2022, 5, 31),
    date(2022, 6, 2),
)

# Slice 1: ISO weeks 19..21 of 2023 (3 of 4 weeks -> 25% structural NULL <= 30% gate;
# ends on Sunday 2023-05-28 so as_of covers all 3 weeks cleanly).
SLICE_1_2023_DATES: tuple[date, ...] = (
    date(2023, 5, 9),
    date(2023, 5, 11),
    date(2023, 5, 16),
    date(2023, 5, 18),
    date(2023, 5, 23),
    date(2023, 5, 28),
)

# Slice 2: non-overlapping ISO week 22 of 2023 (completes season 2023)
SLICE_2_2023_DATES: tuple[date, ...] = (
    date(2023, 5, 30),
    date(2023, 6, 2),
)

TRACKED_TABLES: tuple[tuple[str, Any, TableContract], ...] = (
    ("silver/cells", cells_path, SILVER_CELLS_CONTRACT),
    ("silver/ndvi", ndvi_table_path, SILVER_NDVI_CONTRACT),
    ("silver/weather", weather_table_path, SILVER_WEATHER_CONTRACT),
    ("silver/orbits", orbits_table_path, SILVER_ORBITS_CONTRACT),
    ("gold/weekly_ndvi", weekly_table_path, GOLD_WEEKLY_NDVI_CONTRACT),
    ("gold/ndvi_anomaly", anomaly_table_path, GOLD_NDVI_ANOMALY_CONTRACT),
    ("gold/weekly_weather", weather_table_path_gold, GOLD_WEEKLY_WEATHER_CONTRACT),
    ("gold/crop_stress_features", features_table_path, GOLD_CROP_STRESS_FEATURES_CONTRACT),
    ("gold/regional_seasonal_summary", summary_table_path, GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT),
)


def _default_config_template() -> Path:
    repo_cfg = Path(__file__).resolve().parents[1] / "config" / "aoi.yaml"
    if repo_cfg.is_file():
        return repo_cfg
    return Path("config/aoi.yaml")


def _write_e2e_config(work_dir: Path) -> Path:
    """Write a compact two-season AOI config rooted inside ``work_dir``."""
    raw = yaml.safe_load(_default_config_template().read_text(encoding="utf-8"))
    raw["name"] = "e2e-lakehouse-local"
    raw["bbox"] = {"west": 30.90, "south": 30.80, "east": 30.91, "north": 30.81}
    raw["seasons"] = {
        "focus": FOCUS_YEAR,
        "years": [BASELINE_YEAR, FOCUS_YEAR],
        "window": {"start": "05-08", "end": "06-05"},
        "label": "e2e-summer",
    }
    raw["gold"]["weeks"] = {"first": 19, "last": 22}
    raw["gold"]["min_observations"] = 2
    raw["gold"]["min_baseline_years"] = 1
    raw["gold"]["max_gate_null_pct"] = 30.0
    raw["gold"]["duckdb_threads"] = 2
    raw["gold"]["duckdb_memory_limit"] = "512MB"
    raw["data_quality"]["duckdb_threads"] = 2
    raw["data_quality"]["duckdb_memory_limit"] = "512MB"
    raw["lakehouse"]["duckdb_threads"] = 2
    raw["lakehouse"]["duckdb_memory_limit"] = "512MB"
    raw["lakehouse"]["duckdb_temp_dir"] = str((work_dir / "_tmp" / "duckdb").resolve())

    cfg_path = work_dir / "aoi.yaml"
    cfg_path.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    return cfg_path


def _seed_worldcover_cache(work_dir: Path, config: Config) -> Grid:
    """Seed the local WorldCover .npy cache so ``transform cells`` runs offline."""
    cache_dir = work_dir / "silver" / "_cache"
    grid, _, _ = load_or_build(config.bbox, cache_dir)
    cache_file = cache_dir / f"worldcover_{int(grid.x0)}_{int(grid.y0)}_{grid.ncols}x{grid.nrows}.npy"
    rows, cols = grid.pixel_shape
    classes = np.full((rows, cols), 40, dtype=np.uint8)
    # Give every quadrant a mix of cropland (40), built-up (50), and water (80).
    classes[:, ::5] = 50
    classes[::7, :] = 80
    np.save(cache_file, classes)
    return grid


def _write_synthetic_cog(
    path: Path,
    array: np.ndarray,
    transform: Any,
    crs: str,
    nodata: int,
) -> None:
    """Write a synthetic Bronze COG without unsupported driver creation options."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    profile = {
        "driver": "COG",
        "width": array.shape[1],
        "height": array.shape[0],
        "count": 1,
        "dtype": array.dtype.name,
        "crs": crs,
        "transform": transform,
        "compress": "DEFLATE",
        "predictor": 2 if array.dtype.kind == "u" else 1,
        "blocksize": 512,
        "overviews": "NONE",
        "nodata": nodata,
    }
    try:
        with rasterio.open(tmp_path, "w", **profile) as dst:
            dst.write(array, 1)
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)


def _stage_bronze_imagery_dates(
    work_dir: Path,
    grid: Grid,
    dates: tuple[date, ...],
) -> None:
    """Write real synthetic Sentinel-2 GeoTIFF COGs and Bronze JSONL ledger records."""
    rows, cols = grid.pixel_shape
    zeros_2d = np.zeros((rows, cols), dtype=np.float32)
    row_ramp = np.linspace(0, 300, rows, dtype=np.float32)[:, None]
    col_ramp = np.linspace(0, 200, cols, dtype=np.float32)[None, :]
    log_file = bronze.log_path(work_dir)

    for day in dates:
        day_offset = (day - date(day.year, 5, 1)).days
        item_id = f"S2A_36RTV_{day.strftime('%Y%m%d')}_0_L2A"
        acquired = datetime(day.year, day.month, day.day, 8, 51, tzinfo=timezone.utc)
        scene = Scene(
            item_id=item_id,
            tile="36RTV",
            acquired=acquired,
            baseline=(5, 0),
            cloud_cover=2.0,
            hrefs={band: f"local://e2e/{item_id}/{band}.tif" for band in ("B04", "B08", "SCL")},
        )

        # Introduce a mild stress drop in late 2023 so anomalies and stress KPIs are non-trivial.
        stress_shift = 350.0 if (day.year == FOCUS_YEAR and day >= date(FOCUS_YEAR, 5, 22)) else 0.0
        red = np.clip(900.0 + zeros_2d + row_ramp + stress_shift + day_offset * 4.0, 400, 4000).astype(np.uint16)
        nir = np.clip(3400.0 + zeros_2d - col_ramp - stress_shift * 1.4 + day_offset * 6.0, 800, 6000).astype(np.uint16)
        scl = np.full((rows, cols), 4, dtype=np.uint8)
        assert red.shape == (rows, cols) and nir.shape == (rows, cols) and scl.shape == (rows, cols)

        band_arrays: dict[str, tuple[np.ndarray, int]] = {
            "B04": (red, 0),
            "B08": (nir, 0),
            "SCL": (scl, 0),
        }
        for band, (array, nodata) in band_arrays.items():
            target = (
                work_dir
                / "bronze"
                / "sentinel2"
                / f"tile={scene.tile}"
                / f"year={day.year}"
                / f"date={day.isoformat()}"
                / f"{band}.tif"
            )
            started = time.monotonic()
            _write_synthetic_cog(target, array, grid.pixel_transform, "EPSG:32636", nodata)
            rec = bronze._record_for_asset(  # noqa: SLF001
                scene=scene,
                band=band,
                data_root=work_dir,
                absolute_path=target,
                array_nodata_pct=nodata_pct(array, nodata),
                resolution_m=float(abs(grid.pixel_transform.a)),
                duration_s=time.monotonic() - started,
            )
            bronze.append_record(log_file, rec)


def _stage_bronze_weather(
    work_dir: Path,
    year: int,
    start_day: date,
    end_day: date,
    *,
    heatwave_start: date | None = None,
) -> Path:
    """Write a Bronze Open-Meteo daily JSON fixture matching ``transform.weather``."""
    days: list[date] = []
    cur = start_day
    while cur <= end_day:
        days.append(cur)
        cur += timedelta(days=1)

    heatwave_dates = (
        {heatwave_start + timedelta(days=offset) for offset in range(3)} if heatwave_start is not None else set()
    )
    payload = {
        "daily": {
            "time": [day.isoformat() for day in days],
            "temperature_2m_max": [41.5 if day in heatwave_dates else 34.5 for day in days],
            "temperature_2m_min": [24.0 if day in heatwave_dates else 21.0 for day in days],
            "temperature_2m_mean": [32.8 if day in heatwave_dates else 27.8 for day in days],
            "precipitation_sum": [0.0 for _ in days],
            "et0_fao_evapotranspiration": [7.5 if day in heatwave_dates else 5.8 for day in days],
            "vapour_pressure_deficit_max": [3.8 if day in heatwave_dates else 2.3 for day in days],
        }
    }
    target = work_dir / "bronze" / "weather" / f"year={year}" / "open_meteo_daily.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return target


def _write_silver_orbits(work_dir: Path, config: Config, year: int, dates: tuple[date, ...], run_id: str) -> int:
    """Build and commit ``silver/orbits`` for ``year`` through the real contract gate."""
    fetched = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    raw_rows = [
        {
            "date": day,
            "tile": "36RTV",
            "relative_orbit": 21,
            "sensing_time_utc": "08:51",
            "item_id": f"S2A_36RTV_{day.strftime('%Y%m%d')}_0_L2A",
            "cloud_cover": 2.0,
            "processing_baseline": "05.00",
            "fetched_at_utc": fetched,
        }
        for day in dates
    ]
    aggregated = orbits.aggregate_orbit_rows(raw_rows)
    table = pa.Table.from_pylist(aggregated, schema=SILVER_ORBITS_ARROW)
    valid_table, _, _ = enforce_contract(
        table,
        SILVER_ORBITS_CONTRACT,
        data_root=work_dir,
        run_id=run_id,
        year=year,
        partition_key=f"year={year}",
        max_quarantine_ratio=config.lakehouse.max_quarantine_ratio,
    )
    return write_delta_replace_where(
        orbits_table_path(work_dir),
        valid_table,
        predicate=f"year = {int(year)}",
        partition_by=["year"],
        schema=SILVER_ORBITS_ARROW,
        run_id=run_id,
        contract_version=SILVER_ORBITS_CONTRACT.contract_version,
        metadata={"year": str(year)},
    )


def _cast_string_views(table: pa.Table, schema: pa.Schema | None = None) -> pa.Table:
    """Cast DataFusion ``string_view`` columns to ``pa.string()`` before PyArrow filtering."""
    if schema is not None:
        return table.cast(schema)
    fields = [
        pa.field(f.name, pa.string(), nullable=f.nullable) if pa.types.is_string_view(f.type) else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields))


def _canonical_value(value: Any) -> Any:
    if isinstance(value, float):
        return round(value, 6)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def _table_snapshot(
    table_path: Path,
    contract: TableContract,
    *,
    version: int | None = None,
    year_filter: int | None = None,
    dates_filter: set[date] | None = None,
) -> dict[str, Any]:
    """Read a Delta table (optionally filtered/pinned) and compute row count, key uniqueness, and hash."""
    tbl = _cast_string_views(read_delta_version(table_path, version=version), contract.arrow_schema)
    mask: pa.Array | None = None
    if year_filter is not None and "year" in tbl.column_names:
        cond = pc.equal(tbl["year"], int(year_filter))
        mask = cond if mask is None else pc.and_(mask, cond)
    if dates_filter is not None and "date" in tbl.column_names:
        allowed = pa.array(sorted(dates_filter), type=pa.date32())
        cond = pc.is_in(tbl["date"], value_set=allowed)
        mask = cond if mask is None else pc.and_(mask, cond)
    if mask is not None:
        tbl = tbl.filter(mask)

    rows = tbl.to_pylist()
    pk = contract.primary_key
    rows.sort(key=lambda r: tuple(_canonical_value(r[col]) for col in pk))
    keys = {tuple(r[col] for col in pk) for r in rows}

    hasher = hashlib.sha256()
    for row in rows:
        canonical = {col: _canonical_value(row[col]) for col in contract.arrow_schema.names}
        hasher.update(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        hasher.update(b"\n")

    return {
        "rows": len(rows),
        "unique_keys": len(keys),
        "duplicate_keys": len(rows) - len(keys),
        "hash": hasher.hexdigest(),
        "version": table_version(table_path) if version is None else version,
    }


def _snapshot_all_tables(work_dir: Path) -> dict[str, dict[str, Any]]:
    return {name: _table_snapshot(resolver(work_dir), contract) for name, resolver, contract in TRACKED_TABLES}


def _assert_zero_cli(step_name: str, exit_code: int) -> None:
    if exit_code != 0:
        raise RuntimeError(f"E2E step {step_name!r} exited with non-zero code {exit_code}")


@task(name="e2e_bronze_compact", retries=0)
def _task_bronze_compact(data_dir: str, run_id: str) -> dict[str, Any]:
    written = bronze.compact_log(Path(data_dir), run_id=run_id)
    return {"status": "ok", "written": written}


@task(name="e2e_silver_transform", retries=0)
def _task_silver_transform(
    data_dir: str,
    config_path: str,
    *,
    build_cells: bool,
    weather_years: list[tuple[int, bool]],
    ndvi_years: list[int],
    ndvi_dates: list[str],
    force: bool,
) -> dict[str, Any]:
    root = Path(data_dir)
    if build_cells:
        _assert_zero_cli(
            "transform.cells",
            transform_cli.main(["--data-dir", data_dir, "--config", config_path, "cells"]),
        )
    for year, allow_partial in weather_years:
        argv = ["--data-dir", data_dir, "--config", config_path, "weather", "--year", str(year)]
        if allow_partial:
            argv.append("--allow-partial")
        _assert_zero_cli(f"transform.weather.{year}", transform_cli.main(argv))

    built_total = 0
    for year in ndvi_years:
        s_path = summary_path(root, f"e2e_silver_year_{year}")
        argv = [
            "--data-dir",
            data_dir,
            "--config",
            config_path,
            "year",
            "--year",
            str(year),
            "--summary-json",
            str(s_path),
        ]
        if force:
            argv.append("--force")
        _assert_zero_cli(f"transform.year.{year}", transform_cli.main(argv))
        built_total += int(read_summary(s_path).get("built", 0) or 0)

    for day_iso in ndvi_dates:
        s_path = summary_path(root, f"e2e_silver_date_{day_iso}")
        argv = [
            "--data-dir",
            data_dir,
            "--config",
            config_path,
            "date",
            "--date",
            day_iso,
            "--summary-json",
            str(s_path),
        ]
        if force:
            argv.append("--force")
        _assert_zero_cli(f"transform.date.{day_iso}", transform_cli.main(argv))
        built_total += int(read_summary(s_path).get("built", 0) or 0)

    return {"status": "ok", "built": built_total}


@task(name="e2e_quality_gate", retries=0)
def _task_quality_gate(data_dir: str, config_path: str) -> dict[str, Any]:
    root = Path(data_dir)
    q_path = summary_path(root, "e2e_quality")
    _assert_zero_cli(
        "quality",
        quality_cli.main(["--data-dir", data_dir, "--config", config_path, "--summary-json", str(q_path)]),
    )
    return read_summary(q_path)


@task(name="e2e_gold_build_verify", retries=0)
def _task_gold_build_verify(
    data_dir: str,
    config_path: str,
    years: list[int],
    *,
    force: bool,
) -> dict[str, Any]:
    root = Path(data_dir)
    for year in years:
        b_path = summary_path(root, f"e2e_gold_build_{year}")
        argv = [
            "--data-dir",
            data_dir,
            "--config",
            config_path,
            "build",
            "--year",
            str(year),
            "--summary-json",
            str(b_path),
        ]
        if force:
            argv.append("--force")
        _assert_zero_cli(f"gold.build.{year}", gold_cli.main(argv))

    v_path = summary_path(root, "e2e_gold_verify")
    _assert_zero_cli(
        "gold.verify",
        gold_cli.main(["--data-dir", data_dir, "--config", config_path, "verify", "--summary-json", str(v_path)]),
    )
    return read_summary(v_path)


@flow(name=ELT_FLOW_NAME)
def e2e_lakehouse_slice_flow(
    data_dir: str,
    config_path: str,
    *,
    years: list[int],
    mode: str,
    build_cells: bool = False,
    weather_years: list[tuple[int, bool]] | None = None,
    ndvi_years: list[int] | None = None,
    ndvi_dates: list[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Run one unmocked local Bronze -> Silver -> Quality -> Gold slice and log to ``audit/pipeline_runs``."""
    root = Path(data_dir)
    config = load_config(config_path)
    started = time.monotonic()
    record = new_run_record(years, config, flow_name=ELT_FLOW_NAME, mode=mode)

    try:
        record["tasks"]["bronze"] = _task_bronze_compact(data_dir, record["run_id"])
        record["tasks"]["silver"] = _task_silver_transform(
            data_dir,
            config_path,
            build_cells=build_cells,
            weather_years=weather_years or [],
            ndvi_years=ndvi_years or [],
            ndvi_dates=ndvi_dates or [],
            force=force,
        )
        record["tasks"]["quality"] = _task_quality_gate(data_dir, config_path)
        record["tasks"]["gold"] = _task_gold_build_verify(data_dir, config_path, years, force=force)
        finish_run_record(record, "ok", started)
        return {"status": "ok", "run_id": record["run_id"], "mode": mode, "record": record}
    except Exception as exc:
        finish_run_record(record, "failed", started, error_message=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        record_pipeline_run(root, record)


def _run_quarantine_probe(work_dir: Path, config: Config) -> dict[str, Any]:
    """Validate a mixed clean+corrupt batch through ``enforce_contract`` without polluting Silver."""
    sample_ndvi = _cast_string_views(read_delta_version(ndvi_table_path(work_dir)), SILVER_NDVI_ARROW)
    sample_focus = sample_ndvi.filter(pc.equal(sample_ndvi["year"], FOCUS_YEAR))
    clean_rows = sample_focus.slice(0, 36).to_pylist()
    if len(clean_rows) < 36:
        raise RuntimeError(f"Expected at least 36 Silver NDVI rows for quarantine probe, got {len(clean_rows)}")

    base = dict(clean_rows[0])
    corrupt_rows = [
        # 1. NDVI out of bounds
        {**base, "cell_id": 900_001, "ndvi": 1.75},
        # 2. Non-finite IEEE +Inf
        {**base, "cell_id": 900_002, "ndvi": float("inf")},
        # 3. Invalid pixel counts (valid_pixels > total_pixels)
        {**base, "cell_id": 900_003, "valid_pixels": 120, "total_pixels": 100, "masked_pixels": 0},
        # 4. Duplicate composite key matching clean_rows[0]
        dict(clean_rows[0]),
    ]
    probe_table = pa.Table.from_pylist(clean_rows + corrupt_rows, schema=SILVER_NDVI_ARROW)
    probe_run_id = f"quarantine_{make_run_id()}"

    valid_table, quarantine_table, dq_metrics = enforce_contract(
        probe_table,
        SILVER_NDVI_CONTRACT,
        data_root=work_dir,
        run_id=probe_run_id,
        year=FOCUS_YEAR,
        partition_key=f"year={FOCUS_YEAR}/quarantine_probe",
        max_quarantine_ratio=config.lakehouse.max_quarantine_ratio,
    )

    quarantine_file = (
        work_dir
        / "quarantine"
        / "silver"
        / "ndvi"
        / f"year={FOCUS_YEAR}"
        / f"run_id={probe_run_id}"
        / "part-00000.parquet"
    )
    persisted_rows = pq.read_table(quarantine_file).to_pylist() if quarantine_file.is_file() else []
    observed_reasons = {
        code for row in persisted_rows for code in str(row.get("quarantine_reason", "")).split(";") if code
    }
    expected_reasons = {
        REASON_NDVI_OUT_OF_BOUNDS,
        REASON_NON_FINITE_VALUE,
        REASON_INVALID_PIXEL_COUNTS,
        REASON_DUPLICATE_COMPOSITE_KEY,
    }

    return {
        "run_id": probe_run_id,
        "valid_rows": valid_table.num_rows,
        "quarantined_rows": quarantine_table.num_rows,
        "status": dq_metrics.status,
        "quarantine_file": str(quarantine_file),
        "quarantine_file_exists": quarantine_file.is_file(),
        "persisted_quarantine_rows": len(persisted_rows),
        "observed_reasons": sorted(observed_reasons),
        "all_expected_reasons_present": expected_reasons.issubset(observed_reasons),
    }


def _prefect_context():
    """Use an ephemeral Prefect test harness when no Prefect API URL is active."""
    if os.environ.get("PREFECT_API_URL"):
        return nullcontext()
    return prefect_test_harness()


def run_e2e(
    *,
    work_dir: Path | None = None,
    keep_artifacts: bool = False,
) -> dict[str, Any]:
    """Execute the full unmocked E2E lakehouse suite and return structured results."""
    started = time.perf_counter()
    if work_dir is not None:
        work_dir.mkdir(parents=True, exist_ok=True)
        ctx = nullcontext(str(work_dir.resolve()))
    elif keep_artifacts:
        ctx = nullcontext(mkdtemp(prefix="e2e_lakehouse_"))
    else:
        ctx = TemporaryDirectory(prefix="e2e_lakehouse_")

    with ctx as root_str:
        root = Path(root_str)
        cfg_path = _write_e2e_config(root)
        config = load_config(cfg_path)
        grid = _seed_worldcover_cache(root, config)

        with _prefect_context():
            # ------------------------------------------------------------------
            # 1. Slice 1: complete 2022 baseline + 2023 weeks 19-21
            # ------------------------------------------------------------------
            _stage_bronze_imagery_dates(root, grid, BASELINE_2022_DATES + SLICE_1_2023_DATES)
            _stage_bronze_weather(
                root,
                BASELINE_YEAR,
                date(BASELINE_YEAR, 5, 8),
                date(BASELINE_YEAR, 6, 5),
                heatwave_start=date(BASELINE_YEAR, 5, 24),
            )
            _stage_bronze_weather(
                root,
                FOCUS_YEAR,
                date(FOCUS_YEAR, 5, 8),
                date(FOCUS_YEAR, 5, 28),
            )
            orbit_run_1 = make_run_id()
            _write_silver_orbits(root, config, BASELINE_YEAR, BASELINE_2022_DATES, orbit_run_1)
            _write_silver_orbits(root, config, FOCUS_YEAR, SLICE_1_2023_DATES, orbit_run_1)

            slice1_flow = e2e_lakehouse_slice_flow(
                data_dir=str(root),
                config_path=str(cfg_path),
                years=[BASELINE_YEAR, FOCUS_YEAR],
                mode="incremental",
                build_cells=True,
                weather_years=[(BASELINE_YEAR, False), (FOCUS_YEAR, True)],
                ndvi_years=[BASELINE_YEAR, FOCUS_YEAR],
                force=False,
            )

            slice1_tables = _snapshot_all_tables(root)
            n_cells = slice1_tables["silver/cells"]["rows"]
            slice1_2022_ndvi = _table_snapshot(ndvi_table_path(root), SILVER_NDVI_CONTRACT, year_filter=BASELINE_YEAR)
            slice1_2023_w1_ndvi = _table_snapshot(
                ndvi_table_path(root),
                SILVER_NDVI_CONTRACT,
                year_filter=FOCUS_YEAR,
                dates_filter=set(SLICE_1_2023_DATES),
            )
            slice1_2022_weekly = _table_snapshot(
                weekly_table_path(root), GOLD_WEEKLY_NDVI_CONTRACT, year_filter=BASELINE_YEAR
            )
            slice1_2022_features = _table_snapshot(
                features_table_path(root), GOLD_CROP_STRESS_FEATURES_CONTRACT, year_filter=BASELINE_YEAR
            )
            slice1_ndvi_version = slice1_tables["silver/ndvi"]["version"]
            slice1_weather_gold_version = slice1_tables["gold/weekly_weather"]["version"]

            # ------------------------------------------------------------------
            # 2. Slice 2: non-overlapping 2023 week 22 dates + complete weather
            # ------------------------------------------------------------------
            _stage_bronze_imagery_dates(root, grid, SLICE_2_2023_DATES)
            _stage_bronze_weather(
                root,
                FOCUS_YEAR,
                date(FOCUS_YEAR, 5, 8),
                date(FOCUS_YEAR, 6, 5),
                heatwave_start=date(FOCUS_YEAR, 5, 30),
            )
            _write_silver_orbits(
                root,
                config,
                FOCUS_YEAR,
                SLICE_1_2023_DATES + SLICE_2_2023_DATES,
                make_run_id(),
            )

            slice2_flow = e2e_lakehouse_slice_flow(
                data_dir=str(root),
                config_path=str(cfg_path),
                years=[FOCUS_YEAR],
                mode="incremental",
                build_cells=False,
                weather_years=[(FOCUS_YEAR, False)],
                ndvi_dates=[day.isoformat() for day in SLICE_2_2023_DATES],
                force=False,
            )

            slice2_tables = _snapshot_all_tables(root)
            slice2_2022_ndvi = _table_snapshot(ndvi_table_path(root), SILVER_NDVI_CONTRACT, year_filter=BASELINE_YEAR)
            slice2_2023_w1_ndvi = _table_snapshot(
                ndvi_table_path(root),
                SILVER_NDVI_CONTRACT,
                year_filter=FOCUS_YEAR,
                dates_filter=set(SLICE_1_2023_DATES),
            )
            slice2_2023_w2_ndvi = _table_snapshot(
                ndvi_table_path(root),
                SILVER_NDVI_CONTRACT,
                year_filter=FOCUS_YEAR,
                dates_filter=set(SLICE_2_2023_DATES),
            )
            slice2_2022_weekly = _table_snapshot(
                weekly_table_path(root), GOLD_WEEKLY_NDVI_CONTRACT, year_filter=BASELINE_YEAR
            )
            slice2_2022_features = _table_snapshot(
                features_table_path(root), GOLD_CROP_STRESS_FEATURES_CONTRACT, year_filter=BASELINE_YEAR
            )

            # ------------------------------------------------------------------
            # 3. Replay Slice 1 (Run A) and Replay Slice 1 (Run B)
            # ------------------------------------------------------------------
            replay_a_flow = e2e_lakehouse_slice_flow(
                data_dir=str(root),
                config_path=str(cfg_path),
                years=[FOCUS_YEAR],
                mode="backfill",
                build_cells=False,
                weather_years=[],
                ndvi_dates=[day.isoformat() for day in SLICE_1_2023_DATES],
                force=True,
            )
            replay_a_tables = _snapshot_all_tables(root)

            replay_b_flow = e2e_lakehouse_slice_flow(
                data_dir=str(root),
                config_path=str(cfg_path),
                years=[FOCUS_YEAR],
                mode="backfill",
                build_cells=False,
                weather_years=[],
                ndvi_dates=[day.isoformat() for day in SLICE_1_2023_DATES],
                force=True,
            )
            replay_b_tables = _snapshot_all_tables(root)
            replay_b_2023_w2_ndvi = _table_snapshot(
                ndvi_table_path(root),
                SILVER_NDVI_CONTRACT,
                year_filter=FOCUS_YEAR,
                dates_filter=set(SLICE_2_2023_DATES),
            )

            # ------------------------------------------------------------------
            # 4. Time Travel check (executed BEFORE VACUUM deletes older files)
            # ------------------------------------------------------------------
            tt_ndvi_all = _table_snapshot(
                ndvi_table_path(root),
                SILVER_NDVI_CONTRACT,
                version=slice1_ndvi_version,
            )
            # Explicitly exercise string_view -> pa.string() casting before PyArrow .filter()
            tt_ndvi_raw = read_delta_version(ndvi_table_path(root), version=slice1_ndvi_version)
            tt_ndvi_casted = _cast_string_views(tt_ndvi_raw, SILVER_NDVI_ARROW)
            tt_ndvi_2023 = tt_ndvi_casted.filter(
                pc.and_(
                    pc.equal(tt_ndvi_casted["year"], FOCUS_YEAR),
                    pc.equal(tt_ndvi_casted["status"], "ok"),
                )
            )
            tt_weather_gold = _table_snapshot(
                weather_table_path_gold(root),
                GOLD_WEEKLY_WEATHER_CONTRACT,
                version=slice1_weather_gold_version,
            )

            # ------------------------------------------------------------------
            # 5. Quarantine & Audit probe (isolated Parquet quarantine, clean lake)
            # ------------------------------------------------------------------
            quarantine_probe = _run_quarantine_probe(root, config)
            post_quarantine_tables = _snapshot_all_tables(root)

            # ------------------------------------------------------------------
            # 6. Maintenance (OPTIMIZE + Z-ORDER + VACUUM + health summary)
            # ------------------------------------------------------------------
            maint_result = lakehouse_maintenance_flow(
                data_dir=str(root),
                config_path=str(cfg_path),
                retention_hours=0,
                dry_run_vacuum=False,
                enforce_retention_duration=False,
            )
            post_maint_tables = _snapshot_all_tables(root)

        # ----------------------------------------------------------------------
        # 7. Audit tables & zero-sidecar verification
        # ----------------------------------------------------------------------
        pipeline_runs = read_pipeline_runs(root).to_pylist()
        dq_audit_rows = read_dq_audit_log(root).to_pylist()
        sidecars = [str(p) for p in root.rglob("*.fingerprint.json")]
        bronze_delta_exists = is_delta_table(bronze.ingestion_log_path(root))

        # Check invariants strictly.
        def _same_counts_and_hashes(a: dict[str, dict[str, Any]], b: dict[str, dict[str, Any]]) -> bool:
            return all(a[k]["rows"] == b[k]["rows"] and a[k]["hash"] == b[k]["hash"] for k in a)

        def _zero_duplicates(snap: dict[str, dict[str, Any]]) -> bool:
            return all(info["duplicate_keys"] == 0 for info in snap.values())

        quarantine_audit_entries = [row for row in dq_audit_rows if row.get("run_id") == quarantine_probe["run_id"]]

        checks = {
            "bronze_delta_table_exists": bronze_delta_exists,
            "all_silver_and_gold_tables_populated": all(info["rows"] > 0 for info in slice2_tables.values()),
            "slice1_flow_ok": slice1_flow["status"] == "ok",
            "slice2_flow_ok": slice2_flow["status"] == "ok",
            "slice2_appended_exact_rows": (
                slice2_tables["silver/ndvi"]["rows"]
                == slice1_tables["silver/ndvi"]["rows"] + len(SLICE_2_2023_DATES) * n_cells
            ),
            "slice2_isolated_2022_ndvi": slice2_2022_ndvi["hash"] == slice1_2022_ndvi["hash"],
            "slice2_isolated_2023_slice1_ndvi": slice2_2023_w1_ndvi["hash"] == slice1_2023_w1_ndvi["hash"],
            "slice2_isolated_2022_gold_weekly": slice2_2022_weekly["hash"] == slice1_2022_weekly["hash"],
            "slice2_isolated_2022_gold_features": slice2_2022_features["hash"] == slice1_2022_features["hash"],
            "slice2_gold_weekly_weather_grew": (
                slice2_tables["gold/weekly_weather"]["rows"] == slice1_tables["gold/weekly_weather"]["rows"] + 1
            ),
            "replay_a_flow_ok": replay_a_flow["status"] == "ok",
            "replay_b_flow_ok": replay_b_flow["status"] == "ok",
            "replay_a_advanced_delta_versions": (
                replay_a_tables["silver/ndvi"]["version"] > slice2_tables["silver/ndvi"]["version"]
                and replay_a_tables["gold/crop_stress_features"]["version"]
                > slice2_tables["gold/crop_stress_features"]["version"]
            ),
            "replay_b_advanced_delta_versions": (
                replay_b_tables["silver/ndvi"]["version"] > replay_a_tables["silver/ndvi"]["version"]
                and replay_b_tables["gold/crop_stress_features"]["version"]
                > replay_a_tables["gold/crop_stress_features"]["version"]
            ),
            "replay_a_exact_counts_and_hashes": _same_counts_and_hashes(replay_a_tables, slice2_tables),
            "replay_b_exact_counts_and_hashes": _same_counts_and_hashes(replay_b_tables, slice2_tables),
            "replay_b_preserved_slice2_dates": replay_b_2023_w2_ndvi["hash"] == slice2_2023_w2_ndvi["hash"],
            "zero_duplicate_keys_after_replays": (
                _zero_duplicates(slice1_tables)
                and _zero_duplicates(slice2_tables)
                and _zero_duplicates(replay_a_tables)
                and _zero_duplicates(replay_b_tables)
            ),
            "time_travel_ndvi_matches_slice1": (
                tt_ndvi_all["rows"] == slice1_tables["silver/ndvi"]["rows"]
                and tt_ndvi_all["hash"] == slice1_tables["silver/ndvi"]["hash"]
                and tt_ndvi_2023.num_rows == len(SLICE_1_2023_DATES) * n_cells
            ),
            "time_travel_gold_weather_matches_slice1": (
                tt_weather_gold["rows"] == slice1_tables["gold/weekly_weather"]["rows"]
                and tt_weather_gold["rows"] < slice2_tables["gold/weekly_weather"]["rows"]
            ),
            "quarantine_isolated_bad_rows": (
                quarantine_probe["status"] == "quarantined"
                and quarantine_probe["valid_rows"] == 36
                and quarantine_probe["quarantined_rows"] == 4
                and quarantine_probe["quarantine_file_exists"]
                and quarantine_probe["persisted_quarantine_rows"] == 4
                and quarantine_probe["all_expected_reasons_present"]
            ),
            "quarantine_did_not_pollute_silver_or_gold": _same_counts_and_hashes(post_quarantine_tables, slice2_tables),
            "maintenance_flow_ok": (
                maint_result["status"] == "ok"
                and maint_result["optimize"]["silver/ndvi"]["z_order_columns"] == ["cell_id", "date"]
                and maint_result["optimize"]["gold/crop_stress_features"]["z_order_columns"]
                == ["cell_id", "week_start"]
            ),
            "maintenance_preserved_all_tables": _same_counts_and_hashes(post_maint_tables, slice2_tables),
            "audit_pipeline_runs_recorded": (
                len(pipeline_runs) >= 5 and all(row.get("status") == "ok" for row in pipeline_runs)
            ),
            "audit_dq_log_recorded_quarantine": (
                len(dq_audit_rows) > 0
                and len(quarantine_audit_entries) == 1
                and quarantine_audit_entries[0]["status"] == "quarantined"
                and int(quarantine_audit_entries[0]["quarantined_rows"]) == 4
            ),
            "zero_fingerprint_sidecars": len(sidecars) == 0,
        }
        failures = [name for name, passed in checks.items() if not passed]

        return {
            "status": "passed" if not failures else "failed",
            "work_dir": str(root),
            "kept_artifacts": bool(keep_artifacts or work_dir is not None),
            "elapsed_seconds": round(time.perf_counter() - started, 3),
            "kept_cells": n_cells,
            "slices": {
                "slice1_tables": slice1_tables,
                "slice2_tables": slice2_tables,
                "replay_a_tables": replay_a_tables,
                "replay_b_tables": replay_b_tables,
                "post_maintenance_tables": post_maint_tables,
            },
            "time_travel": {
                "silver_ndvi_version": slice1_ndvi_version,
                "silver_ndvi_historical_rows": tt_ndvi_all["rows"],
                "silver_ndvi_latest_rows": slice2_tables["silver/ndvi"]["rows"],
                "silver_ndvi_2023_filtered_rows": tt_ndvi_2023.num_rows,
                "gold_weekly_weather_version": slice1_weather_gold_version,
                "gold_weekly_weather_historical_rows": tt_weather_gold["rows"],
                "gold_weekly_weather_latest_rows": slice2_tables["gold/weekly_weather"]["rows"],
            },
            "quarantine": quarantine_probe,
            "audit": {
                "pipeline_runs_count": len(pipeline_runs),
                "pipeline_run_modes": [row.get("mode") for row in pipeline_runs],
                "dq_audit_log_count": len(dq_audit_rows),
                "sidecar_count": len(sidecars),
            },
            "checks": checks,
            "failures": failures,
        }


def _print_summary(report: dict[str, Any]) -> None:
    s2 = report["slices"]["slice2_tables"]
    tt = report["time_travel"]
    q = report["quarantine"]
    aud = report["audit"]
    lines = [
        "End-to-End Delta Lakehouse Verification",
        "=" * 74,
        f"Work dir: {report['work_dir']} | Elapsed: {report['elapsed_seconds']:.2f}s | Cells: {report['kept_cells']}",
        "-" * 74,
        f"{'Table':<34} {'Rows':>10} {'Dupes':>8} {'Version':>8} {'Hash (12)':>12}",
        "-" * 74,
    ]
    for name, info in report["slices"]["post_maintenance_tables"].items():
        lines.append(
            f"{name:<34} {info['rows']:>10,} {info['duplicate_keys']:>8} {info['version']:>8} {info['hash'][:12]:>12}"
        )
    lines.extend(
        [
            "-" * 74,
            f"Time Travel (silver/ndvi v{tt['silver_ndvi_version']}): "
            f"{tt['silver_ndvi_historical_rows']:,} historical rows vs {tt['silver_ndvi_latest_rows']:,} latest",
            f"Quarantine probe: {q['quarantined_rows']} quarantined / {q['valid_rows']} valid "
            f"(reasons: {', '.join(q['observed_reasons'])})",
            f"Audit tables: pipeline_runs={aud['pipeline_runs_count']}, "
            f"dq_audit_log={aud['dq_audit_log_count']}, sidecars={aud['sidecar_count']}",
            f"Checks passed: {sum(report['checks'].values())}/{len(report['checks'])} | "
            f"Status: {report['status'].upper()} (gold features rows={s2['gold/crop_stress_features']['rows']:,})",
            "=" * 74,
        ]
    )
    print("\n".join(lines))
    if report["failures"]:
        print(f"FAILED CHECKS: {', '.join(report['failures'])}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Optional working directory (defaults to an isolated TemporaryDirectory)",
    )
    parser.add_argument(
        "--keep-artifacts",
        action="store_true",
        help="Preserve the temporary working directory after completion",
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
    report = run_e2e(work_dir=args.work_dir, keep_artifacts=args.keep_artifacts)
    _print_summary(report)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
