"""Pure-SQL analytical and geospatial feature mart (``gold/crop_stress_features``).

Joins ``gold/weekly_ndvi``, ``gold/ndvi_anomaly``, ``gold/weekly_weather``, and
``silver/cells`` inside out-of-core DuckDB SQL using ``delta_scan`` to produce
strictly causal rolling NDVI lags/slopes, lagged anomalies, cumulative weather
stress exposure, and cell spatial metadata. Contains zero ML model code.
"""

from __future__ import annotations

import time
from pathlib import Path

from delta_crops.config import Config, require_gold
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import (
    GOLD_CROP_STRESS_FEATURES_ARROW,
    GOLD_CROP_STRESS_FEATURES_CONTRACT,
)
from delta_crops.engine.delta_io import (
    canonical_hash,
    delta_scan_sql,
    is_delta_table,
    latest_commit_metadata,
    make_run_id,
    partition_file_uris,
    write_delta_replace_where,
)
from delta_crops.engine.duckdb_engine import open_lakehouse_duckdb
from delta_crops.gold.weekly import (
    anomaly_table_path,
    features_table_path,
    gold_config_hash,
    weather_table_path_gold,
    weekly_table_path,
)
from delta_crops.transform.cells import cells_path

FEATURES_SCHEMA = GOLD_CROP_STRESS_FEATURES_ARROW


def _features_input_hash(root: Path, config: Config, year: int) -> str:
    return canonical_hash(
        {
            "contract_version": GOLD_CROP_STRESS_FEATURES_CONTRACT.contract_version,
            "year": year,
            "config_hash": gold_config_hash(config),
            "cells_files": partition_file_uris(cells_path(root)),
            "weekly_files": partition_file_uris(weekly_table_path(root), f"year={year}/"),
            "anomaly_files": partition_file_uris(anomaly_table_path(root), f"year={year}/"),
            "weather_files": partition_file_uris(weather_table_path_gold(root), f"year={year}/"),
        }
    )


def _existing_year_counts(con, target: Path) -> dict[int, int]:
    if not is_delta_table(target):
        return {}
    scan = delta_scan_sql(target)
    rows = con.execute(f"SELECT year, count(*) FROM {scan} GROUP BY year").fetchall()
    return {int(yr): int(cnt) for yr, cnt in rows if yr is not None}


def build_crop_stress_features(
    root: Path,
    config: Config,
    years: list[int] | None = None,
    force: bool = False,
    run_id: str | None = None,
) -> dict:
    """Build ``gold/crop_stress_features`` partitioned Delta table (``year``, ``zone``)."""
    require_gold(config)
    selected_years = list(years or config.seasons.years)
    weekly_dir = weekly_table_path(root)
    anomaly_dir = anomaly_table_path(root)
    weather_dir = weather_table_path_gold(root)
    cells_dir = cells_path(root)
    target = features_table_path(root)

    if not is_delta_table(weekly_dir):
        raise FileNotFoundError(f"missing gold/weekly_ndvi Delta table: {weekly_dir}")
    if not is_delta_table(anomaly_dir):
        raise FileNotFoundError(f"missing gold/ndvi_anomaly Delta table: {anomaly_dir}")
    if not is_delta_table(cells_dir):
        raise FileNotFoundError(f"missing silver/cells Delta table: {cells_dir}")

    has_weather = is_delta_table(weather_dir)
    resolved_run_id = run_id or make_run_id()
    committed = latest_commit_metadata(target, "year")
    summary: dict = {
        "table": "crop_stress_features",
        "years": [],
        "errors": [],
        "built": 0,
        "skipped": 0,
        "rebuilt_due_to_input_change": 0,
        "unfingerprinted": 0,
        "adopted": 0,
        "quarantined_rows": 0,
        "failed": 0,
        "seconds": 0.0,
    }
    started = time.perf_counter()
    con = open_lakehouse_duckdb(config, root, load_delta=True)
    try:
        weekly_scan = delta_scan_sql(weekly_dir)
        anomaly_scan = delta_scan_sql(anomaly_dir)
        cells_scan = delta_scan_sql(cells_dir)
        weather_scan = delta_scan_sql(weather_dir) if has_weather else None
        existing_counts = _existing_year_counts(con, target)

        for year in selected_years:
            cur_rows = int(con.execute(f"SELECT count(*) FROM {weekly_scan} WHERE year = {int(year)}").fetchall()[0][0])
            if not cur_rows:
                raise ValueError(f"no weekly_ndvi rows for {year}; build weekly_ndvi first")

            current_hash = _features_input_hash(root, config, year)
            stored_meta = committed.get(str(year))
            stored_hash = stored_meta.get("input_hash") if stored_meta is not None else None
            build_reason: str | None = None

            if not force and existing_counts.get(year) == cur_rows:
                if stored_hash == current_hash:
                    summary["skipped"] += 1
                    summary["years"].append(dict(year=year, rows=cur_rows, status="skipped", skipped=True))
                    continue
                build_reason = "input changed"

            if weather_scan is not None:
                wx_cte = f"""
                wx AS (
                    SELECT
                        year,
                        iso_week,
                        CAST(
                            sum(heatwave_days) OVER (
                                PARTITION BY year ORDER BY iso_week
                                ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                            ) AS SMALLINT
                        ) AS heatwave_days_2w,
                        CAST(
                            sum(heatwave_days) OVER (
                                PARTITION BY year ORDER BY iso_week
                                ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
                            ) AS SMALLINT
                        ) AS heatwave_days_4w,
                        CAST(
                            max(vpd_kpa_max) OVER (
                                PARTITION BY year ORDER BY iso_week
                                ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                            ) AS REAL
                        ) AS vpd_kpa_max_2w,
                        CAST(
                            sum(et0_sum_mm) OVER (
                                PARTITION BY year ORDER BY iso_week
                                ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                            ) AS REAL
                        ) AS et0_sum_2w_mm
                    FROM {weather_scan}
                    WHERE year = {int(year)}
                )"""
            else:
                wx_cte = """
                wx AS (
                    SELECT
                        CAST(NULL AS INTEGER) AS year,
                        CAST(NULL AS SMALLINT) AS iso_week,
                        CAST(NULL AS SMALLINT) AS heatwave_days_2w,
                        CAST(NULL AS SMALLINT) AS heatwave_days_4w,
                        CAST(NULL AS REAL) AS vpd_kpa_max_2w,
                        CAST(NULL AS REAL) AS et0_sum_2w_mm
                    WHERE FALSE
                )"""

            query = f"""
            WITH wk AS (
                SELECT
                    w.cell_id,
                    w.year,
                    w.iso_week,
                    w.zone,
                    w.week_start,
                    w.ndvi_mean,
                    a.anomaly
                FROM {weekly_scan} w
                LEFT JOIN (
                    SELECT cell_id, year, iso_week, anomaly
                    FROM {anomaly_scan}
                    WHERE year = {int(year)}
                ) a
                  ON a.cell_id = w.cell_id AND a.year = w.year AND a.iso_week = w.iso_week
                WHERE w.year = {int(year)}
            ),
            lagged AS (
                SELECT
                    cell_id,
                    year,
                    iso_week,
                    zone,
                    week_start,
                    ndvi_mean,
                    lag(ndvi_mean, 1) OVER (PARTITION BY cell_id ORDER BY iso_week) AS ndvi_lag_1w,
                    lag(ndvi_mean, 2) OVER (PARTITION BY cell_id ORDER BY iso_week) AS ndvi_lag_2w,
                    lag(ndvi_mean, 4) OVER (PARTITION BY cell_id ORDER BY iso_week) AS ndvi_lag_4w,
                    avg(ndvi_mean) OVER (
                        PARTITION BY cell_id ORDER BY iso_week
                        ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING
                    ) AS ndvi_roll_2w,
                    avg(ndvi_mean) OVER (
                        PARTITION BY cell_id ORDER BY iso_week
                        ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING
                    ) AS ndvi_roll_4w,
                    lag(anomaly, 1) OVER (PARTITION BY cell_id ORDER BY iso_week) AS anomaly_lag_1w
                FROM wk
            ),
            {wx_cte}
            SELECT
                CAST(l.cell_id AS INTEGER) AS cell_id,
                CAST(l.year AS INTEGER) AS year,
                CAST(l.iso_week AS SMALLINT) AS iso_week,
                CAST(l.zone AS VARCHAR) AS zone,
                CAST(l.week_start AS DATE) AS week_start,
                CAST(l.ndvi_mean AS REAL) AS ndvi_mean,
                CAST(l.ndvi_lag_1w AS REAL) AS ndvi_lag_1w,
                CAST(l.ndvi_roll_2w AS REAL) AS ndvi_roll_2w,
                CAST(l.ndvi_roll_4w AS REAL) AS ndvi_roll_4w,
                CAST(
                    CASE
                        WHEN l.ndvi_lag_1w IS NOT NULL AND l.ndvi_lag_2w IS NOT NULL
                        THEN l.ndvi_lag_1w - l.ndvi_lag_2w
                        ELSE NULL
                    END AS REAL
                ) AS ndvi_slope_2w,
                CAST(
                    CASE
                        WHEN l.ndvi_lag_1w IS NOT NULL AND l.ndvi_lag_4w IS NOT NULL
                        THEN (l.ndvi_lag_1w - l.ndvi_lag_4w) / 3.0
                        ELSE NULL
                    END AS REAL
                ) AS ndvi_slope_4w,
                CAST(l.anomaly_lag_1w AS REAL) AS anomaly_lag_1w,
                CAST(wx.heatwave_days_2w AS SMALLINT) AS heatwave_days_2w,
                CAST(wx.heatwave_days_4w AS SMALLINT) AS heatwave_days_4w,
                CAST(wx.vpd_kpa_max_2w AS REAL) AS vpd_kpa_max_2w,
                CAST(wx.et0_sum_2w_mm AS REAL) AS et0_sum_2w_mm,
                CAST(c.cropland_share AS REAL) AS cropland_share,
                CAST(c.is_cropland AS BOOLEAN) AS is_cropland,
                CAST(c.block_5km_id AS INTEGER) AS block_5km_id,
                CAST(c.lon AS DOUBLE) AS lon,
                CAST(c.lat AS DOUBLE) AS lat
            FROM lagged l
            JOIN {cells_scan} c ON c.cell_id = l.cell_id
            LEFT JOIN wx ON wx.year = l.year AND wx.iso_week = l.iso_week
            ORDER BY l.cell_id, l.week_start
            """
            arrow_table = con.sql(query).to_arrow_table().cast(GOLD_CROP_STRESS_FEATURES_ARROW)
            if arrow_table.num_rows != cur_rows:
                raise ValueError(f"{year}: computed {arrow_table.num_rows} feature rows, expected {cur_rows}")

            valid_table, _, dq_metrics = enforce_contract(
                arrow_table,
                GOLD_CROP_STRESS_FEATURES_CONTRACT,
                data_root=root,
                run_id=resolved_run_id,
                year=year,
                partition_key=f"year={year}",
                max_quarantine_ratio=config.lakehouse.max_quarantine_ratio,
            )
            summary["quarantined_rows"] += dq_metrics.quarantined_rows

            if valid_table.num_rows > 0:
                write_delta_replace_where(
                    target,
                    valid_table,
                    predicate=f"year = {int(year)}",
                    partition_by=["year", "zone"],
                    schema=GOLD_CROP_STRESS_FEATURES_ARROW,
                    run_id=resolved_run_id,
                    contract_version=GOLD_CROP_STRESS_FEATURES_CONTRACT.contract_version,
                    metadata={"year": str(year), "input_hash": current_hash},
                )
                existing_counts[year] = valid_table.num_rows

            if build_reason == "input changed":
                summary["rebuilt_due_to_input_change"] += 1
                year_status = "rebuilt_due_to_input_change"
            else:
                summary["built"] += 1
                year_status = "built"
            summary["years"].append(dict(year=year, rows=valid_table.num_rows, skipped=False, status=year_status))
    finally:
        con.close()
    summary["seconds"] = round(time.perf_counter() - started, 2)
    return summary
