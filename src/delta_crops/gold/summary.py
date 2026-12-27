"""Pure-SQL regional seasonal KPI mart (``gold/regional_seasonal_summary``).

Aggregates weekly NDVI, anomaly stress shares, coverage, and heatwave exposure
per ``(year, zone, iso_week, is_cropland)`` directly in out-of-core DuckDB SQL
via ``delta_scan`` and commits to partitioned Delta Lake (partitioned by ``year``).
"""

from __future__ import annotations

import time
from pathlib import Path

from delta_crops.config import Config, require_gold
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import (
    GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW,
    GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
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
    gold_config_hash,
    summary_table_path,
    weather_table_path_gold,
    weekly_table_path,
)
from delta_crops.transform.cells import cells_path

SUMMARY_SCHEMA = GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW

#: Robust z-score / absolute anomaly thresholds flagging a stressed cropland cell-week.
STRESS_ROBUST_Z_THRESHOLD = -1.5
STRESS_ANOMALY_FALLBACK_THRESHOLD = -0.05


def _summary_input_hash(root: Path, config: Config, year: int) -> str:
    return canonical_hash(
        {
            "contract_version": GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT.contract_version,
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


def build_regional_seasonal_summary(
    root: Path,
    config: Config,
    years: list[int] | None = None,
    force: bool = False,
    run_id: str | None = None,
) -> dict:
    """Build ``gold/regional_seasonal_summary`` partitioned Delta table (``year``)."""
    require_gold(config)
    selected_years = list(years or config.seasons.years)
    weekly_dir = weekly_table_path(root)
    anomaly_dir = anomaly_table_path(root)
    weather_dir = weather_table_path_gold(root)
    cells_dir = cells_path(root)
    target = summary_table_path(root)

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
        "table": "regional_seasonal_summary",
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

            current_hash = _summary_input_hash(root, config, year)
            stored_meta = committed.get(str(year))
            stored_hash = stored_meta.get("input_hash") if stored_meta is not None else None
            build_reason: str | None = None

            if not force and existing_counts.get(year, 0) > 0:
                if stored_hash == current_hash:
                    summary["skipped"] += 1
                    summary["years"].append(dict(year=year, rows=existing_counts[year], status="skipped", skipped=True))
                    continue
                build_reason = "input changed"

            if weather_scan is not None:
                wx_cte = f"""
                wx AS (
                    SELECT year, iso_week, heatwave_days
                    FROM {weather_scan}
                    WHERE year = {int(year)}
                )"""
            else:
                wx_cte = """
                wx AS (
                    SELECT
                        CAST(NULL AS INTEGER) AS year,
                        CAST(NULL AS SMALLINT) AS iso_week,
                        CAST(NULL AS SMALLINT) AS heatwave_days
                    WHERE FALSE
                )"""

            query = f"""
            WITH joined AS (
                SELECT
                    w.year,
                    w.zone,
                    w.iso_week,
                    coalesce(c.is_cropland, FALSE) AS is_cropland,
                    w.week_start,
                    w.status AS weekly_status,
                    w.ndvi_mean,
                    a.status AS anomaly_status,
                    a.anomaly,
                    a.robust_zscore
                FROM {weekly_scan} w
                JOIN {cells_scan} c ON c.cell_id = w.cell_id
                LEFT JOIN (
                    SELECT cell_id, year, iso_week, status, anomaly, robust_zscore
                    FROM {anomaly_scan}
                    WHERE year = {int(year)}
                ) a
                  ON a.cell_id = w.cell_id AND a.year = w.year AND a.iso_week = w.iso_week
                WHERE w.year = {int(year)}
            ),
            agg AS (
                SELECT
                    year,
                    zone,
                    iso_week,
                    is_cropland,
                    min(week_start) AS week_start,
                    count(*) FILTER (WHERE weekly_status = 'ok') AS active_cells,
                    count(*) AS total_cells,
                    avg(ndvi_mean) FILTER (WHERE weekly_status = 'ok') AS ndvi_mean,
                    quantile_cont(ndvi_mean, 0.10) FILTER (WHERE weekly_status = 'ok') AS ndvi_p10,
                    quantile_cont(ndvi_mean, 0.50) FILTER (WHERE weekly_status = 'ok') AS ndvi_p50,
                    quantile_cont(ndvi_mean, 0.90) FILTER (WHERE weekly_status = 'ok') AS ndvi_p90,
                    count(*) FILTER (WHERE anomaly_status = 'ok') AS anomaly_ok_cells,
                    count(*) FILTER (
                        WHERE anomaly_status = 'ok'
                          AND (
                              robust_zscore <= {STRESS_ROBUST_Z_THRESHOLD}
                              OR (robust_zscore IS NULL AND anomaly <= {STRESS_ANOMALY_FALLBACK_THRESHOLD})
                          )
                    ) AS stressed_cells
                FROM joined
                GROUP BY 1, 2, 3, 4
            ),
            {wx_cte}
            SELECT
                CAST(agg.year AS INTEGER) AS year,
                CAST(agg.zone AS VARCHAR) AS zone,
                CAST(agg.iso_week AS SMALLINT) AS iso_week,
                CAST(agg.is_cropland AS BOOLEAN) AS is_cropland,
                CAST(agg.week_start AS DATE) AS week_start,
                CAST(agg.active_cells AS INTEGER) AS active_cells,
                CAST(agg.total_cells AS INTEGER) AS total_cells,
                CAST(
                    CASE
                        WHEN agg.total_cells > 0
                        THEN least(100.0, greatest(0.0, 100.0 * agg.active_cells / agg.total_cells))
                        ELSE 0.0
                    END AS REAL
                ) AS coverage_pct,
                CAST(agg.ndvi_mean AS REAL) AS ndvi_mean,
                CAST(agg.ndvi_p10 AS REAL) AS ndvi_p10,
                CAST(agg.ndvi_p50 AS REAL) AS ndvi_p50,
                CAST(agg.ndvi_p90 AS REAL) AS ndvi_p90,
                CAST(
                    CASE
                        WHEN agg.is_cropland AND agg.anomaly_ok_cells > 0
                        THEN least(100.0, greatest(0.0, 100.0 * agg.stressed_cells / agg.anomaly_ok_cells))
                        ELSE NULL
                    END AS REAL
                ) AS stressed_cropland_pct,
                CAST(wx.heatwave_days AS SMALLINT) AS heatwave_days
            FROM agg
            LEFT JOIN wx ON wx.year = agg.year AND wx.iso_week = agg.iso_week
            ORDER BY agg.year, agg.zone, agg.iso_week, agg.is_cropland
            """
            arrow_table = con.sql(query).to_arrow_table().cast(GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW)

            valid_table, _, dq_metrics = enforce_contract(
                arrow_table,
                GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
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
                    partition_by=["year"],
                    schema=GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW,
                    run_id=resolved_run_id,
                    contract_version=GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT.contract_version,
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
