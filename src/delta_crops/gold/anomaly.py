"""Leave-one-year-out robust NDVI anomaly in partitioned Delta Lake (``gold/ndvi_anomaly``).

The baseline for a cell and ISO week is the median and MAD of the same ISO week
across the other complete seasons (all weather days present) whose weekly status
is ``ok``. An incomplete season never enters another year's baseline.
"""

from __future__ import annotations

import time
from pathlib import Path

from delta_crops.config import Config, require_gold
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import GOLD_NDVI_ANOMALY_ARROW, GOLD_NDVI_ANOMALY_CONTRACT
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
from delta_crops.gold.as_of import complete_years
from delta_crops.gold.weekly import anomaly_table_path, gold_config_hash, weekly_table_path

ANOMALY_SCHEMA = GOLD_NDVI_ANOMALY_ARROW


def _anomaly_input_hash(
    root: Path,
    config: Config,
    year: int,
    complete: tuple[int, ...],
) -> str:
    weekly_dir = weekly_table_path(root)
    pool = [item for item in complete if item != year]
    return canonical_hash(
        {
            "contract_version": GOLD_NDVI_ANOMALY_CONTRACT.contract_version,
            "year": year,
            "config_hash": gold_config_hash(config),
            "complete_years": list(complete),
            "baseline_years": pool,
            "current_weekly_files": partition_file_uris(weekly_dir, f"year={year}/"),
            "baseline_weekly_files": {str(item): partition_file_uris(weekly_dir, f"year={item}/") for item in pool},
        }
    )


def _existing_year_counts(con, target: Path) -> dict[int, int]:
    if not is_delta_table(target):
        return {}
    scan = delta_scan_sql(target)
    rows = con.execute(f"SELECT year, count(*) FROM {scan} GROUP BY year").fetchall()
    return {int(yr): int(cnt) for yr, cnt in rows if yr is not None}


def build_anomaly(
    root: Path,
    config: Config,
    years: list[int] | None = None,
    force: bool = False,
    run_id: str | None = None,
) -> dict:
    """Build ``gold/ndvi_anomaly`` partitioned Delta table (``year``, ``zone``)."""
    gold = require_gold(config)
    selected_years = list(years or config.seasons.years)
    weekly_dir = weekly_table_path(root)
    target = anomaly_table_path(root)

    if not is_delta_table(weekly_dir):
        raise FileNotFoundError(f"missing gold/weekly_ndvi Delta table: {weekly_dir}")

    complete = tuple(sorted(complete_years(root, config, config.seasons.years)))
    if complete:
        baseline_filter = "AND year IN (" + ", ".join(str(int(y)) for y in complete) + ")"
    else:
        baseline_filter = "AND FALSE"

    resolved_run_id = run_id or make_run_id()
    committed = latest_commit_metadata(target, "year")
    summary: dict = {
        "table": "ndvi_anomaly",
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
        existing_counts = _existing_year_counts(con, target)

        for year in selected_years:
            cur_rows = int(con.execute(f"SELECT count(*) FROM {weekly_scan} WHERE year = {int(year)}").fetchall()[0][0])
            if not cur_rows:
                raise ValueError(f"no weekly_ndvi rows for {year}; build weekly_ndvi first")

            current_hash = _anomaly_input_hash(root, config, year, complete)
            stored_meta = committed.get(str(year))
            stored_hash = stored_meta.get("input_hash") if stored_meta is not None else None
            build_reason: str | None = None

            if not force and existing_counts.get(year) == cur_rows:
                if stored_hash == current_hash:
                    summary["skipped"] += 1
                    summary["years"].append(
                        dict(
                            year=year,
                            rows=cur_rows,
                            status="skipped",
                            skipped=True,
                            complete=year in complete,
                        )
                    )
                    continue
                build_reason = "input changed"

            min_years = int(gold.min_baseline_years)
            query = f"""
            WITH all_weeks AS (
                SELECT cell_id, year, iso_week, zone, week_start, ndvi_mean, status
                FROM {weekly_scan}
            ),
            base_rows AS (
                SELECT cell_id, iso_week, year, ndvi_mean
                FROM all_weeks
                WHERE year <> {int(year)}
                  {baseline_filter}
                  AND status = 'ok'
                  AND ndvi_mean IS NOT NULL
            ),
            base_med AS (
                SELECT
                    cell_id,
                    iso_week,
                    count(DISTINCT year) AS n_years,
                    median(ndvi_mean) AS bmed
                FROM base_rows
                GROUP BY 1, 2
            ),
            base AS (
                SELECT
                    m.cell_id,
                    m.iso_week,
                    m.n_years,
                    m.bmed AS baseline_median,
                    median(abs(r.ndvi_mean - m.bmed)) AS baseline_mad
                FROM base_med m
                JOIN base_rows r USING (cell_id, iso_week)
                GROUP BY 1, 2, 3, 4
            ),
            cur AS (
                SELECT * FROM all_weeks WHERE year = {int(year)}
            )
            SELECT
                CAST(c.cell_id AS INTEGER) AS cell_id,
                CAST(c.year AS INTEGER) AS year,
                CAST(c.iso_week AS SMALLINT) AS iso_week,
                CAST(c.zone AS VARCHAR) AS zone,
                CAST(c.week_start AS DATE) AS week_start,
                CAST(c.ndvi_mean AS REAL) AS ndvi_mean,
                CAST(b.baseline_median AS REAL) AS baseline_median,
                CAST(b.baseline_mad AS REAL) AS baseline_mad,
                CAST(
                    CASE
                        WHEN c.status = 'ok' AND coalesce(b.n_years, 0) >= {min_years}
                        THEN c.ndvi_mean - b.baseline_median
                        ELSE NULL
                    END AS REAL
                ) AS anomaly,
                CAST(
                    CASE
                        WHEN c.status = 'ok'
                             AND coalesce(b.n_years, 0) >= {min_years}
                             AND b.baseline_mad > 0
                        THEN (c.ndvi_mean - b.baseline_median) / (1.4826 * b.baseline_mad)
                        ELSE NULL
                    END AS REAL
                ) AS robust_zscore,
                CAST(coalesce(b.n_years, 0) AS SMALLINT) AS n_baseline_years,
                CAST(
                    CASE
                        WHEN c.status <> 'ok' THEN c.status
                        WHEN coalesce(b.n_years, 0) < {min_years} THEN 'no_baseline'
                        ELSE 'ok'
                    END AS VARCHAR
                ) AS status
            FROM cur c
            LEFT JOIN base b USING (cell_id, iso_week)
            ORDER BY c.cell_id, c.week_start
            """
            arrow_table = con.sql(query).to_arrow_table().cast(GOLD_NDVI_ANOMALY_ARROW)
            if arrow_table.num_rows != cur_rows:
                raise ValueError(f"{year}: computed {arrow_table.num_rows} anomaly rows, expected {cur_rows}")

            valid_table, _, dq_metrics = enforce_contract(
                arrow_table,
                GOLD_NDVI_ANOMALY_CONTRACT,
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
                    schema=GOLD_NDVI_ANOMALY_ARROW,
                    run_id=resolved_run_id,
                    contract_version=GOLD_NDVI_ANOMALY_CONTRACT.contract_version,
                    metadata={"year": str(year), "input_hash": current_hash},
                )
                existing_counts[year] = valid_table.num_rows

            if build_reason == "input changed":
                summary["rebuilt_due_to_input_change"] += 1
                year_status = "rebuilt_due_to_input_change"
            else:
                summary["built"] += 1
                year_status = "built"
            summary["years"].append(
                dict(
                    year=year,
                    rows=valid_table.num_rows,
                    skipped=False,
                    status=year_status,
                    complete=year in complete,
                )
            )
    finally:
        con.close()
    summary["seconds"] = round(time.perf_counter() - started, 2)
    return summary
