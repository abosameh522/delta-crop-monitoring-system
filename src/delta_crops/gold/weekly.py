"""Weekly NDVI per 100 m cell in partitioned Delta Lake (``gold/weekly_ndvi``).

One row per ``(cell_id, year, iso_week)`` for every kept cell and configured ISO
week, so a missing week is an explicit NULL plus a status, never an absent row
and never a filled value. Week = ISO Monday-Sunday.
"""

from __future__ import annotations

import time
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa

from delta_crops.config import Config, require_gold
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import GOLD_WEEKLY_NDVI_ARROW, GOLD_WEEKLY_NDVI_CONTRACT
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
from delta_crops.gold.as_of import season_states
from delta_crops.gold.orbits import orbits_table_path
from delta_crops.transform.cells import cells_path
from delta_crops.transform.silver import ndvi_table_path
from delta_crops.transform.weather import weather_table_path

WEEKLY_SCHEMA = GOLD_WEEKLY_NDVI_ARROW

#: One status rule, used by the build SQL and rendered by the tests.
STATUS_CASE = (
    "CASE WHEN coalesce({n_obs}, 0) < {min_obs} THEN 'insufficient_observations' "
    "WHEN {masked} > {max_masked} THEN 'too_cloudy' ELSE 'ok' END"
)

#: A weekly value exists only when the week passes both gates; otherwise NULL.
OK_CASE = "coalesce({n_obs}, 0) >= {min_obs} AND {masked} <= {max_masked}"


def iso_week_start(day: date) -> date:
    """Monday of the ISO week containing ``day``."""
    return day - timedelta(days=day.weekday())


def season_weeks(year: int, first: int, last: int) -> list[date]:
    """Sorted Monday starts of ISO weeks ``first``..``last`` inside one season."""
    start = date(year, 5, 1)
    end = date(year, 9, 30)
    weeks: set[date] = set()
    day = start
    while day <= end:
        if first <= day.isocalendar().week <= last:
            weeks.add(iso_week_start(day))
        day += timedelta(days=1)
    return sorted(weeks)


def weekly_table_path(root: Path) -> Path:
    """Delta Lake table path for ``data/gold/weekly_ndvi``."""
    return root / "gold" / "weekly_ndvi"


def anomaly_table_path(root: Path) -> Path:
    """Delta Lake table path for ``data/gold/ndvi_anomaly``."""
    return root / "gold" / "ndvi_anomaly"


def weather_table_path_gold(root: Path) -> Path:
    """Delta Lake table path for ``data/gold/weekly_weather``."""
    return root / "gold" / "weekly_weather"


def features_table_path(root: Path) -> Path:
    """Delta Lake table path for ``data/gold/crop_stress_features``."""
    return root / "gold" / "crop_stress_features"


def summary_table_path(root: Path) -> Path:
    """Delta Lake table path for ``data/gold/regional_seasonal_summary``."""
    return root / "gold" / "regional_seasonal_summary"


def gold_config_hash(config: Config) -> str:
    """Stable hash of season and Gold aggregation rules."""
    gold = require_gold(config)
    return canonical_hash(
        {
            "seasons": {
                "window": [config.seasons.window_start, config.seasons.window_end],
                "years": list(config.seasons.years),
            },
            "gold": {
                "week_first": gold.week_first,
                "week_last": gold.week_last,
                "min_observations": gold.min_observations,
                "max_masked_pct": gold.max_masked_pct,
                "min_baseline_years": gold.min_baseline_years,
                "heatwave": asdict(gold.heatwave),
                "max_gate_null_pct": gold.max_gate_null_pct,
            },
        }
    )


def _weekly_input_hash(root: Path, config: Config, year: int, as_of: date | None) -> str:
    return canonical_hash(
        {
            "contract_version": GOLD_WEEKLY_NDVI_CONTRACT.contract_version,
            "year": year,
            "as_of": as_of.isoformat() if as_of is not None else None,
            "config_hash": gold_config_hash(config),
            "cells_files": partition_file_uris(cells_path(root)),
            "ndvi_files": partition_file_uris(ndvi_table_path(root), f"year={year}/"),
            "weather_files": partition_file_uris(weather_table_path(root), f"year={year}/"),
            "orbits_files": partition_file_uris(orbits_table_path(root), f"year={year}/"),
        }
    )


def _existing_year_counts(con, target: Path) -> dict[int, int]:
    if not is_delta_table(target):
        return {}
    scan = delta_scan_sql(target)
    rows = con.execute(f"SELECT year, count(*) FROM {scan} GROUP BY year").fetchall()
    return {int(yr): int(cnt) for yr, cnt in rows if yr is not None}


def build_weekly_ndvi(
    root: Path,
    config: Config,
    years: list[int] | None = None,
    force: bool = False,
    run_id: str | None = None,
) -> dict:
    """Build ``gold/weekly_ndvi`` partitioned Delta table (``year``, ``zone``)."""
    gold = require_gold(config)
    selected_years = list(years or config.seasons.years)
    cells_dir = cells_path(root)
    ndvi_dir = ndvi_table_path(root)
    orbits_dir = orbits_table_path(root)
    target = weekly_table_path(root)

    if not is_delta_table(cells_dir):
        raise FileNotFoundError(f"missing silver/cells Delta table: {cells_dir}")
    if not is_delta_table(ndvi_dir):
        raise FileNotFoundError(f"missing silver/ndvi Delta table: {ndvi_dir}")
    if not is_delta_table(orbits_dir):
        raise FileNotFoundError(
            f"missing silver/orbits Delta table {orbits_dir}; run `python -m delta_crops.gold.cli orbits` first"
        )

    resolved_run_id = run_id or make_run_id()
    committed = latest_commit_metadata(target, "year")
    summary: dict = {
        "table": "weekly_ndvi",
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
        cells_scan = delta_scan_sql(cells_dir)
        ndvi_scan = delta_scan_sql(ndvi_dir)
        orbits_scan = delta_scan_sql(orbits_dir)

        kept = int(con.execute(f"SELECT count(*) FROM {cells_scan}").fetchall()[0][0])
        if not kept:
            raise ValueError("silver/cells is empty")

        conflicts = int(
            con.execute(
                f"SELECT count(*) FROM (SELECT date FROM {orbits_scan} GROUP BY date "
                f"HAVING count(DISTINCT relative_orbit) > 1)"
            ).fetchall()[0][0]
        )
        if conflicts:
            raise ValueError(f"{conflicts} dates carry more than one relative orbit in {orbits_dir}")

        existing_counts = _existing_year_counts(con, target)
        states = season_states(root, config, selected_years)

        for year in selected_years:
            state = states[year]
            weeks = season_weeks(year, gold.week_first, gold.week_last)
            expected = kept * len(weeks)
            current_hash = _weekly_input_hash(root, config, year, state.as_of)
            stored_meta = committed.get(str(year))
            stored_hash = stored_meta.get("input_hash") if stored_meta is not None else None
            build_reason: str | None = None

            if not force and existing_counts.get(year) == expected:
                if stored_hash == current_hash:
                    summary["skipped"] += 1
                    summary["years"].append(
                        dict(
                            year=year,
                            rows=expected,
                            status="skipped",
                            skipped=True,
                            as_of=state.as_of,
                            complete=state.complete,
                        )
                    )
                    continue
                build_reason = "input changed"

            started_year = time.perf_counter()
            week_table = pa.table(
                {
                    "week_start": pa.array(weeks, pa.date32()),
                    "iso_week": pa.array([w.isocalendar().week for w in weeks], pa.int16()),
                }
            )
            con.register("season_weeks_rel", week_table)

            as_of = state.as_of
            if as_of is None:
                status_expr = "'not_yet_observed'"
                ok_expr = "FALSE"
            else:
                observed = f"w.week_start + INTERVAL 6 DAY <= DATE '{as_of.isoformat()}'"
                status_expr = (
                    f"CASE WHEN NOT ({observed}) THEN 'not_yet_observed' ELSE "
                    + STATUS_CASE.format(
                        n_obs="o.n_obs",
                        min_obs=gold.min_observations,
                        masked="o.masked_pct_mean",
                        max_masked=gold.max_masked_pct,
                    )
                    + " END"
                )
                ok_expr = (
                    f"({observed}) AND ("
                    + OK_CASE.format(
                        n_obs="o.n_obs",
                        min_obs=gold.min_observations,
                        masked="o.masked_pct_mean",
                        max_masked=gold.max_masked_pct,
                    )
                    + ")"
                )

            query = f"""
            WITH per_date AS (
                SELECT
                    cell_id,
                    date,
                    date_trunc('week', date)::DATE AS week_start,
                    ndvi,
                    masked_pct
                FROM {ndvi_scan}
                WHERE year = {int(year)}
                  AND week(date) BETWEEN {int(gold.week_first)} AND {int(gold.week_last)}
            ),
            orbited AS (
                SELECT p.*, d.orbit_label AS orbit
                FROM per_date p
                LEFT JOIN (
                    SELECT DISTINCT date, orbit_label
                    FROM {orbits_scan}
                    WHERE year = {int(year)}
                ) d USING (date)
            ),
            obs AS (
                SELECT
                    cell_id,
                    week_start,
                    count(DISTINCT date) FILTER (WHERE ndvi IS NOT NULL) AS n_obs,
                    median(ndvi) AS ndvi_median,
                    avg(ndvi) AS ndvi_mean,
                    stddev_samp(ndvi) AS ndvi_std,
                    quantile_cont(ndvi, 0.75) - quantile_cont(ndvi, 0.25) AS ndvi_iqr,
                    avg(masked_pct) AS masked_pct_mean,
                    string_agg(DISTINCT orbit, '|' ORDER BY orbit)
                        FILTER (WHERE ndvi IS NOT NULL AND orbit IS NOT NULL) AS orbit_mix,
                    count(DISTINCT orbit)
                        FILTER (WHERE ndvi IS NOT NULL AND orbit IS NOT NULL) AS n_orbits
                FROM orbited
                GROUP BY 1, 2
            )
            SELECT
                CAST(c.cell_id AS INTEGER) AS cell_id,
                CAST({int(year)} AS INTEGER) AS year,
                CAST(w.iso_week AS SMALLINT) AS iso_week,
                CAST(c.zone AS VARCHAR) AS zone,
                CAST(w.week_start AS DATE) AS week_start,
                CAST(CASE WHEN {ok_expr} THEN o.ndvi_median ELSE NULL END AS REAL) AS ndvi_median,
                CAST(CASE WHEN {ok_expr} THEN o.ndvi_mean ELSE NULL END AS REAL) AS ndvi_mean,
                CAST(CASE WHEN {ok_expr} THEN o.ndvi_std ELSE NULL END AS REAL) AS ndvi_std,
                CAST(CASE WHEN {ok_expr} THEN o.ndvi_iqr ELSE NULL END AS REAL) AS ndvi_iqr,
                CAST(coalesce(o.n_obs, 0) AS SMALLINT) AS n_obs,
                CAST(o.masked_pct_mean AS REAL) AS masked_pct_mean,
                CAST({status_expr} AS VARCHAR) AS status,
                CAST(o.orbit_mix AS VARCHAR) AS orbit_mix,
                CAST(coalesce(o.n_orbits, 0) AS SMALLINT) AS n_orbits
            FROM {cells_scan} c
            CROSS JOIN season_weeks_rel w
            LEFT JOIN obs o ON o.cell_id = c.cell_id AND o.week_start = w.week_start
            ORDER BY c.cell_id, w.week_start
            """
            arrow_table = con.sql(query).to_arrow_table().cast(GOLD_WEEKLY_NDVI_ARROW)
            if arrow_table.num_rows != expected:
                raise ValueError(f"{year}: computed {arrow_table.num_rows} weekly rows, expected {expected}")

            valid_table, _, dq_metrics = enforce_contract(
                arrow_table,
                GOLD_WEEKLY_NDVI_CONTRACT,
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
                    schema=GOLD_WEEKLY_NDVI_ARROW,
                    run_id=resolved_run_id,
                    contract_version=GOLD_WEEKLY_NDVI_CONTRACT.contract_version,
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
                    seconds=round(time.perf_counter() - started_year, 2),
                    skipped=False,
                    status=year_status,
                    as_of=state.as_of,
                    complete=state.complete,
                )
            )
    finally:
        con.close()
    summary["seconds"] = round(time.perf_counter() - started, 2)
    return summary
