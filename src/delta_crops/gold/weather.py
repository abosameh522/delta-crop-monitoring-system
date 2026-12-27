"""Weekly weather and heatwave aggregation in partitioned Delta Lake (``gold/weekly_weather``).

A heatwave day is a day whose daily maximum temperature is at or above the
configured threshold and that lies inside a run of at least the configured
number of consecutive such days. Runs are detected on the full 1 May - 30 Sep
daily series, then counted per ISO week, so a run crossing a week boundary is
split by day, not restarted.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa

from delta_crops.config import Config, require_gold
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import GOLD_WEEKLY_WEATHER_ARROW, GOLD_WEEKLY_WEATHER_CONTRACT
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
from delta_crops.gold.weekly import gold_config_hash, season_weeks, weather_table_path_gold
from delta_crops.transform.weather import weather_table_path

WEEKLY_WEATHER_SCHEMA = GOLD_WEEKLY_WEATHER_ARROW


def heatwave_day_flags(temp_max_c: list[float], threshold_c: float, min_consecutive_days: int) -> list[bool]:
    """Mark every day of a qualifying hot run; shorter runs stay unflagged."""
    if min_consecutive_days < 1:
        raise ValueError("min_consecutive_days must be >= 1")
    flags = [False] * len(temp_max_c)
    index = 0
    while index < len(temp_max_c):
        if temp_max_c[index] < threshold_c:
            index += 1
            continue
        end = index
        while end + 1 < len(temp_max_c) and temp_max_c[end + 1] >= threshold_c:
            end += 1
        if end - index + 1 >= min_consecutive_days:
            for position in range(index, end + 1):
                flags[position] = True
        index = end + 1
    return flags


def _weather_input_hash(root: Path, config: Config, year: int, as_of: date | None) -> str:
    return canonical_hash(
        {
            "contract_version": GOLD_WEEKLY_WEATHER_CONTRACT.contract_version,
            "year": year,
            "as_of": as_of.isoformat() if as_of is not None else None,
            "config_hash": gold_config_hash(config),
            "silver_weather_files": partition_file_uris(weather_table_path(root), f"year={year}/"),
        }
    )


def _existing_year_counts(con, target: Path) -> dict[int, int]:
    if not is_delta_table(target):
        return {}
    scan = delta_scan_sql(target)
    rows = con.execute(f"SELECT year, count(*) FROM {scan} GROUP BY year").fetchall()
    return {int(yr): int(cnt) for yr, cnt in rows if yr is not None}


def build_weekly_weather(
    root: Path,
    config: Config,
    years: list[int] | None = None,
    force: bool = False,
    run_id: str | None = None,
) -> dict:
    """Build ``gold/weekly_weather`` partitioned Delta table (partitioned by ``year``)."""
    gold = require_gold(config)
    selected_years = list(years or config.seasons.years)
    source = weather_table_path(root)
    target = weather_table_path_gold(root)
    if not is_delta_table(source):
        raise FileNotFoundError(f"missing silver/weather Delta table: {source}")

    resolved_run_id = run_id or make_run_id()
    committed = latest_commit_metadata(target, "year")
    summary: dict = {
        "table": "weekly_weather",
        "years": [],
        "errors": [],
        "built": 0,
        "skipped": 0,
        "rebuilt_due_to_input_change": 0,
        "unfingerprinted": 0,
        "adopted": 0,
        "quarantined_rows": 0,
        "failed": 0,
    }
    states = season_states(root, config, selected_years)

    con = open_lakehouse_duckdb(config, root, load_delta=True)
    try:
        weather_scan = delta_scan_sql(source)
        existing_counts = _existing_year_counts(con, target)

        for year in selected_years:
            state = states[year]
            weeks = season_weeks(year, gold.week_first, gold.week_last)
            if state.as_of is not None:
                weeks = [week for week in weeks if week + timedelta(days=6) <= state.as_of]
            else:
                weeks = []

            current_hash = _weather_input_hash(root, config, year, state.as_of)
            stored_meta = committed.get(str(year))
            stored_hash = stored_meta.get("input_hash") if stored_meta is not None else None
            build_reason: str | None = None

            if not force and existing_counts.get(year, 0) == len(weeks) and (len(weeks) > 0 or stored_hash is not None):
                if stored_hash == current_hash:
                    summary["skipped"] += 1
                    summary["years"].append(
                        dict(
                            year=year,
                            rows=len(weeks),
                            status="skipped",
                            skipped=True,
                            as_of=state.as_of,
                            complete=state.complete,
                        )
                    )
                    continue
                build_reason = "input changed"

            # Bounded single-year daily scan (<= 153 rows per season).
            daily_table = con.sql(
                f"SELECT date, tmax_c, tmin_c, precip_mm, et0_mm, vpd_kpa_max "
                f"FROM {weather_scan} WHERE year = {int(year)} ORDER BY date"
            ).to_arrow_table()
            rows = daily_table.to_pylist()
            by_date = {row["date"]: row for row in rows}
            start, end = config.seasons.bounds(year)
            if state.complete:
                required_end: date | None = end
            elif weeks:
                required_end = weeks[-1] + timedelta(days=6)
            else:
                required_end = None
            if required_end is not None:
                missing = [
                    start + timedelta(days=offset)
                    for offset in range((required_end - start).days + 1)
                    if start + timedelta(days=offset) not in by_date
                ]
                if missing:
                    raise ValueError(f"{year}: {len(missing)} missing weather days before {required_end}")

            flags = heatwave_day_flags(
                [float(row["tmax_c"]) for row in rows],
                gold.heatwave.threshold_c,
                gold.heatwave.min_consecutive_days,
            )
            hot_days = {row["date"] for row, flag in zip(rows, flags) if flag}
            output = []
            for week_start in weeks:
                days = [by_date[week_start + timedelta(days=offset)] for offset in range(7)]
                et0_vals = [float(day["et0_mm"]) for day in days if day.get("et0_mm") is not None]
                vpd_vals = [float(day["vpd_kpa_max"]) for day in days if day.get("vpd_kpa_max") is not None]
                output.append(
                    {
                        "year": int(year),
                        "iso_week": int(week_start.isocalendar().week),
                        "week_start": week_start,
                        "temp_max_mean_c": sum(float(day["tmax_c"]) for day in days) / 7.0,
                        "temp_max_max_c": max(float(day["tmax_c"]) for day in days),
                        "temp_min_mean_c": sum(float(day["tmin_c"]) for day in days) / 7.0,
                        "precip_sum_mm": sum(float(day["precip_mm"]) for day in days),
                        "et0_sum_mm": sum(et0_vals) if et0_vals else None,
                        "vpd_kpa_max": max(vpd_vals) if vpd_vals else None,
                        "heatwave_days": sum(1 for day in days if day["date"] in hot_days),
                        "n_days": 7,
                    }
                )

            arrow_table = pa.Table.from_pylist(output, schema=GOLD_WEEKLY_WEATHER_ARROW)
            valid_table, _, dq_metrics = enforce_contract(
                arrow_table,
                GOLD_WEEKLY_WEATHER_CONTRACT,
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
                    schema=GOLD_WEEKLY_WEATHER_ARROW,
                    run_id=resolved_run_id,
                    contract_version=GOLD_WEEKLY_WEATHER_CONTRACT.contract_version,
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
                    heatwave_days=len(hot_days),
                    status=year_status,
                    as_of=state.as_of,
                    complete=state.complete,
                )
            )
    finally:
        con.close()
    return summary
