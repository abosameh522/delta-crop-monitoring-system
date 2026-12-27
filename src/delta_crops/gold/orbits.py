"""Relative-orbit metadata Delta table (``silver/orbits``) and orbit diagnostic.

The orbit id comes from ``s2:product_uri`` in the STAC item, because Earth Search
does not expose ``sat:relative_orbit``. Per-date orbit metadata is stored in the
partitioned Delta Lake table ``data/silver/orbits`` (partitioned by ``year``) and
used to label weekly rows and audit potential orbit-mix bias.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa

from delta_crops.config import Config
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import SILVER_ORBITS_ARROW, SILVER_ORBITS_CONTRACT
from delta_crops.engine.delta_io import (
    delta_scan_sql,
    is_delta_table,
    make_run_id,
    write_delta_replace_where,
)
from delta_crops.engine.duckdb_engine import open_lakehouse_duckdb
from delta_crops.ingestion.earth_search import (
    COLLECTION,
    EARTH_SEARCH_URL,
    build_search_params,
)
from delta_crops.transform.cells import cells_path
from delta_crops.transform.silver import ndvi_table_path

PRODUCT_ORBIT = re.compile(r"_R(\d{3})_")

ORBIT_SCHEMA = SILVER_ORBITS_ARROW


def orbits_table_path(root: Path) -> Path:
    """Delta Lake table path for ``data/silver/orbits``."""
    return root / "silver" / "orbits"


def _baseline(value: object) -> tuple[int, ...]:
    try:
        return tuple(int(part) for part in str(value).split("."))
    except (TypeError, ValueError):
        return (0,)


def _float_or_none(value: object) -> float | None:
    return None if value is None else float(value)


def fetch_orbit_rows(config: Config, years: list[int] | None = None) -> list[dict]:
    """One STAC metadata query per season year; no imagery is read or written."""
    from pystac_client import Client

    client = Client.open(EARTH_SEARCH_URL)
    fetched = datetime.now(timezone.utc)
    rows: list[dict] = []
    for year in years or config.seasons.years:
        start, end = config.seasons.bounds(year)
        search = client.search(
            **build_search_params(
                config.bbox.as_list,
                start,
                end,
                config.quality.max_scene_cloud_pct,
                COLLECTION,
            )
        )
        for item in search.items():
            properties = item.properties
            match = PRODUCT_ORBIT.search(str(properties.get("s2:product_uri", "")))
            if item.datetime is None or match is None:
                continue
            rows.append(
                dict(
                    date=item.datetime.date(),
                    tile=item.id.split("_")[1] if "_" in item.id else "unknown",
                    relative_orbit=int(match.group(1)),
                    sensing_time_utc=item.datetime.strftime("%H:%M"),
                    item_id=item.id,
                    cloud_cover=_float_or_none(properties.get("eo:cloud_cover")),
                    processing_baseline=str(properties.get("s2:processing_baseline"))
                    if properties.get("s2:processing_baseline") is not None
                    else None,
                    fetched_at_utc=fetched,
                )
            )
    return rows


def _dedupe(rows: list[dict]) -> list[dict]:
    """Keep the newest processing baseline per (date, tile), like ingestion does."""
    best: dict[tuple[date, str], dict] = {}
    for row in rows:
        key = (row["date"], row["tile"])
        current = best.get(key)
        if current is None or (_baseline(row.get("processing_baseline")), row.get("item_id", "")) > (
            _baseline(current.get("processing_baseline")),
            current.get("item_id", ""),
        ):
            best[key] = row
    return [best[key] for key in sorted(best)]


def aggregate_orbit_rows(rows: list[dict]) -> list[dict]:
    """Collapse per-(date, tile) STAC rows into one contract-compliant row per date."""
    deduped = _dedupe(rows)
    by_date: dict[date, list[dict]] = {}
    for row in deduped:
        by_date.setdefault(row["date"], []).append(row)

    aggregated: list[dict] = []
    for day in sorted(by_date):
        items = by_date[day]
        orbits = {int(item["relative_orbit"]) for item in items}
        if len(orbits) > 1:
            raise ValueError(f"Date {day} carries conflicting relative orbits: {sorted(orbits)}")
        orbit = next(iter(orbits))
        tiles = sorted({str(item["tile"]) for item in items if item.get("tile")})
        times = sorted({str(item["sensing_time_utc"]) for item in items if item.get("sensing_time_utc")})
        clouds = [float(item["cloud_cover"]) for item in items if item.get("cloud_cover") is not None]
        baselines = [str(item["processing_baseline"]) for item in items if item.get("processing_baseline")]
        fetched_times = [item["fetched_at_utc"] for item in items if item.get("fetched_at_utc") is not None]
        fetched = max(fetched_times) if fetched_times else datetime.now(timezone.utc)
        if fetched.tzinfo is None:
            fetched = fetched.replace(tzinfo=timezone.utc)
        aggregated.append(
            {
                "date": day,
                "year": int(day.year),
                "relative_orbit": orbit,
                "orbit_label": f"R{orbit:03d}",
                "sensing_time_utc": times[0] if times else None,
                "tile_mix": "+".join(tiles) if tiles else "unknown",
                "n_tiles": len(tiles) if tiles else 1,
                "cloud_cover": float(sum(clouds) / len(clouds)) if clouds else None,
                "processing_baseline": max(baselines, key=_baseline) if baselines else None,
                "fetched_at_utc": fetched,
            }
        )
    return aggregated


def _existing_orbit_years(target: Path, config: Config, root: Path) -> set[int]:
    if not is_delta_table(target):
        return set()
    con = open_lakehouse_duckdb(config, root, load_delta=True)
    try:
        scan = delta_scan_sql(target)
        return {
            int(row[0]) for row in con.execute(f"SELECT DISTINCT year FROM {scan}").fetchall() if row[0] is not None
        }
    finally:
        con.close()


def build_orbit_cache(
    root: Path,
    config: Config,
    years: list[int] | None = None,
    force: bool = False,
    *,
    run_id: str | None = None,
) -> Path:
    """Write ``silver/orbits`` partitioned Delta table (partitioned by ``year``)."""
    selected_years = list(years or config.seasons.years)
    target = orbits_table_path(root)
    if not force and is_delta_table(target):
        present_years = _existing_orbit_years(target, config, root)
        if set(selected_years).issubset(present_years):
            return target

    raw_rows = fetch_orbit_rows(config, selected_years)
    if not raw_rows:
        raise ValueError("STAC returned no items with s2:product_uri")

    aggregated = aggregate_orbit_rows(raw_rows)
    by_year: dict[int, list[dict]] = {}
    for row in aggregated:
        by_year.setdefault(int(row["year"]), []).append(row)

    resolved_run_id = run_id or make_run_id()
    for year in sorted(by_year):
        table = pa.Table.from_pylist(by_year[year], schema=SILVER_ORBITS_ARROW)
        valid_table, _, _ = enforce_contract(
            table,
            SILVER_ORBITS_CONTRACT,
            data_root=root,
            run_id=resolved_run_id,
            year=year,
            partition_key=f"year={year}",
            max_quarantine_ratio=config.lakehouse.max_quarantine_ratio,
        )
        if valid_table.num_rows > 0:
            write_delta_replace_where(
                target,
                valid_table,
                predicate=f"year = {year}",
                partition_by=["year"],
                schema=SILVER_ORBITS_ARROW,
                run_id=resolved_run_id,
                contract_version=SILVER_ORBITS_CONTRACT.contract_version,
                metadata={"year": str(year)},
            )
    return target


def cropland_orbit_diagnostic(root: Path, config: Config, cache: Path | None = None) -> dict:
    """Per-date cropland NDVI by orbit, plus 5-day paired differences per year.

    Pairing adjacent dates exactly 5 days apart removes most seasonality; pairs
    are then grouped by the orbit combination so a same-orbit pair is not read as
    an orbit effect.
    """
    orbits_dir = cache or orbits_table_path(root)
    ndvi_scan = delta_scan_sql(ndvi_table_path(root))
    cells_scan = delta_scan_sql(cells_path(root))
    orbits_scan = delta_scan_sql(orbits_dir)

    con = open_lakehouse_duckdb(config, root, load_delta=True)
    try:
        frame = con.execute(
            f"SELECT o.date AS day, d.relative_orbit AS orbit, avg(o.ndvi) AS mean_ndvi,"
            f" count(*) AS cells "
            f"FROM {ndvi_scan} o "
            f"JOIN {cells_scan} c USING (cell_id) "
            f"JOIN {orbits_scan} d USING (date) "
            f"WHERE c.is_cropland AND o.ndvi IS NOT NULL "
            f"GROUP BY 1, 2 ORDER BY 1"
        ).df()
    finally:
        con.close()
    frame["day"] = frame["day"].astype("datetime64[ns]")
    frame["year"] = frame["day"].dt.year

    per_orbit = []
    for year, group in frame.groupby("year"):
        for orbit, orbit_rows in group.groupby("orbit"):
            per_orbit.append(
                dict(
                    year=int(year),
                    orbit=f"R{int(orbit):03d}",
                    dates=int(len(orbit_rows)),
                    mean_of_date_means=round(float(orbit_rows["mean_ndvi"].mean()), 6),
                    std_of_date_means=round(float(orbit_rows["mean_ndvi"].std(ddof=1)), 6)
                    if len(orbit_rows) > 1
                    else None,
                )
            )

    pairs = []
    for year, group in frame.groupby("year"):
        group = group.sort_values("day")
        dates = list(group["day"])
        for left, right in zip(dates, dates[1:]):
            gap = (right - left).days
            if gap > 7:
                continue
            first = group[group["day"] == left].iloc[0]
            second = group[group["day"] == right].iloc[0]
            pairs.append(
                dict(
                    year=int(year),
                    gap_days=gap,
                    date_from=left.date().isoformat(),
                    date_to=right.date().isoformat(),
                    orbit_from=f"R{int(first['orbit']):03d}",
                    orbit_to=f"R{int(second['orbit']):03d}",
                    ndvi_from=round(float(first["mean_ndvi"]), 6),
                    ndvi_to=round(float(second["mean_ndvi"]), 6),
                    difference=round(float(second["mean_ndvi"] - first["mean_ndvi"]), 6),
                )
            )

    grouped: dict[tuple[int, int, str, str], list[float]] = {}
    for pair in pairs:
        grouped.setdefault((pair["year"], pair["gap_days"], pair["orbit_from"], pair["orbit_to"]), []).append(
            pair["difference"]
        )
    pair_summary = []
    for (year, gap, orbit_from, orbit_to), values in sorted(grouped.items()):
        series = np.asarray(values, dtype="float64")
        pair_summary.append(
            dict(
                year=year,
                gap_days=gap,
                orbit_from=orbit_from,
                orbit_to=orbit_to,
                pairs=len(values),
                same_orbit=orbit_from == orbit_to,
                mean_difference=round(float(series.mean()), 6),
                std_difference=round(float(series.std(ddof=1)), 6) if len(values) > 1 else None,
            )
        )

    def summarize(selected: list[dict]) -> dict:
        series = np.asarray([pair["difference"] for pair in selected], dtype="float64")
        return dict(
            pairs=len(selected),
            same_orbit_pairs=sum(1 for pair in selected if pair["orbit_from"] == pair["orbit_to"]),
            cross_orbit_pairs=sum(1 for pair in selected if pair["orbit_from"] != pair["orbit_to"]),
            mean_difference=round(float(series.mean()), 6) if len(series) else None,
            std_difference=round(float(series.std(ddof=1)), 6) if len(series) > 1 else None,
        )

    years_summary = [
        dict(year=year, **summarize([p for p in pairs if p["year"] == year and p["gap_days"] == 5]))
        for year in sorted({pair["year"] for pair in pairs})
    ]
    by_gap = []
    for year in sorted({pair["year"] for pair in pairs}):
        for gap in sorted({pair["gap_days"] for pair in pairs if pair["year"] == year}):
            by_gap.append(
                dict(
                    year=year,
                    gap_days=gap,
                    **summarize([p for p in pairs if p["year"] == year and p["gap_days"] == gap]),
                )
            )
    return dict(
        per_orbit=per_orbit,
        pair_summary=pair_summary,
        years=years_summary,
        by_gap=by_gap,
        per_date=frame.assign(day=frame["day"].dt.date.astype(str)).to_dict(orient="records"),
    )


def _fmt_diff(value: float | None) -> str:
    return f"{value:+.4f}" if value is not None else "None"


def format_orbit_diagnostic(result: dict) -> str:
    lines = ["cropland mean NDVI by orbit (per date, then within-year summary):"]
    for row in result["per_orbit"]:
        lines.append(
            f"  {row['year']} {row['orbit']} dates={row['dates']:>2}"
            f" mean={row['mean_of_date_means']:.4f} std={row['std_of_date_means']}"
        )
    lines.append("")
    lines.append("5-day paired differences (same year, adjacent dates):")
    for row in result["years"]:
        lines.append(
            f"  {row['year']} pairs={row['pairs']:>2} same_orbit={row['same_orbit_pairs']:>2}"
            f" mean={_fmt_diff(row['mean_difference'])} std={row['std_difference']}"
        )
    lines.append("all adjacent pairs by gap (cross-orbit pairs isolate the orbit mix):")
    for row in result["by_gap"]:
        lines.append(
            f"  {row['year']} gap={row['gap_days']}d n={row['pairs']:>2}"
            f" same_orbit={row['same_orbit_pairs']:>2} cross_orbit={row['cross_orbit_pairs']:>2}"
            f" mean={_fmt_diff(row['mean_difference'])} std={row['std_difference']}"
        )
    lines.append("")
    lines.append("pair detail by orbit combination:")
    for row in result["pair_summary"]:
        lines.append(
            f"  {row['year']} gap={row['gap_days']}d {row['orbit_from']}->{row['orbit_to']}"
            f" n={row['pairs']:>2} mean={_fmt_diff(row['mean_difference'])} std={row['std_difference']}"
        )
    return "\n".join(lines)
