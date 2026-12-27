"""Gold Delta Lake tests: weekly NDVI, robust anomaly, weekly weather, SQL marts, and idempotency."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pytest

from delta_crops.config import Config, load_config
from delta_crops.contracts.audit import read_dq_audit_log
from delta_crops.contracts.schemas import (
    GOLD_CROP_STRESS_FEATURES_ARROW,
    GOLD_NDVI_ANOMALY_ARROW,
    GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW,
    GOLD_WEEKLY_NDVI_ARROW,
    GOLD_WEEKLY_WEATHER_ARROW,
    SILVER_CELLS_ARROW,
    SILVER_NDVI_ARROW,
    SILVER_ORBITS_ARROW,
    SILVER_WEATHER_ARROW,
)
from delta_crops.engine.delta_io import (
    is_delta_table,
    read_delta_version,
    table_version,
    write_delta,
    write_delta_replace_where,
)
from delta_crops.engine.duckdb_engine import open_duckdb
from delta_crops.gold.anomaly import build_anomaly
from delta_crops.gold.as_of import (
    complete_years,
    season_end,
    season_state,
    week_is_observed,
)
from delta_crops.gold.features import build_crop_stress_features
from delta_crops.gold.orbits import orbits_table_path
from delta_crops.gold.queries import sample_query
from delta_crops.gold.summary import build_regional_seasonal_summary
from delta_crops.gold.weather import build_weekly_weather, heatwave_day_flags
from delta_crops.gold.weekly import (
    STATUS_CASE,
    anomaly_table_path,
    build_weekly_ndvi,
    features_table_path,
    iso_week_start,
    season_weeks,
    summary_table_path,
    weather_table_path_gold,
    weekly_table_path,
)
from delta_crops.transform.cells import cells_path
from delta_crops.transform.silver import ndvi_table_path
from delta_crops.transform.weather import weather_table_path

YEARS = (2021, 2022, 2023, 2024)
CROPLAND_VALUES = {2020: 0.10, 2021: 0.20, 2022: 0.30, 2023: 0.40, 2024: 0.50}
CELL_ZONES = {0: "NW", 1: "NE", 2: "SW", 3: "SE"}


def test_heatwave_flags_only_complete_runs_including_the_threshold_day() -> None:
    temps = [39.0, 40.0, 41.0, 42.0, 39.0, 40.0, 40.0, 40.0, 39.0, 40.0, 41.0, 39.0]
    flags = heatwave_day_flags(temps, threshold_c=40.0, min_consecutive_days=3)
    assert flags == [False, True, True, True, False, True, True, True, False, False, False, False]


def test_season_weeks_are_iso_mondays_19_to_38() -> None:
    weeks = season_weeks(2023, 19, 38)
    assert len(weeks) == 20
    assert weeks[0] == date(2023, 5, 8) and weeks[0].isocalendar().week == 19
    assert weeks[-1] == date(2023, 9, 18) and weeks[-1].isocalendar().week == 38
    assert all(week.weekday() == 0 and week.isocalendar().week in range(19, 39) for week in weeks)
    assert iso_week_start(date(2023, 5, 14)) == date(2023, 5, 8)
    assert season_weeks(2019, 19, 38)[0] == date(2019, 5, 6)


def _week19_monday(year: int) -> date:
    day = date(year, 5, 1)
    while day.isocalendar().week != 19:
        day += timedelta(days=1)
    return iso_week_start(day)


def test_weekly_status_rule() -> None:
    con = open_duckdb(load_delta=False)
    try:
        sql = STATUS_CASE.format(n_obs="n_obs", min_obs=2, masked="masked", max_masked=50.0)
        rows = con.execute(
            f"SELECT n_obs, masked, {sql} FROM (VALUES"
            " (0, NULL), (1, 10.0), (2, 50.0), (2, 50.01), (3, NULL)) AS t(n_obs, masked)"
        ).fetchall()
    finally:
        con.close()
    assert [row[2] for row in rows] == [
        "insufficient_observations",
        "insufficient_observations",
        "ok",
        "too_cloudy",
        "ok",
    ]


def _synthetic_ndvi(year: int, cell_id: int, day: date, monday: date) -> float | None:
    offset = (day - monday).days
    if offset >= 7:  # week 20 is empty everywhere
        return None
    if cell_id == 0:
        return CROPLAND_VALUES[year]
    if cell_id == 1:
        return 0.25 if offset == 0 else None
    if cell_id == 2:
        return 0.35 if year == 2024 else None
    return 0.40 if offset in (0, 1) else None


def _make_gold_env(root: Path, years: tuple[int, ...]) -> tuple[Path, Config]:
    """Build a self-contained Silver Delta fixture with four cells across all four zones."""
    base = load_config()
    config = replace(
        base,
        seasons=replace(base.seasons, focus=max(years), years=years),
    )

    cell_rows = [
        dict(
            cell_id=0,
            cell_row=0,
            cell_col=0,
            lon=30.90,
            lat=31.10,
            cropland_share=0.90,
            is_cropland=True,
            worldcover_class=40,
            block_5km_id=0,
            zone="NW",
        ),
        dict(
            cell_id=1,
            cell_row=0,
            cell_col=1,
            lon=31.20,
            lat=31.10,
            cropland_share=0.80,
            is_cropland=True,
            worldcover_class=40,
            block_5km_id=0,
            zone="NE",
        ),
        dict(
            cell_id=2,
            cell_row=1,
            cell_col=0,
            lon=30.90,
            lat=30.80,
            cropland_share=0.10,
            is_cropland=False,
            worldcover_class=50,
            block_5km_id=1,
            zone="SW",
        ),
        dict(
            cell_id=3,
            cell_row=1,
            cell_col=1,
            lon=31.20,
            lat=30.80,
            cropland_share=0.20,
            is_cropland=False,
            worldcover_class=50,
            block_5km_id=1,
            zone="SE",
        ),
    ]
    write_delta(
        cells_path(root),
        pa.Table.from_pylist(cell_rows, schema=SILVER_CELLS_ARROW),
        mode="overwrite",
        schema=SILVER_CELLS_ARROW,
    )

    now = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    for year in years:
        start, end = config.seasons.bounds(year)
        weather_rows = []
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            tmax = 35.0
            if year == 2023 and date(year, 7, 14) <= day <= date(year, 7, 16):
                tmax = 40.0 + (day - date(year, 7, 14)).days
            if year == 2023 and date(year, 8, 1) <= day <= date(year, 8, 2):
                tmax = 40.0
            if day in {date(year, 7, 13), date(year, 7, 17), date(year, 7, 31), date(year, 8, 3)}:
                tmax = 39.0
            weather_rows.append(
                dict(
                    date=day,
                    year=year,
                    tmax_c=tmax,
                    tmin_c=25.0,
                    tmean_c=(tmax + 25.0) / 2.0,
                    precip_mm=0.0,
                    et0_mm=6.0,
                    vpd_kpa_max=2.5 if tmax < 40.0 else 4.2,
                )
            )
        write_delta_replace_where(
            weather_table_path(root),
            pa.Table.from_pylist(weather_rows, schema=SILVER_WEATHER_ARROW),
            predicate=f"year = {year}",
            partition_by=["year"],
            schema=SILVER_WEATHER_ARROW,
        )

        monday = _week19_monday(year)
        days = [monday + timedelta(days=offset) for offset in (0, 1, 2, 3, 4, 7, 9)]
        orbit_rows = [
            dict(
                date=day,
                year=year,
                relative_orbit=21,
                orbit_label="R021",
                sensing_time_utc="08:41",
                tile_mix="36RTV",
                n_tiles=1,
                cloud_cover=1.0,
                processing_baseline="05.09",
                fetched_at_utc=now,
            )
            for day in days
        ]
        write_delta_replace_where(
            orbits_table_path(root),
            pa.Table.from_pylist(orbit_rows, schema=SILVER_ORBITS_ARROW),
            predicate=f"year = {year}",
            partition_by=["year"],
            schema=SILVER_ORBITS_ARROW,
        )

        ndvi_rows = []
        for day in days:
            for cell_id in (0, 1, 2, 3):
                value = _synthetic_ndvi(year, cell_id, day, monday)
                ndvi_rows.append(
                    dict(
                        cell_id=cell_id,
                        date=day,
                        year=year,
                        zone=CELL_ZONES[cell_id],
                        ndvi=value,
                        valid_pixels=100 if value is not None else 0,
                        total_pixels=100,
                        masked_pixels=0 if value is not None else 100,
                        valid_fraction=1.0 if value is not None else 0.0,
                        masked_pct=0.0 if value is not None else 100.0,
                        status="ok" if value is not None else "masked",
                        tile_id="36RTV" if value is not None else None,
                    )
                )
        write_delta_replace_where(
            ndvi_table_path(root),
            pa.Table.from_pylist(ndvi_rows, schema=SILVER_NDVI_ARROW),
            predicate=f"year = {year}",
            partition_by=["year", "zone"],
            schema=SILVER_NDVI_ARROW,
        )
    return root, config


@pytest.fixture()
def gold_env(tmp_path: Path) -> tuple[Path, Config]:
    return _make_gold_env(tmp_path, YEARS)


def _read_year_rows(table_dir: Path, schema: pa.Schema, year: int) -> list[dict]:
    table = read_delta_version(table_dir).cast(schema)
    return [row for row in table.to_pylist() if row["year"] == year]


def test_weekly_build_contract_and_robust_anomaly(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    summary = build_weekly_ndvi(root, config, force=True)
    assert all(item["rows"] == 4 * 20 for item in summary["years"])
    assert is_delta_table(weekly_table_path(root))
    assert (weekly_table_path(root) / "year=2024").is_dir()

    table = _read_year_rows(weekly_table_path(root), GOLD_WEEKLY_NDVI_ARROW, 2024)
    week19 = _week19_monday(2024)
    assert week19 == date(2024, 5, 6)
    by_cell = {(row["cell_id"], row["week_start"]): row for row in table}
    assert by_cell[(0, week19)]["status"] == "ok"
    assert by_cell[(0, week19)]["zone"] == "NW"
    assert by_cell[(0, week19)]["ndvi_median"] == pytest.approx(0.50, abs=1e-6)
    assert by_cell[(0, week19)]["ndvi_mean"] == pytest.approx(0.50, abs=1e-6)
    assert by_cell[(0, week19)]["ndvi_iqr"] == pytest.approx(0.0, abs=1e-6)
    assert by_cell[(0, week19)]["n_obs"] == 5 and by_cell[(0, week19)]["n_orbits"] == 1
    assert by_cell[(0, week19)]["orbit_mix"] == "R021"
    assert by_cell[(1, week19)]["status"] == "insufficient_observations"
    assert by_cell[(1, week19)]["ndvi_mean"] is None
    assert by_cell[(1, week19)]["ndvi_median"] is None
    assert by_cell[(3, week19)]["status"] == "too_cloudy"
    assert by_cell[(3, week19)]["ndvi_mean"] is None and by_cell[(3, week19)]["n_obs"] == 2
    assert by_cell[(3, week19)]["masked_pct_mean"] == pytest.approx(60.0)
    assert by_cell[(0, week19 + timedelta(days=7))]["status"] == "insufficient_observations"

    build_anomaly(root, config, force=True)
    assert is_delta_table(anomaly_table_path(root))
    anomaly_rows = _read_year_rows(anomaly_table_path(root), GOLD_NDVI_ANOMALY_ARROW, 2024)
    by_key = {(row["cell_id"], row["week_start"]): row for row in anomaly_rows}
    ok = by_key[(0, week19)]
    assert ok["status"] == "ok" and ok["n_baseline_years"] == 3
    # Baseline years for 2024 are 2021 (0.20), 2022 (0.30), 2023 (0.40) -> median 0.30, MAD 0.10.
    assert ok["baseline_median"] == pytest.approx(0.30, abs=1e-6)
    assert ok["baseline_mad"] == pytest.approx(0.10, abs=1e-6)
    assert ok["anomaly"] == pytest.approx(0.20, abs=1e-6)
    assert ok["robust_zscore"] == pytest.approx(0.20 / (1.4826 * 0.10), abs=1e-4)
    assert by_key[(1, week19)]["status"] == "insufficient_observations"
    assert by_key[(3, week19)]["status"] == "too_cloudy"
    assert by_key[(2, week19)]["status"] == "no_baseline"
    assert by_key[(2, week19)]["baseline_median"] is None
    assert by_key[(0, week19 + timedelta(days=7))]["status"] == "insufficient_observations"

    assert not list(root.rglob("*.fingerprint.json"))


def test_gold_replace_where_replay_is_idempotent_across_all_marts(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    build_weekly_weather(root, config, force=True)
    build_weekly_ndvi(root, config, force=True)
    build_anomaly(root, config, force=True)
    build_crop_stress_features(root, config, force=True)
    build_regional_seasonal_summary(root, config, force=True)

    # Unchanged second run skips via Delta commit metadata.
    assert build_weekly_weather(root, config)["skipped"] == len(YEARS)
    assert build_weekly_ndvi(root, config)["skipped"] == len(YEARS)
    assert build_anomaly(root, config)["skipped"] == len(YEARS)
    assert build_crop_stress_features(root, config)["skipped"] == len(YEARS)
    assert build_regional_seasonal_summary(root, config)["skipped"] == len(YEARS)

    # Forced single-year replay increments Delta Time Travel version cleanly with zero duplicates.
    checks = [
        (weather_table_path_gold(root), GOLD_WEEKLY_WEATHER_ARROW, ("year", "iso_week"), build_weekly_weather),
        (weekly_table_path(root), GOLD_WEEKLY_NDVI_ARROW, ("cell_id", "year", "iso_week"), build_weekly_ndvi),
        (anomaly_table_path(root), GOLD_NDVI_ANOMALY_ARROW, ("cell_id", "year", "iso_week"), build_anomaly),
        (
            features_table_path(root),
            GOLD_CROP_STRESS_FEATURES_ARROW,
            ("cell_id", "year", "iso_week"),
            build_crop_stress_features,
        ),
        (
            summary_table_path(root),
            GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW,
            ("year", "zone", "iso_week", "is_cropland"),
            build_regional_seasonal_summary,
        ),
    ]
    for path, schema, pk_cols, builder in checks:
        v_before = table_version(path)
        n_before = read_delta_version(path).num_rows
        builder(root, config, years=[2023], force=True)
        assert table_version(path) == v_before + 1
        after = read_delta_version(path).cast(schema).to_pylist()
        assert len(after) == n_before
        keys = [tuple(row[col] for col in pk_cols) for row in after]
        assert len(set(keys)) == len(keys)

    assert not list(root.rglob("*.fingerprint.json"))


def test_weekly_weather_heatwave_days_and_et0_vpd(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    summary = build_weekly_weather(root, config, force=True)
    assert all(item["rows"] == 20 for item in summary["years"])
    rows = {
        row["week_start"]: row
        for row in _read_year_rows(weather_table_path_gold(root), GOLD_WEEKLY_WEATHER_ARROW, 2023)
    }
    july_week = iso_week_start(date(2023, 7, 14))
    assert rows[july_week]["heatwave_days"] == 3  # 40/41/42, one 3-day run
    assert rows[july_week]["et0_sum_mm"] == pytest.approx(42.0)
    assert rows[july_week]["vpd_kpa_max"] == pytest.approx(4.2)
    assert rows[iso_week_start(date(2023, 8, 1))]["heatwave_days"] == 0  # 2-day run does not count
    assert all(row["n_days"] == 7 for row in rows.values())


def test_sample_query_returns_focus_season_with_coverage(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    build_weekly_ndvi(root, config, force=True)
    build_anomaly(root, config, force=True)
    build_weekly_weather(root, config, force=True)
    con = open_duckdb(temp_directory=root / "_tmp" / "duckdb", load_delta=True)
    try:
        frame = con.execute(sample_query(root, 2024)).df()
    finally:
        con.close()
    assert len(frame) == 20
    assert list(frame.columns)[:3] == ["week_start", "coverage_pct", "ndvi"]
    first = frame.iloc[0]
    assert first["coverage_pct"] == pytest.approx(50.0)
    assert first["heatwave_days"] == 0


def test_crop_stress_features_and_regional_summary_sql_marts(tmp_path: Path) -> None:
    """Verify pure-SQL rolling lags, slopes, weather exposure, percentiles, and stress shares."""
    root, config = _make_gold_env(tmp_path, YEARS)

    # Add multi-week observations across ISO weeks 19..24 for cell 0 (cropland, NW) and cell 2 (non-cropland, SW)
    # so rolling 2w/4w windows, slopes, and stressed-cropland shares are non-trivial.
    # For 2024 week 22, drop cell 0 NDVI sharply below its 2021-2023 baseline so it flags as stressed.
    weekly_series = {
        2021: [0.30, 0.35, 0.40, 0.45, 0.50, 0.55],
        2022: [0.40, 0.45, 0.50, 0.55, 0.60, 0.65],
        2023: [0.50, 0.55, 0.60, 0.65, 0.70, 0.75],
        2024: [0.40, 0.50, 0.60, 0.15, 0.70, 0.80],  # week 22 (idx 3) drops to 0.15 vs baseline median 0.55!
    }
    now = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    for year in YEARS:
        monday19 = _week19_monday(year)
        ndvi_rows = []
        orbit_rows = []
        for wk_idx in range(6):
            wk_mon = monday19 + timedelta(days=7 * wk_idx)
            for day_off in (0, 2):
                day = wk_mon + timedelta(days=day_off)
                orbit_rows.append(
                    dict(
                        date=day,
                        year=year,
                        relative_orbit=21,
                        orbit_label="R021",
                        sensing_time_utc="08:41",
                        tile_mix="36RTV",
                        n_tiles=1,
                        cloud_cover=0.0,
                        processing_baseline="05.09",
                        fetched_at_utc=now,
                    )
                )
                for cell_id in (0, 1, 2, 3):
                    val = weekly_series[year][wk_idx] if cell_id in (0, 2) else None
                    ndvi_rows.append(
                        dict(
                            cell_id=cell_id,
                            date=day,
                            year=year,
                            zone=CELL_ZONES[cell_id],
                            ndvi=val,
                            valid_pixels=100 if val is not None else 0,
                            total_pixels=100,
                            masked_pixels=0 if val is not None else 100,
                            valid_fraction=1.0 if val is not None else 0.0,
                            masked_pct=0.0 if val is not None else 100.0,
                            status="ok" if val is not None else "masked",
                            tile_id="36RTV" if val is not None else None,
                        )
                    )
        write_delta_replace_where(
            orbits_table_path(root),
            pa.Table.from_pylist(orbit_rows, schema=SILVER_ORBITS_ARROW),
            predicate=f"year = {year}",
            partition_by=["year"],
            schema=SILVER_ORBITS_ARROW,
        )
        write_delta_replace_where(
            ndvi_table_path(root),
            pa.Table.from_pylist(ndvi_rows, schema=SILVER_NDVI_ARROW),
            predicate=f"year = {year}",
            partition_by=["year", "zone"],
            schema=SILVER_NDVI_ARROW,
        )

    build_weekly_weather(root, config, force=True)
    build_weekly_ndvi(root, config, force=True)
    build_anomaly(root, config, force=True)
    feat_summary = build_crop_stress_features(root, config, force=True)
    reg_summary = build_regional_seasonal_summary(root, config, force=True)

    assert feat_summary["built"] == len(YEARS)
    assert reg_summary["built"] == len(YEARS)

    feat_table = read_delta_version(features_table_path(root)).cast(GOLD_CROP_STRESS_FEATURES_ARROW)
    assert feat_table.schema == GOLD_CROP_STRESS_FEATURES_ARROW
    feat_2024 = {(row["cell_id"], row["iso_week"]): row for row in feat_table.to_pylist() if row["year"] == 2024}
    # Week 19 has no prior lags (strictly causal).
    w19 = feat_2024[(0, 19)]
    assert w19["ndvi_mean"] == pytest.approx(0.40, abs=1e-6)
    assert w19["ndvi_lag_1w"] is None
    assert w19["ndvi_roll_2w"] is None
    assert w19["ndvi_slope_2w"] is None
    assert w19["block_5km_id"] == 0 and w19["cropland_share"] == pytest.approx(0.90)
    assert w19["lon"] == pytest.approx(30.90) and w19["lat"] == pytest.approx(31.10)

    # Week 23 (index 4): prior 4 weeks are [0.40, 0.50, 0.60, 0.15].
    w23 = feat_2024[(0, 23)]
    assert w23["ndvi_mean"] == pytest.approx(0.70, abs=1e-6)
    assert w23["ndvi_lag_1w"] == pytest.approx(0.15, abs=1e-6)
    assert w23["ndvi_roll_2w"] == pytest.approx((0.60 + 0.15) / 2.0, abs=1e-5)
    assert w23["ndvi_roll_4w"] == pytest.approx((0.40 + 0.50 + 0.60 + 0.15) / 4.0, abs=1e-5)
    assert w23["ndvi_slope_2w"] == pytest.approx(0.15 - 0.60, abs=1e-5)
    assert w23["ndvi_slope_4w"] == pytest.approx((0.15 - 0.40) / 3.0, abs=1e-5)
    # Lagged anomaly at week 23 equals week 22 anomaly (0.15 - 0.55 = -0.40).
    assert w23["anomaly_lag_1w"] == pytest.approx(-0.40, abs=1e-5)
    assert w23["heatwave_days_2w"] == 0
    assert w23["et0_sum_2w_mm"] == pytest.approx(84.0, abs=1e-4)  # 2 weeks * 7 days * 6.0 mm
    assert w23["vpd_kpa_max_2w"] == pytest.approx(2.5, abs=1e-5)

    # Regional seasonal summary verification
    reg_table = read_delta_version(summary_table_path(root)).cast(GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW)
    assert reg_table.schema == GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW
    reg_2024 = {
        (row["zone"], row["iso_week"], row["is_cropland"]): row for row in reg_table.to_pylist() if row["year"] == 2024
    }
    # NW cropland week 22: cell 0 is active (1/1 = 100% coverage) and severely stressed (100% stressed).
    nw_w22 = reg_2024[("NW", 22, True)]
    assert nw_w22["active_cells"] == 1 and nw_w22["total_cells"] == 1
    assert nw_w22["coverage_pct"] == pytest.approx(100.0)
    assert nw_w22["ndvi_p50"] == pytest.approx(0.15, abs=1e-5)
    assert nw_w22["stressed_cropland_pct"] == pytest.approx(100.0)

    # SW non-cropland week 22: active but non-cropland -> stressed_cropland_pct is NULL.
    sw_w22 = reg_2024[("SW", 22, False)]
    assert sw_w22["active_cells"] == 1 and sw_w22["stressed_cropland_pct"] is None

    # Audit log contains entries for both new marts.
    assert len(read_dq_audit_log(root, dataset="gold/crop_stress_features").to_pylist()) == len(YEARS)
    assert len(read_dq_audit_log(root, dataset="gold/regional_seasonal_summary").to_pylist()) == len(YEARS)


# ─── as_of helper: complete vs in-progress seasons, no wall clock ───


def _trim_weather_after(root: Path, year: int, last_day: date) -> None:
    """Drop one year's weather after a date via Delta replaceWhere."""
    rows = [
        row for row in _read_year_rows(weather_table_path(root), SILVER_WEATHER_ARROW, year) if row["date"] <= last_day
    ]
    write_delta_replace_where(
        weather_table_path(root),
        pa.Table.from_pylist(rows, schema=SILVER_WEATHER_ARROW),
        predicate=f"year = {year}",
        partition_by=["year"],
        schema=SILVER_WEATHER_ARROW,
    )


def _add_ndvi_date(root: Path, year: int, day: date, value: float = 0.30) -> None:
    """Add or overwrite one acquisition date in silver/ndvi Delta table."""
    rows = [
        dict(
            cell_id=cell_id,
            date=day,
            year=year,
            zone=CELL_ZONES[cell_id],
            ndvi=value,
            valid_pixels=100,
            total_pixels=100,
            masked_pixels=0,
            valid_fraction=1.0,
            masked_pct=0.0,
            status="ok",
            tile_id="36RTV",
        )
        for cell_id in (0, 1, 2, 3)
    ]
    write_delta_replace_where(
        ndvi_table_path(root),
        pa.Table.from_pylist(rows, schema=SILVER_NDVI_ARROW),
        predicate=f"year = {year} AND date = '{day.isoformat()}'",
        partition_by=["year", "zone"],
        schema=SILVER_NDVI_ARROW,
    )


def _extend_weather_to(root: Path, year: int, last_day: date) -> None:
    rows = _read_year_rows(weather_table_path(root), SILVER_WEATHER_ARROW, year)
    present = {row["date"] for row in rows}
    day = max(present) if present else date(year, 5, 1)
    while day < last_day:
        day += timedelta(days=1)
        if day not in present:
            rows.append(
                dict(
                    date=day,
                    year=year,
                    tmax_c=35.0,
                    tmin_c=25.0,
                    tmean_c=30.0,
                    precip_mm=0.0,
                    et0_mm=6.0,
                    vpd_kpa_max=2.5,
                )
            )
    write_delta_replace_where(
        weather_table_path(root),
        pa.Table.from_pylist(rows, schema=SILVER_WEATHER_ARROW),
        predicate=f"year = {year}",
        partition_by=["year"],
        schema=SILVER_WEATHER_ARROW,
    )


def test_complete_season_as_of_is_the_configured_season_end(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    state = season_state(root, config, 2023)
    assert state.complete is True
    assert state.as_of == date(2023, 9, 30)
    assert state.as_of == season_end(config, 2023)
    assert complete_years(root, config, YEARS) == tuple(sorted(YEARS))


def test_in_progress_as_of_is_min_of_last_acquisition_and_last_weather(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    as_of = date(2024, 7, 3)
    _trim_weather_after(root, 2024, as_of)
    _add_ndvi_date(root, 2024, as_of - timedelta(days=2))
    state = season_state(root, config, 2024)
    assert state.complete is False
    assert state.latest_weather == as_of
    assert state.latest_acquisition == as_of - timedelta(days=2)
    assert state.as_of == as_of - timedelta(days=2)


def test_incomplete_weather_keeps_a_season_out_of_the_complete_pool(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    dropped = date(2024, 7, 15)
    rows = [
        row for row in _read_year_rows(weather_table_path(root), SILVER_WEATHER_ARROW, 2024) if row["date"] != dropped
    ]
    write_delta_replace_where(
        weather_table_path(root),
        pa.Table.from_pylist(rows, schema=SILVER_WEATHER_ARROW),
        predicate="year = 2024",
        partition_by=["year"],
        schema=SILVER_WEATHER_ARROW,
    )
    _add_ndvi_date(root, 2024, date(2024, 9, 30))
    assert season_state(root, config, 2024).complete is False
    assert 2024 not in complete_years(root, config, YEARS)


def test_week_is_observed_only_once_its_sunday_has_passed() -> None:
    assert week_is_observed(date(2023, 9, 18), date(2023, 9, 24)) is True
    assert week_is_observed(date(2023, 9, 25), date(2023, 9, 27)) is False
    assert week_is_observed(date(2023, 9, 25), None) is False


def test_complete_season_never_reports_not_yet_observed(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    build_weekly_ndvi(root, config, force=True)
    all_rows = read_delta_version(weekly_table_path(root)).cast(GOLD_WEEKLY_NDVI_ARROW).to_pylist()
    assert "not_yet_observed" not in {row["status"] for row in all_rows}


def test_in_progress_weeks_after_as_of_are_not_yet_observed(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    as_of = date(2024, 7, 3)
    _trim_weather_after(root, 2024, as_of)
    _add_ndvi_date(root, 2024, as_of)
    build_weekly_ndvi(root, config, years=[2024], force=True)
    rows = {
        (row["cell_id"], row["week_start"]): row
        for row in _read_year_rows(weekly_table_path(root), GOLD_WEEKLY_NDVI_ARROW, 2024)
    }
    containing = iso_week_start(as_of)
    assert containing == date(2024, 7, 1)
    assert rows[(0, containing)]["status"] == "not_yet_observed"
    assert rows[(0, containing)]["ndvi_mean"] is None
    assert rows[(0, date(2024, 6, 24))]["status"] == "insufficient_observations"
    for week in season_weeks(2024, 19, 38):
        if week + timedelta(days=6) > as_of:
            assert rows[(0, week)]["status"] == "not_yet_observed"
        else:
            assert rows[(0, week)]["status"] != "not_yet_observed"


def test_late_last_acquisition_in_complete_season_keeps_week_38_evaluated(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    _add_ndvi_date(root, 2023, date(2023, 9, 22))
    state = season_state(root, config, 2023)
    assert state.complete is True
    assert state.latest_acquisition == date(2023, 9, 22)
    assert state.as_of == date(2023, 9, 30)
    build_weekly_ndvi(root, config, years=[2023], force=True)
    week38 = season_weeks(2023, 19, 38)[-1]
    assert week38 == date(2023, 9, 18)
    rows = {
        (row["cell_id"], row["week_start"]): row
        for row in _read_year_rows(weekly_table_path(root), GOLD_WEEKLY_NDVI_ARROW, 2023)
    }
    assert rows[(0, week38)]["status"] != "not_yet_observed"


def test_anomaly_propagates_not_yet_observed(gold_env: tuple[Path, Config]) -> None:
    root, config = gold_env
    as_of = date(2024, 7, 3)
    _trim_weather_after(root, 2024, as_of)
    _add_ndvi_date(root, 2024, as_of)
    build_weekly_ndvi(root, config, years=[2024], force=True)
    build_anomaly(root, config, years=[2024], force=True)
    week = iso_week_start(as_of)
    weekly = {
        (row["cell_id"], row["week_start"]): row
        for row in _read_year_rows(weekly_table_path(root), GOLD_WEEKLY_NDVI_ARROW, 2024)
    }
    anomaly = {
        (row["cell_id"], row["week_start"]): row
        for row in _read_year_rows(anomaly_table_path(root), GOLD_NDVI_ANOMALY_ARROW, 2024)
    }
    assert weekly[(0, week)]["status"] == "not_yet_observed"
    assert anomaly[(0, week)]["status"] == "not_yet_observed"
    assert anomaly[(0, week)]["anomaly"] is None
    assert anomaly[(0, week)]["ndvi_mean"] is None


def test_partial_season_is_excluded_from_another_years_baseline(tmp_path: Path) -> None:
    years = (2020, 2021, 2022, 2023, 2024)
    root, config = _make_gold_env(tmp_path / "five", years)
    as_of = date(2024, 7, 3)
    _trim_weather_after(root, 2024, as_of)
    _add_ndvi_date(root, 2024, as_of)
    build_weekly_ndvi(root, config, force=True)
    build_anomaly(root, config, force=True)
    week19 = _week19_monday(2023)
    row = next(
        row
        for row in _read_year_rows(anomaly_table_path(root), GOLD_NDVI_ANOMALY_ARROW, 2023)
        if row["cell_id"] == 0 and row["week_start"] == week19
    )
    assert row["status"] == "ok"
    assert row["n_baseline_years"] == 3
    assert row["baseline_median"] == pytest.approx(0.20, abs=1e-6)


def test_baseline_with_fewer_than_three_complete_years_gives_no_baseline(tmp_path: Path) -> None:
    root, config = _make_gold_env(tmp_path / "four", YEARS)
    as_of = date(2024, 7, 3)
    _trim_weather_after(root, 2024, as_of)
    _add_ndvi_date(root, 2024, as_of)
    build_weekly_ndvi(root, config, force=True)
    build_anomaly(root, config, force=True)
    week19 = _week19_monday(2023)
    row = next(
        row
        for row in _read_year_rows(anomaly_table_path(root), GOLD_NDVI_ANOMALY_ARROW, 2023)
        if row["cell_id"] == 0 and row["week_start"] == week19
    )
    assert row["status"] == "no_baseline"
    assert row["n_baseline_years"] == 2
    assert row["anomaly"] is None


# ─── Delta commit-metadata input change detection (zero sidecars) ───


def test_silver_change_rebuilds_only_changed_weekly_and_dependent_anomalies(
    gold_env: tuple[Path, Config],
) -> None:
    root, config = gold_env
    build_weekly_ndvi(root, config, force=True)
    build_anomaly(root, config, force=True)
    build_weekly_weather(root, config, force=True)

    # Update one Silver NDVI slice in 2022 via Delta replaceWhere.
    day_2022 = _week19_monday(2022)
    _add_ndvi_date(root, 2022, day_2022, value=0.33)

    weekly = build_weekly_ndvi(root, config)
    assert weekly["rebuilt_due_to_input_change"] == 1
    assert weekly["built"] == 0
    assert weekly["skipped"] == len(YEARS) - 1
    changed = [item for item in weekly["years"] if item["status"] == "rebuilt_due_to_input_change"]
    assert [item["year"] for item in changed] == [2022]

    anomaly = build_anomaly(root, config)
    assert anomaly["rebuilt_due_to_input_change"] == len(YEARS)
    assert anomaly["skipped"] == 0


def test_weather_change_rebuilds_only_affected_year_and_in_progress_advances(
    gold_env: tuple[Path, Config],
) -> None:
    root, config = gold_env
    as_of = date(2024, 7, 3)
    _trim_weather_after(root, 2024, as_of)
    _add_ndvi_date(root, 2024, as_of)
    build_weekly_weather(root, config, force=True)
    build_weekly_ndvi(root, config, force=True)

    second = build_weekly_ndvi(root, config)
    assert second["skipped"] == len(YEARS)
    assert second["rebuilt_due_to_input_change"] == 0

    _add_ndvi_date(root, 2024, as_of + timedelta(days=2))
    _extend_weather_to(root, 2024, as_of + timedelta(days=2))
    third_wx = build_weekly_weather(root, config)
    assert third_wx["rebuilt_due_to_input_change"] == 1
    assert third_wx["skipped"] == len(YEARS) - 1

    third_ndvi = build_weekly_ndvi(root, config, years=[2024])
    assert third_ndvi["rebuilt_due_to_input_change"] == 1
    assert third_ndvi["years"][0]["as_of"] == as_of + timedelta(days=2)


def test_gold_quarantines_corrupt_silver_row_during_weekly_build(gold_env: tuple[Path, Config]) -> None:
    """An out-of-bounds Silver NDVI value triggers Gold quarantine + dq_audit_log."""
    root, config = gold_env
    # Inject a corrupt NDVI value directly into 2024 week 19 for cell 0 (1 of 80 cell-weeks -> 1.25% < 25% cap).
    monday = _week19_monday(2024)
    corrupt_rows = []
    for day_off in (0, 1, 2, 3, 4):
        day = monday + timedelta(days=day_off)
        for cell_id in (0, 1, 2, 3):
            val = 1.50 if cell_id == 0 else _synthetic_ndvi(2024, cell_id, day, monday)
            corrupt_rows.append(
                dict(
                    cell_id=cell_id,
                    date=day,
                    year=2024,
                    zone=CELL_ZONES[cell_id],
                    ndvi=val,
                    valid_pixels=100 if val is not None else 0,
                    total_pixels=100,
                    masked_pixels=0 if val is not None else 100,
                    valid_fraction=1.0 if val is not None else 0.0,
                    masked_pct=0.0 if val is not None else 100.0,
                    status="ok" if val is not None else "masked",
                    tile_id="36RTV" if val is not None else None,
                )
            )
    write_delta_replace_where(
        ndvi_table_path(root),
        pa.Table.from_pylist(corrupt_rows, schema=SILVER_NDVI_ARROW),
        predicate="year = 2024",
        partition_by=["year", "zone"],
        schema=SILVER_NDVI_ARROW,
    )

    result = build_weekly_ndvi(root, config, years=[2024], force=True, run_id="gold_q_run")
    assert result["quarantined_rows"] == 1
    assert result["years"][0]["rows"] == 4 * 20 - 1
    assert list((root / "quarantine" / "gold" / "weekly_ndvi" / "year=2024" / "run_id=gold_q_run").glob("*.parquet"))
    audit = read_dq_audit_log(root, run_id="gold_q_run", dataset="gold/weekly_ndvi").to_pylist()
    assert len(audit) == 1
    assert audit[0]["quarantined_rows"] == 1
    assert audit[0]["status"] == "quarantined"


def test_gold_cli_subcommands_and_orbit_diagnostic(gold_env: tuple[Path, Config]) -> None:
    import yaml

    from delta_crops.gold import cli as gold_cli
    from delta_crops.gold.orbits import cropland_orbit_diagnostic, format_orbit_diagnostic

    root, config = gold_env
    cfg_path = root / "aoi.yaml"
    raw = yaml.safe_load(Path("config/aoi.yaml").read_text(encoding="utf-8"))
    raw["seasons"]["years"] = list(YEARS)
    raw["seasons"]["focus"] = max(YEARS)
    cfg_path.write_text(yaml.safe_dump(raw), encoding="utf-8")

    base_args = ["--data-dir", str(root), "--config", str(cfg_path)]
    assert gold_cli.main([*base_args, "weather", "--force"]) == 0
    assert gold_cli.main([*base_args, "weekly", "--force"]) == 0
    assert gold_cli.main([*base_args, "anomaly", "--force"]) == 0
    assert gold_cli.main([*base_args, "features", "--force"]) == 0
    assert gold_cli.main([*base_args, "summary", "--force"]) == 0
    assert gold_cli.main([*base_args, "verify"]) == 0

    diag = cropland_orbit_diagnostic(root, config)
    assert diag["per_orbit"]
    formatted = format_orbit_diagnostic(diag)
    assert "cropland mean NDVI by orbit" in formatted
    assert "R021" in formatted
