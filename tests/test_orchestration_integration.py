"""Real CLI end-to-end integration test over the Delta Lake medallion pipeline.

The four CLI ``main()`` functions run unchanged. Only the three network
boundaries are mocked: STAC search, remote raster window reads, and Open-Meteo.
Everything else (Bronze COG writes and Delta ledger, Silver Delta NDVI, quality,
Gold Delta builds including feature and summary marts, Delta audit logging,
idempotent backfill replay, and lakehouse maintenance) is real local I/O.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pytest
import yaml
from prefect.testing.utilities import prefect_test_harness

from delta_crops.config import load_config
from delta_crops.contracts.audit import read_pipeline_runs
from delta_crops.contracts.schemas import (
    SILVER_CELLS_ARROW,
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
from delta_crops.gold.orbits import orbits_table_path
from delta_crops.gold.weekly import iso_week_start
from delta_crops.ingestion import bronze, weather
from delta_crops.ingestion.earth_search import Scene
from delta_crops.orchestration.flow import ELT_FLOW_NAME, lakehouse_elt_flow, lakehouse_maintenance_flow
from delta_crops.transform.cells import cells_path
from delta_crops.transform.grid import (
    aoi_polygon,
    cell_block_5km_ids,
    cell_ids,
    cell_mask,
    cell_zones,
    centroid_lonlat,
    make_grid,
)
from delta_crops.transform.silver import ndvi_table_path
from delta_crops.transform.weather import weather_table_path

pytestmark = pytest.mark.flow

SEASON_YEAR = 2027
IMAGERY_DAYS = (11, 13, 16)  # ISO week 19 of 2027
WEATHER_DAYS = range(10, 17)  # season starts 10 May; 17 May is missing -> in progress


@pytest.fixture(scope="session", autouse=True)
def _prefect_harness():
    """One ephemeral Prefect server for this module; never a live server."""
    with prefect_test_harness():
        yield


def _write_config(path: Path) -> None:
    raw = yaml.safe_load(Path("config/aoi.yaml").read_text(encoding="utf-8"))
    raw["name"] = "integration-tiny"
    raw["bbox"] = {"west": 30.90, "south": 30.80, "east": 30.91, "north": 30.81}
    raw["seasons"] = {
        "focus": SEASON_YEAR,
        "years": [SEASON_YEAR],
        "window": {"start": "05-10", "end": "05-17"},
        "label": "integration",
    }
    raw["gold"]["weeks"] = {"first": 19, "last": 19}
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")


def _write_fixtures(root: Path, config) -> None:
    """Silver Delta cells, weather, and orbits fixtures; no network required."""
    grid = make_grid(config.bbox)
    keep = cell_mask(grid, aoi_polygon(config.bbox))
    keep_flat = keep.ravel()
    lon, lat = centroid_lonlat(grid)
    rows_idx = np.repeat(np.arange(grid.nrows, dtype=np.int16), grid.ncols)[keep_flat]
    cols_idx = np.tile(np.arange(grid.ncols, dtype=np.int16), grid.nrows)[keep_flat]
    n_kept = int(keep_flat.sum())
    cells_table = pa.Table.from_arrays(
        [
            pa.array(cell_ids(grid)[keep_flat], pa.int32()),
            pa.array(rows_idx, pa.int16()),
            pa.array(cols_idx, pa.int16()),
            pa.array(lon.reshape(grid.shape).ravel()[keep_flat], pa.float64()),
            pa.array(lat.reshape(grid.shape).ravel()[keep_flat], pa.float64()),
            pa.array(np.ones(n_kept, dtype="float32"), pa.float32()),
            pa.array(np.ones(n_kept, dtype=bool), pa.bool_()),
            pa.array(np.full(n_kept, 40, dtype="int16"), pa.int16()),
            pa.array(cell_block_5km_ids(grid)[keep_flat], pa.int32()),
            pa.array(cell_zones(grid)[keep_flat].tolist(), pa.string()),
        ],
        schema=SILVER_CELLS_ARROW,
    )
    write_delta(cells_path(root), cells_table, mode="overwrite", schema=SILVER_CELLS_ARROW)

    days = [date(SEASON_YEAR, 5, day) for day in WEATHER_DAYS]
    weather_table = pa.Table.from_pylist(
        [
            dict(
                date=day,
                year=SEASON_YEAR,
                tmax_c=35.0,
                tmin_c=22.0,
                tmean_c=28.5,
                precip_mm=0.0,
                et0_mm=6.0,
                vpd_kpa_max=2.5,
            )
            for day in days
        ],
        schema=SILVER_WEATHER_ARROW,
    )
    write_delta_replace_where(
        weather_table_path(root),
        weather_table,
        predicate=f"year = {SEASON_YEAR}",
        partition_by=["year"],
        schema=SILVER_WEATHER_ARROW,
    )

    now = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    orbit_days = [date(SEASON_YEAR, 5, day) for day in IMAGERY_DAYS]
    orbits_table = pa.Table.from_pylist(
        [
            dict(
                date=day,
                year=SEASON_YEAR,
                relative_orbit=21,
                orbit_label="R021",
                sensing_time_utc="08:51",
                tile_mix="36RTV",
                n_tiles=1,
                cloud_cover=1.0,
                processing_baseline="05.00",
                fetched_at_utc=now,
            )
            for day in orbit_days
        ],
        schema=SILVER_ORBITS_ARROW,
    )
    write_delta_replace_where(
        orbits_table_path(root),
        orbits_table,
        predicate=f"year = {SEASON_YEAR}",
        partition_by=["year"],
        schema=SILVER_ORBITS_ARROW,
    )


def _scene(day: int) -> Scene:
    item_id = f"S2A_36RTV_202705{day:02d}_0_L2A"
    acquired = datetime(SEASON_YEAR, 5, day, 8, 51, tzinfo=timezone.utc)
    return Scene(
        item_id=item_id,
        tile="36RTV",
        acquired=acquired,
        baseline=(5, 0),
        cloud_cover=1.0,
        hrefs={band: f"https://example.test/{item_id}/{band}.tif" for band in ("B04", "B08", "SCL")},
    )


def _weather_payload() -> dict:
    days = [date(SEASON_YEAR, 5, day).isoformat() for day in WEATHER_DAYS]
    return {
        "daily": {
            "time": days,
            "temperature_2m_max": [35.0] * len(days),
            "temperature_2m_min": [22.0] * len(days),
            "temperature_2m_mean": [28.5] * len(days),
            "precipitation_sum": [0.0] * len(days),
            "shortwave_radiation_sum": [25.0] * len(days),
        }
    }


def _patch_network(monkeypatch, config):
    """Mock only STAC search, remote raster reads, and the Open-Meteo request."""
    from delta_crops.ingestion import cli as ingest_cli

    grid = make_grid(config.bbox)
    read_calls: list[str] = []

    def fake_read_window(href: str, bbox):
        read_calls.append(href)
        band = href.rsplit("/", 1)[-1].split(".")[0]
        if band == "SCL":
            array, nodata = np.full(grid.pixel_shape, 4, dtype="uint8"), 0
        elif band == "B04":
            array, nodata = np.full(grid.pixel_shape, 1000, dtype="uint16"), 0
        else:
            array, nodata = np.full(grid.pixel_shape, 3000, dtype="uint16"), 0
        return array, grid.pixel_transform, "EPSG:32636", nodata

    monkeypatch.setattr(ingest_cli, "search_scenes", lambda **kwargs: [_scene(day) for day in IMAGERY_DAYS])
    monkeypatch.setattr(bronze, "read_window", fake_read_window)
    monkeypatch.setattr(weather, "fetch_daily", lambda *a, **k: _weather_payload())
    return read_calls


def _wrap_mains(monkeypatch, calls: dict[str, list[list[str]]]) -> None:
    """Record the real CLI argv, then call the real main()."""
    from delta_crops.gold import cli as gold_cli
    from delta_crops.ingestion import cli as ingest_cli
    from delta_crops.quality import cli as quality_cli
    from delta_crops.transform import cli as transform_cli

    for name, module in (
        ("ingest", ingest_cli),
        ("silver", transform_cli),
        ("quality", quality_cli),
        ("gold", gold_cli),
    ):
        original = module.main

        def wrapper(argv: list[str], _name=name, _original=original) -> int:
            calls.setdefault(_name, []).append(list(argv))
            return _original(argv)

        monkeypatch.setattr(module, "main", wrapper)


def _run(root: Path, config_path: Path, **kwargs):
    return lakehouse_elt_flow(
        data_dir=str(root),
        config_path=str(config_path),
        retries=3,
        retry_delays=[0.0, 0.0, 0.0],
        **kwargs,
    )


def _audit_runs(root: Path) -> list[dict]:
    rows = read_pipeline_runs(root).to_pylist()
    rows.sort(key=lambda row: (row["started_at_utc"], row["run_id"]))
    return rows


def test_real_four_cli_pipeline_backfill_and_maintenance(monkeypatch, tmp_path):
    config_path = tmp_path / "aoi.yaml"
    _write_config(config_path)
    config = load_config(config_path)
    _write_fixtures(tmp_path, config)
    read_calls = _patch_network(monkeypatch, config)

    calls: dict[str, list[list[str]]] = {}
    _wrap_mains(monkeypatch, calls)

    first_result = _run(tmp_path, config_path, mode="incremental")
    assert first_result["status"] == "ok"
    first = first_result["record"]

    # All four real tasks ran with the flow's flags.
    assert set(calls) == {"ingest", "silver", "quality", "gold"}
    assert "--no-checksum" in calls["ingest"][0]
    assert ["--allow-partial-weather-year", str(SEASON_YEAR)] == calls["ingest"][0][
        calls["ingest"][0].index("--allow-partial-weather-year") : calls["ingest"][0].index(
            "--allow-partial-weather-year"
        )
        + 2
    ]
    assert "--no-verify-checksum" in calls["silver"][0]
    assert any("build" in argv for argv in calls["gold"])
    assert any("verify" in argv for argv in calls["gold"])
    assert all("--summary-json" in argv for argv in calls["ingest"] + calls["silver"])

    # Real Bronze, Silver, and Gold Delta tables exist with zero sidecars or JSONL logs.
    assert is_delta_table(bronze.ingestion_log_path(tmp_path))
    assert is_delta_table(ndvi_table_path(tmp_path))
    for table in (
        "weekly_ndvi",
        "weekly_weather",
        "ndvi_anomaly",
        "crop_stress_features",
        "regional_seasonal_summary",
    ):
        assert is_delta_table(tmp_path / "gold" / table)
    assert not list(tmp_path.rglob("*.fingerprint.json"))
    assert not (tmp_path / "_logs" / "pipeline_runs.jsonl").exists()
    assert iso_week_start(date(SEASON_YEAR, 5, 16)) == date(SEASON_YEAR, 5, 10)

    # Real counts in the run record and Delta audit table.
    assert first["status"] == "ok"
    assert first["ingest"]["new"] == len(IMAGERY_DAYS) * 3
    assert first["ingest"]["skipped"] == 0
    assert first["ingest"]["bytes"] > 0
    assert first["ingest"]["weather"] == {str(SEASON_YEAR): "partial"}
    assert first["silver"]["built"] == len(IMAGERY_DAYS)
    assert first["silver"]["failed"] == 0
    assert first["quality"]["status"] == "passed"
    assert first["gold"]["tables"]["weekly_ndvi"]["built"] == 1
    assert first["gold"]["tables"]["weekly_weather"]["built"] == 1
    assert first["gold"]["tables"]["ndvi_anomaly"]["built"] == 1
    assert first["gold"]["tables"]["crop_stress_features"]["built"] == 1
    assert first["gold"]["tables"]["regional_seasonal_summary"]["built"] == 1
    assert first["gold_verify"] == "ok"

    # Second run (incremental): answered from Delta ledger and commit metadata.
    read_calls.clear()
    calls.clear()
    second_result = _run(tmp_path, config_path, mode="incremental")
    assert second_result["status"] == "ok"
    second = second_result["record"]

    assert read_calls == []
    assert second["ingest"]["new"] == 0
    assert second["ingest"]["skipped"] == len(IMAGERY_DAYS) * 3
    assert second["silver"]["built"] == 0
    assert second["silver"]["skipped"] == len(IMAGERY_DAYS)
    assert second["silver"]["rebuilt_due_to_input_change"] == 0
    assert second["gold"]["tables"]["weekly_ndvi"]["built"] == 0
    assert second["gold"]["tables"]["weekly_ndvi"]["skipped"] == 1
    assert second["gold"]["tables"]["weekly_weather"]["skipped"] == 1
    assert second["gold"]["tables"]["ndvi_anomaly"]["skipped"] == 1
    assert second["gold"]["tables"]["crop_stress_features"]["skipped"] == 1
    assert second["gold"]["tables"]["regional_seasonal_summary"]["skipped"] == 1
    assert second["quality"]["status"] == "passed"

    # Third run (explicit backfill replay): advances Delta versions with zero duplicates.
    ndvi_v_before = table_version(ndvi_table_path(tmp_path))
    features_v_before = table_version(tmp_path / "gold" / "crop_stress_features")
    ndvi_rows_before = read_delta_version(ndvi_table_path(tmp_path)).num_rows
    features_rows_before = read_delta_version(tmp_path / "gold" / "crop_stress_features").num_rows

    replay_result = _run(tmp_path, config_path, years=[SEASON_YEAR], mode="backfill")
    assert replay_result["status"] == "ok"
    assert replay_result["mode"] == "backfill"
    assert replay_result["record"]["silver"]["built"] == len(IMAGERY_DAYS)
    assert replay_result["record"]["gold"]["tables"]["crop_stress_features"]["built"] == 1
    assert table_version(ndvi_table_path(tmp_path)) > ndvi_v_before
    assert table_version(tmp_path / "gold" / "crop_stress_features") > features_v_before

    ndvi_after = read_delta_version(ndvi_table_path(tmp_path))
    features_after = read_delta_version(tmp_path / "gold" / "crop_stress_features")
    assert ndvi_after.num_rows == ndvi_rows_before
    assert features_after.num_rows == features_rows_before
    ndvi_keys = {(row["cell_id"], row["date"]) for row in ndvi_after.to_pylist()}
    assert len(ndvi_keys) == ndvi_rows_before

    # Fourth step: maintenance flow compacts/Z-orders, dry-run vacuums, and reports health.
    maint_result = lakehouse_maintenance_flow(
        data_dir=str(tmp_path),
        config_path=str(config_path),
        retention_hours=0,
        dry_run_vacuum=True,
        enforce_retention_duration=False,
    )
    assert maint_result["status"] == "ok"
    assert maint_result["optimize"]["silver/ndvi"]["z_order_columns"] == ["cell_id", "date"]
    assert maint_result["optimize"]["gold/crop_stress_features"]["z_order_columns"] == ["cell_id", "week_start"]
    assert maint_result["health"]["tables"]["gold/regional_seasonal_summary"]["exists"] is True

    runs = _audit_runs(tmp_path)
    assert len(runs) == 4
    assert [row["mode"] for row in runs] == ["incremental", "incremental", "backfill", "maintenance"]
    assert all(row["flow_name"] == ELT_FLOW_NAME and row["status"] == "ok" for row in runs)
    assert json.loads(runs[-1]["tasks_json"])["health"]["status"] == "ok"
