"""Offline unit and Delta Lake tests for Bronze -> Silver transforms.

Unit tests use tiny arrays; the slow stable-target test requires the real local report.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import pytest

from delta_crops.config import data_dir, load_config
from delta_crops.transform import silver
from delta_crops.transform.grid import Grid
from delta_crops.transform.reflectance import (
    REFLECTANCE_SCALE,
    ndvi_from_reflectance,
    ndvi_with_mask,
    to_reflectance,
    valid_pixel_mask,
)


# --------------------------------------------------------------------------- #
# Reflectance and NDVI
# --------------------------------------------------------------------------- #
def test_to_reflectance_is_scale_only():
    dn = np.array([[0, 1000, 10000]], dtype="uint16")
    assert np.allclose(to_reflectance(dn), dn.astype("float32") * REFLECTANCE_SCALE)
    # no -0.1 offset, no clipping
    assert to_reflectance(np.array([0], dtype="uint16"))[0] == pytest.approx(0.0)
    assert to_reflectance(np.array([20000], dtype="uint16"))[0] == pytest.approx(2.0)


def test_ndvi_handles_zero_denominator_and_is_bounded():
    red = np.array([0, 1000, 5000], dtype="float32")
    nir = np.array([0, 3000, 5000], dtype="float32")
    ndvi = ndvi_from_reflectance(red, nir)
    assert np.isnan(ndvi[0])  # 0/0 must not be 0 or inf
    assert ndvi[1] == pytest.approx(0.5)
    assert ndvi[2] == pytest.approx(0.0)
    assert np.all(np.isnan(ndvi) | ((ndvi >= -1) & (ndvi <= 1)))


def test_valid_pixel_mask_drops_zeros_and_masked_scl_classes():
    red = np.array([[1000, 0, 1000, 1000]])
    nir = np.array([[3000, 3000, 0, 3000]])
    scl = np.array([[4, 4, 4, 3]])  # last pixel is cloud shadow
    valid = valid_pixel_mask(red, nir, scl, (0, 1, 2, 3, 8, 9, 10, 11))
    assert valid.tolist() == [[True, False, False, False]]


def test_ndvi_with_mask_keeps_kept_classes_only():
    red = np.full((1, 4), 1000, dtype="uint16")
    nir = np.full((1, 4), 3000, dtype="uint16")
    scl = np.array([[4, 6, 7, 9]])  # vegetation, water, unclassified, cloud
    ndvi, valid = ndvi_with_mask(red, nir, scl, (0, 1, 2, 3, 8, 9, 10, 11))
    assert valid.tolist() == [[True, True, True, False]]
    assert np.isnan(ndvi[0, 3])
    assert np.allclose(ndvi[0, :3], 0.5)


# --------------------------------------------------------------------------- #
# Cell aggregation
# --------------------------------------------------------------------------- #
def _tiny_grid() -> Grid:
    """2x2 cells of 100 m -> 20x20 pixels at 10 m."""
    return Grid(x0=0.0, y0=0.0, ncols=2, nrows=2, cell_size_m=100)


def test_aggregate_canvas_uses_valid_pixels_as_denominator():
    grid = _tiny_grid()
    canvas = np.full(grid.pixel_shape, np.nan, dtype="float32")
    claimed = np.zeros(grid.pixel_shape, dtype=bool)
    # Cell (0,0): 50 of 100 pixels valid with NDVI 0.4 (exactly the threshold).
    canvas[0:5, 0:10] = 0.4
    claimed[0:5, 0:10] = True
    # Cell (0,1): 40 pixels valid -> below 50 %, NDVI must be NULL.
    canvas[0:4, 10:20] = 0.6
    claimed[0:4, 10:20] = True

    total_px = np.full(grid.shape, 100, dtype=np.int32)
    keep = np.ones(grid.shape, dtype=bool)
    out = silver.aggregate_canvas(canvas, claimed, total_px, keep, 0.5, grid)

    assert out["valid_pixels"][0] == 50
    assert out["ndvi"][0] == pytest.approx(0.4)
    assert out["masked_pct"][0] == pytest.approx(50.0)
    assert out["valid_pixels"][1] == 40
    assert np.isnan(out["ndvi"][1])
    assert out["masked_pct"][1] == pytest.approx(60.0)


def test_aggregate_canvas_counts_only_in_aoi_pixels_in_masked_pct():
    grid = _tiny_grid()
    canvas = np.full(grid.pixel_shape, np.nan, dtype="float32")
    claimed = np.zeros(grid.pixel_shape, dtype=bool)
    # Full valid cell, but the cell only has 60 in-AOI pixels (edge cell).
    canvas[0:10, 0:10] = 0.2
    claimed[0:10, 0:10] = True

    total_px = np.full(grid.shape, 100, dtype=np.int32)
    total_px[0, 0] = 60
    keep = np.ones(grid.shape, dtype=bool)
    out = silver.aggregate_canvas(canvas, claimed, total_px, keep, 0.5, grid)
    assert out["masked_pct"][0] == pytest.approx(0.0)


# --------------------------------------------------------------------------- #
# Tile merge
# --------------------------------------------------------------------------- #
def test_merge_block_first_valid_pixel_wins():
    canvas = np.full((10, 10), np.nan, dtype="float32")
    claimed = np.zeros((10, 10), dtype=bool)
    keep = np.ones((10, 10), dtype=bool)

    high = np.full((10, 10), 0.1, dtype="float32")
    valid = np.ones((10, 10), dtype=bool)
    assert silver.merge_block(canvas, claimed, high, valid, keep, 0, 0).written == 100
    assert np.allclose(canvas, 0.1)

    low = np.full((10, 10), 0.9, dtype="float32")
    result = silver.merge_block(canvas, claimed, low, valid, keep, 0, 0)
    assert result.written == 0
    assert np.allclose(canvas, 0.1)  # the first tile keeps the pixel


def test_merge_block_respects_placed_offset_and_aoi_mask():
    canvas = np.full((10, 10), np.nan, dtype="float32")
    claimed = np.zeros((10, 10), dtype=bool)
    keep = np.zeros((10, 10), dtype=bool)
    keep[0:5, 0:5] = True
    block = np.full((10, 10), 0.3, dtype="float32")
    valid = np.ones((10, 10), dtype=bool)
    result = silver.merge_block(canvas, claimed, block, valid, keep, 0, 0)
    assert result.written == 25
    assert np.isnan(canvas[5:, :]).all()


# --------------------------------------------------------------------------- #
# Config and file layout
# --------------------------------------------------------------------------- #
def test_config_mask_set_is_the_documented_one():
    config = load_config()
    assert config.silver.min_valid_fraction == 0.5
    assert set(config.silver.masked_scl_classes) == {0, 1, 2, 3, 8, 9, 10, 11}
    assert config.silver.tile_priority == ("36RTV", "36RUV")


def test_ndvi_path_uses_hive_partitions(tmp_path):
    from datetime import date

    path = silver.ndvi_path(tmp_path, date(2023, 7, 1))
    assert path.relative_to(tmp_path).as_posix() == "silver/ndvi/year=2023/month=07/date=2023-07-01.parquet"


def test_is_valid_output_rejects_wrong_row_count(tmp_path):
    import pyarrow as pa

    table = pa.table({"cell_id": pa.array([1, 2, 3], type=pa.int32())})
    target = tmp_path / "x.parquet"
    silver.write_parquet_atomic(table, target)
    assert silver.is_valid_output(target, 3)
    assert not silver.is_valid_output(target, 4)
    assert not silver.is_valid_output(tmp_path / "missing.parquet", 3)


# --------------------------------------------------------------------------- #
# Cross-era stable target (Test 7): frozen within-orbit rule (D-035)
# --------------------------------------------------------------------------- #
def _qualifies(row: dict, rule: dict) -> bool:
    """Require the configured valid fraction and an allowed tile combination."""
    tiles = set(row["tile_mix"].split("+"))
    return row["option_c_valid_fraction"] >= rule["min_valid_fraction"] and any(
        tiles == set(allowed) for allowed in rule["allowed_tile_mixes"]
    )


def _orbit_results(rows: list[dict], rule: dict) -> list[dict]:
    """Summarize all configured groups before deciding whether the test passes."""
    results = []
    for orbit in rule["groups"]:
        years = {}
        for year in rule["years"]:
            selected = [
                r
                for r in rows
                if r["year"] == year
                and r["relative_orbit"] == int(orbit[1:])
                and rule["window"][0] <= r["date"].strftime("%m-%d") <= rule["window"][1]
                and _qualifies(r, rule)
            ]
            years[year] = {
                "dates": sorted(str(r["date"]) for r in selected),
                "red": float(np.median([r["median_red"] for r in selected])) if selected else None,
                "ndvi": float(np.median([r["median_ndvi"] for r in selected])) if selected else None,
            }
        eligible = all(len(y["dates"]) >= rule["min_qualifying_dates"] for y in years.values())
        result = {"orbit": orbit, "years": years, "eligible": eligible}
        if eligible:
            old, new = (years[y] for y in rule["years"])
            result["delta_red"] = abs(old["red"] - new["red"])
            result["delta_ndvi"] = abs(old["ndvi"] - new["ndvi"])
            result["passes"] = (
                result["delta_red"] <= rule["max_delta_median_red"]
                and result["delta_ndvi"] <= rule["max_delta_median_ndvi"]
            )
        results.append(result)
    return results


@pytest.mark.slow
def test_cross_era_stable_target_runs_and_is_within_tolerance():
    """Test 7 runs on real persisted measurements; missing data fails, never skips.

    It is marked slow because it needs the real-data report under ``data/``; the
    default suite must run on a fresh clone. When selected it still fails rather
    than skips if that report is missing.
    """
    import json
    import re
    import pyarrow.parquet as pq

    rule = load_config().silver.stable_target
    assert rule is not None
    assert (rule["class"], rule["erosion_px"], rule["min_component_px"]) == (50, 3, 10000)
    assert rule["require_dn_gt_one"] is True
    assert rule["pooling"] == "median_of_date_medians"
    assert rule["years"] == [2019, 2023]
    assert rule["window"] == ["06-01", "08-31"]
    assert rule["grouping"] == "relative_orbit" and rule["orbit_source"] == "s2:product_uri"
    assert rule["eligibility"] == "min_qualifying_dates_in_each_year"
    assert rule["verdict"] == "all_eligible_groups_pass_both_tolerances"
    assert rule["groups"] == {
        "R021": {"sensing_time_utc_minute": "08:41"},
        "R064": {"sensing_time_utc_minute": "08:51"},
    }
    assert rule["allowed_tile_mixes"] == [["36RTV", "36RUV"], ["36RUV"]]
    assert (rule["min_valid_fraction"], rule["min_qualifying_dates"]) == (0.5, 2)
    assert (rule["max_delta_median_red"], rule["max_delta_median_ndvi"]) == (0.02, 0.05)

    path = data_dir() / rule["report_path"]
    assert path.is_file(), (
        f"Required stable-target measurements missing: {path}. "
        "Restore/recreate stable_target_dates.parquet with the frozen Option C DN>1 "
        "measurements and s2:product_uri orbit metadata; this test cannot skip."
    )
    table = pq.read_table(path)
    metadata = table.schema.metadata or {}
    assert metadata.get(b"option_c") == b"WorldCover50; erosion3; components>=10000 pixels; same mask as existing test7"
    assert (
        metadata.get(b"validity")
        == b"both B04 and B08 DN > 1; SCL excluded 0,1,2,3,8,9,10,11; sorted-tile first valid mosaic"
    )
    rows = table.to_pylist()
    assert rows, "Stable-target measurement report is empty"
    assert len({r["date"] for r in rows}) == len(rows), "Duplicate stable-target dates"
    for row in rows:
        assert row["date"].year == row["year"]
        assert 0 <= row["option_c_valid_fraction"] <= 1
        assert np.isfinite(row["median_red"]) and np.isfinite(row["median_ndvi"])
        items = json.loads(row["source_items"])
        assert items, f"{row['date']}: missing source product metadata"
        derived = set()
        for props in items.values():
            match = re.search(r"_R(\d{3})_", props["s2:product_uri"])
            assert match, f"{row['date']}: product URI lacks relative orbit"
            derived.add(int(match.group(1)))
            assert props["datetime"][:10] == str(row["date"])
            assert props["datetime"][11:16] == row["sensing_time_utc_minute"]
        assert derived == {row["relative_orbit"]}, f"{row['date']}: orbit metadata mismatch"
        group = f"R{row['relative_orbit']:03d}"
        assert group in rule["groups"], f"Unexpected orbit {group}; never silently drop it"
        assert row["sensing_time_utc_minute"] == rule["groups"][group]["sensing_time_utc_minute"]

    results = _orbit_results(rows, rule)
    eligible = [r for r in results if r["eligible"]]
    assert eligible, "No orbit has enough qualifying dates in EACH year"
    for result in results:
        print(f"\n{result['orbit']} eligible={result['eligible']}")
        for year, summary in result["years"].items():
            print(f"  {year}: n={len(summary['dates'])} red={summary['red']} NDVI={summary['ndvi']}")
            print(f"  dates={summary['dates']}")
        if result["eligible"]:
            print(
                f"  delta_red={result['delta_red']:.8f} <= {rule['max_delta_median_red']}; "
                f"delta_NDVI={result['delta_ndvi']:.8f} <= {rule['max_delta_median_ndvi']}; "
                f"{'PASS' if result['passes'] else 'FAIL'}"
            )
    assert all(r["passes"] for r in eligible), f"Eligible orbit failure(s): {eligible}"


def test_stable_target_qualifying_tiles_and_fraction():
    rule = load_config().silver.stable_target
    assert _qualifies({"tile_mix": "36RUV", "option_c_valid_fraction": 0.5}, rule)
    assert _qualifies({"tile_mix": "36RTV+36RUV", "option_c_valid_fraction": 0.5}, rule)
    assert not _qualifies({"tile_mix": "36RTV", "option_c_valid_fraction": 1.0}, rule)
    assert not _qualifies({"tile_mix": "36RUV", "option_c_valid_fraction": 0.499}, rule)


def _measurement_rows() -> list[dict]:
    """Tiny synthetic rows to test pooling and eligibility, not satellite evidence."""
    return [
        dict(
            date=date(year, 6, day),
            year=year,
            relative_orbit=orbit,
            tile_mix="36RUV",
            option_c_valid_fraction=0.5,
            median_red=red,
            median_ndvi=0.1,
        )
        for year in (2019, 2023)
        for orbit in (21, 64)
        for day, red in ((1, 0.1), (6, 0.2), (11, 0.9))
    ]


def test_stable_target_pools_date_medians_and_checks_both_years():
    rule = load_config().silver.stable_target
    rows = _measurement_rows()
    results = _orbit_results(rows, rule)
    assert all(r["eligible"] and r["years"][2019]["red"] == 0.2 for r in results)
    rows = [r for r in rows if not (r["year"] == 2023 and r["relative_orbit"] == 64 and r["date"].day != 1)]
    results = _orbit_results(rows, rule)
    assert results[0]["eligible"] and not results[1]["eligible"]


def test_stable_target_keeps_failing_eligible_orbit():
    rows = _measurement_rows()
    for row in rows:
        if row["year"] == 2023 and row["relative_orbit"] == 64:
            row["median_red"] += 0.03
    results = _orbit_results(rows, load_config().silver.stable_target)
    assert len(results) == 2 and all(r["eligible"] for r in results)
    assert results[0]["passes"] and not results[1]["passes"]


# --------------------------------------------------------------------------- #
# Delta Lake Silver layer: zones, 5 km blocks, partitioned replaceWhere, quarantine
# --------------------------------------------------------------------------- #
def test_cell_zones_and_block_5km_ids_are_deterministic():
    from delta_crops.transform.grid import cell_block_5km_ids, cell_zones

    grid_2x2 = Grid(x0=300000.0, y0=3400000.0, ncols=2, nrows=2, cell_size_m=100)
    assert cell_zones(grid_2x2).tolist() == ["NW", "NE", "SW", "SE"]
    assert cell_block_5km_ids(grid_2x2).tolist() == [0, 0, 0, 0]

    grid_1x1 = Grid(x0=300000.0, y0=3400000.0, ncols=1, nrows=1, cell_size_m=100)
    assert cell_zones(grid_1x1).tolist() == ["NW"]
    assert cell_block_5km_ids(grid_1x1).tolist() == [0]

    grid_100x100 = Grid(x0=300000.0, y0=3400000.0, ncols=100, nrows=100, cell_size_m=100)
    zones = cell_zones(grid_100x100).reshape(100, 100)
    blocks = cell_block_5km_ids(grid_100x100).reshape(100, 100)
    assert zones[0, 0] == "NW" and zones[0, 99] == "NE"
    assert zones[99, 0] == "SW" and zones[99, 99] == "SE"
    assert set(blocks.ravel().tolist()) == {0, 1, 2, 3}
    assert (blocks[0, 0], blocks[0, 50], blocks[50, 0], blocks[50, 50]) == (0, 1, 2, 3)
    # Deterministic across repeated invocations.
    assert np.array_equal(cell_zones(grid_100x100), zones.ravel())
    assert np.array_equal(cell_block_5km_ids(grid_100x100), blocks.ravel())


def test_build_cells_writes_delta_with_zones_and_block_ids(tmp_path, monkeypatch):
    from delta_crops.contracts.audit import read_dq_audit_log
    from delta_crops.contracts.schemas import SILVER_CELLS_ARROW
    from delta_crops.engine.delta_io import is_delta_table, read_delta_version
    from delta_crops.transform import cells

    config = load_config()
    grid = Grid(x0=300000.0, y0=3400000.0, ncols=4, nrows=4, cell_size_m=100)
    keep = np.ones(grid.shape, dtype=bool)
    pixel_mask = np.ones(grid.pixel_shape, dtype=bool)

    worldcover = np.full(grid.pixel_shape, 50, dtype="uint8")
    worldcover[0:20, 0:40] = 40  # top two cell rows are cropland
    monkeypatch.setattr(cells, "worldcover_on_grid", lambda g, b, c: worldcover)

    written = cells.build_cells(grid, config.bbox, keep, pixel_mask, tmp_path, run_id="cells_run_1")
    assert written == 16
    target = cells.cells_path(tmp_path)
    assert is_delta_table(target)

    table = read_delta_version(target).cast(SILVER_CELLS_ARROW)
    assert table.schema == SILVER_CELLS_ARROW
    rows = table.to_pylist()
    assert len(rows) == 16
    assert {r["zone"] for r in rows} == {"NW", "NE", "SW", "SE"}
    assert all(r["block_5km_id"] == 0 for r in rows)
    assert sum(1 for r in rows if r["is_cropland"]) == 8
    assert all(0.0 <= r["cropland_share"] <= 1.0 for r in rows)
    assert all(-180.0 <= r["lon"] <= 180.0 and -90.0 <= r["lat"] <= 90.0 for r in rows)

    audit = read_dq_audit_log(tmp_path, run_id="cells_run_1", dataset="silver/cells").to_pylist()
    assert len(audit) == 1 and audit[0]["status"] == "passed"
    assert not list(tmp_path.rglob("*.fingerprint.json"))


def _write_synthetic_bronze_day(root, grid: Grid, day: date, red_dn: int = 1000, nir_dn: int = 3000):
    from delta_crops.ingestion import bronze
    from delta_crops.ingestion.raster import write_cog

    tile = "36RTV"
    item_id = f"S2A_{tile}_{day.strftime('%Y%m%d')}_0_L2A"
    base_dir = root / "bronze" / "sentinel2" / f"tile={tile}" / f"year={day.year}" / f"date={day.isoformat()}"
    for band, arr, dtype in (
        ("B04", np.full(grid.pixel_shape, red_dn, dtype="uint16"), "uint16"),
        ("B08", np.full(grid.pixel_shape, nir_dn, dtype="uint16"), "uint16"),
        ("SCL", np.full(grid.pixel_shape, 4, dtype="uint8"), "uint8"),
    ):
        target = base_dir / f"{band}.tif"
        write_cog(target, arr.astype(dtype), grid.pixel_transform, "EPSG:32636", 0)
        bronze.append_record(
            bronze.log_path(root),
            {
                "asset_key": f"{item_id}:{band}",
                "year": day.year,
                "ingested_at_utc": "2026-11-10T12:00:00+00:00",
                "source": "earth-search",
                "collection": "sentinel-2-l2a",
                "item_id": item_id,
                "tile": tile,
                "acquired_at": f"{day.isoformat()}T08:51:41+00:00",
                "band": band,
                "path": target.relative_to(root).as_posix(),
                "bytes": target.stat().st_size,
                "sha256": bronze.sha256_file(target),
                "cloud_cover": 1.0,
                "processing_baseline": "05.09",
                "boa_offset_applied": True,
                "stac_href": f"https://example.test/{item_id}/{band}.tif",
                "nodata_pct": 0.0,
                "resolution_m": 10.0,
                "duration_s": 0.1,
                "http_requests": 1,
            },
        )


def test_silver_build_writes_partitioned_delta_and_replays_idempotently(tmp_path):
    from dataclasses import replace

    from delta_crops.contracts.audit import read_dq_audit_log
    from delta_crops.contracts.schemas import SILVER_NDVI_ARROW
    from delta_crops.engine.delta_io import is_delta_table, read_delta_version, table_version
    from delta_crops.ingestion import bronze
    from delta_crops.transform.grid import aoi_polygon, cell_mask, make_grid, pixel_mask

    base = load_config()
    tiny_bbox = replace(base.bbox, west=30.90, south=30.80, east=30.904, north=30.804)
    config = replace(base, bbox=tiny_bbox)
    grid = make_grid(tiny_bbox)
    poly = aoi_polygon(tiny_bbox)
    keep = cell_mask(grid, poly)
    pmask = pixel_mask(grid, poly)
    total_px = pmask.reshape(grid.nrows, 10, grid.ncols, 10).sum(axis=(1, 3)).astype(np.int32)

    day1 = date(2023, 5, 8)
    day2 = date(2023, 5, 10)
    _write_synthetic_bronze_day(tmp_path, grid, day1, red_dn=1000, nir_dn=3000)
    _write_synthetic_bronze_day(tmp_path, grid, day2, red_dn=1000, nir_dn=4000)
    bronze.compact_log(tmp_path)

    s1 = silver.build([day1, day2], config, tmp_path, keep, pmask, total_px, grid, verify_checksum=True)
    assert s1["built"] == 2 and s1["failed"] == 0 and s1["quarantined_rows"] == 0

    delta_dir = silver.ndvi_table_path(tmp_path)
    assert is_delta_table(delta_dir)
    assert (delta_dir / "year=2023").is_dir()
    table = read_delta_version(delta_dir).cast(SILVER_NDVI_ARROW)
    expected_rows = int(keep.sum()) * 2
    assert table.num_rows == expected_rows
    assert set(table["zone"].to_pylist()) == {"NW", "NE", "SW", "SE"}

    # Unchanged re-run skips via Delta commit metadata.
    s2 = silver.build([day1, day2], config, tmp_path, keep, pmask, total_px, grid, verify_checksum=False)
    assert s2["skipped"] == 2 and s2["built"] == 0 and s2["rebuilt_due_to_input_change"] == 0

    # Forced replay of day1 uses replaceWhere: zero duplicates, Delta version increments cleanly.
    v_before = table_version(delta_dir)
    s3 = silver.build([day1], config, tmp_path, keep, pmask, total_px, grid, verify_checksum=False, force=True)
    assert s3["built"] == 1
    assert table_version(delta_dir) == v_before + 1
    after = read_delta_version(delta_dir).cast(SILVER_NDVI_ARROW).to_pylist()
    assert len(after) == expected_rows
    assert len({(r["cell_id"], r["date"]) for r in after}) == expected_rows

    audit = read_dq_audit_log(tmp_path, dataset="silver/ndvi").to_pylist()
    assert len(audit) >= 2
    assert not list(tmp_path.rglob("*.fingerprint.json"))


def test_silver_build_quarantines_corrupt_row_and_logs_audit(tmp_path, monkeypatch):
    from dataclasses import replace

    from delta_crops.contracts.audit import read_dq_audit_log
    from delta_crops.contracts.schemas import SILVER_NDVI_ARROW
    from delta_crops.engine.delta_io import read_delta_version
    from delta_crops.transform.grid import aoi_polygon, cell_mask, make_grid, pixel_mask

    base = load_config()
    tiny_bbox = replace(base.bbox, west=30.90, south=30.80, east=30.904, north=30.804)
    config = replace(base, bbox=tiny_bbox)
    grid = make_grid(tiny_bbox)
    poly = aoi_polygon(tiny_bbox)
    keep = cell_mask(grid, poly)
    pmask = pixel_mask(grid, poly)
    total_px = pmask.reshape(grid.nrows, 10, grid.ncols, 10).sum(axis=(1, 3)).astype(np.int32)

    day = date(2023, 5, 8)
    _write_synthetic_bronze_day(tmp_path, grid, day)

    real_process_date = silver.process_date

    def inject_one_corrupt_row(*args, **kwargs):
        import pyarrow as pa

        outcome = real_process_date(*args, **kwargs)
        rows = outcome.table.to_pylist()
        rows[0]["ndvi"] = 1.75  # out of bounds [-1, 1]
        return silver.DateOutcome(
            table=pa.Table.from_pylist(rows, schema=SILVER_NDVI_ARROW),
            stats=outcome.stats,
            scl_counts=outcome.scl_counts,
        )

    monkeypatch.setattr(silver, "process_date", inject_one_corrupt_row)
    summary = silver.build(
        [day],
        config,
        tmp_path,
        keep,
        pmask,
        total_px,
        grid,
        verify_checksum=False,
        run_id="silver_quarantine_run",
    )
    assert summary["built"] == 1
    assert summary["quarantined_rows"] == 1

    valid = read_delta_version(silver.ndvi_table_path(tmp_path)).cast(SILVER_NDVI_ARROW)
    assert valid.num_rows == int(keep.sum()) - 1
    assert list(
        (tmp_path / "quarantine" / "silver" / "ndvi" / "year=2023" / "run_id=silver_quarantine_run").glob("*.parquet")
    )
    audit = read_dq_audit_log(tmp_path, run_id="silver_quarantine_run", dataset="silver/ndvi").to_pylist()
    assert len(audit) == 1
    assert audit[0]["quarantined_rows"] == 1
    assert audit[0]["status"] == "quarantined"


def test_build_weather_writes_partitioned_delta_and_replays_idempotently(tmp_path):
    import json
    from dataclasses import replace
    from datetime import timedelta

    from delta_crops.contracts.schemas import SILVER_WEATHER_ARROW
    from delta_crops.engine.delta_io import is_delta_table, read_delta_version, table_version
    from delta_crops.transform import weather as silver_weather

    base = load_config()
    config = replace(base, seasons=replace(base.seasons, years=(2023,), focus=2023))
    start, end = config.seasons.bounds(2023)
    days = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
    payload = {
        "daily": {
            "time": days,
            "temperature_2m_max": [36.0] * len(days),
            "temperature_2m_min": [22.0] * len(days),
            "temperature_2m_mean": [29.0] * len(days),
            "precipitation_sum": [0.0] * len(days),
            "et0_fao_evapotranspiration": [6.5] * len(days),
            "vapour_pressure_deficit_max": [2.4] * len(days),
        }
    }
    raw_path = tmp_path / "bronze" / "weather" / "year=2023" / "open_meteo_daily.json"
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_text(json.dumps(payload), encoding="utf-8")

    n1 = silver_weather.build_weather(config, tmp_path)
    delta_dir = silver_weather.weather_table_path(tmp_path)
    assert n1 == len(days)
    assert is_delta_table(delta_dir)
    assert (delta_dir / "year=2023").is_dir()

    v0 = table_version(delta_dir)
    n2 = silver_weather.build_weather(config, tmp_path)
    assert n2 == len(days)
    assert table_version(delta_dir) == v0 + 1
    table = read_delta_version(delta_dir).cast(SILVER_WEATHER_ARROW)
    assert table.num_rows == len(days)
    assert table["et0_mm"][0].as_py() == pytest.approx(6.5)
    assert table["vpd_kpa_max"][0].as_py() == pytest.approx(2.4)
    assert not list(tmp_path.rglob("*.fingerprint.json"))


def test_build_orbits_writes_partitioned_delta_and_replays_idempotently(tmp_path, monkeypatch):
    from dataclasses import replace
    from datetime import datetime, timezone

    from delta_crops.contracts.schemas import SILVER_ORBITS_ARROW
    from delta_crops.engine.delta_io import is_delta_table, read_delta_version, table_version
    from delta_crops.gold import orbits

    base = load_config()
    config = replace(base, seasons=replace(base.seasons, years=(2023,), focus=2023))
    now = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    fake_rows = [
        {
            "date": date(2023, 5, 8),
            "tile": "36RTV",
            "relative_orbit": 21,
            "sensing_time_utc": "08:41",
            "item_id": "S2A_36RTV_20230508_0_L2A",
            "cloud_cover": 2.0,
            "processing_baseline": "05.09",
            "fetched_at_utc": now,
        },
        {
            "date": date(2023, 5, 8),
            "tile": "36RUV",
            "relative_orbit": 21,
            "sensing_time_utc": "08:41",
            "item_id": "S2A_36RUV_20230508_0_L2A",
            "cloud_cover": 4.0,
            "processing_baseline": "05.09",
            "fetched_at_utc": now,
        },
    ]
    monkeypatch.setattr(orbits, "fetch_orbit_rows", lambda cfg, yrs=None: fake_rows)

    target = orbits.build_orbit_cache(tmp_path, config, years=[2023], force=True)
    assert is_delta_table(target)
    assert (target / "year=2023").is_dir()
    rows = read_delta_version(target).cast(SILVER_ORBITS_ARROW).to_pylist()
    assert len(rows) == 1
    assert rows[0]["orbit_label"] == "R021"
    assert rows[0]["tile_mix"] == "36RTV+36RUV"
    assert rows[0]["n_tiles"] == 2
    assert rows[0]["cloud_cover"] == pytest.approx(3.0)

    v0 = table_version(target)
    orbits.build_orbit_cache(tmp_path, config, years=[2023], force=True)
    assert table_version(target) == v0 + 1
    assert read_delta_version(target).num_rows == 1


def test_silver_cli_weather_and_status(tmp_path, capsys):
    import json
    from datetime import timedelta

    from delta_crops.transform import cli as transform_cli

    config = load_config()
    start, end = config.seasons.bounds(2023)
    days = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
    raw_path = tmp_path / "bronze" / "weather" / "year=2023" / "open_meteo_daily.json"
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    raw_path.write_text(
        json.dumps(
            {
                "daily": {
                    "time": days,
                    "temperature_2m_max": [35.0] * len(days),
                    "temperature_2m_min": [22.0] * len(days),
                    "temperature_2m_mean": [28.5] * len(days),
                    "precipitation_sum": [0.0] * len(days),
                }
            }
        ),
        encoding="utf-8",
    )
    assert transform_cli.main(["--data-dir", str(tmp_path), "weather", "--year", "2023"]) == 0
    assert transform_cli.main(["--data-dir", str(tmp_path), "status", "--year", "2023"]) == 0
    out = capsys.readouterr().out
    assert f"silver/weather: {len(days)} rows" in out
    assert "year=2023:" in out
