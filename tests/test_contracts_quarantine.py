"""Unmocked tests for versioned contracts, partitioned quarantine, and Delta audit tables."""

from __future__ import annotations

import json
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pandera.pandas as pda
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from delta_crops.config import load_config
from delta_crops.contracts import (
    BRONZE_INGESTION_LOG_CONTRACT,
    CONTRACT_VERSION,
    CONTRACTS,
    DQ_AUDIT_LOG_SCHEMA,
    GOLD_CROP_STRESS_FEATURES_CONTRACT,
    GOLD_NDVI_ANOMALY_CONTRACT,
    GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
    GOLD_WEEKLY_NDVI_CONTRACT,
    GOLD_WEEKLY_WEATHER_CONTRACT,
    PIPELINE_RUNS_SCHEMA,
    QUARANTINE_SCHEMA,
    REASON_DUPLICATE_COMPOSITE_KEY,
    REASON_INVALID_COORDINATES,
    REASON_INVALID_DATE_RANGE,
    REASON_INVALID_PIXEL_COUNTS,
    REASON_NDVI_OUT_OF_BOUNDS,
    REASON_NON_FINITE_VALUE,
    REASON_NULL_PRIMARY_KEY,
    REASON_SCHEMA_MISMATCH,
    REASON_STATUS_NDVI_MISMATCH,
    REASON_WEATHER_RANGE_VIOLATION,
    SILVER_CELLS_CONTRACT,
    SILVER_NDVI_CONTRACT,
    SILVER_ORBITS_CONTRACT,
    SILVER_WEATHER_CONTRACT,
    dq_audit_log_path,
    enforce_contract,
    get_contract,
    pipeline_runs_path,
    quarantine_partition_dir,
    read_dq_audit_log,
    read_pipeline_runs,
    spectral_bounds_check,
    validate_and_split,
    write_dq_audit_log,
    write_pipeline_run,
    write_quarantine_parquet,
)
from delta_crops.engine import delta_history, delta_scan_sql, open_duckdb, write_delta
from delta_crops.errors import QualityFailure, to_exit_code
from delta_crops.quality.checks import run_quality

UTC = timezone.utc


def _silver_ndvi_row(**overrides) -> dict:
    row = {
        "cell_id": 100,
        "date": date(2023, 7, 2),
        "year": 2023,
        "zone": "NW",
        "ndvi": 0.62,
        "valid_pixels": 80,
        "total_pixels": 100,
        "masked_pixels": 15,
        "valid_fraction": 0.80,
        "masked_pct": 15.0,
        "status": "ok",
        "tile_id": "36RTV",
    }
    row.update(overrides)
    return row


def _silver_cells_row(**overrides) -> dict:
    row = {
        "cell_id": 1,
        "cell_row": 0,
        "cell_col": 0,
        "lon": 31.10,
        "lat": 30.95,
        "cropland_share": 0.85,
        "is_cropland": True,
        "worldcover_class": 40,
        "block_5km_id": 0,
        "zone": "NW",
    }
    row.update(overrides)
    return row


def _silver_weather_row(**overrides) -> dict:
    row = {
        "date": date(2023, 7, 2),
        "year": 2023,
        "tmax_c": 36.5,
        "tmin_c": 22.0,
        "tmean_c": 29.1,
        "precip_mm": 0.0,
        "et0_mm": 6.4,
        "vpd_kpa_max": 3.2,
    }
    row.update(overrides)
    return row


def test_contract_registry_and_metadata() -> None:
    expected = {
        "bronze/ingestion_log",
        "silver/cells",
        "silver/ndvi",
        "silver/ndvi_legacy",
        "silver/weather",
        "silver/orbits",
        "gold/weekly_ndvi",
        "gold/ndvi_anomaly",
        "gold/weekly_weather",
        "gold/crop_stress_features",
        "gold/regional_seasonal_summary",
    }
    assert set(CONTRACTS) == expected
    assert CONTRACT_VERSION == "1.0.0"
    assert get_contract("silver/ndvi").z_order_keys == ("cell_id", "date")
    assert get_contract("silver/cells").z_order_keys == ("cell_id",)
    assert get_contract("gold/crop_stress_features").z_order_keys == ("cell_id", "week_start")
    assert get_contract("silver/weather").z_order_keys == ()
    with pytest.raises(KeyError, match="Unknown data contract"):
        get_contract("silver/nonexistent")


def test_all_medallion_contracts_accept_clean_records() -> None:
    now = datetime(2023, 7, 2, 9, 0, tzinfo=UTC)
    samples = [
        (
            BRONZE_INGESTION_LOG_CONTRACT,
            [
                {
                    "asset_key": "2023-07-02:36RTV:B04",
                    "year": 2023,
                    "ingested_at_utc": now,
                    "source": "earth-search",
                    "collection": "sentinel-2-l2a",
                    "item_id": "S2A_36RTV_20230702_0_L2A",
                    "tile": "36RTV",
                    "acquired_at": now,
                    "band": "B04",
                    "path": "bronze/s2/2023/b04.tif",
                    "bytes": 1024,
                    "sha256": "abc123",
                    "cloud_cover": 5.0,
                    "processing_baseline": "05.09",
                    "boa_offset_applied": False,
                    "stac_href": "https://example.invalid/b04.tif",
                    "nodata_pct": 1.0,
                    "resolution_m": 10.0,
                    "duration_s": 0.4,
                    "http_requests": 2,
                }
            ],
        ),
        (SILVER_CELLS_CONTRACT, [_silver_cells_row()]),
        (
            SILVER_NDVI_CONTRACT,
            [
                _silver_ndvi_row(cell_id=1),
                _silver_ndvi_row(
                    cell_id=2,
                    ndvi=None,
                    valid_pixels=20,
                    masked_pixels=70,
                    valid_fraction=0.20,
                    masked_pct=70.0,
                    status="masked",
                ),
            ],
        ),
        (SILVER_WEATHER_CONTRACT, [_silver_weather_row()]),
        (
            SILVER_ORBITS_CONTRACT,
            [
                {
                    "date": date(2023, 7, 2),
                    "year": 2023,
                    "relative_orbit": 21,
                    "orbit_label": "R021",
                    "sensing_time_utc": "08:41",
                    "tile_mix": "36RTV|36RUV",
                    "n_tiles": 2,
                    "cloud_cover": 4.2,
                    "processing_baseline": "05.09",
                    "fetched_at_utc": now,
                }
            ],
        ),
        (
            GOLD_WEEKLY_NDVI_CONTRACT,
            [
                {
                    "cell_id": 1,
                    "year": 2023,
                    "iso_week": 26,
                    "zone": "NW",
                    "week_start": date(2023, 6, 26),
                    "ndvi_median": 0.55,
                    "ndvi_mean": 0.54,
                    "ndvi_std": 0.03,
                    "ndvi_iqr": 0.04,
                    "n_obs": 2,
                    "masked_pct_mean": 12.0,
                    "status": "ok",
                    "orbit_mix": "R021|R064",
                    "n_orbits": 2,
                }
            ],
        ),
        (
            GOLD_NDVI_ANOMALY_CONTRACT,
            [
                {
                    "cell_id": 1,
                    "year": 2023,
                    "iso_week": 26,
                    "zone": "NW",
                    "week_start": date(2023, 6, 26),
                    "ndvi_mean": 0.54,
                    "baseline_median": 0.50,
                    "baseline_mad": 0.02,
                    "anomaly": 0.04,
                    "robust_zscore": 1.35,
                    "n_baseline_years": 4,
                    "status": "ok",
                }
            ],
        ),
        (
            GOLD_WEEKLY_WEATHER_CONTRACT,
            [
                {
                    "year": 2023,
                    "iso_week": 26,
                    "week_start": date(2023, 6, 26),
                    "temp_max_mean_c": 37.0,
                    "temp_max_max_c": 41.2,
                    "temp_min_mean_c": 23.0,
                    "precip_sum_mm": 0.0,
                    "et0_sum_mm": 45.0,
                    "vpd_kpa_max": 3.5,
                    "heatwave_days": 3,
                    "n_days": 7,
                }
            ],
        ),
        (
            GOLD_CROP_STRESS_FEATURES_CONTRACT,
            [
                {
                    "cell_id": 1,
                    "year": 2023,
                    "iso_week": 26,
                    "zone": "NW",
                    "week_start": date(2023, 6, 26),
                    "ndvi_mean": 0.54,
                    "ndvi_lag_1w": 0.51,
                    "ndvi_roll_2w": 0.525,
                    "ndvi_roll_4w": 0.49,
                    "ndvi_slope_2w": 0.03,
                    "ndvi_slope_4w": 0.02,
                    "anomaly_lag_1w": 0.01,
                    "heatwave_days_2w": 3,
                    "heatwave_days_4w": 4,
                    "vpd_kpa_max_2w": 3.5,
                    "et0_sum_2w_mm": 88.0,
                    "cropland_share": 0.9,
                    "is_cropland": True,
                    "block_5km_id": 2,
                    "lon": 31.1,
                    "lat": 30.95,
                }
            ],
        ),
        (
            GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
            [
                {
                    "year": 2023,
                    "zone": "NW",
                    "iso_week": 26,
                    "is_cropland": True,
                    "week_start": date(2023, 6, 26),
                    "active_cells": 45000,
                    "total_cells": 48000,
                    "coverage_pct": 93.75,
                    "ndvi_mean": 0.55,
                    "ndvi_p10": 0.30,
                    "ndvi_p50": 0.56,
                    "ndvi_p90": 0.78,
                    "stressed_cropland_pct": 11.2,
                    "heatwave_days": 3,
                }
            ],
        ),
    ]
    for contract, rows in samples:
        tbl = pa.Table.from_pylist(rows, schema=contract.arrow_schema)
        valid, quar, metrics = validate_and_split(tbl, contract, run_id="clean-test")
        assert valid.num_rows == len(rows), f"{contract.name} rejected clean rows: {metrics.reason_counts}"
        assert quar.num_rows == 0
        assert metrics.status == "passed"
        assert metrics.contract_version == CONTRACT_VERSION

        # Empty typed table also passes cleanly with preserved Arrow schema.
        empty = pa.Table.from_pylist([], schema=contract.arrow_schema)
        valid_e, quar_e, metrics_e = validate_and_split(empty, contract, run_id="empty-test", year=2023)
        assert valid_e.schema == contract.arrow_schema
        assert quar_e.schema == QUARANTINE_SCHEMA
        assert valid_e.num_rows == 0 and quar_e.num_rows == 0
        assert metrics_e.status == "passed"


def test_spectral_bounds_check_reusable_for_evi_and_ndwi() -> None:
    df = pd.DataFrame(
        {
            "evi": pd.Series(
                pa.array([0.5, 1.4, float("nan")], type=pa.float32(), from_pandas=False),
                dtype=pd.ArrowDtype(pa.float32()),
            ),
            "ndwi": pd.Series(
                pa.array([-0.2, float("-inf"), -1.5], type=pa.float32(), from_pandas=False),
                dtype=pd.ArrowDtype(pa.float32()),
            ),
        }
    )
    schema = pda.DataFrameSchema(
        {
            "evi": pda.Column(pd.ArrowDtype(pa.float32()), nullable=True, checks=spectral_bounds_check()),
            "ndwi": pda.Column(pd.ArrowDtype(pa.float32()), nullable=True, checks=spectral_bounds_check()),
        }
    )
    with pytest.raises(pda.errors.SchemaErrors) as exc_info:
        schema.validate(df, lazy=True)
    failures = {(r["column"], r["check"], int(r["index"])) for r in exc_info.value.failure_cases.to_dict("records")}
    assert ("evi", REASON_NDVI_OUT_OF_BOUNDS, 1) in failures
    assert ("evi", REASON_NON_FINITE_VALUE, 2) in failures
    assert ("ndwi", REASON_NON_FINITE_VALUE, 1) in failures
    assert ("ndwi", REASON_NDVI_OUT_OF_BOUNDS, 2) in failures


def test_silver_ndvi_splits_all_corruption_reasons_and_keeps_valid_rows() -> None:
    rows = [
        _silver_ndvi_row(cell_id=1),  # clean
        _silver_ndvi_row(cell_id=2, ndvi=1.35),  # NDVI_OUT_OF_BOUNDS
        _silver_ndvi_row(cell_id=3, ndvi=float("nan")),  # NON_FINITE_VALUE
        _silver_ndvi_row(cell_id=4, ndvi=float("inf")),  # NON_FINITE_VALUE
        _silver_ndvi_row(cell_id=5, valid_pixels=90, masked_pixels=20),  # INVALID_PIXEL_COUNTS
        _silver_ndvi_row(cell_id=6, ndvi=None, status="ok"),  # STATUS_NDVI_MISMATCH
        _silver_ndvi_row(cell_id=7, ndvi=0.4, status="masked"),  # STATUS_NDVI_MISMATCH
        _silver_ndvi_row(cell_id=None),  # NULL_PRIMARY_KEY
        _silver_ndvi_row(cell_id=9, date=date(1999, 5, 1), year=2023),  # INVALID_DATE_RANGE
        _silver_ndvi_row(cell_id=10, zone="ZZ"),  # INVALID_COORDINATES
        _silver_ndvi_row(cell_id=1),  # DUPLICATE_COMPOSITE_KEY (cell_id=1 already valid)
    ]
    tbl = pa.Table.from_pylist(rows, schema=SILVER_NDVI_CONTRACT.arrow_schema)
    valid, quar, metrics = validate_and_split(
        tbl,
        SILVER_NDVI_CONTRACT,
        run_id="split-01",
        max_quarantine_ratio=0.95,
    )
    assert valid["cell_id"].to_pylist() == [1]
    assert quar.num_rows == 10
    assert metrics.duplicate_rows == 1
    assert metrics.status == "quarantined"
    reasons = set(metrics.reason_counts)
    assert {
        REASON_NDVI_OUT_OF_BOUNDS,
        REASON_NON_FINITE_VALUE,
        REASON_INVALID_PIXEL_COUNTS,
        REASON_STATUS_NDVI_MISMATCH,
        REASON_NULL_PRIMARY_KEY,
        REASON_INVALID_DATE_RANGE,
        REASON_INVALID_COORDINATES,
        REASON_DUPLICATE_COMPOSITE_KEY,
    }.issubset(reasons)

    # Confirm non-finite values serialize cleanly as valid strict JSON (no bare NaN/Infinity).
    for raw_json in quar["raw_record_json"].to_pylist():
        parsed = json.loads(raw_json)
        assert isinstance(parsed, dict)


def test_corrupt_duplicate_does_not_evict_valid_twin() -> None:
    rows = [
        _silver_ndvi_row(cell_id=42, ndvi=1.9),  # corrupt first copy
        _silver_ndvi_row(cell_id=42, ndvi=0.45),  # valid second copy
    ]
    tbl = pa.Table.from_pylist(rows, schema=SILVER_NDVI_CONTRACT.arrow_schema)
    valid, quar, metrics = validate_and_split(tbl, SILVER_NDVI_CONTRACT, run_id="dup-twin", max_quarantine_ratio=0.9)
    assert valid.num_rows == 1
    assert abs(valid["ndvi"].to_pylist()[0] - 0.45) < 1e-6
    assert quar.num_rows == 1
    assert quar["quarantine_reason"].to_pylist() == [REASON_NDVI_OUT_OF_BOUNDS]
    assert metrics.duplicate_rows == 0


def test_cells_and_weather_violations_yield_exact_reason_codes() -> None:
    bad_cells = pa.Table.from_pylist(
        [
            _silver_cells_row(cell_id=1),
            _silver_cells_row(cell_id=2, lon=190.0),
            _silver_cells_row(cell_id=3, lat=-95.0),
            _silver_cells_row(cell_id=4, cropland_share=1.2),
            _silver_cells_row(cell_id=5, zone="CENTER"),
        ],
        schema=SILVER_CELLS_CONTRACT.arrow_schema,
    )
    valid_c, quar_c, metrics_c = validate_and_split(
        bad_cells, SILVER_CELLS_CONTRACT, run_id="cells-01", year=2023, max_quarantine_ratio=0.9
    )
    assert valid_c["cell_id"].to_pylist() == [1]
    assert quar_c.num_rows == 4
    assert metrics_c.reason_counts == {REASON_INVALID_COORDINATES: 4}

    bad_weather = pa.Table.from_pylist(
        [
            _silver_weather_row(date=date(2023, 7, 1)),
            _silver_weather_row(date=date(2023, 7, 2), tmax_c=72.0),
            _silver_weather_row(date=date(2023, 7, 3), tmin_c=35.0, tmax_c=28.0),
            _silver_weather_row(date=date(2023, 7, 4), precip_mm=-2.0),
            _silver_weather_row(date=date(2023, 7, 5), et0_mm=45.0),
            _silver_weather_row(date=date(2023, 7, 6), vpd_kpa_max=20.0),
        ],
        schema=SILVER_WEATHER_CONTRACT.arrow_schema,
    )
    valid_w, quar_w, metrics_w = validate_and_split(
        bad_weather, SILVER_WEATHER_CONTRACT, run_id="wx-01", max_quarantine_ratio=0.9
    )
    assert valid_w.num_rows == 1
    assert quar_w.num_rows == 5
    assert metrics_w.reason_counts == {REASON_WEATHER_RANGE_VIOLATION: 5}


def test_partitioned_quarantine_layout_and_empty_typed_parquet(tmp_path: Path) -> None:
    rows = [
        _silver_ndvi_row(cell_id=1, date=date(2023, 6, 1), year=2023, ndvi=1.5),
        _silver_ndvi_row(cell_id=2, date=date(2024, 6, 1), year=2024, ndvi=-1.4),
    ]
    tbl = pa.Table.from_pylist(rows, schema=SILVER_NDVI_CONTRACT.arrow_schema)
    _, quar, _ = validate_and_split(tbl, SILVER_NDVI_CONTRACT, run_id="q-multi", max_quarantine_ratio=1.0)
    paths = write_quarantine_parquet(tmp_path, quar, layer="silver", table="ndvi", run_id="q-multi")
    assert paths == [
        quarantine_partition_dir(tmp_path, "silver", "ndvi", 2023, "q-multi") / "part-00000.parquet",
        quarantine_partition_dir(tmp_path, "silver", "ndvi", 2024, "q-multi") / "part-00000.parquet",
    ]
    for path, expected_year in zip(paths, (2023, 2024)):
        read_back = pq.read_table(path)
        assert read_back.schema.equals(QUARANTINE_SCHEMA, check_metadata=False)
        assert read_back.num_rows == 1
        assert read_back["year"].to_pylist() == [expected_year]
        assert read_back["quarantine_reason"].to_pylist() == [REASON_NDVI_OUT_OF_BOUNDS]
        assert read_back["contract_version"].to_pylist() == [CONTRACT_VERSION]
        assert read_back["run_id"].to_pylist() == ["q-multi"]
        assert read_back["quarantined_at_utc"].null_count == 0

    empty_paths = write_quarantine_parquet(
        tmp_path,
        pa.Table.from_pylist([], schema=QUARANTINE_SCHEMA),
        layer="silver",
        table="ndvi",
        run_id="q-empty",
        default_year=2023,
        write_empty=True,
    )
    assert len(empty_paths) == 1
    empty_back = pq.read_table(empty_paths[0])
    assert empty_back.num_rows == 0
    assert empty_back.schema.equals(QUARANTINE_SCHEMA, check_metadata=False)


def test_circuit_breaker_persists_quarantine_and_audit_before_exit_10(tmp_path: Path) -> None:
    cfg = load_config()
    threshold = cfg.lakehouse.max_quarantine_ratio
    assert threshold == 0.25

    # Exactly at threshold (1/4 == 0.25): passes with quarantine isolated.
    at_limit = pa.Table.from_pylist(
        [
            _silver_ndvi_row(cell_id=1),
            _silver_ndvi_row(cell_id=2),
            _silver_ndvi_row(cell_id=3),
            _silver_ndvi_row(cell_id=4, ndvi=2.0),
        ],
        schema=SILVER_NDVI_CONTRACT.arrow_schema,
    )
    valid, quar, metrics = enforce_contract(
        at_limit,
        SILVER_NDVI_CONTRACT,
        data_root=tmp_path,
        run_id="run-at-limit",
        max_quarantine_ratio=threshold,
    )
    assert valid.num_rows == 3
    assert quar.num_rows == 1
    assert metrics.status == "quarantined"
    assert metrics.quarantine_path is not None

    # Above threshold (2/4 == 0.50 > 0.25): persists quarantine + audit, then raises exit code 10.
    over_limit = pa.Table.from_pylist(
        [
            _silver_ndvi_row(cell_id=1),
            _silver_ndvi_row(cell_id=2),
            _silver_ndvi_row(cell_id=3, ndvi=2.0),
            _silver_ndvi_row(cell_id=4, ndvi=-1.5),
        ],
        schema=SILVER_NDVI_CONTRACT.arrow_schema,
    )
    with pytest.raises(QualityFailure) as exc_info:
        enforce_contract(
            over_limit,
            SILVER_NDVI_CONTRACT,
            data_root=tmp_path,
            run_id="run-over-limit",
            max_quarantine_ratio=threshold,
        )
    assert to_exit_code(exc_info.value) == 10

    q_file = quarantine_partition_dir(tmp_path, "silver", "ndvi", 2023, "run-over-limit") / "part-00000.parquet"
    assert q_file.is_file()
    assert pq.read_table(q_file).num_rows == 2

    audit_rows = read_dq_audit_log(tmp_path, run_id="run-over-limit").to_pylist()
    assert len(audit_rows) == 1
    assert audit_rows[0]["status"] == "failed"
    assert audit_rows[0]["quarantined_rows"] == 2
    assert audit_rows[0]["total_rows"] == 4
    assert json.loads(audit_rows[0]["reason_counts_json"]) == {REASON_NDVI_OUT_OF_BOUNDS: 2}

    # Structural schema mismatch also persists quarantine + audit and raises exit code 10.
    bad_schema = pa.table({"cell_id": pa.array([1], type=pa.int32()), "date": pa.array([date(2023, 7, 2)])})
    with pytest.raises(QualityFailure, match="Structural schema mismatch") as schema_exc:
        enforce_contract(bad_schema, SILVER_NDVI_CONTRACT, data_root=tmp_path, run_id="run-bad-schema", year=2023)
    assert to_exit_code(schema_exc.value) == 10
    bad_audit = read_dq_audit_log(tmp_path, run_id="run-bad-schema").to_pylist()
    assert len(bad_audit) == 1
    assert bad_audit[0]["status"] == "failed"
    assert REASON_SCHEMA_MISMATCH in json.loads(bad_audit[0]["reason_counts_json"])


def test_audit_delta_tables_are_idempotent_and_scannable_by_duckdb(tmp_path: Path) -> None:
    # Empty reads return typed Arrow tables without failing.
    assert read_dq_audit_log(tmp_path).schema.equals(DQ_AUDIT_LOG_SCHEMA, check_metadata=False)
    assert read_pipeline_runs(tmp_path).schema.equals(PIPELINE_RUNS_SCHEMA, check_metadata=False)

    entry_v0 = {
        "run_id": "run-1",
        "dataset": "silver/ndvi",
        "partition_key": "year=2023/date=2023-07-02",
        "year": 2023,
        "contract_name": "silver/ndvi",
        "contract_version": CONTRACT_VERSION,
        "total_rows": 100,
        "passed_rows": 98,
        "quarantined_rows": 2,
        "duplicate_rows": 1,
        "alert_count": 0,
        "quarantine_ratio": 0.02,
        "max_quarantine_ratio": 0.25,
        "reason_counts": {REASON_DUPLICATE_COMPOSITE_KEY: 1, REASON_NDVI_OUT_OF_BOUNDS: 1},
        "status": "quarantined",
    }
    entry_other = {**entry_v0, "partition_key": "year=2023/date=2023-07-05", "passed_rows": 100, "quarantined_rows": 0}
    entry_v1 = {**entry_v0, "passed_rows": 99, "quarantined_rows": 1}

    write_dq_audit_log(tmp_path, [entry_v0, entry_other])
    # Re-run exact same slice twice: zero duplicate rows and latest value wins.
    write_dq_audit_log(tmp_path, entry_v1)
    write_dq_audit_log(tmp_path, entry_v1)

    dq_all = read_dq_audit_log(tmp_path)
    assert dq_all.num_rows == 2
    by_key = {r["partition_key"]: r for r in dq_all.to_pylist()}
    assert by_key["year=2023/date=2023-07-02"]["passed_rows"] == 99
    assert by_key["year=2023/date=2023-07-05"]["passed_rows"] == 100
    assert len(read_dq_audit_log(tmp_path, year=2023, run_id="run-1", dataset="silver/ndvi")) == 2
    assert len(read_dq_audit_log(tmp_path, year=2024)) == 0
    assert len(delta_history(dq_audit_log_path(tmp_path))) == 4

    # pipeline_runs idempotent upsert
    run_entry = {
        "run_id": "pipe-001",
        "year": 2023,
        "flow_name": "delta-crop-lakehouse",
        "mode": "incremental",
        "status": "running",
        "years": [2023],
        "as_of": {"2023": "2023-09-30"},
        "tasks": {"ingest": "ok"},
        "config_name": "central-delta-tanta",
    }
    write_pipeline_run(tmp_path, run_entry)
    write_pipeline_run(tmp_path, {**run_entry, "status": "succeeded", "duration_s": 12.5})
    write_pipeline_run(tmp_path, {**run_entry, "status": "succeeded", "duration_s": 12.5})
    runs = read_pipeline_runs(tmp_path, run_id="pipe-001")
    assert runs.num_rows == 1
    assert runs.to_pylist()[0]["status"] == "succeeded"
    assert runs.to_pylist()[0]["duration_s"] == 12.5

    # Verify DuckDB delta_scan reads both ACID audit tables natively.
    con = open_duckdb(memory_limit="256MB", threads=2, temp_directory=tmp_path / "_tmp", load_delta=True)
    try:
        dq_count = con.execute(f"SELECT count(*) FROM {delta_scan_sql(dq_audit_log_path(tmp_path))}").fetchone()[0]
        run_count = con.execute(f"SELECT count(*) FROM {delta_scan_sql(pipeline_runs_path(tmp_path))}").fetchone()[0]
        assert dq_count == 2
        assert run_count == 1
    finally:
        con.close()


def test_run_quality_scans_silver_delta_and_writes_audit_log(tmp_path: Path) -> None:
    cfg = load_config()
    cfg = replace(
        cfg,
        seasons=replace(cfg.seasons, years=(2023,), window_start="05-01", window_end="05-15"),
        data_quality=deepcopy(cfg.data_quality),
    )
    root = tmp_path / "lake"
    cells_table = pa.Table.from_pylist(
        [_silver_cells_row(cell_id=1, is_cropland=True), _silver_cells_row(cell_id=2, is_cropland=False)],
        schema=SILVER_CELLS_CONTRACT.arrow_schema,
    )
    write_delta(root / "silver" / "cells", cells_table, mode="overwrite", schema=SILVER_CELLS_CONTRACT.arrow_schema)

    days = (date(2023, 5, 1), date(2023, 5, 15))
    ndvi_rows = []
    ledger_records = []
    for day in days:
        for tile in ("36RTV", "36RUV"):
            ledger_records.append(
                {
                    "asset_key": f"{day}:{tile}",
                    "source": "earth-search",
                    "acquired_at": f"{day}T08:41:00Z",
                    "tile": tile,
                }
            )
        ndvi_rows.extend(
            [
                _silver_ndvi_row(cell_id=1, date=day, year=2023, ndvi=0.45),
                _silver_ndvi_row(cell_id=2, date=day, year=2023, ndvi=0.72),
            ]
        )
    ndvi_table = pa.Table.from_pylist(ndvi_rows, schema=SILVER_NDVI_CONTRACT.arrow_schema)
    write_delta(
        root / "silver" / "ndvi",
        ndvi_table,
        mode="overwrite",
        partition_by=["year", "zone"],
        schema=SILVER_NDVI_CONTRACT.arrow_schema,
    )
    log = root / "bronze/_logs/ingestion_log.jsonl"
    log.parent.mkdir(parents=True)
    log.write_text("\n".join(json.dumps(r) for r in ledger_records), encoding="utf-8")

    report_path = run_quality(root, cfg)
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["status"] == "passed"
    assert report["storage_format"] == "delta"
    assert report["delta_version"] == 0
    assert report["contract_name"] == "silver/ndvi"
    assert report["pandera_aggregate_validation"] == "passed"
    assert report["total_rows"] == 4
    assert report["seasons"][0]["statistics"]["all"]["violation_count"] == 2

    audit_rows = read_dq_audit_log(root, run_id=report["run_id"]).to_pylist()
    assert len(audit_rows) == 1
    assert audit_rows[0]["status"] == "passed"
    assert audit_rows[0]["delta_version"] == 0
    assert audit_rows[0]["total_rows"] == 4

    from delta_crops.engine import write_delta_replace_where

    # Corrupt Delta Silver slice via replaceWhere triggers exit code 10 and still persists failed audit row.
    bad_rows = [
        _silver_ndvi_row(cell_id=1, date=days[0], year=2023, ndvi=1.5),
        _silver_ndvi_row(cell_id=2, date=days[0], year=2023, ndvi=0.72),
    ]
    write_delta_replace_where(
        root / "silver" / "ndvi",
        pa.Table.from_pylist(bad_rows, schema=SILVER_NDVI_CONTRACT.arrow_schema),
        predicate=f"year = 2023 AND zone = 'NW' AND date = '{days[0].isoformat()}'",
        partition_by=["year", "zone"],
        schema=SILVER_NDVI_CONTRACT.arrow_schema,
    )
    with pytest.raises(QualityFailure, match="ndvi_range") as exc_info:
        run_quality(root, cfg)
    assert to_exit_code(exc_info.value) == 10
    failed_report = json.loads(Path(exc_info.value.report_path).read_text(encoding="utf-8"))
    failed_audit = read_dq_audit_log(root, run_id=failed_report["run_id"]).to_pylist()
    assert len(failed_audit) == 1
    assert failed_audit[0]["status"] == "failed"
    assert failed_audit[0]["delta_version"] == 1
    assert json.loads(failed_audit[0]["reason_counts_json"]) == {"ndvi_range": 1}
