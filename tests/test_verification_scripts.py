"""Unmocked tests for live out-of-core, pruning, E2E lakehouse, and Gold regression scripts."""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from types import ModuleType

import pyarrow as pa
import pytest

from delta_crops.contracts.schemas import GOLD_WEEKLY_WEATHER_ARROW
from delta_crops.engine.delta_io import write_delta

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts"
_MODULE_CACHE: dict[str, ModuleType] = {}


def _load_script(script_name: str) -> ModuleType:
    if script_name in _MODULE_CACHE:
        return _MODULE_CACHE[script_name]
    path = SCRIPTS_DIR / f"{script_name}.py"
    spec = importlib.util.spec_from_file_location(f"delta_crops_script_{script_name}", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Failed to load script module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    _MODULE_CACHE[script_name] = module
    return module


def test_verify_out_of_core_forces_real_spill_and_bounded_rss(tmp_path: Path) -> None:
    mod = _load_script("verify_out_of_core")
    json_out = tmp_path / "out_of_core.json"

    exit_code = mod.main(
        [
            "--rows",
            "800000",
            "--memory-limit-mb",
            "128",
            "--rss-ceiling-mb",
            "1024",
            "--threads",
            "1",
            "--batch-size",
            "200000",
            "--work-dir",
            str(tmp_path / "ooc_work"),
            "--json-out",
            str(json_out),
        ]
    )

    assert exit_code == 0
    assert json_out.is_file()
    report = json.loads(json_out.read_text(encoding="utf-8"))
    assert report["status"] == "passed"
    assert report["failures"] == []
    ex = report["execution"]
    assert ex["peak_spill_bytes"] > 0 or ex["duckdb_bytes_spilled"] > 0
    assert ex["peak_rss_mb"] <= 1024.0
    actual = report["aggregates"]["actual"]
    assert actual["total_rows"] == 800_000
    assert actual["top_ndvi"] == pytest.approx(actual["max_ndvi"], abs=1e-6)
    assert actual["bottom_ndvi"] == pytest.approx(actual["min_ndvi"], abs=1e-6)
    assert all(report["checks"].values())


def test_verify_pruning_proves_partition_and_zorder_skipping(tmp_path: Path) -> None:
    mod = _load_script("verify_pruning")
    json_out = tmp_path / "pruning.json"

    exit_code = mod.main(
        [
            "--years",
            "2",
            "--zones",
            "2",
            "--rows-per-partition",
            "40000",
            "--batches-per-partition",
            "8",
            "--target-file-size-kb",
            "32",
            "--work-dir",
            str(tmp_path / "pruning_work"),
            "--json-out",
            str(json_out),
        ]
    )

    assert exit_code == 0
    assert json_out.is_file()
    report = json.loads(json_out.read_text(encoding="utf-8"))
    assert report["status"] == "passed"
    assert report["failures"] == []
    assert report["delta_metadata"]["partition_fraction_actual"] == pytest.approx(0.25)
    after = report["delta_metadata"]["after_zorder"]
    assert after["partition_pruned_files"] > 0
    assert after["stats_skipped_files"] > 0
    q = report["queries"]
    assert q["partition_filtered"]["row_groups_scanned"] < q["full_scan"]["row_groups_scanned"]
    assert q["partition_and_zorder"]["row_groups_scanned"] < q["partition_filtered"]["row_groups_scanned"]
    assert q["partition_and_zorder"]["bytes_read"] < q["partition_filtered"]["bytes_read"]
    assert q["partition_and_zorder"]["row_groups_scanned"] < q["unpartitioned_parquet_baseline"]["row_groups_scanned"]
    assert q["partition_and_zorder"]["bytes_read"] < q["unpartitioned_parquet_baseline"]["bytes_read"]
    assert q["partition_and_zorder"]["matched_rows"] == q["unpartitioned_parquet_baseline"]["matched_rows"]
    assert all(report["checks"].values())


@pytest.mark.flow
def test_e2e_lakehouse_and_gold_regression_on_real_marts(tmp_path: Path) -> None:
    e2e_mod = _load_script("e2e_lakehouse")
    reg_mod = _load_script("gold_regression")

    e2e_dir = tmp_path / "e2e_lake"
    e2e_json = tmp_path / "e2e_report.json"

    e2e_code = e2e_mod.main(
        [
            "--work-dir",
            str(e2e_dir),
            "--keep-artifacts",
            "--json-out",
            str(e2e_json),
        ]
    )
    assert e2e_code == 0
    assert e2e_json.is_file()
    e2e_report = json.loads(e2e_json.read_text(encoding="utf-8"))
    assert e2e_report["status"] == "passed"
    assert e2e_report["failures"] == []
    assert all(e2e_report["checks"].values())
    assert e2e_report["audit"]["sidecar_count"] == 0
    assert e2e_report["audit"]["pipeline_runs_count"] >= 5
    assert e2e_report["quarantine"]["quarantined_rows"] == 4

    # Direct comparison of all five Delta Gold marts against themselves (both years).
    direct_json = tmp_path / "gold_direct.json"
    direct_code = reg_mod.main(
        [
            "--baseline",
            str(e2e_dir / "gold"),
            "--candidate",
            str(e2e_dir / "gold"),
            "--config",
            str(e2e_dir / "aoi.yaml"),
            "--json-out",
            str(direct_json),
        ]
    )
    assert direct_code == 0
    direct_report = json.loads(direct_json.read_text(encoding="utf-8"))
    assert direct_report["status"] == "passed"
    assert len(direct_report["tables"]) == 5
    assert all(entry["status"] == "passed" for entry in direct_report["tables"])

    # Full rebuild-from-Silver regression for 2023 across all five Delta Gold marts.
    # In E2E Slice 1, 2022 was built before 2023 became complete so 2022's anomaly partition
    # intentionally remained untouched ('no_baseline') during Slice 2's scoped 2023 update.
    rebuild_json = tmp_path / "gold_rebuild.json"
    rebuild_code = reg_mod.main(
        [
            "--baseline",
            str(e2e_dir / "gold"),
            "--data-dir",
            str(e2e_dir),
            "--config",
            str(e2e_dir / "aoi.yaml"),
            "--years",
            "2023",
            "--json-out",
            str(rebuild_json),
        ]
    )
    assert rebuild_code == 0
    rebuild_report = json.loads(rebuild_json.read_text(encoding="utf-8"))
    assert rebuild_report["status"] == "passed"
    assert rebuild_report["mode"] == "rebuild_compare"
    assert len(rebuild_report["tables"]) == 5


def test_gold_regression_delta_versions_and_float_tolerance(tmp_path: Path) -> None:
    reg_mod = _load_script("gold_regression")
    gold_root = tmp_path / "gold"
    weather_dir = gold_root / "weekly_weather"

    def _weather_table(temp_max_mean: float) -> pa.Table:
        return pa.Table.from_pylist(
            [
                {
                    "year": 2023,
                    "iso_week": 19,
                    "week_start": date(2023, 5, 8),
                    "temp_max_mean_c": temp_max_mean,
                    "temp_max_max_c": 38.0,
                    "temp_min_mean_c": 21.0,
                    "precip_sum_mm": 0.0,
                    "et0_sum_mm": 40.0,
                    "vpd_kpa_max": 2.4,
                    "heatwave_days": 0,
                    "n_days": 7,
                }
            ],
            schema=GOLD_WEEKLY_WEATHER_ARROW,
        )

    # Version 0: baseline; Version 1: within float tolerance; Version 2: outside tolerance.
    write_delta(weather_dir, _weather_table(34.500000), mode="overwrite", partition_by=["year"])
    write_delta(weather_dir, _weather_table(34.5000001), mode="overwrite", partition_by=["year"])
    write_delta(weather_dir, _weather_table(35.000000), mode="overwrite", partition_by=["year"])

    ok_json = tmp_path / "ver_ok.json"
    ok_code = reg_mod.main(
        [
            "--baseline",
            str(gold_root),
            "--tables",
            "weekly_weather",
            "--baseline-version",
            "0",
            "--candidate-version",
            "1",
            "--rtol",
            "1e-5",
            "--atol",
            "1e-6",
            "--json-out",
            str(ok_json),
        ]
    )
    assert ok_code == 0
    ok_report = json.loads(ok_json.read_text(encoding="utf-8"))
    assert ok_report["status"] == "passed"
    assert ok_report["mode"] == "version_compare"
    assert ok_report["tables"][0]["baseline_version"] == 0
    assert ok_report["tables"][0]["candidate_version"] == 1

    fail_json = tmp_path / "ver_fail.json"
    fail_code = reg_mod.main(
        [
            "--baseline",
            str(gold_root),
            "--tables",
            "weekly_weather",
            "--baseline-version",
            "0",
            "--candidate-version",
            "2",
            "--rtol",
            "1e-5",
            "--atol",
            "1e-6",
            "--json-out",
            str(fail_json),
        ]
    )
    assert fail_code == 1
    fail_report = json.loads(fail_json.read_text(encoding="utf-8"))
    assert fail_report["status"] == "failed"
    assert fail_report["tables"][0]["value_mismatches"] == 1
    assert fail_report["tables"][0]["max_float_abs_diff"] == pytest.approx(0.5, abs=1e-4)

    # Missing baseline directory returns exit code 2.
    assert reg_mod.main(["--baseline", str(tmp_path / "missing_gold")]) == 2
