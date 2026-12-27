"""Prefect 3 flow, backfill, CLI, and maintenance tests (tmp data only).

Uses Prefect's ephemeral test harness with temporary lake roots and no live
server. ELT task tests mock CLI ``main()`` exit codes; maintenance tests run
real ``deltalake`` OPTIMIZE, Z-ORDER, VACUUM, and ``audit/pipeline_runs`` I/O.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from prefect.testing.utilities import prefect_test_harness

from delta_crops.config import Config, load_config
from delta_crops.contracts.audit import read_pipeline_runs
from delta_crops.contracts.schemas import SILVER_NDVI_ARROW
from delta_crops.engine.delta_io import read_delta_version, table_files, write_delta
from delta_crops.errors import TransientFailure
from delta_crops.orchestration import __main__ as cli_main
from delta_crops.orchestration import maintenance, pipeline
from delta_crops.orchestration import serve as serve_module
from delta_crops.orchestration.flow import (
    ELT_FLOW_NAME,
    PipelineError,
    TransientError,
    lakehouse_elt_flow,
    lakehouse_maintenance_flow,
    retry_on_transient,
    weekly_verify_flow,
)
from delta_crops.transform.silver import ndvi_table_path

CONFIG = load_config()

pytestmark = pytest.mark.flow


@pytest.fixture(scope="session", autouse=True)
def _prefect_harness():
    """One ephemeral Prefect server for this module; never a live server."""
    with prefect_test_harness():
        yield


def _in_progress_config(year: int = 2027) -> Config:
    """Config with one configured year and no data, so it is incomplete."""
    return replace(
        CONFIG,
        seasons=replace(CONFIG.seasons, focus=year, years=(year,)),
    )


def _complete_weather(root: Path, config: Config) -> None:
    """Write full configured weather for every year, making every season complete."""
    days: list[date] = []
    for year in config.seasons.years:
        start, end = config.seasons.bounds(year)
        days.extend(start + timedelta(days=offset) for offset in range((end - start).days + 1))
    (root / "silver").mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table({"date": pa.array(days, pa.date32())}),
        root / "silver" / "weather.parquet",
    )


def _audit_runs(root: Path) -> list[dict]:
    """Read persisted run records from Delta ``audit/pipeline_runs`` sorted by start time."""
    rows = read_pipeline_runs(root).to_pylist()
    rows.sort(key=lambda row: (row["started_at_utc"], row["run_id"]))
    return rows


def _decoded_tasks(row: dict) -> dict:
    return json.loads(row["tasks_json"])


def _decoded_years(row: dict) -> list[int]:
    return json.loads(row["years_json"])


def _decoded_as_of(row: dict) -> dict:
    return json.loads(row["as_of_json"])


class _Calls:
    def __init__(self, codes: dict[str, int] | None = None) -> None:
        self.counts = {"ingest": 0, "silver": 0, "quality": 0, "gold": 0}
        self.codes = codes or {}
        self.argv: dict[str, list[list[str]]] = {key: [] for key in self.counts}

    def main(self, name: str, code: int = 0):
        def call(argv: list[str]) -> int:
            self.counts[name] += 1
            self.argv[name].append(list(argv))
            return self.codes.get(name, code)

        return call


def _patch_mains(monkeypatch, calls: _Calls) -> None:
    from delta_crops.gold import cli as gold_cli
    from delta_crops.ingestion import cli as ingest_cli
    from delta_crops.quality import cli as quality_cli
    from delta_crops.transform import cli as transform_cli

    monkeypatch.setattr(ingest_cli, "main", calls.main("ingest"))
    monkeypatch.setattr(transform_cli, "main", calls.main("silver"))
    monkeypatch.setattr(quality_cli, "main", calls.main("quality"))
    monkeypatch.setattr(gold_cli, "main", calls.main("gold"))


def _run_flow(monkeypatch, tmp_path: Path, config: Config, **kwargs):
    monkeypatch.setattr(pipeline, "load_config", lambda *a, **k: config)
    return lakehouse_elt_flow(
        data_dir=str(tmp_path),
        retries=kwargs.pop("retries", 3),
        retry_delays=kwargs.pop("retry_delays", [0.0, 0.0, 0.0]),
        **kwargs,
    )


def _write_small_ndvi_files(root: Path, n_files: int = 4) -> int:
    """Append multiple small Parquet files into one partition of ``silver/ndvi``."""
    target = ndvi_table_path(root)
    total_rows = 0
    for idx in range(n_files):
        day = date(2023, 5, idx + 1)
        batch = pa.Table.from_pylist(
            [
                {
                    "cell_id": idx * 10 + 1,
                    "date": day,
                    "year": 2023,
                    "zone": "NW",
                    "ndvi": 0.4 + idx * 0.05,
                    "valid_pixels": 50,
                    "total_pixels": 100,
                    "masked_pixels": 50,
                    "valid_fraction": 0.5,
                    "masked_pct": 50.0,
                    "status": "ok",
                    "tile_id": "36RTV",
                },
                {
                    "cell_id": idx * 10 + 2,
                    "date": day,
                    "year": 2023,
                    "zone": "NW",
                    "ndvi": 0.45 + idx * 0.05,
                    "valid_pixels": 60,
                    "total_pixels": 100,
                    "masked_pixels": 40,
                    "valid_fraction": 0.6,
                    "masked_pct": 40.0,
                    "status": "ok",
                    "tile_id": "36RTV",
                },
            ],
            schema=SILVER_NDVI_ARROW,
        )
        write_delta(
            target,
            batch,
            mode="append",
            partition_by=["year", "zone"],
            schema=SILVER_NDVI_ARROW,
            run_id=f"seed-{idx}",
        )
        total_rows += batch.num_rows
    return total_rows


def test_flow_names_and_retry_condition_contract():
    assert lakehouse_elt_flow.name == ELT_FLOW_NAME == "delta-crop-lakehouse"
    assert lakehouse_maintenance_flow.name == ELT_FLOW_NAME

    state_transient = type("S", (), {"data": TransientFailure("temporary")})()
    state_asset = type("S", (), {"data": PipelineError("ingest", 4)})()
    assert retry_on_transient(None, None, state_transient) is True
    assert retry_on_transient(None, None, state_asset) is False

    maint_opts = serve_module.maintenance_deployment_options("/srv/data", "config/aoi.yaml")
    assert maint_opts["name"] == "weekly-maintenance"
    assert maint_opts["global_limit"] == 1
    assert maint_opts["pause_on_shutdown"] is True


def test_all_tasks_succeed_and_log_to_delta_audit(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)

    result = _run_flow(monkeypatch, tmp_path, _in_progress_config())

    assert result["status"] == "ok"
    assert result["mode"] == "incremental"
    assert calls.counts == {"ingest": 1, "silver": 1, "quality": 1, "gold": 2}
    assert not (tmp_path / "_logs" / "pipeline_runs.jsonl").exists()

    row = _audit_runs(tmp_path)[0]
    assert row["flow_name"] == "delta-crop-lakehouse"
    assert row["mode"] == "incremental"
    assert row["status"] == "ok"
    assert row["year"] == 2027
    assert _decoded_years(row) == [2027]
    assert _decoded_tasks(row) == {
        "ingest": {"status": "ok", "exit_code": 0},
        "silver": {"status": "ok", "exit_code": 0},
        "quality": {"status": "ok", "exit_code": 0},
        "gold": {"status": "ok", "exit_code": 0},
    }
    assert row["run_id"] and row["started_at_utc"] and row["finished_at_utc"]
    assert row["duration_s"] is not None
    assert row["error_message"] is None
    assert "--no-checksum" in calls.argv["ingest"][0]
    assert "--no-verify-checksum" in calls.argv["silver"][0]
    assert "--force" not in calls.argv["silver"][0]
    assert "--force" not in calls.argv["gold"][0]
    assert result["record"]["gold_verify"] == "ok"
    assert result["record"]["bronze_verify"] == "not_run"


def test_explicit_backfill_years_and_as_of_override(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)
    _complete_weather(tmp_path, CONFIG)

    result = _run_flow(
        monkeypatch,
        tmp_path,
        CONFIG,
        years=[2021, 2022],
        as_of="2022-09-30",
        mode="backfill",
    )

    assert result["status"] == "ok"
    assert result["mode"] == "backfill"
    assert result["years"] == [2021, 2022]
    assert calls.counts == {"ingest": 2, "silver": 2, "quality": 1, "gold": 3}
    assert all("--force" in argv for argv in calls.argv["silver"])
    assert all("--force" in argv for argv in calls.argv["gold"][:2])
    row = _audit_runs(tmp_path)[0]
    assert row["mode"] == "backfill"
    assert _decoded_years(row) == [2021, 2022]
    assert _decoded_as_of(row) == {"2021": "2022-09-30", "2022": "2022-09-30"}


def test_date_slice_backfill_routes_single_date_flags(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)

    result = _run_flow(
        monkeypatch,
        tmp_path,
        CONFIG,
        date_slice="2023-05-15",
    )

    assert result["status"] == "ok"
    assert result["mode"] == "backfill"
    assert result["years"] == [2023]
    assert result["date_slice"] == "2023-05-15"
    assert "--start" in calls.argv["ingest"][0]
    assert "2023-05-15" in calls.argv["ingest"][0]
    assert "date" in calls.argv["silver"][0]
    assert "--date" in calls.argv["silver"][0]
    assert "--force" in calls.argv["silver"][0]


def test_invalid_mode_or_as_of_rejected(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match="mode"):
        _run_flow(monkeypatch, tmp_path, _in_progress_config(), mode="invalid")
    with pytest.raises(ValueError):
        _run_flow(monkeypatch, tmp_path, _in_progress_config(), as_of="not-a-date")


def test_transient_ingest_code_3_retries_then_succeeds(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)
    state = {"left": 2}

    def ingest(argv: list[str]) -> int:
        calls.counts["ingest"] += 1
        calls.argv["ingest"].append(list(argv))
        state["left"] -= 1
        return 3 if state["left"] >= 0 else 0

    from delta_crops.ingestion import cli as ingest_cli

    monkeypatch.setattr(ingest_cli, "main", ingest)

    result = _run_flow(monkeypatch, tmp_path, _in_progress_config())

    assert result["status"] == "ok"
    assert calls.counts["ingest"] == 3
    assert _audit_runs(tmp_path)[0]["status"] == "ok"


def test_ingest_code_4_is_not_retried_and_stops_downstream(monkeypatch, tmp_path):
    calls = _Calls(codes={"ingest": 4})
    _patch_mains(monkeypatch, calls)

    with pytest.raises(PipelineError):
        _run_flow(monkeypatch, tmp_path, _in_progress_config())

    assert calls.counts == {"ingest": 1, "silver": 0, "quality": 0, "gold": 0}
    row = _audit_runs(tmp_path)[0]
    assert row["status"] == "failed"
    assert _decoded_tasks(row)["ingest"] == {"status": "failed", "exit_code": 4}
    assert "silver" not in _decoded_tasks(row)
    assert row["finished_at_utc"] is not None
    assert "code 4" in (row["error_message"] or "")


def test_quality_code_10_is_not_retried_and_gold_does_not_run(monkeypatch, tmp_path):
    calls = _Calls(codes={"quality": 10})
    _patch_mains(monkeypatch, calls)

    with pytest.raises(PipelineError):
        _run_flow(monkeypatch, tmp_path, _in_progress_config())

    assert calls.counts == {"ingest": 1, "silver": 1, "quality": 1, "gold": 0}
    row = _audit_runs(tmp_path)[0]
    assert row["status"] == "failed"
    assert _decoded_tasks(row)["quality"] == {"status": "failed", "exit_code": 10}
    assert "gold" not in _decoded_tasks(row)


def test_silver_transient_exhausts_retry_budget(monkeypatch, tmp_path):
    calls = _Calls(codes={"silver": 3})
    _patch_mains(monkeypatch, calls)

    with pytest.raises(TransientError):
        _run_flow(monkeypatch, tmp_path, _in_progress_config())

    assert calls.counts == {"ingest": 1, "silver": 4, "quality": 0, "gold": 0}
    row = _audit_runs(tmp_path)[0]
    assert row["status"] == "failed"
    assert _decoded_tasks(row)["silver"] == {"status": "failed", "exit_code": 3}


def test_unexpected_exception_records_failure_before_propagating(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)

    from delta_crops.quality import cli as quality_cli

    def boom(_argv: list[str]) -> int:
        raise RuntimeError("unexpected quality crash")

    monkeypatch.setattr(quality_cli, "main", boom)

    with pytest.raises(RuntimeError, match="unexpected quality crash"):
        _run_flow(monkeypatch, tmp_path, _in_progress_config())

    row = _audit_runs(tmp_path)[0]
    assert row["status"] == "failed"
    assert _decoded_tasks(row)["quality"] == {"status": "failed", "exit_code": 1}
    assert "unexpected quality crash" in (row["error_message"] or "")


def test_no_in_progress_year_is_a_logged_noop(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)
    _complete_weather(tmp_path, CONFIG)

    result = _run_flow(monkeypatch, tmp_path, CONFIG)

    assert result["status"] == "no_op"
    assert calls.counts == {"ingest": 0, "silver": 0, "quality": 0, "gold": 0}
    row = _audit_runs(tmp_path)[0]
    assert row["status"] == "no_op"
    assert _decoded_years(row) == []
    assert _decoded_tasks(row) == {}


def test_run_log_is_written_on_failure_with_all_evidence(monkeypatch, tmp_path):
    calls = _Calls(codes={"silver": 4})
    _patch_mains(monkeypatch, calls)

    with pytest.raises(PipelineError):
        _run_flow(monkeypatch, tmp_path, _in_progress_config())

    row = _audit_runs(tmp_path)[0]
    assert row["status"] == "failed"
    assert row["run_id"]
    assert row["started_at_utc"] <= row["finished_at_utc"]
    assert row["duration_s"] >= 0
    assert _decoded_as_of(row) == {"2027": None}
    tasks = _decoded_tasks(row)
    assert tasks["ingest"]["status"] == "ok"
    assert tasks["silver"] == {"status": "failed", "exit_code": 4}


def test_explicit_reprocess_year_bypasses_complete_season(monkeypatch, tmp_path):
    calls = _Calls()
    _patch_mains(monkeypatch, calls)
    _complete_weather(tmp_path, CONFIG)

    result = _run_flow(monkeypatch, tmp_path, CONFIG, reprocess_year=2021)

    assert result["status"] == "ok"
    assert result["mode"] == "backfill"
    assert result["years"] == [2021]
    assert calls.counts["ingest"] == 1
    assert "--year" in calls.argv["ingest"][0]
    assert calls.argv["ingest"][0][calls.argv["ingest"][0].index("--year") + 1] == "2021"


def test_run_log_uses_real_ingest_cli_summary(monkeypatch, tmp_path):
    from delta_crops.gold import cli as gold_cli
    from delta_crops.ingestion import cli as ingest_cli
    from delta_crops.quality import cli as quality_cli
    from delta_crops.transform import cli as transform_cli

    monkeypatch.setattr(ingest_cli, "search_scenes", lambda **kwargs: [])
    monkeypatch.setattr(
        ingest_cli.bronze,
        "ingest_scenes",
        lambda **kwargs: {
            "downloaded": 2,
            "skipped": 3,
            "failed": 0,
            "bytes": 1234,
            "failed_assets": [],
        },
    )
    monkeypatch.setattr(ingest_cli.bronze, "ingest_weather", lambda *a, **k: "partial")
    monkeypatch.setattr(transform_cli, "main", lambda argv: 0)
    monkeypatch.setattr(quality_cli, "main", lambda argv: 0)
    monkeypatch.setattr(gold_cli, "main", lambda argv: 0)

    result = _run_flow(monkeypatch, tmp_path, _in_progress_config())
    assert result["status"] == "ok"

    ingest_summary = result["record"]["ingest"]
    assert ingest_summary["new"] == 2
    assert ingest_summary["skipped"] == 3
    assert ingest_summary["bytes"] == 1234
    assert ingest_summary["weather"] == {"2027": "partial"}


def test_weekly_verify_flow_runs_full_checksum_path(monkeypatch, tmp_path):
    from delta_crops.ingestion import cli as ingest_cli

    calls: list[list[str]] = []

    def main(argv: list[str]) -> int:
        calls.append(list(argv))
        return 0

    monkeypatch.setattr(ingest_cli, "main", main)
    monkeypatch.setattr(pipeline, "load_config", lambda *a, **k: _in_progress_config())

    result = weekly_verify_flow(data_dir=str(tmp_path), years=[2027])

    assert result["status"] == "ok"
    assert len(calls) == 1 and "verify" in calls[0]
    assert "--no-checksum" not in calls[0]
    row = _audit_runs(tmp_path)[0]
    assert row["mode"] == "verify"
    assert _decoded_tasks(row)["bronze_verify"] == {"status": "ok", "exit_code": 0}
    assert result["record"]["bronze_verify"] == "ok"
    assert result["record"]["bronze_verify_years"] == {"2027": {"exit_code": 0}}


def test_maintenance_flow_skips_missing_tables_and_logs_audit(monkeypatch, tmp_path):
    monkeypatch.setattr(maintenance, "load_config", lambda *a, **k: CONFIG)

    result = lakehouse_maintenance_flow(data_dir=str(tmp_path), dry_run_vacuum=True)

    assert result["status"] == "ok"
    assert result["retention_hours"] == CONFIG.lakehouse.vacuum_retention_hours
    assert result["optimize"]["silver/ndvi"] == {"status": "skipped", "reason": "missing"}
    assert result["vacuum"]["silver/ndvi"] == {"status": "skipped", "reason": "missing"}
    assert result["health"]["existing_table_count"] == 0
    assert result["health"]["latest_audit_run"] is None

    row = _audit_runs(tmp_path)[0]
    assert row["flow_name"] == ELT_FLOW_NAME
    assert row["mode"] == "maintenance"
    assert row["status"] == "ok"


def test_maintenance_flow_compacts_z_orders_vacuums_and_reports_health(monkeypatch, tmp_path):
    monkeypatch.setattr(maintenance, "load_config", lambda *a, **k: CONFIG)
    expected_rows = _write_small_ndvi_files(tmp_path, n_files=4)
    assert len(table_files(ndvi_table_path(tmp_path))) == 4

    dry_result = lakehouse_maintenance_flow(
        data_dir=str(tmp_path),
        retention_hours=0,
        dry_run_vacuum=True,
        enforce_retention_duration=False,
    )
    assert dry_result["status"] == "ok"
    opt = dry_result["optimize"]["silver/ndvi"]
    assert opt["status"] == "ok"
    assert opt["files_before"] == 4
    assert opt["files_after"] == 1
    assert opt["z_order_columns"] == ["cell_id", "date"]
    assert read_delta_version(ndvi_table_path(tmp_path)).num_rows == expected_rows

    vac_dry = dry_result["vacuum"]["silver/ndvi"]
    assert vac_dry["status"] == "ok"
    assert vac_dry["dry_run"] is True
    assert vac_dry["deleted_files_count"] >= 4

    real_result = lakehouse_maintenance_flow(
        data_dir=str(tmp_path),
        retention_hours=0,
        dry_run_vacuum=False,
        enforce_retention_duration=False,
    )
    assert real_result["status"] == "ok"
    assert real_result["vacuum"]["silver/ndvi"]["dry_run"] is False
    assert real_result["vacuum"]["silver/ndvi"]["deleted_files_count"] >= 4
    assert real_result["health"]["tables"]["silver/ndvi"]["exists"] is True
    assert real_result["health"]["tables"]["silver/ndvi"]["active_files"] == 1
    assert real_result["health"]["latest_audit_run"]["mode"] == "maintenance"

    runs = _audit_runs(tmp_path)
    assert len(runs) == 2
    assert all(row["mode"] == "maintenance" and row["status"] == "ok" for row in runs)


def test_maintenance_flow_logs_failure_and_validates_retention(monkeypatch, tmp_path):
    monkeypatch.setattr(maintenance, "load_config", lambda *a, **k: CONFIG)
    _write_small_ndvi_files(tmp_path, n_files=2)

    with pytest.raises(ValueError, match="retention_hours"):
        lakehouse_maintenance_flow(data_dir=str(tmp_path), retention_hours=-1)

    def boom(*_args, **_kwargs):
        raise RuntimeError("optimize failed")

    monkeypatch.setattr(maintenance, "optimize_table", boom)
    with pytest.raises(RuntimeError, match="optimize failed"):
        lakehouse_maintenance_flow(data_dir=str(tmp_path), dry_run_vacuum=True)

    row = _audit_runs(tmp_path)[0]
    assert row["mode"] == "maintenance"
    assert row["status"] == "failed"
    assert _decoded_tasks(row)["optimize"] == {"status": "failed", "exit_code": 1}
    assert "optimize failed" in (row["error_message"] or "")


def test_cli_entrypoints_for_elt_and_maintain(monkeypatch, tmp_path):
    captured: list[dict] = []

    def fake_elt(**kwargs):
        captured.append(kwargs)
        return {"status": "ok"}

    def fake_maintain(**kwargs):
        captured.append(kwargs)
        return {"status": "ok", "health": {"existing_table_count": 2, "total_active_files": 3}}

    monkeypatch.setattr(cli_main, "lakehouse_elt_flow", fake_elt)
    monkeypatch.setattr(cli_main, "lakehouse_maintenance_flow", fake_maintain)

    assert (
        cli_main.main(
            [
                "elt",
                "--data-dir",
                str(tmp_path),
                "--mode",
                "backfill",
                "--year",
                "2021",
                "--year",
                "2022",
                "--as-of",
                "2022-09-30",
            ]
        )
        == 0
    )
    assert captured[-1]["mode"] == "backfill"
    assert captured[-1]["years"] == [2021, 2022]
    assert captured[-1]["as_of"] == "2022-09-30"

    assert (
        cli_main.main(
            [
                "maintain",
                "--data-dir",
                str(tmp_path),
                "--retention-hours",
                "0",
                "--dry-run-vacuum",
                "--no-enforce-retention",
            ]
        )
        == 0
    )
    assert captured[-1]["retention_hours"] == 0
    assert captured[-1]["dry_run_vacuum"] is True
    assert captured[-1]["enforce_retention_duration"] is False

    def fail_elt(**_kwargs):
        raise PipelineError("quality", 10)

    monkeypatch.setattr(cli_main, "lakehouse_elt_flow", fail_elt)
    assert cli_main.main(["--data-dir", str(tmp_path)]) == 10
