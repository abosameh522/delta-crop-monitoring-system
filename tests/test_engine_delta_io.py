"""Unmocked tests for the out-of-core DuckDB and Delta Lake engine."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from deltalake.exceptions import DeltaError

from delta_crops.config import load_config
from delta_crops.engine import (
    delta_history,
    delta_scan_sql,
    is_delta_table,
    open_duckdb,
    optimize_table,
    read_delta_version,
    table_files,
    table_version,
    vacuum_table,
    write_delta,
    write_delta_replace_where,
)
from delta_crops.engine.duckdb_engine import (
    ENV_EXTENSION_DIR,
    ENV_MEMORY_LIMIT,
    ENV_TEMP_DIR,
    ENV_THREADS,
)

NDVI_SCHEMA = pa.schema(
    [
        pa.field("year", pa.int32()),
        pa.field("zone", pa.string()),
        pa.field("cell_id", pa.int64()),
        pa.field("ndvi", pa.float64()),
    ]
)


def _sample_table(year: int, zone: str, cell_ids: list[int], ndvis: list[float]) -> pa.Table:
    return pa.table(
        {
            "year": pa.array([year] * len(cell_ids), type=pa.int32()),
            "zone": pa.array([zone] * len(cell_ids), type=pa.string()),
            "cell_id": pa.array(cell_ids, type=pa.int64()),
            "ndvi": pa.array(ndvis, type=pa.float64()),
        },
        schema=NDVI_SCHEMA,
    )


def _duckdb_setting(con, name: str) -> str:
    row = con.execute("SELECT value FROM duckdb_settings() WHERE name = ?", [name]).fetchone()
    assert row is not None, f"setting {name!r} not found"
    return str(row[0])


def _sorted_rows(table: pa.Table) -> list[tuple]:
    rows = list(zip(*(table.column(name).to_pylist() for name in table.column_names)))
    return sorted(rows)


def test_open_duckdb_applies_out_of_core_settings(tmp_path: Path) -> None:
    spill_dir = tmp_path / "nested" / "duckdb_spill"
    assert not spill_dir.exists()

    con = open_duckdb(
        memory_limit="256MB",
        threads=2,
        temp_directory=spill_dir,
        preserve_insertion_order=False,
        load_delta=False,
    )
    try:
        assert spill_dir.is_dir()
        memory_value = _duckdb_setting(con, "memory_limit")
        # DuckDB reports 256MB (decimal MB) as ~244.1 MiB.
        assert "MiB" in memory_value or "MB" in memory_value
        assert _duckdb_setting(con, "threads") == "2"
        assert Path(_duckdb_setting(con, "temp_directory")).resolve() == spill_dir.resolve()
        assert _duckdb_setting(con, "preserve_insertion_order") == "false"
        assert _duckdb_setting(con, "autoinstall_known_extensions") == "false"
    finally:
        con.close()


def test_open_duckdb_reads_env_defaults_and_validates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    spill_dir = tmp_path / "env_spill"
    monkeypatch.setenv(ENV_MEMORY_LIMIT, "128MB")
    monkeypatch.setenv(ENV_THREADS, "1")
    monkeypatch.setenv(ENV_TEMP_DIR, str(spill_dir))
    monkeypatch.delenv(ENV_EXTENSION_DIR, raising=False)

    con = open_duckdb(load_delta=False)
    try:
        assert spill_dir.is_dir()
        assert _duckdb_setting(con, "threads") == "1"
        assert Path(_duckdb_setting(con, "temp_directory")).resolve() == spill_dir.resolve()
        assert "122." in _duckdb_setting(con, "memory_limit") or "128" in _duckdb_setting(con, "memory_limit")
    finally:
        con.close()

    with pytest.raises(ValueError, match="memory_limit"):
        open_duckdb(memory_limit="   ", temp_directory=spill_dir, load_delta=False)

    with pytest.raises(ValueError, match="threads"):
        open_duckdb(threads=0, temp_directory=spill_dir, load_delta=False)


def test_open_duckdb_reports_clear_error_when_delta_missing_offline(tmp_path: Path) -> None:
    empty_ext_dir = tmp_path / "empty_exts"
    empty_ext_dir.mkdir()
    spill_dir = tmp_path / "spill"

    with pytest.raises(RuntimeError, match="delta") as exc_info:
        open_duckdb(
            temp_directory=spill_dir,
            extension_directory=empty_ext_dir,
            load_delta=True,
            auto_install_delta=False,
        )
    assert "DELTA_CROPS_DUCKDB_EXTENSION_DIR" in str(exc_info.value)


def test_acid_writes_replace_where_idempotency_and_metadata(tmp_path: Path) -> None:
    table_path = tmp_path / "silver_ndvi"
    assert not is_delta_table(table_path)

    initial = pa.concat_tables(
        [
            _sample_table(2023, "NW", [1, 2], [0.40, 0.50]),
            _sample_table(2024, "NW", [1, 2], [0.60, 0.70]),
        ]
    )
    v0 = write_delta(
        table_path,
        initial,
        mode="overwrite",
        partition_by=["year", "zone"],
        schema=NDVI_SCHEMA,
        run_id="run-001",
        contract_version="1.0.0",
    )
    assert v0 == 0
    assert is_delta_table(table_path)
    assert table_version(table_path) == 0

    # Replace only 2023 / NW; 2024 / NW must remain untouched.
    updated_2023 = _sample_table(2023, "NW", [1, 2], [0.45, 0.55])
    v1 = write_delta_replace_where(
        table_path,
        updated_2023,
        predicate="year = 2023 AND zone = 'NW'",
        partition_by=["year", "zone"],
        run_id="run-002",
        contract_version="1.0.0",
    )
    assert v1 == 1

    # Re-run the exact same partition overwrite to confirm idempotency (no duplicates).
    v2 = write_delta_replace_where(
        table_path,
        updated_2023,
        predicate="year = 2023 AND zone = 'NW'",
        partition_by=["year", "zone"],
        run_id="run-003",
        contract_version="1.0.0",
    )
    assert v2 == 2

    latest = read_delta_version(table_path)
    assert latest.num_rows == 4
    assert _sorted_rows(latest) == [
        (2023, "NW", 1, 0.45),
        (2023, "NW", 2, 0.55),
        (2024, "NW", 1, 0.60),
        (2024, "NW", 2, 0.70),
    ]

    # Time Travel reads recover v0 verbatim.
    historical_v0 = read_delta_version(table_path, version=0)
    assert _sorted_rows(historical_v0) == [
        (2023, "NW", 1, 0.40),
        (2023, "NW", 2, 0.50),
        (2024, "NW", 1, 0.60),
        (2024, "NW", 2, 0.70),
    ]

    # Transaction log records commit metadata newest-first.
    history = delta_history(table_path)
    assert len(history) == 3
    assert history[0]["version"] == 2
    assert history[0]["run_id"] == "run-003"
    assert history[0]["contract_version"] == "1.0.0"
    assert history[-1]["version"] == 0
    assert history[-1]["run_id"] == "run-001"
    assert len(delta_history(table_path, limit=2)) == 2


def test_replace_where_rejects_rows_outside_predicate(tmp_path: Path) -> None:
    table_path = tmp_path / "ndvi_pred_check"
    write_delta(table_path, _sample_table(2023, "NW", [1], [0.4]), partition_by=["year", "zone"])

    wrong_partition = _sample_table(2024, "NW", [1], [0.9])
    with pytest.raises(DeltaError):
        write_delta_replace_where(
            table_path,
            wrong_partition,
            predicate="year = 2023 AND zone = 'NW'",
            partition_by=["year", "zone"],
        )

    with pytest.raises(ValueError, match="predicate"):
        write_delta_replace_where(table_path, wrong_partition, predicate="   ")

    with pytest.raises(ValueError, match="mode='overwrite'"):
        write_delta(table_path, wrong_partition, mode="append", predicate="year = 2024")


def test_strict_schema_enforcement_rejects_mismatches(tmp_path: Path) -> None:
    table_path = tmp_path / "schema_strict"
    write_delta(
        table_path,
        _sample_table(2023, "NW", [1], [0.5]),
        partition_by=["year", "zone"],
        schema=NDVI_SCHEMA,
    )

    missing_col = pa.table(
        {
            "year": pa.array([2023], type=pa.int32()),
            "zone": pa.array(["NW"], type=pa.string()),
            "cell_id": pa.array([2], type=pa.int64()),
        }
    )
    with pytest.raises(ValueError, match="missing columns"):
        write_delta(table_path, missing_col, mode="append")

    extra_col = pa.table(
        {
            "year": pa.array([2023], type=pa.int32()),
            "zone": pa.array(["NW"], type=pa.string()),
            "cell_id": pa.array([2], type=pa.int64()),
            "ndvi": pa.array([0.6], type=pa.float64()),
            "extra": pa.array([1.0], type=pa.float64()),
        }
    )
    with pytest.raises(ValueError, match="unexpected columns"):
        write_delta(table_path, extra_col, mode="overwrite")

    wrong_type = pa.table(
        {
            "year": pa.array([2023], type=pa.int32()),
            "zone": pa.array(["NW"], type=pa.string()),
            "cell_id": pa.array(["not-an-int"], type=pa.string()),
            "ndvi": pa.array([0.6], type=pa.float64()),
        }
    )
    with pytest.raises(ValueError, match="type mismatches"):
        write_delta_replace_where(
            table_path,
            wrong_type,
            predicate="year = 2023 AND zone = 'NW'",
        )


def test_optimize_z_order_and_vacuum_cleanup(tmp_path: Path) -> None:
    table_path = tmp_path / "compact_me"
    # Create 4 separate small Parquet files within the same partition.
    for idx in range(4):
        batch = _sample_table(2023, "SE", [idx * 10 + 1, idx * 10 + 2], [0.2 + idx * 0.1, 0.25 + idx * 0.1])
        write_delta(table_path, batch, mode="append", partition_by=["year", "zone"], run_id=f"batch-{idx}")

    files_before = table_files(table_path)
    assert len(files_before) == 4
    rows_before = _sorted_rows(read_delta_version(table_path))

    compact_metrics = optimize_table(table_path, run_id="opt-compact")
    assert compact_metrics["numFilesRemoved"] == 4
    assert compact_metrics["numFilesAdded"] == 1
    assert len(table_files(table_path)) == 1

    z_metrics = optimize_table(table_path, z_order_columns=["cell_id"], run_id="opt-zorder")
    assert z_metrics["plannerStrategy"] == "zOrder"
    assert len(table_files(table_path)) == 1
    assert _sorted_rows(read_delta_version(table_path)) == rows_before

    # Dry run reports obsolete files without deleting them.
    dry_candidates = vacuum_table(
        table_path,
        retention_hours=0,
        dry_run=True,
        enforce_retention_duration=False,
    )
    assert len(dry_candidates) >= 4
    for rel_path in dry_candidates:
        assert (table_path / rel_path).exists()

    removed = vacuum_table(
        table_path,
        retention_hours=0,
        dry_run=False,
        enforce_retention_duration=False,
        run_id="vac-1",
    )
    assert set(removed) == set(dry_candidates)
    for rel_path in removed:
        assert not (table_path / rel_path).exists()

    # Latest active data remains intact after VACUUM.
    assert _sorted_rows(read_delta_version(table_path)) == rows_before

    with pytest.raises(ValueError, match="retention_hours"):
        vacuum_table(table_path, retention_hours=-1)


def test_duckdb_delta_scan_parity_and_time_travel(tmp_path: Path) -> None:
    table_path = tmp_path / "ndvi's scan"
    v0_data = _sample_table(2023, "NE", [10, 20], [0.31, 0.42])
    v1_data = _sample_table(2023, "NE", [10, 20], [0.71, 0.82])

    write_delta(table_path, v0_data, mode="overwrite", partition_by=["year", "zone"])
    write_delta_replace_where(
        table_path,
        v1_data,
        predicate="year = 2023 AND zone = 'NE'",
        partition_by=["year", "zone"],
    )

    con = open_duckdb(memory_limit="256MB", threads=2, temp_directory=tmp_path / "spill", load_delta=True)
    try:
        latest_expr = delta_scan_sql(table_path)
        v0_expr = delta_scan_sql(table_path, version=0)

        duck_latest = con.sql(f"SELECT year, zone, cell_id, ndvi FROM {latest_expr} ORDER BY cell_id").to_arrow_table()
        duck_v0 = con.sql(f"SELECT year, zone, cell_id, ndvi FROM {v0_expr} ORDER BY cell_id").to_arrow_table()

        assert _sorted_rows(duck_latest) == _sorted_rows(read_delta_version(table_path))
        assert _sorted_rows(duck_v0) == _sorted_rows(read_delta_version(table_path, version=0))
    finally:
        con.close()

    with pytest.raises(ValueError, match="version"):
        delta_scan_sql(table_path, version=-1)

    with pytest.raises(ValueError, match="version"):
        read_delta_version(table_path, version=True)  # type: ignore[arg-type]


def test_lakehouse_config_defaults_loaded_from_aoi_yaml() -> None:
    cfg = load_config()
    assert cfg.lakehouse.duckdb_memory_limit == "1024MB"
    assert cfg.lakehouse.duckdb_threads == 4
    assert cfg.lakehouse.duckdb_temp_dir == "data/_tmp/duckdb"
    assert cfg.lakehouse.duckdb_extension_dir is None
    assert cfg.lakehouse.max_quarantine_ratio == 0.25
    assert cfg.lakehouse.vacuum_retention_hours == 168
