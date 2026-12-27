"""Shared out-of-core DuckDB and Delta Lake engine helpers."""

from delta_crops.engine.delta_io import (
    canonical_hash,
    delta_history,
    delta_scan_sql,
    is_delta_table,
    latest_commit_metadata,
    make_run_id,
    optimize_table,
    partition_file_uris,
    read_delta_version,
    table_files,
    table_version,
    vacuum_table,
    write_delta,
    write_delta_replace_where,
)
from delta_crops.engine.duckdb_engine import open_duckdb, open_lakehouse_duckdb

__all__ = [
    "canonical_hash",
    "delta_history",
    "delta_scan_sql",
    "is_delta_table",
    "latest_commit_metadata",
    "make_run_id",
    "open_duckdb",
    "open_lakehouse_duckdb",
    "optimize_table",
    "partition_file_uris",
    "read_delta_version",
    "table_files",
    "table_version",
    "vacuum_table",
    "write_delta",
    "write_delta_replace_where",
]
