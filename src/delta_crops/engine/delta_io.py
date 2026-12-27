"""Zero-JVM Delta Lake I/O wrapper backed by deltalake (delta-rs)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, write_deltalake

WriteMode = Literal["error", "append", "overwrite", "ignore"]


def _table_uri(table_path: str | Path) -> str:
    return str(Path(table_path).resolve())


def _build_commit_properties(
    *,
    run_id: str | None = None,
    contract_version: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> CommitProperties | None:
    custom: dict[str, str] = {}
    if metadata:
        for key, value in metadata.items():
            custom[str(key)] = str(value)
    if run_id is not None:
        custom["run_id"] = str(run_id)
    if contract_version is not None:
        custom["contract_version"] = str(contract_version)
    if not custom:
        return None
    return CommitProperties(custom_metadata=custom)


def _validate_arrow_schema(table: pa.Table, expected_schema: pa.Schema) -> None:
    """Enforce exact column names and Arrow types before writing to Delta."""
    actual = table.schema
    expected_fields = {field.name: field.type for field in expected_schema}
    actual_fields = {field.name: field.type for field in actual}

    missing = sorted(set(expected_fields) - set(actual_fields))
    extra = sorted(set(actual_fields) - set(expected_fields))
    mismatched = sorted(
        name for name in set(expected_fields) & set(actual_fields) if actual_fields[name] != expected_fields[name]
    )
    if missing or extra or mismatched:
        parts: list[str] = []
        if missing:
            parts.append(f"missing columns={missing}")
        if extra:
            parts.append(f"unexpected columns={extra}")
        if mismatched:
            details = {name: f"{actual_fields[name]} != {expected_fields[name]}" for name in mismatched}
            parts.append(f"type mismatches={details}")
        raise ValueError(f"Delta schema validation failed: {'; '.join(parts)}")


def is_delta_table(table_path: str | Path) -> bool:
    """Return True if ``table_path`` contains a valid Delta transaction log."""
    return DeltaTable.is_deltatable(_table_uri(table_path))


def table_version(table_path: str | Path) -> int:
    """Return the latest committed version number of a Delta table."""
    return DeltaTable(_table_uri(table_path)).version()


def table_files(table_path: str | Path, *, version: int | None = None) -> list[str]:
    """Return active Parquet file URIs for a Delta table at an optional version."""
    return list(DeltaTable(_table_uri(table_path), version=version).file_uris())


def write_delta(
    table_path: str | Path,
    data: pa.Table,
    *,
    mode: WriteMode = "overwrite",
    partition_by: Sequence[str] | None = None,
    predicate: str | None = None,
    schema: pa.Schema | None = None,
    run_id: str | None = None,
    contract_version: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    target_file_size: int | None = None,
) -> int:
    """Write a PyArrow table to Delta Lake with strict schema enforcement.

    Schema evolution (``schema_mode='merge'`` or ``'overwrite'``) is deliberately
    disabled so mismatched schemas fail loudly instead of silently drifting.
    """
    if not isinstance(data, pa.Table):
        raise TypeError(f"data must be a pyarrow.Table, got {type(data).__name__}")
    if predicate is not None and mode != "overwrite":
        raise ValueError(f"replaceWhere predicate requires mode='overwrite', got mode={mode!r}")
    if schema is not None:
        _validate_arrow_schema(data, schema)

    path = Path(table_path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    uri = str(path)

    if is_delta_table(path):
        existing_schema = pa.schema(DeltaTable(uri).schema().to_arrow())
        _validate_arrow_schema(data, existing_schema)

    commit_properties = _build_commit_properties(
        run_id=run_id,
        contract_version=contract_version,
        metadata=metadata,
    )
    write_deltalake(
        uri,
        data,
        partition_by=list(partition_by) if partition_by else None,
        mode=mode,
        predicate=predicate,
        target_file_size=target_file_size,
        commit_properties=commit_properties,
    )
    return table_version(path)


def write_delta_replace_where(
    table_path: str | Path,
    data: pa.Table,
    *,
    predicate: str,
    partition_by: Sequence[str] | None = None,
    schema: pa.Schema | None = None,
    run_id: str | None = None,
    contract_version: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    target_file_size: int | None = None,
) -> int:
    """Idempotently overwrite rows matching a Delta ``replaceWhere`` predicate.

    Re-running a partition or date slice replaces only matching files and leaves
    all other partitions untouched. Rows violating ``predicate`` are rejected.
    """
    if not predicate or not predicate.strip():
        raise ValueError("predicate must be a non-empty SQL expression")
    return write_delta(
        table_path,
        data,
        mode="overwrite",
        partition_by=partition_by,
        predicate=predicate.strip(),
        schema=schema,
        run_id=run_id,
        contract_version=contract_version,
        metadata=metadata,
        target_file_size=target_file_size,
    )


def read_delta_version(
    table_path: str | Path,
    *,
    version: int | None = None,
    columns: Sequence[str] | None = None,
    filters: Any = None,
) -> pa.Table:
    """Read a Delta table (optionally pinned to a historical ``version``) as PyArrow."""
    if version is not None and (isinstance(version, bool) or not isinstance(version, int) or version < 0):
        raise ValueError(f"version must be a non-negative integer, got {version!r}")
    dt = DeltaTable(_table_uri(table_path), version=version)
    return dt.to_pyarrow_table(
        columns=list(columns) if columns is not None else None,
        filters=filters,
        engine="datafusion",
    )


def delta_history(table_path: str | Path, *, limit: int | None = None) -> list[dict[str, Any]]:
    """Return Delta transaction log history entries (newest first)."""
    return list(DeltaTable(_table_uri(table_path)).history(limit=limit))


def delta_scan_sql(table_path: str | Path, *, version: int | None = None) -> str:
    """Build a DuckDB ``delta_scan(...)`` SQL table expression.

    Supports Time Travel via ``version => N``. Local paths are resolved and
    single-quote escaped for safe embedding inside DuckDB SQL queries.
    """
    if version is not None and (isinstance(version, bool) or not isinstance(version, int) or version < 0):
        raise ValueError(f"version must be a non-negative integer, got {version!r}")
    escaped = _table_uri(table_path).replace("'", "''")
    if version is None:
        return f"delta_scan('{escaped}')"
    return f"delta_scan('{escaped}', version => {version})"


def optimize_table(
    table_path: str | Path,
    *,
    z_order_columns: Sequence[str] | None = None,
    partition_filters: Any = None,
    target_size: int | None = None,
    run_id: str | None = None,
    contract_version: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Compact small Parquet files, optionally clustering with Z-ORDER."""
    dt = DeltaTable(_table_uri(table_path))
    commit_properties = _build_commit_properties(
        run_id=run_id,
        contract_version=contract_version,
        metadata=metadata,
    )
    if z_order_columns:
        return dt.optimize.z_order(
            list(z_order_columns),
            partition_filters=partition_filters,
            target_size=target_size,
            commit_properties=commit_properties,
        )
    return dt.optimize.compact(
        partition_filters=partition_filters,
        target_size=target_size,
        commit_properties=commit_properties,
    )


def vacuum_table(
    table_path: str | Path,
    *,
    retention_hours: int = 168,
    dry_run: bool = False,
    enforce_retention_duration: bool = True,
    run_id: str | None = None,
    contract_version: str | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> list[str]:
    """Remove unreferenced Parquet files older than ``retention_hours``."""
    if isinstance(retention_hours, bool) or retention_hours < 0:
        raise ValueError(f"retention_hours must be >= 0, got {retention_hours!r}")
    dt = DeltaTable(_table_uri(table_path))
    commit_properties = _build_commit_properties(
        run_id=run_id,
        contract_version=contract_version,
        metadata=metadata,
    )
    return list(
        dt.vacuum(
            retention_hours=retention_hours,
            dry_run=dry_run,
            enforce_retention_duration=enforce_retention_duration,
            commit_properties=commit_properties,
        )
    )


def latest_commit_metadata(table_path: str | Path, key_field: str) -> dict[str, dict[str, Any]]:
    """Return the newest Delta commit metadata entry per ``key_field`` value."""
    if not is_delta_table(table_path):
        return {}
    by_key: dict[str, dict[str, Any]] = {}
    for entry in delta_history(table_path):
        key_val = entry.get(key_field)
        if key_val is not None:
            key_str = str(key_val)
            if key_str not in by_key:
                by_key[key_str] = entry
    return by_key


def partition_file_uris(table_path: str | Path, partition_fragment: str | None = None) -> list[str]:
    """Return sorted active Parquet file identifiers from the Delta log (no data read)."""
    if not is_delta_table(table_path):
        return []
    root_uri = _table_uri(table_path).rstrip("/") + "/"
    uris = table_files(table_path)
    relative: list[str] = []
    for uri in uris:
        cleaned = uri.removeprefix("file://")
        rel = cleaned[len(root_uri) :] if cleaned.startswith(root_uri) else Path(cleaned).name
        if partition_fragment is None or partition_fragment in rel:
            relative.append(rel)
    return sorted(relative)


def canonical_hash(payload: Any) -> str:
    """Stable SHA-256 hex digest of a JSON-serializable payload."""
    import hashlib
    import json

    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def make_run_id() -> str:
    """Generate a sortable UTC run identifier."""
    from datetime import datetime, timezone
    from uuid import uuid4

    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
