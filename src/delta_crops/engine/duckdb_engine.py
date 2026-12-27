"""Unified out-of-core DuckDB connection factory."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb

DEFAULT_MEMORY_LIMIT = "1024MB"
DEFAULT_THREADS = 4
DEFAULT_TEMP_DIR = "data/_tmp/duckdb"

ENV_MEMORY_LIMIT = "DELTA_CROPS_DUCKDB_MEMORY_LIMIT"
ENV_THREADS = "DELTA_CROPS_DUCKDB_THREADS"
ENV_TEMP_DIR = "DELTA_CROPS_DUCKDB_TEMP_DIR"
ENV_EXTENSION_DIR = "DELTA_CROPS_DUCKDB_EXTENSION_DIR"
ENV_DUCKDB_EXTENSION_DIR = "DUCKDB_EXTENSION_DIRECTORY"


def _resolve_memory_limit(memory_limit: str | None) -> str:
    value = memory_limit if memory_limit is not None else os.environ.get(ENV_MEMORY_LIMIT, DEFAULT_MEMORY_LIMIT)
    if not value or not value.strip():
        raise ValueError("memory_limit must be a non-empty string (for example '1024MB')")
    return value.strip()


def _resolve_threads(threads: int | None) -> int:
    if threads is None:
        raw = os.environ.get(ENV_THREADS)
        threads = int(raw) if raw not in (None, "") else DEFAULT_THREADS
    if threads < 1:
        raise ValueError(f"threads must be >= 1, got {threads}")
    return int(threads)


def _resolve_temp_directory(temp_directory: str | Path | None) -> Path:
    raw = temp_directory if temp_directory is not None else os.environ.get(ENV_TEMP_DIR, DEFAULT_TEMP_DIR)
    path = Path(raw).resolve()
    path.mkdir(parents=True, exist_ok=True)
    return path


def _resolve_extension_directory(extension_directory: str | Path | None) -> Path | None:
    raw = (
        extension_directory
        if extension_directory is not None
        else (os.environ.get(ENV_EXTENSION_DIR) or os.environ.get(ENV_DUCKDB_EXTENSION_DIR))
    )
    if raw is None or str(raw).strip() == "":
        return None
    return Path(raw).resolve()


def open_duckdb(
    database: str | Path = ":memory:",
    *,
    read_only: bool = False,
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_directory: str | Path | None = None,
    extension_directory: str | Path | None = None,
    preserve_insertion_order: bool = False,
    load_delta: bool = True,
    auto_install_delta: bool = False,
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection configured for bounded-memory out-of-core execution.

    Parameters
    ----------
    database:
        DuckDB database path or ``":memory:"``.
    read_only:
        Open an existing database file in read-only mode.
    memory_limit:
        Explicit DuckDB memory cap (e.g. ``"1024MB"``). Falls back to
        ``DELTA_CROPS_DUCKDB_MEMORY_LIMIT`` and then ``"1024MB"``.
    threads:
        Explicit worker thread count. Falls back to ``DELTA_CROPS_DUCKDB_THREADS``
        and then ``4``.
    temp_directory:
        Directory used for out-of-core disk spill. Created automatically if missing.
        Falls back to ``DELTA_CROPS_DUCKDB_TEMP_DIR`` and then ``"data/_tmp/duckdb"``.
    extension_directory:
        Optional pre-installed DuckDB extension directory for offline loading.
        Falls back to ``DELTA_CROPS_DUCKDB_EXTENSION_DIR`` and then
        ``DUCKDB_EXTENSION_DIRECTORY``.
    preserve_insertion_order:
        Disabled by default to reduce memory pressure during large scans and sorts.
    load_delta:
        Load DuckDB's ``delta`` extension for native ``delta_scan`` reads.
    auto_install_delta:
        Allow DuckDB to download the ``delta`` extension if it is missing locally.
        Defaults to ``False`` so offline and container runtimes never fetch over HTTP.
    """
    resolved_memory = _resolve_memory_limit(memory_limit)
    resolved_threads = _resolve_threads(threads)
    resolved_temp = _resolve_temp_directory(temp_directory)
    resolved_ext_dir = _resolve_extension_directory(extension_directory)

    config: dict[str, str] = {
        "autoinstall_known_extensions": "true" if auto_install_delta else "false",
    }
    if resolved_ext_dir is not None:
        config["extension_directory"] = str(resolved_ext_dir)

    con = duckdb.connect(str(database), read_only=read_only, config=config)
    try:
        con.execute("SET memory_limit = ?", [resolved_memory])
        con.execute("SET threads = ?", [resolved_threads])
        con.execute("SET temp_directory = ?", [str(resolved_temp)])
        con.execute(f"SET preserve_insertion_order = {'true' if preserve_insertion_order else 'false'}")
        if resolved_ext_dir is not None:
            con.execute("SET extension_directories = ?", [[str(resolved_ext_dir)]])
        if load_delta:
            _load_delta_extension(con, resolved_ext_dir, auto_install=auto_install_delta)
    except Exception:
        con.close()
        raise
    return con


def _load_delta_extension(
    con: duckdb.DuckDBPyConnection,
    extension_directory: Path | None,
    *,
    auto_install: bool,
) -> None:
    """Load DuckDB's delta extension, failing with actionable offline diagnostics."""
    try:
        con.execute("LOAD delta")
        return
    except duckdb.Error as load_err:
        if auto_install:
            try:
                con.execute("INSTALL delta")
                con.execute("LOAD delta")
                return
            except duckdb.Error as install_err:
                location = str(extension_directory) if extension_directory is not None else "default DuckDB cache"
                raise RuntimeError(
                    f"Failed to install and load DuckDB 'delta' extension (duckdb {duckdb.__version__}, "
                    f"extension_directory={location}): {install_err}"
                ) from install_err
        location = str(extension_directory) if extension_directory is not None else "default DuckDB cache"
        raise RuntimeError(
            f"DuckDB 'delta' extension is not available locally (duckdb {duckdb.__version__}, "
            f"extension_directory={location}). Pre-install it offline with "
            '"INSTALL delta;" or set DELTA_CROPS_DUCKDB_EXTENSION_DIR to a directory '
            f"containing delta.duckdb_extension. Original error: {load_err}"
        ) from load_err


def open_lakehouse_duckdb(
    config: object,
    data_root: str | Path,
    *,
    load_delta: bool = True,
    preserve_insertion_order: bool = False,
) -> duckdb.DuckDBPyConnection:
    """Open DuckDB using ``config.lakehouse`` defaults while honoring env var overrides."""
    lakehouse = getattr(config, "lakehouse", None)
    memory_limit = (
        None if os.environ.get(ENV_MEMORY_LIMIT) else (lakehouse.duckdb_memory_limit if lakehouse is not None else None)
    )
    threads = None if os.environ.get(ENV_THREADS) else (lakehouse.duckdb_threads if lakehouse is not None else None)
    temp_dir = None if os.environ.get(ENV_TEMP_DIR) else (Path(data_root) / "_tmp" / "duckdb")
    ext_dir = (
        None
        if (os.environ.get(ENV_EXTENSION_DIR) or os.environ.get(ENV_DUCKDB_EXTENSION_DIR))
        else (lakehouse.duckdb_extension_dir if lakehouse is not None else None)
    )
    return open_duckdb(
        memory_limit=memory_limit,
        threads=threads,
        temp_directory=temp_dir,
        extension_directory=ext_dir,
        preserve_insertion_order=preserve_insertion_order,
        load_delta=load_delta,
    )
