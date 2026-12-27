# Design Notes and Runtime Edge Cases

This document records the core architectural trade-offs and the library/runtime edge cases encountered and resolved while building the Delta Lakehouse on `deltalake==1.7.0`, `duckdb==2.0.1`, `pyarrow==27.0.0`, `pandera==0.37.1`, and `prefect==3.9.9`.

## Architectural Trade-Offs

### 1. Partitioned `replaceWhere` Idempotency vs. Full Overwrites

Multi-year tables (`silver/ndvi`, `gold/weekly_ndvi`, `gold/ndvi_anomaly`, `gold/crop_stress_features`, and `gold/regional_seasonal_summary`) are never rewritten in full when backfilling or replaying a slice:

- Every write routes through `write_delta_replace_where()` in [`src/delta_crops/engine/delta_io.py`](../src/delta_crops/engine/delta_io.py) with an explicit SQL predicate (`year = <Y> AND date = '<D>'` for daily Silver updates; `year = <Y>` for seasonal Gold and weather builds).
- Re-running any historical date or season replaces only files matching the predicate, leaving untouched partitions' Parquet files unmodified while recording a new Delta transaction log version with `run_id`, `contract_version`, and `input_hash` metadata.
- Unchanged runs compare `input_hash` from the Delta log via `latest_commit_metadata()` and skip cleanly without file-level sidecars.
- Schema evolution (`schema_mode="merge"` / `"overwrite"`) is intentionally disabled so column or dtype drift fails loudly at write time instead of silently mutating downstream contracts.

### 2. Zero-JVM Delta Lake + DuckDB Out-of-Core Execution in 2560 MiB

Full-scale six-season Silver holds 84,235,008 cell-date rows (~239,304 cells × 352 dates), and each Gold cell-level mart holds 28,716,480 rows. Running Spark/JVM locally or inside standard 7 GiB CI runners consumes most of the memory budget before executing a query.

- `deltalake` (`delta-rs`, native Rust) provides ACID commits, `replaceWhere`, Time Travel, `OPTIMIZE`, `Z-ORDER`, and `VACUUM` with zero JVM overhead.
- Every DuckDB connection opens through `open_duckdb()` in [`src/delta_crops/engine/duckdb_engine.py`](../src/delta_crops/engine/duckdb_engine.py) with explicit `memory_limit`, `threads`, `temp_directory` spill storage, and `preserve_insertion_order = false`.
- Multi-year Silver and Gold scans are never materialized into Python via `.df()` or `.fetchall()`; Gold builds execute per-year SQL pipelines that stream Arrow tables directly into Delta commits.
- Docker Compose caps the entire live stack at `2560m` (`server: 512m` + `pipeline-worker: 2048m`, with DuckDB `memory_limit=1024MB` and a dedicated `/tmp/duckdb_spill` volume).

### 3. Pre-Baked Offline DuckDB `delta` Extension Packaging

Downloading binary extensions at container start breaks air-gapped execution and adds network flake to CI runs.

- [`Dockerfile`](../Dockerfile) pins both `python:3.13-slim-bookworm` and `ghcr.io/astral-sh/uv:0.13.9` by SHA-256 digest, installs dependencies via `uv sync --frozen --no-dev`, and runs `INSTALL delta` into `/app/.duckdb/extensions` owned by the non-root `app` user (`uid=1000`).
- A second build-time smoke step verifies `LOAD delta` with `autoinstall_known_extensions='false'` and `SET extension_directories = ['/app/.duckdb/extensions']`.
- At runtime, `open_duckdb()` defaults to `auto_install_delta=False` and resolves `DELTA_CROPS_DUCKDB_EXTENSION_DIR` (falling back to `DUCKDB_EXTENSION_DIRECTORY`), allowing containers to run `delta_scan(...)` under `--network=none --memory=2g --cpus=2`.

### 4. Leave-One-Year-Out Gold Anomaly Baseline Semantics

- Gold operates strictly on ISO weeks `19..38`, which fall completely inside `May 1 – Sep 30` in every season so same-week comparisons always span equal 7-day intervals.
- An `as_of` cutoff is passed explicitly into Gold builders with zero wall-clock dependence; weeks past `as_of` remain explicitly tagged `status='not_yet_observed'`.
- Leave-one-year-out climatology baselines in [`src/delta_crops/gold/anomaly.py`](../src/delta_crops/gold/anomaly.py) exclude the target year and incomplete seasons, requiring at least `min_baseline_years = 3` usable seasons per cell-week before emitting an anomaly; cells without sufficient history keep `NULL` with `status='no_baseline'`.
- Raw NDVI difference and robust MAD-scaled metrics are used instead of classical z-scores because 3–5 baseline years produce unstable standard deviations. Missing NDVI is never interpolated or gap-filled.

---

## Library and Runtime Edge Cases Solved

### 1. `deltalake==1.7.0` `uint8` to `int8` Schema Coercion in the Delta Log

- **Symptom:** Writing PyArrow tables with `pa.uint8()` columns (pixel counts, `worldcover_class`, `iso_week`, `n_obs`, `heatwave_days`) caused `delta-rs` to record the column as signed `byte` (`int8`) in the Delta transaction log schema. On the next write, strict pre-write schema validation against `DeltaTable.schema().to_arrow()` rejected the incoming `uint8` Arrow table with a type mismatch.
- **Resolution:** Standardized all small non-negative integer columns on `pa.int16()` across every table contract in [`src/delta_crops/contracts/schemas.py`](../src/delta_crops/contracts/schemas.py) and all Silver/Gold builders, pairing `int16` storage with explicit Pandera range checks (`0..255`, `0..7`, `19..38`).

### 2. `deltalake==1.7.0` DataFusion `string_view` Arrays Failing `pyarrow==27.0.0` `.filter()`

- **Symptom:** `read_delta_version()` reads Delta tables via `dt.to_pyarrow_table(..., engine="datafusion")`, which emits Arrow `string_view` columns in `deltalake==1.7.0`. Under `pyarrow==27.0.0`, boolean `.filter()` calls and strict schema comparisons against `pa.string()` fail on `string_view` columns.
- **Resolution:** Cast `pa.types.is_string_view` fields back to `pa.string()` (or cast the full table to the canonical `contract.arrow_schema`) immediately after `read_delta_version()` prior to PyArrow filtering or schema equality checks (implemented in [`src/delta_crops/contracts/audit.py`](../src/delta_crops/contracts/audit.py), [`scripts/e2e_lakehouse.py`](../scripts/e2e_lakehouse.py), and [`scripts/gold_regression.py`](../scripts/gold_regression.py)).

### 3. `duckdb==2.0.1` SQL, Cursor, and Arrow Export Constraints

Three behavioral constraints in `duckdb==2.0.1` shaped how queries are issued across `quality/`, `gold/`, and verification scripts:

- **`CREATE OR REPLACE TEMP VIEW` rejects prepared parameters:** Parameter placeholders (`?`) inside `CREATE OR REPLACE TEMP VIEW` fail at bind time. Dynamic date predicates are validated as `datetime.date` objects and formatted as explicit SQL literals (`DATE 'YYYY-MM-DD'`, see [`src/delta_crops/quality/checks.py`](../src/delta_crops/quality/checks.py)).
- **Undrained `.fetchone()` triggers `ResourceInUseException`:** Calling `.fetchone()` on a single-row result without draining the cursor leaves the result handle active and can raise `ResourceInUseException` on subsequent statements on the same connection. Single-row scalar/aggregate queries consistently drain via `.fetchall()[0]`.
- **Arrow export via `con.sql(...).to_arrow_table()`:** Gold builders materialize bounded per-year query outputs via `con.sql(query).to_arrow_table().cast(<ARROW_SCHEMA>)` across [`weekly.py`](../src/delta_crops/gold/weekly.py), [`anomaly.py`](../src/delta_crops/gold/anomaly.py), [`weather.py`](../src/delta_crops/gold/weather.py), [`features.py`](../src/delta_crops/gold/features.py), and [`summary.py`](../src/delta_crops/gold/summary.py), avoiding pandas round-trips and guaranteeing exact Arrow schemas before contract validation.

### 4. `pandera.pyarrow` Returning `null` Failure Indices During Lazy Validation

- **Symptom:** Under `pandera==0.37.1`, `pandera.pyarrow` schema validation with `lazy=True` reported `null` row indices in failure cases, preventing deterministic row-level splitting between valid rows and quarantined rows.
- **Resolution:** Switched contract validation to `pandera.pandas` over `ordered_table.to_pandas(types_mapper=pd.ArrowDtype)` in [`src/delta_crops/contracts/quarantine.py`](../src/delta_crops/contracts/quarantine.py) and [`src/delta_crops/contracts/schemas.py`](../src/delta_crops/contracts/schemas.py). Using `pd.ArrowDtype` keeps exact Arrow column types (nullable integers, `date32`, `float32`, strings) with zero silent numpy upcasting while preserving exact integer row indices for partitioned Parquet quarantine routing and reason-code attribution.

### 5. Explicit Separation of Arrow SQL `NULL` vs. IEEE `NaN` in `pd.ArrowDtype(pa.float32())`

- **Symptom:** Standard pandas/numpy null checks treat both Arrow SQL `NULL` and IEEE `NaN` as missing. In this domain, SQL `NULL` is legally required when a cell is cloud-masked (`status != 'ok'`), whereas IEEE `NaN`, `+Inf`, or `-Inf` indicate corrupted upstream arithmetic and must be isolated as `NON_FINITE_VALUE`.
- **Resolution:** `_float_arrays()`, `finite_check()`, and `range_check()` in [`src/delta_crops/contracts/schemas.py`](../src/delta_crops/contracts/schemas.py) inspect the Arrow null validity mask separately from `np.isfinite()` on materialized values (`is_null | np.isfinite(values)`), guaranteeing that `NULL` passes nullable float columns while `NaN`/`±Inf` are quarantined without double-flagging range checks.

### 6. `deltalake==1.7.0` Rejecting Reserved `"operation"` Key in `CommitProperties.custom_metadata`

- **Symptom:** Passing `"operation": "optimize"` or `"operation": "vacuum"` inside `CommitProperties(custom_metadata=...)` causes `delta-rs` to reject the transaction because `"operation"` is a reserved Delta commit-info key.
- **Resolution:** Replaced `"operation"` with the namespaced custom metadata key `"maintenance_action"` (`"optimize"`, `"vacuum"`) in [`src/delta_crops/orchestration/maintenance.py`](../src/delta_crops/orchestration/maintenance.py).

### 7. `duckdb==2.0.1` `EXPLAIN (ANALYZE, FORMAT JSON)` Schema and Out-of-Core Spill Tuning

- **Restructured JSON plan output:** DuckDB 2.0.1 emits root plan operators under `"operator"` (list) rather than `"children"`, with top-level `"query"` (`total_rows_scanned`, `total_row_groups_scanned`, `total_row_groups_to_scan`), `"io"` (`total_bytes_read`), and `"system"` (`total_bytes_spilled`, `peak_temp_dir_size`, `peak_buffer_memory`) sections. [`scripts/verify_pruning.py`](../scripts/verify_pruning.py) and [`scripts/verify_out_of_core.py`](../scripts/verify_out_of_core.py) extract metrics from this v2 tree structure with backward-compatible field fallbacks.
- **Avoiding block-pinning OOM under `128MB` ceilings:** Under tight memory limits, queries that retain insertion order or materialize wide variable-length string heaps can pin buffer-pool blocks and hit OOM before spilling. Setting `preserve_insertion_order = false` globally in `open_duckdb()` and exercising a single-stage fixed-width external merge sort (`COPY (... ORDER BY ...) TO ... (FORMAT PARQUET)` where all string columns stay <= 5 bytes inline alongside fixed-width `DOUBLE` metrics) produces deterministic external disk spill (`515.88 MiB` OS peak spill / `852.62 MiB` DuckDB `total_bytes_spilled` for `3,000,000` rows at `128MB` limit) while holding peak RSS at `648.11 MiB`.
