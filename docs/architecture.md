# Analytical Delta Lakehouse Architecture

## Overview and Scope

This repository implements an out-of-core medallion lakehouse for multi-year satellite crop monitoring across the central Nile Delta, Egypt.

- **Area of interest:** WGS84 bounding box `west: 30.86, south: 30.75, east: 31.36, north: 31.20` (~48.6 × 50.7 km around Tanta and El-Mahalla El-Kubra).
- **Analysis grid:** EPSG:32636 (UTM zone 36N) at 100 m resolution — 487 × 508 envelope, 239,304 kept cells, 194,778 cropland cells derived from ESA WorldCover 10 m 2021 v200.
- **Temporal scope:** Summer growing window (`May 1 – Sep 30`) across 2019–2024, covering 352 Sentinel-2 L2A acquisition dates, 84,235,008 Silver cell-date rows, 28,716,480 Gold cell-week rows per cell-level table, and 120 Gold weekly weather rows.
- **Design boundary:** Pure data engineering runtime with zero JVM / Spark dependency, no embedded ML training pipeline, and no bundled web UI. Gold terminates in contract-enforced analytical and geospatial feature marts consumable by any downstream SQL, BI, or ML workload.

## High-Level Architecture

```mermaid
flowchart LR
  subgraph Sources["External Sources"]
    S2["Earth Search STAC (Sentinel-2 L2A B04, B08, SCL)"]
    OM["Open-Meteo Archive API (daily weather)"]
    WC["ESA WorldCover 10 m v200 (cropland mask)"]
  end

  subgraph Bronze["Bronze Layer (data/bronze)"]
    COGS["Windowed COGs & weather JSON"]
    BLOG["Delta: bronze/ingestion_log"]
  end

  subgraph Contracts["Contracts, Quarantine & Audit"]
    VAL["Pandera + PyArrow Validation Gate"]
    QUAR["Parquet: data/quarantine/..."]
    AUD["Delta: audit/dq_audit_log & audit/pipeline_runs"]
  end

  subgraph Silver["Silver Layer (data/silver, Delta Lake)"]
    CELLS["silver/cells"]
    SNDVI["silver/ndvi (year, zone)"]
    SWX["silver/weather (year)"]
    SORB["silver/orbits (year)"]
  end

  subgraph Gold["Gold Marts (data/gold, Delta Lake)"]
    GW["gold/weekly_ndvi (year, zone)"]
    GA["gold/ndvi_anomaly (year, zone)"]
    GWW["gold/weekly_weather (year)"]
    GF["gold/crop_stress_features (year, zone)"]
    GS["gold/regional_seasonal_summary (year)"]
  end

  subgraph Engine["Compute & Scheduling"]
    DDB["Out-of-core DuckDB (delta_scan + disk spill)"]
    PF["Prefect 3 (ELT & maintenance flows)"]
  end

  S2 --> COGS
  OM --> COGS
  WC --> CELLS
  COGS --> BLOG
  COGS --> VAL
  VAL -->|"valid rows"| SNDVI
  VAL -->|"valid rows"| SWX
  VAL -->|"invalid rows"| QUAR
  VAL --> AUD
  CELLS --> SNDVI
  COGS --> SORB
  SNDVI --> DDB
  SWX --> DDB
  SORB --> DDB
  CELLS --> DDB
  DDB --> GW
  DDB --> GA
  DDB --> GWW
  DDB --> GF
  DDB --> GS
  GW --> AUD
  GA --> AUD
  GF --> AUD
  PF -.-> COGS
  PF -.-> VAL
  PF -.-> DDB
  PF -.-> AUD
```

## Medallion Table Catalog and Partitioning

All Delta Lake tables are managed via `deltalake` (`delta-rs`, native Rust wheels, zero JVM) and read natively via DuckDB's `delta_scan`. Partition keys are chosen to avoid small-file sprawl while keeping multi-year regional queries pruned cleanly. The `zone` column divides the AOI UTM grid deterministically into four balanced spatial quadrants (`NW`, `NE`, `SW`, `SE`).

| Layer | Path | Format | Partition Keys | Z-Order Keys | Primary Composite Key | Write Strategy (`replaceWhere` predicate) | Scale and Role |
|---|---|---|---|---|---|---|---|
| Bronze | `data/bronze/ingestion_log` | Delta Lake | `["year"]` | none | `asset_key` | `year = <Y>` (compacted from crash-safe JSONL staging) | ACID download catalog replacing flat `ingestion_log.parquet` |
| Silver | `data/silver/cells` | Delta Lake | unpartitioned | `["cell_id"]` | `cell_id` | full overwrite on AOI grid rebuild | 239,304 100 m UTM cells with WGS84 centroids, `cropland_share`, `is_cropland`, `block_5km_id` (50 × 50 cell block), and `zone` (`NW`/`NE`/`SW`/`SE`) |
| Silver | `data/silver/ndvi` | Delta Lake | `["year", "zone"]` | `["cell_id", "date"]` | `(cell_id, date)` | `year = <Y> AND date = '<D>'` (single-date or late-tile update) or `year = <Y>` (season backfill) | 84.2M-row daily cell NDVI table (`ndvi`, `valid_pixels`, `total_pixels`, `masked_pixels`, `valid_fraction`, `status`, `tile_id`); 24 partitions across 6 years × 4 zones |
| Silver | `data/silver/weather` | Delta Lake | `["year"]` | none | `date` | `year = <Y>` | Daily Open-Meteo weather (`tmax_c`, `tmin_c`, `tmean_c`, `precip_mm`, `et0_mm`, `vpd_kpa_max`) |
| Silver | `data/silver/orbits` | Delta Lake | `["year"]` | none | `date` | `year = <Y>` | Relative orbit (`R021`/`R064`) and tile mix metadata replacing `silver/_cache/orbits.parquet` |
| Quarantine | `data/quarantine/<layer>/<table>` | Partitioned Parquet | `year=YYYY/run_id=<id>/` | none | `(run_id, row_seq)` | atomic write per failing slice | Isolates invalid rows without aborting valid partitions; adds `quarantine_reason`, `contract_name`, `contract_version`, `run_id`, `quarantined_at_utc`, `raw_record_json` |
| Audit | `data/audit/dq_audit_log` | Delta Lake | `["year"]` | none | `(run_id, dataset, partition_key)` | `run_id = '<R>' AND dataset = '<D>'` | Per-contract pass, quarantine, duplicate, and alert counts, schema version, and Delta commit version |
| Audit | `data/audit/pipeline_runs` | Delta Lake | `["year"]` | none | `run_id` | `run_id = '<R>'` | Queryable ACID run ledger replacing `_logs/pipeline_runs.jsonl` |
| Gold | `data/gold/weekly_ndvi` | Delta Lake | `["year", "zone"]` | `["cell_id", "week_start"]` | `(cell_id, year, iso_week)` | `year = <Y>` | ISO weeks 19–38 cell-level weekly NDVI median, mean, IQR, observation counts, masked share, orbit mix, and usability flag |
| Gold | `data/gold/ndvi_anomaly` | Delta Lake | `["year", "zone"]` | `["cell_id", "week_start"]` | `(cell_id, year, iso_week)` | `year = <Y>` | Leave-one-year-out baseline median and MAD (complete seasons only) plus robust anomaly metrics |
| Gold | `data/gold/weekly_weather` | Delta Lake | `["year"]` | none | `(year, iso_week)` | `year = <Y>` | Weekly weather aggregates including heatwave day counts (`tmax_c >= 40.0 °C` for `>= 3` consecutive days) |
| Gold | `data/gold/crop_stress_features` | Delta Lake | `["year", "zone"]` | `["cell_id", "week_start"]` | `(cell_id, year, iso_week)` | `year = <Y>` | Leakage-free analytical and geospatial feature mart built purely in DuckDB SQL (rolling 2w/4w NDVI lags and slopes, lagged anomaly, heatwave/VPD/ET0 exposure, `cropland_share`, `is_cropland`, `block_5km_id`, `lon`, `lat`) |
| Gold | `data/gold/regional_seasonal_summary` | Delta Lake | `["year"]` | none | `(year, zone, iso_week, is_cropland)` | `year = <Y>` | Aggregated weekly KPI mart per spatial zone and cropland class (active cells, coverage %, mean/p10/p50/p90 NDVI, stressed-cropland share %, heatwave exposure) |

Delta Lake transaction log commit metadata and table version tracking replace file-level sidecars.

## Domain and Scientific Invariants Preserved

- **Reflectance scaling:** Scale-only Sentinel-2 L2A conversion (`DN * 0.0001`), deliberately ignoring Earth Search STAC's `-0.1` offset (Element84/earth-search#71).
- **Spatial resampling and mosaicking:** Nearest-neighbor warp of 20 m SCL onto the 10 m B04 lattice to address the half-pixel origin shift; tile priority `["36RTV", "36RUV"]` with first valid pixel winning.
- **Masking and NULL semantics:** Masked SCL classes `{0, 1, 2, 3, 8, 9, 10, 11}`, valid-fraction threshold `>= 0.50`, and explicit `NULL` plus `status` reporting. Missing NDVI is never gap-filled or interpolated.
- **Temporal definitions:** ISO weeks `19..38` fall completely inside May 1 – Sep 30 across all years. `as_of` cutoff is passed explicitly with zero wall-clock dependence. Leave-one-year-out baselines include complete seasons only.
- **Exit code contract:** `0` success, `1` unexpected error, `2` usage/config error, `3` transient/retryable error, `4` asset/date failure, `10` data contract gate failure, `11` Gold completeness gate failure.
- **Attribution:** ESA WorldCover 10 m 2021 v200 (CC BY 4.0) and Open-Meteo (CC BY 4.0) attributions are preserved in documentation and checked by doc tests.

## Data Contracts, Quarantine, and Circuit-Breaker Policy

Versioned Pandera + PyArrow schemas (`CONTRACT_VERSION = "1.0.0"`) live under `src/delta_crops/contracts/` and validate records at each layer boundary before Delta commit.

- **Quarantine reason codes:**
  - `NDVI_OUT_OF_BOUNDS`
  - `NON_FINITE_VALUE`
  - `INVALID_PIXEL_COUNTS`
  - `STATUS_NDVI_MISMATCH`
  - `NULL_PRIMARY_KEY`
  - `INVALID_DATE_RANGE`
  - `INVALID_COORDINATES`
  - `WEATHER_RANGE_VIOLATION`
  - `DUPLICATE_COMPOSITE_KEY`
- **Isolation vs. abort policy:** Invalid rows in a slice are routed to `data/quarantine/<layer>/<table>/year=YYYY/run_id=<id>/` while valid rows commit cleanly via `replaceWhere`. If the quarantined row share exceeds `max_quarantine_ratio` (default `0.25`) or a fatal structural schema mismatch occurs (missing required column or incompatible dtype), quarantine files and the audit entry in `audit/dq_audit_log` are still persisted and the job exits with code `10`.
- **Aggregate quality diagnostics:** Existing gap diagnostics, dual-tile NULL alerts, masked-pixel share alerts, and DN-floor audit checks remain active alongside row-level contract validation.

## Out-of-Core DuckDB Engine and Delta Lake Operations

- **DuckDB connection factory (`src/delta_crops/engine/duckdb_engine.py`):** Every query opens through `open_duckdb()`, which explicitly configures `threads`, `memory_limit`, `temp_directory` spill storage, `preserve_insertion_order = false`, and offline loading of the pre-installed `delta` extension from `DELTA_CROPS_DUCKDB_EXTENSION_DIR` (`/app/.duckdb/extensions` in containers). Full multi-year tables are never materialized with `.df()` or `.fetchall()` in Python memory.
- **Delta Lake I/O wrapper (`src/delta_crops/engine/delta_io.py`):** Wraps `deltalake==1.7.0` with strict schema enforcement on write, idempotent `replaceWhere` predicate overwrites, commit metadata tagging (`run_id`, `contract_version`), Time Travel reads (`DeltaTable(..., version=N)` and DuckDB `delta_scan(..., version => N)`), `OPTIMIZE` file compaction, `Z-ORDER` clustering, and `VACUUM` cleanup with configurable retention hours.
- **Live verification scripts:**
  - `scripts/verify_out_of_core.py`: builds a multi-year partitioned Delta dataset sized to trigger disk spill under a tight DuckDB `memory_limit`, runs heavy window and grouped aggregation queries, samples process RSS via `psutil`, verifies spill files in `temp_directory`, asserts bounded RSS, and emits a JSON report.
  - `scripts/verify_pruning.py`: compares multi-year zone/cell filtered queries on partitioned and Z-ordered Delta tables (`delta_scan`) against an unpartitioned Parquet baseline using `EXPLAIN (ANALYZE, FORMAT JSON)`, asserting exact `Scanning Files` pruning ratio and row-group skipping.

## Scheduling and Lakehouse Maintenance (Prefect 3)

- **ELT flow (`lakehouse_elt_flow`, deployment `delta-crop-lakehouse/scheduled-elt`):** Parameterized by `years`, `as_of`, and `mode` (`incremental` or `backfill`). Tasks retry up to 3 times with exponential backoff on `RetryableFailure` only; `AssetFailure` and data contract gate failures fail immediately without retrying. Re-running a historical slice overwrites the matching predicate via `replaceWhere` and produces identical row counts and values with zero duplicates. Run summaries commit to `audit/pipeline_runs`.
- **Maintenance flow (`lakehouse_maintenance_flow`, deployment `delta-crop-lakehouse/weekly-maintenance`):** Runs `OPTIMIZE` compaction, `Z-ORDER` (`cell_id, date` on `silver/ndvi`; `cell_id, week_start` on Gold cell-level tables), `VACUUM` cleanup, and table-health reporting across Silver, Gold, and Audit Delta tables.

## Pinned Dependencies

All dependencies are pinned in `pyproject.toml` and locked in `uv.lock` for Python `>=3.12,<3.14` (`python:3.13-slim-bookworm`). Versions were checked against PyPI in December 2026.

| Package | Pinned Version | Role |
|---|---|---|
| `deltalake` | `1.7.0` | Native `delta-rs` ACID table writes, `replaceWhere`, Time Travel, `OPTIMIZE`, `Z-ORDER`, `VACUUM` |
| `duckdb` | `2.0.1` | Out-of-core analytical SQL engine with `delta` extension (`delta_scan`) and disk spill |
| `pyarrow` | `27.0.0` | Arrow IPC/Parquet I/O and zero-copy Delta/DuckDB interchange |
| `pandera[pandas,pyarrow]` | `0.37.1` | Versioned dataframe and Arrow data contracts with lazy failure collection |
| `prefect` | `3.9.9` | Parameterized ELT and maintenance flow scheduling with retries |
| `rasterio` | `1.5.2` | Windowed COG reads and SCL nearest-neighbor warping |
| `pystac-client` | `0.9.1` | Earth Search STAC discovery |
| `requests` | `2.34.2` | Open-Meteo Archive API HTTP client |
| `pyyaml` | `6.0.5` | `config/aoi.yaml` parsing |
| `pydantic-settings` | `2.16.4` | Typed environment and runtime settings |
| `numpy` | `2.5.5` | Array math for raster reflectance and valid-fraction computation |
| `pandas` | `3.1.2` | Contract validation helpers and summary inspection |
| `psutil` | `7.2.2` | Live RSS sampling during out-of-core verification |
| `pytest` (dev) | `9.2.0` | Unit, contract, and packaging test runner |
| `pytest-cov` (dev) | `7.1.0` | Coverage enforcement (`>=85%`) |
| `ruff` (dev) | `0.17.8` | Linting and format verification |

## Resource and RAM Budget

Target environments are a 16 GB Linux workstation and standard GitHub Actions `ubuntu-latest` runners (7 GB RAM). Container memory limits keep the live Compose stack below 3.5 GiB total.

| Service / Profile | Idle RSS | Peak RSS | Container `mem_limit` | Notes |
|---|---|---|---|---|
| `server` (Prefect API/scheduler, `--no-ui`) | ~180 MiB | ~320 MiB | `512m` | SQLite state in `./.prefect:/var/lib/prefect` |
| `pipeline-worker` (Prefect runner + DuckDB/Delta ELT) | ~220 MiB | ~1.4–1.7 GiB | `2048m` | DuckDB `memory_limit=1024MB` with disk spill to temp directory |
| **Live stack total** | **~400 MiB** | **~2.0 GiB** | **`2560m` (2.5 GiB)** | Comfortably under the 3.5 GiB budget |
| `tests` / E2E verification (one-shot profile) | ~120 MiB | ~1.2–1.6 GiB | `2048m` | Runs `pytest` and unmocked lakehouse verification under `--memory=2g --cpus=2` |

Both Python dependencies (`uv sync --frozen`) and the DuckDB `delta` binary extension (`INSTALL delta` into `/app/.duckdb/extensions`) are baked during `docker build`. Runtime and CI containers perform zero `pip install` commands and zero extension downloads.
