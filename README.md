# Nile Delta Analytical Crop Monitoring Lakehouse

An out-of-core analytical Delta Lakehouse for multi-year satellite crop monitoring across the central Nile Delta, Egypt. It ingests Sentinel-2 L2A surface reflectance (`B04`, `B08`, `SCL` via Earth Search STAC) and daily Open-Meteo weather across six summer seasons (`2019–2024`, `May 1 – Sep 30`), validates every layer boundary with versioned Pandera contracts and partitioned Parquet quarantine, and produces SQL-built Gold analytical and geospatial feature marts on a `100 m` UTM grid (`239,304` cells; `194,778` cropland cells; `84,235,008` Silver cell-date rows at full scale).

The entire stack runs without a JVM inside a `2560m` Docker Compose memory budget (`server: 512m` + `pipeline-worker: 2048m`), combining native Rust `deltalake` (`delta-rs`) ACID storage with bounded-memory DuckDB `delta_scan` out-of-core disk spilling.

[Architecture](docs/architecture.md) · [Design Notes](docs/design-notes.md) · [Limitations](docs/limitations.md)

## Architecture & Data Flow

```mermaid
flowchart LR
  subgraph Sources["External Data Sources"]
    S2["Sentinel-2 L2A COGs<br/>(Earth Search STAC)"]
    OM["Open-Meteo Archive API<br/>(Daily Weather JSON)"]
    WC["ESA WorldCover 10 m v200<br/>(Cropland Mask)"]
  end

  subgraph Bronze["Bronze Layer (data/bronze)"]
    RAW["Windowed COGs & Weather JSON"]
    BLOG["Delta: bronze/ingestion_log<br/>partition: year"]
  end

  subgraph Quality["Contracts, Quarantine & Audit"]
    VAL["Pandera + Arrow Contracts<br/>Circuit Breaker (exit 10)"]
    QUAR["Parquet: data/quarantine/<br/>year=YYYY/run_id=id/"]
    AUD["Delta Audit:<br/>audit/dq_audit_log<br/>audit/pipeline_runs"]
  end

  subgraph Silver["Silver Delta Lake (data/silver)"]
    CELLS["silver/cells<br/>Z-ORDER: cell_id"]
    SNDVI["silver/ndvi<br/>partition: year, zone<br/>Z-ORDER: cell_id, date"]
    SWX["silver/weather<br/>partition: year"]
    SORB["silver/orbits<br/>partition: year"]
  end

  subgraph Gold["Gold SQL Marts (data/gold)"]
    GW["gold/weekly_ndvi<br/>partition: year, zone"]
    GA["gold/ndvi_anomaly<br/>partition: year, zone"]
    GWW["gold/weekly_weather<br/>partition: year"]
    GF["gold/crop_stress_features<br/>partition: year, zone"]
    GS["gold/regional_seasonal_summary<br/>partition: year"]
  end

  subgraph Runtime["Engine & Scheduling"]
    DDB["DuckDB 2.0.1 (delta_scan)<br/>memory_limit + disk spill"]
    PF["Prefect 3 Flows<br/>Backfill ELT & Maintenance<br/>(OPTIMIZE / Z-ORDER / VACUUM)"]
  end

  S2 --> RAW
  OM --> RAW
  WC --> CELLS
  RAW --> BLOG
  RAW --> VAL
  VAL -->|"valid rows (replaceWhere)"| SNDVI
  VAL -->|"valid rows (replaceWhere)"| SWX
  VAL -->|"invalid rows"| QUAR
  VAL --> AUD
  CELLS --> SNDVI
  RAW --> SORB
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
  PF -.-> RAW
  PF -.-> VAL
  PF -.-> DDB
  PF -.-> AUD
```

Key design properties:

- **Idempotent partitioned writes:** Every Silver and Gold write uses Delta `replaceWhere` predicates (`year = <Y> AND date = '<D>'` for daily `silver/ndvi`; `year = <Y>` for seasonal weather, orbits, and Gold marts) with commit metadata (`run_id`, `contract_version`, `input_hash`). Replaying any slice leaves untouched partitions unmodified and produces zero duplicate composite keys.
- **Quarantine & circuit breaker:** Row-level Pandera validation isolates bad records into partitioned Parquet (`data/quarantine/<layer>/<table>/year=YYYY/run_id=<id>/`) with explicit reason codes and logs counts into `audit/dq_audit_log`. Valid partitions still commit unless `max_quarantine_ratio` (default `0.25`) is exceeded or structural schema validation fails, in which case quarantine and audit rows are still persisted before exiting with code `10`.
- **Preserved remote-sensing invariants:** Scale-only Sentinel-2 L2A reflectance (`DN * 0.0001`, ignoring the `-0.1` Earth Search STAC offset), nearest-neighbor SCL resampling onto the 10 m B04 lattice, tile priority `["36RTV", "36RUV"]`, valid-fraction gate `>= 0.50`, explicit `NULL` + `status` semantics (no gap-filling), ISO weeks `19..38`, leave-one-year-out complete-season anomaly baselines, and heatwave detection (`tmax_c >= 40.0 °C` for `>= 3` consecutive days).

## Verified Benchmarks & Live Proofs

All metrics below come directly from running the repository's unmocked verification scripts against real `deltalake`, real DuckDB `delta_scan`, and real Prefect flows.

| Verification | Script | Locally Measured Result |
| --- | --- | --- |
| **Out-of-Core Spill** | `scripts/verify_out_of_core.py` | `3,000,000` rows across `96` Delta files sorted under `memory_limit=128MB` (`2` threads) in `2.56s`; Peak Query RSS `648.11 MiB` (`VmHWM: 651.00 MiB`, under `1024 MB` ceiling); `515.88 MiB` OS peak spill (`5` temp files) and `852.62 MiB` DuckDB `total_bytes_spilled`. |
| **Partition Pruning & Z-ORDER** | `scripts/verify_pruning.py` | Across `12` partitions (`48` post-Z-ORDER files), partition filters prune `44/48` files (`91.7%`) and Z-ORDER min/max stats skip `3/4` remaining files (`0/12` before Z-ORDER). Physical reads drop from `4,600,142` bytes (`48` row groups) on full scan to `155,527` bytes (`1` row group) — `96.6%` less I/O than full scan and `75.4%` fewer bytes (`1` vs `12` row groups) than an unpartitioned Parquet baseline (`632,172` bytes). |
| **E2E Idempotency & Time Travel** | `scripts/e2e_lakehouse.py` | `27/27` live checks passed in `29.40s` across all `9` Delta tables (Slice 1 → Slice 2 → Replay Slice 1 Run A & Run B with `0` duplicate keys and bit-identical content hashes). Time Travel verified (`silver/ndvi` v13: `1,820` historical rows vs `2,080` latest), quarantine probe isolated `4/40` corrupt rows across all 4 contract failure reasons, audit tables recorded (`pipeline_runs=5`, `dq_audit_log=77`), and `0` legacy fingerprint sidecars. |
| **Containerized Footprint** | `Dockerfile` / `docker-compose.yml` | Pinned `python:3.13-slim-bookworm` + `uv 0.13.9` multi-stage image with pre-baked DuckDB `delta` extension verified offline (`--network=none --memory=2g --cpus=2`, non-root `uid=1000`); Compose stack capped at `2560m` (`server: 512m` + `pipeline-worker: 2048m`). |
| **Automated Test Suite** | `pytest` / CI | Full unit, contract, orchestration, packaging, and documentation test suite with `>=85%` coverage gate enforced in `.github/workflows/ci.yml`. |

## Tech Stack

All versions are pinned in [`pyproject.toml`](pyproject.toml) and locked in `uv.lock` for Python `>=3.12,<3.14`.

| Component | Locked Version | Role |
| --- | --- | --- |
| `deltalake` | `1.7.0` | Native `delta-rs` ACID writes, `replaceWhere`, Time Travel, `OPTIMIZE`, `Z-ORDER`, `VACUUM` |
| `duckdb` | `2.0.1` | Out-of-core analytical SQL engine with `delta` extension (`delta_scan`) and disk spill |
| `pyarrow` | `27.0.0` | Arrow columnar interchange and Parquet I/O |
| `pandera` | `0.37.1` | Versioned `pd.ArrowDtype` data contracts with lazy row-level failure collection |
| `prefect` | `3.9.9` | Parameterized ELT backfill and scheduled lakehouse maintenance flows |
| `pandas` | `3.1.2` | Arrow-backed contract validation frames |
| `numpy` | `2.5.5` | Raster reflectance, SCL masking, and valid-fraction array math |
| `rasterio` | `1.5.2` | Windowed COG reads and nearest-neighbor SCL warping |
| `pystac-client` | `0.9.1` | Earth Search STAC discovery |
| `pydantic-settings` | `2.16.4` | Typed runtime configuration |
| `psutil` | `7.2.2` | Process RSS sampling in out-of-core verification |
| `pytest` / `pytest-cov` | `9.2.0` / `7.1.0` | Test runner and `>=85%` coverage gate |
| `ruff` | `0.17.8` | Lint and formatting checks |

## Quickstart & Verification Commands

Requires Python `3.12` or `3.13` and [`uv`](https://docs.astral.sh/uv/). Earth Search STAC and Open-Meteo require no credentials; copy `.env.example` to `.env` only if using the Copernicus Data Space fallback.

### Local Setup & Quality Gates

```bash
# Install locked dependencies (including dev tools)
make setup

# Prepare the DuckDB delta extension once for local host runs
uv run python -c "import duckdb; con = duckdb.connect(':memory:'); con.execute('INSTALL delta'); con.execute('LOAD delta'); con.close()"

# Lint, format check, tests (>=85% coverage), and repo hygiene audit
make lint
make test
make hygiene
```

### Live Lakehouse Verification Suite

```bash
make verify-spill       # Out-of-core DuckDB disk spill & RSS ceiling proof
make verify-pruning     # EXPLAIN ANALYZE partition pruning & Z-ORDER skipping proof
make verify-e2e         # Full unmocked Slice 1 -> Slice 2 -> Replay -> Time Travel -> Maintenance proof
make verify-regression  # Gold Delta regression via scripts/gold_regression.py (BASELINE=... DATA_DIR=...)
make verify-all         # Runs lint + test + verify-spill + verify-pruning + verify-e2e
```

### Running the Pipeline (CLI & Prefect Flows)

```bash
# Run one incremental or backfill ELT slice
uv run python -m delta_crops.orchestration elt --data-dir data --config config/aoi.yaml --mode backfill --year 2024

# Run partitioned backfill script (supports --date YYYY-MM-DD, --with-maintenance, --maintain)
bash scripts/backfill.sh 2023 2024 --with-maintenance

# Run Delta table maintenance only (OPTIMIZE, Z-ORDER, VACUUM, health summary)
uv run python -m delta_crops.orchestration maintain --data-dir data --config config/aoi.yaml
```

### Docker Compose & Offline Container Verification

```bash
mkdir -p .prefect data

# Build runtime + test images (bakes uv.lock packages and DuckDB delta extension)
make docker-build

# Start Prefect server (512m) + pipeline-worker (2048m)
make docker-up

# Run container test suite and offline (--network=none --memory=2g --cpus=2) delta_scan smoke check
make docker-test

# Stop services
make docker-down
```

## Data Sources & Attribution

This repository's code is MIT-licensed; upstream third-party datasets retain their own licences and credits:

| Source | Usage | Licence and Attribution |
| --- | --- | --- |
| **ESA WorldCover 10 m 2021 v200** | Cropland mask (`worldcover_class`, `cropland_share`, `is_cropland`) aggregated from `10 m` to the `100 m` grid | **CC BY 4.0** — © ESA WorldCover project 2021 / Contains modified Copernicus Sentinel data (2021) processed by ESA WorldCover consortium. Product: <https://esa-worldcover.org/en/data-access>. Licence: <https://creativecommons.org/licenses/by/4.0/> |
| **Open-Meteo** | Daily temperature (`tmax_c`, `tmin_c`, `tmean_c`), precipitation, `et0_mm`, and `vpd_kpa_max` for the AOI center | **“Weather data by Open-Meteo.com”**, licensed **CC BY 4.0** (<https://open-meteo.com/>, <https://creativecommons.org/licenses/by/4.0/>) |
| **Sentinel-2 L2A** via Earth Search (Element 84, AWS Open Data) | `B04`, `B08`, and `SCL` bands; STAC search; anonymous windowed COG reads | Copernicus Sentinel data, processed by ESA. Earth Search: <https://earth-search.aws.element84.com/v1>. AWS Open Data terms apply |
| **Copernicus Data Space Ecosystem** (fallback) | Documented fallback if Earth Search is unavailable | Copernicus Sentinel data; requires a free account configured in `.env` |

## Repository Layout

```text
.
├── README.md
├── LICENSE
├── Makefile
├── pyproject.toml
├── uv.lock
├── Dockerfile                  # multi-stage base | runtime | test (baked DuckDB delta extension)
├── docker-compose.yml          # Prefect server (512m) + pipeline-worker (2048m) + tests profile
├── config/
│   └── aoi.yaml                # AOI bounds, seasons, masking/quality/Gold/lakehouse settings
├── docs/
│   ├── architecture.md         # Medallion table catalog, schemas, contracts, RAM budget
│   ├── design-notes.md         # Architectural trade-offs & 7 library/runtime edge cases
│   └── limitations.md          # Measured remote-sensing, AOI, and operational caveats
├── scripts/
│   ├── backfill.sh             # Partitioned year/date backfill & maintenance runner
│   ├── e2e_lakehouse.py        # Unmocked end-to-end Delta + DuckDB + Prefect harness
│   ├── gold_regression.py      # Out-of-core Gold Delta schema/key/float regression tool
│   ├── verify_out_of_core.py   # Bounded-RSS external merge sort & disk spill proof
│   └── verify_pruning.py       # EXPLAIN ANALYZE partition pruning & Z-ORDER skipping proof
├── src/delta_crops/
│   ├── config.py               # YAML & environment configuration loader
│   ├── errors.py               # CLI exit code contract (0, 1, 2, 3, 4, 10, 11)
│   ├── engine/                 # DuckDB out-of-core factory & Delta Lake I/O wrapper
│   ├── contracts/              # Versioned Pandera schemas, Parquet quarantine, Delta audit
│   ├── ingestion/              # Earth Search STAC, windowed COGs, Open-Meteo, Bronze Delta log
│   ├── transform/              # 100 m UTM grid, reflectance/SCL masking, Silver Delta writers
│   ├── quality/                # Aggregate DQ checks, gap diagnostics, DN-floor audit
│   ├── gold/                   # Weekly NDVI, anomaly, weather, stress features, regional summary
│   └── orchestration/          # Prefect 3 ELT & maintenance flows, deployment server, healthcheck
└── tests/                      # Unit, contract, orchestration, packaging, and doc tests
```

## License

Code is released under the **MIT License** — see [`LICENSE`](LICENSE). Third-party satellite and weather datasets retain their upstream licences listed in [Data Sources & Attribution](#data-sources--attribution).
