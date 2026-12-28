# Nile Delta Crop Monitoring Lakehouse

Summer crop monitoring over the central Nile Delta (~48.6 x 50.7 km around Tanta and El-Mahalla El-Kubra, Egypt) requires combining six seasons (`2019-2024`, May 1 to Sep 30) of Sentinel-2 L2A reflectance (`B04`, `B08`, `SCL`), ESA WorldCover 10 m cropland masks, and daily Open-Meteo weather onto a single `100 m` UTM grid (`239,304` cells, `194,778` cropland cells, `84,235,008` daily Silver rows at full scale).

To process that volume on a 16 GB laptop or a 7 GB GitHub Actions runner without a JVM, this project stores all layers in native Rust Delta Lake (`deltalake` / `delta-rs`) and runs analytical SQL out-of-core in DuckDB (`delta_scan` with explicit `memory_limit` and disk spill). The full Docker Compose stack stays within a `2560m` memory cap (`server: 512m` + `pipeline-worker: 2048m`).

## Storage Layout & Data Design

Data flows through three Delta Lake layers under `data/` (`bronze`, `silver`, `gold`), backed by versioned Pandera contracts (`pd.ArrowDtype`), Parquet quarantine, and Delta audit logs:

- **Bronze (`data/bronze`):** Windowed Sentinel-2 COGs fetched from Earth Search STAC, Open-Meteo daily JSON, and a partitioned Delta `bronze/ingestion_log` (`year`).
- **Silver (`data/silver`):** `silver/cells` (Z-ordered by `cell_id`), `silver/ndvi` (partitioned by `year, zone`, Z-ordered by `cell_id, date`), `silver/weather` (`year`), and `silver/orbits` (`year`). Reflectance uses scale-only `DN * 0.0001` (ignoring the `-0.1` Earth Search STAC offset), 20 m SCL is nearest-neighbor warped to the 10 m B04 lattice, tile priority is `["36RTV", "36RUV"]`, valid-pixel fraction requires `>= 0.50`, and cloud-masked cells stay `NULL` with an explicit `status` (no gap-filling).
- **Quarantine & Audit (`data/quarantine`, `data/audit`):** Invalid records route to `data/quarantine/<layer>/<table>/year=YYYY/run_id=<id>/` with explicit reason codes and are counted in `audit/dq_audit_log`. Valid slices still commit unless `max_quarantine_ratio` (default `0.25`) is exceeded or structural validation fails, which persists quarantine + audit records and exits with code `10`. Flow runs are logged to `audit/pipeline_runs`.
- **Gold (`data/gold`):** SQL-built analytical and geospatial marts covering ISO weeks `19..38`: `gold/weekly_ndvi`, `gold/ndvi_anomaly` (leave-one-year-out complete-season median/MAD baselines), `gold/weekly_weather` (heatwave episodes where `tmax_c >= 40.0 C` for `>= 3` consecutive days), `gold/crop_stress_features`, and `gold/regional_seasonal_summary`.
- **Idempotency:** Every Silver and Gold write uses Delta `replaceWhere` (`year = <Y> AND date = '<D>'` for daily `silver/ndvi`; `year = <Y>` for seasonal tables) with `run_id`, `contract_version`, and `input_hash` stored in Delta commit metadata.

Detailed table schemas, exit codes, library edge cases, and remote-sensing caveats are in [`docs/architecture.md`](docs/architecture.md), [`docs/design-notes.md`](docs/design-notes.md), and [`docs/limitations.md`](docs/limitations.md).

## Setup & Running Locally

Requires Python `3.12` or `3.13` and [`uv`](https://docs.astral.sh/uv/). Earth Search STAC and Open-Meteo require no credentials; copy `.env.example` to `.env` only if using the Copernicus Data Space fallback.

```bash
# Install locked dependencies (including dev tools)
make setup

# Install the DuckDB delta extension once for local host runs
uv run python -c "import duckdb; con = duckdb.connect(':memory:'); con.execute('INSTALL delta'); con.execute('LOAD delta'); con.close()"

# Lint, format check, and pytest (>=85% coverage gate)
make lint
make test
```

Running ELT backfills and table maintenance (`OPTIMIZE`, `Z-ORDER`, `VACUUM`):

```bash
# Single-year backfill via Prefect 3 flow CLI
uv run python -m delta_crops.orchestration elt --data-dir data --config config/aoi.yaml --mode backfill --year 2024

# Partitioned backfill helper (supports --date YYYY-MM-DD, --with-maintenance, --maintain)
bash scripts/backfill.sh 2023 2024 --with-maintenance

# Maintenance only
uv run python -m delta_crops.orchestration maintain --data-dir data --config config/aoi.yaml
```

### Docker Compose (`2560m` total cap)

The multi-stage `Dockerfile` (`python:3.13-slim-bookworm` + `uv 0.13.9`, non-root `uid=1000`) bakes the locked virtualenv and DuckDB `delta` extension at build time so containers run offline without runtime downloads.

```bash
mkdir -p .prefect data
make docker-build
make docker-up       # Prefect server (512m) + pipeline-worker (2048m)
make docker-test     # Container test suite + offline (--network=none --memory=2g --cpus=2) delta_scan check
make docker-down
```

## Verification & Measured Behavior

Unmocked verification scripts exercise real `deltalake`, DuckDB `delta_scan`, and Prefect 3 flows:

```bash
make verify-spill       # scripts/verify_out_of_core.py
make verify-pruning     # scripts/verify_pruning.py
make verify-e2e         # scripts/e2e_lakehouse.py
make verify-regression  # scripts/gold_regression.py (BASELINE=... DATA_DIR=...)
make verify-all         # lint + test + spill + pruning + e2e
```

Measured locally on this repository:

- **Out-of-core spill (`scripts/verify_out_of_core.py`):** Sorted `3,000,000` rows across `96` Delta files under `memory_limit=128MB` (`2` threads) in `2.56s`; peak query RSS `648.11 MiB` (`VmHWM: 651.00 MiB`), `515.88 MiB` OS peak spill across `5` temp files, and `852.62 MiB` DuckDB `total_bytes_spilled`.
- **Partition pruning & Z-ORDER (`scripts/verify_pruning.py`):** Across `12` partitions (`48` post-Z-ORDER files), partition filters pruned `44/48` files (`91.7%`) and Z-ORDER min/max stats skipped `3/4` remaining files (`0/12` before Z-ORDER). Physical reads dropped from `4,600,142` bytes (`48` row groups) on full scan to `155,527` bytes (`1` row group), which is `96.6%` less I/O than full scan and `75.4%` fewer bytes than an unpartitioned Parquet baseline (`632,172` bytes, `12` row groups).
- **E2E idempotency & Time Travel (`scripts/e2e_lakehouse.py`):** `27/27` live checks passed in `29.40s` across all `9` Delta tables (Slice 1 -> Slice 2 -> Replay Slice 1 twice with `0` duplicate keys and identical content hashes). Time Travel read `silver/ndvi` v13 (`1,820` historical rows vs `2,080` latest), the quarantine probe isolated `4/40` corrupt rows across all 4 contract reasons, and audit tables logged `pipeline_runs=5` and `dq_audit_log=77`.

## Pinned Core Dependencies

Locked in [`pyproject.toml`](pyproject.toml) and `uv.lock` for Python `>=3.12,<3.14`:

- **Storage & SQL:** `deltalake==1.7.0`, `duckdb==2.0.1`, `pyarrow==27.0.0`
- **Contracts & Orchestration:** `pandera==0.37.1`, `prefect==3.9.9`, `pydantic-settings==2.16.4`
- **Raster & Arrays:** `rasterio==1.5.2`, `pystac-client==0.9.1`, `pandas==3.1.2`, `numpy==2.5.5`, `psutil==7.2.2`
- **Dev & CI:** `pytest==9.2.0`, `pytest-cov==7.1.0`, `ruff==0.17.8`

## Data Sources & License

Code is released under the [MIT License](LICENSE). Third-party datasets keep their upstream licences:

- **ESA WorldCover 10 m 2021 v200:** CC BY 4.0 (<https://creativecommons.org/licenses/by/4.0/>). © ESA WorldCover project 2021 / Contains modified Copernicus Sentinel data (2021) processed by ESA WorldCover consortium. Product: <https://esa-worldcover.org/en/data-access>.
- **Open-Meteo:** "Weather data by Open-Meteo.com", licensed CC BY 4.0 (<https://open-meteo.com/>, <https://creativecommons.org/licenses/by/4.0/>).
- **Sentinel-2 L2A (Earth Search / AWS Open Data):** Copernicus Sentinel data processed by ESA, accessed via Earth Search (<https://earth-search.aws.element84.com/v1>) under AWS Open Data terms. Copernicus Data Space Ecosystem is supported as an optional fallback via `.env`.
