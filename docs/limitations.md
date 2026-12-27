# Limitations

This page lists the measured data, remote-sensing, and operational boundaries of the Nile Delta analytical lakehouse.

## 1. Remote-Sensing and AOI Caveats

### `DN = 0` Pixels on `2021-07-10`

- **Measured:** On `2021-07-10` (`36RTV` + `36RUV`), `36.70%` of invalid in-AOI pixels inside `NULL` cells have `DN = 0`; SCL cloud/shadow accounts for `62.12%` and other masked SCL classes for `1.19%`. Every other audited alert date has `<= 0.03%` non-cloud/shadow attribution.
- **Treatment:** The physical cause (product fill, shadowed surface, or upstream processing artifact) is not established. Because the effect is confined to a single date, the global `DN > 0` reflectance floor was retained rather than relaxing validity across all seasons. Any single-date comparison including `2021-07-10` carries this caveat.

### `DN > 0` Silver Validity Floor

- `DN = 0` is treated as invalid rather than zero reflectance. A 14-date audit comparing `DN > 0` against `DN > 1` measured at most `0.1914` percentage points more `NULL` cells overall (`0.0303` pp on cropland), with up to `965` paired cropland cells/date shifting NDVI by `> 0.01`. The `DN > 0` floor is kept deliberately for Silver cells, while cross-era radiometric stability checks apply `require_dn_gt_one: true` on dark built-up targets.

### Small Climatology Baseline Sample

- With six configured seasons (`2019–2024`), each leave-one-year-out cell-week baseline contains at most `3–5` usable years (`min_baseline_years = 3`). That sample is too small for stable classical z-scores, so `gold/ndvi_anomaly` reports raw NDVI differences and MAD-scaled robust anomalies, and leaves `NULL` (`status='no_baseline'`) whenever fewer than three complete baseline seasons are available.

### Single AOI, Coarse Grid, and Static Land-Cover Mask

- The AOI covers `~48.6 × 50.7 km` in the central Nile Delta during the summer window (`May 1 – Sep 30`) on a `100 m` UTM grid (`239,304` cells). Sub-field variability is averaged within each `100 m` cell, and results do not transfer automatically to winter crops or outside the AOI.
- Cropland flags (`cropland_share`, `is_cropland`) come from ESA WorldCover 10 m 2021 v200; fields whose land cover changed after 2021 retain their 2021 classification.

### Unobserved Agronomic Confounders

- Irrigation schedules, harvest timing, crop species, and field management are not present in the dataset. Gold marts provide clean, reproducible vegetation-index and weather features; NDVI anomalies are remote-sensing indicators, not validated crop-yield or crop-failure measurements.

## 2. Operational and Compute Boundaries

- **Single-node local storage:** The lakehouse runs on local filesystem Delta Lake tables (`data/`) and single-node DuckDB out-of-core compute rather than distributed object storage or a multi-node cluster. `data/` is gitignored and rebuilt via the pipeline CLIs or Prefect flows.
- **Unattended scheduling and concurrency:** Prefect flow wiring, task retries, `global_limit=1`, container healthchecks, and unmocked E2E execution are verified in automated tests and Docker harnesses rather than observed across multi-month unattended runs against live Earth Search endpoints.
- **No bundled ML or BI server:** Modeling and visualization are deliberately out of scope for this repository. Downstream consumers read the contract-enforced Gold Delta tables directly via DuckDB, PyArrow, or any Delta-compatible engine.
