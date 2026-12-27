"""Static Silver tables: the 100 m cell catalogue from ESA WorldCover.

The WorldCover COG is EPSG:4326 at 10 m. It is reprojected with **nearest
neighbour** onto the exact same 10 m UTM lattice used for NDVI, so a WorldCover
cell and an NDVI cell cover the same ground; class counts are then summed over
each 10x10 block, over in-AOI pixels only.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import rasterio
from rasterio.enums import Resampling
from rasterio.transform import from_origin
from rasterio.warp import reproject, transform_bounds
from rasterio.windows import from_bounds

from delta_crops.config import BBox
from delta_crops.contracts.quarantine import DEFAULT_MAX_QUARANTINE_RATIO, enforce_contract
from delta_crops.contracts.schemas import SILVER_CELLS_ARROW, SILVER_CELLS_CONTRACT
from delta_crops.engine.delta_io import make_run_id, write_delta
from delta_crops.ingestion.raster import GDAL_ENV
from delta_crops.transform.grid import (
    PIXELS_PER_CELL,
    Grid,
    cell_block_5km_ids,
    cell_ids,
    cell_zones,
    centroid_lonlat,
)

WORLDCOVER_URL = (
    "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/ESA_WorldCover_10m_2021_v200_N30E030_Map.tif"
)
CROPLAND_CLASS = 40
CROPLAND_THRESHOLD = 0.5
CROPLAND_THRESHOLD_PCT = 50.0
#: Class codes present in WorldCover v200; order matters for the tie-break.
WORLDCOVER_CLASSES = (10, 20, 30, 40, 50, 60, 70, 80, 90, 95, 100)

CELLS_SCHEMA = SILVER_CELLS_ARROW


def cells_path(data_root: Path) -> Path:
    """Delta Lake table path for ``data/silver/cells``."""
    return data_root / "silver" / "cells"


def worldcover_on_grid(grid: Grid, bbox: BBox, cache_dir: Path) -> np.ndarray:
    """Reproject WorldCover to the analysis 10 m lattice (nearest), cached."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache = cache_dir / f"worldcover_{int(grid.x0)}_{int(grid.y0)}_{grid.ncols}x{grid.nrows}.npy"
    if cache.exists():
        return np.load(cache)

    target_transform = from_origin(grid.x0, grid.y_top, grid.pixel_size_m, grid.pixel_size_m)
    with rasterio.Env(**GDAL_ENV):
        with rasterio.open(WORLDCOVER_URL) as src:
            west, south, east, north = transform_bounds("EPSG:32636", src.crs, grid.x0, grid.y0, grid.x1, grid.y_top)
            window = from_bounds(west, south, east, north, src.transform).round()
            window = window.intersection(rasterio.windows.Window(0, 0, src.width, src.height))
            source = src.read(1, window=window)
            source_transform = src.window_transform(window)
            destination = np.zeros(grid.pixel_shape, dtype="uint8")
            reproject(
                source,
                destination,
                src_transform=source_transform,
                src_crs=src.crs,
                dst_transform=target_transform,
                dst_crs="EPSG:32636",
                resampling=Resampling.nearest,
                src_nodata=0,
                dst_nodata=0,
            )
    np.save(cache, destination)
    return destination


def build_cells(
    grid: Grid,
    bbox: BBox,
    keep_cells: np.ndarray,
    pixel_mask: np.ndarray,
    data_root: Path,
    *,
    run_id: str | None = None,
    max_quarantine_ratio: float = DEFAULT_MAX_QUARANTINE_RATIO,
) -> int:
    """Build and validate ``silver/cells`` Delta table and return kept cell count."""
    classes = worldcover_on_grid(grid, bbox, data_root / "silver" / "_cache")
    keep_flat = keep_cells.ravel()
    in_aoi = pixel_mask

    blocks = classes.reshape(grid.nrows, PIXELS_PER_CELL, grid.ncols, PIXELS_PER_CELL)
    mask_blocks = in_aoi.reshape(grid.nrows, PIXELS_PER_CELL, grid.ncols, PIXELS_PER_CELL)
    total = mask_blocks.sum(axis=(1, 3)).astype(np.int32)
    counts = np.stack([((blocks == code) & mask_blocks).sum(axis=(1, 3)) for code in WORLDCOVER_CLASSES]).astype(
        np.int32
    )  # (nclasses, nrows, ncols), in-AOI pixels only

    cropland = counts[WORLDCOVER_CLASSES.index(CROPLAND_CLASS)]
    cropland_share = np.where(total > 0, cropland / np.maximum(total, 1), np.nan)

    # argmax returns the first maximum, and WORLDCOVER_CLASSES is ascending, so
    # ties resolve to the lowest class code as documented.
    majority = np.asarray(WORLDCOVER_CLASSES, dtype="int16")[np.argmax(counts, axis=0)]
    majority = np.where(total > 0, majority, 0).astype("int16")

    lon, lat = centroid_lonlat(grid)
    lon = lon.reshape(grid.shape).ravel()[keep_flat]
    lat = lat.reshape(grid.shape).ravel()[keep_flat]
    rows = np.repeat(np.arange(grid.nrows, dtype=np.int16), grid.ncols)[keep_flat]
    cols = np.tile(np.arange(grid.ncols, dtype=np.int16), grid.nrows)[keep_flat]
    cshare_np = cropland_share.ravel()[keep_flat].astype("float32")
    cshare_raw = pa.array(cshare_np, type=pa.float32())
    cshare_arrow = pc.if_else(pc.is_nan(cshare_raw), pa.scalar(None, pa.float32()), cshare_raw)
    is_cropland_arrow = pa.array(
        [None if np.isnan(val) else bool(val >= CROPLAND_THRESHOLD) for val in cshare_np],
        type=pa.bool_(),
    )
    block_ids = cell_block_5km_ids(grid)[keep_flat]
    zones = cell_zones(grid)[keep_flat]

    table = pa.Table.from_arrays(
        [
            pa.array(cell_ids(grid)[keep_flat], type=pa.int32()),
            pa.array(rows, type=pa.int16()),
            pa.array(cols, type=pa.int16()),
            pa.array(lon, type=pa.float64()),
            pa.array(lat, type=pa.float64()),
            cshare_arrow,
            is_cropland_arrow,
            pa.array(majority.ravel()[keep_flat], type=pa.int16()),
            pa.array(block_ids, type=pa.int32()),
            pa.array(zones.tolist(), type=pa.string()),
        ],
        schema=SILVER_CELLS_ARROW,
    )
    resolved_run_id = run_id or make_run_id()
    valid_table, _, _ = enforce_contract(
        table,
        SILVER_CELLS_CONTRACT,
        data_root=data_root,
        run_id=resolved_run_id,
        partition_key="all",
        max_quarantine_ratio=max_quarantine_ratio,
    )
    write_delta(
        cells_path(data_root),
        valid_table,
        mode="overwrite",
        schema=SILVER_CELLS_ARROW,
        run_id=resolved_run_id,
        contract_version=SILVER_CELLS_CONTRACT.contract_version,
        metadata={"table": "silver/cells"},
    )
    return valid_table.num_rows
