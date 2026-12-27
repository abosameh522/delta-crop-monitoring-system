"""Bronze -> Silver: NDVI per 100 m cell, per acquisition date in Delta Lake.

One date at a time: read the AOI windows of the available tiles, mask with SCL,
mosaic into a global 10 m canvas (first valid pixel wins, tile priority from
config), aggregate 10x10 blocks to 100 m cells, validate through the versioned
Silver NDVI contract, and commit idempotently via Delta ``replaceWhere``.
"""

from __future__ import annotations

import hashlib
import os
import resource
import time
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Iterable

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from delta_crops.config import Config
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import SILVER_NDVI_ARROW, SILVER_NDVI_CONTRACT
from delta_crops.engine.delta_io import (
    canonical_hash,
    delta_scan_sql,
    is_delta_table,
    latest_commit_metadata,
    make_run_id,
    write_delta_replace_where,
)
from delta_crops.engine.duckdb_engine import open_lakehouse_duckdb
from delta_crops.errors import QualityFailure, TransientFailure
from delta_crops.transform import bronze_reader
from delta_crops.transform.grid import PIXELS_PER_CELL, Grid, cell_ids, cell_zones
from delta_crops.transform.reflectance import ndvi_with_mask

NDVI_SCHEMA = SILVER_NDVI_ARROW

REPORT_SCHEMA = pa.schema(
    [
        ("date", pa.date32()),
        ("tiles", pa.string()),
        ("rows", pa.int32()),
        ("seconds", pa.float32()),
        ("peak_rss_mb", pa.float32()),
        ("ndvi_p05", pa.float32()),
        ("ndvi_p50", pa.float32()),
        ("ndvi_p95", pa.float32()),
        ("null_pct", pa.float32()),
        ("masked_p50", pa.float32()),
        ("masked_p90", pa.float32()),
        ("masked_max", pa.float32()),
        ("overlap_median_abs_ndvi", pa.float32()),
        ("overlap_pixels", pa.int64()),
    ]
)


@dataclass
class DateOutcome:
    table: pa.Table
    stats: dict[str, Any]
    scl_counts: np.ndarray = field(default_factory=lambda: np.zeros(256, dtype=np.int64))


@dataclass
class MergeResult:
    """What a tile contributed to the canvas."""

    written: int
    overlap_pixels: int
    overlap_median: float | None


def ndvi_table_path(root: Path) -> Path:
    """Delta Lake table path for ``data/silver/ndvi``."""
    return root / "silver" / "ndvi"


def ndvi_path(root: Path, day: date) -> Path:
    """Legacy per-date Hive Parquet path (retained for backward-compatible quality readers)."""
    return root / "silver" / "ndvi" / f"year={day.year}" / f"month={day.month:02d}" / f"date={day.isoformat()}.parquet"


def reports_dir(root: Path) -> Path:
    return root / "silver" / "_reports"


def _hash_grid(grid: Grid) -> str:
    blob = f"{grid.x0}|{grid.y0}|{grid.ncols}|{grid.nrows}|{grid.cell_size_m}"
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def _hash_config_silver(config: Config) -> str:
    s = config.silver
    blob = (
        f"masked_scl={s.masked_scl_classes}|"
        f"dark_pct={s.max_scl_dark_pct}|"
        f"unclass_pct={s.max_scl_unclassified_pct}|"
        f"priority={s.tile_priority}|"
        f"min_valid_frac={s.min_valid_fraction}"
    )
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def _hash_cells(keep_cells: np.ndarray, total_px: np.ndarray) -> str:
    blob = keep_cells.tobytes() + total_px.tobytes()
    return hashlib.sha256(blob).hexdigest()[:16]


def compute_input_hash(
    tiles: dict[str, dict[str, bronze_reader.Asset]],
    grid: Grid,
    keep_cells: np.ndarray,
    total_px: np.ndarray,
    config: Config,
) -> str:
    """Deterministic SHA-256 of one date's Bronze inputs, grid, and Silver config."""
    assets = {
        tile: {band: {"item_id": asset.item_id, "sha256": asset.sha256} for band, asset in bands.items()}
        for tile, bands in tiles.items()
    }
    return canonical_hash(
        {
            "contract_version": SILVER_NDVI_CONTRACT.contract_version,
            "assets": assets,
            "grid_hash": _hash_grid(grid),
            "cells_hash": _hash_cells(keep_cells, total_px),
            "silver_config_hash": _hash_config_silver(config),
        }
    )


def block_slice(canvas: np.ndarray, block: np.ndarray, row_off: int, col_off: int) -> tuple[slice, slice, slice, slice]:
    """Slices of (canvas, block) for placing `block` at (row_off, col_off)."""
    height, width = canvas.shape
    src_r0 = max(0, -row_off)
    src_c0 = max(0, -col_off)
    dst_r0 = max(0, row_off)
    dst_c0 = max(0, col_off)
    rows = min(block.shape[0] - src_r0, height - dst_r0)
    cols = min(block.shape[1] - src_c0, width - dst_c0)
    rows = max(rows, 0)
    cols = max(cols, 0)
    return (
        slice(dst_r0, dst_r0 + rows),
        slice(dst_c0, dst_c0 + cols),
        slice(src_r0, src_r0 + rows),
        slice(src_c0, src_c0 + cols),
    )


def merge_block(
    canvas: np.ndarray,
    claimed: np.ndarray,
    ndvi: np.ndarray,
    valid: np.ndarray,
    keep: np.ndarray,
    row_off: int,
    col_off: int,
) -> MergeResult:
    """Write `ndvi` into the canvas where it is valid, unclaimed and inside the AOI.

    Also measures the disagreement with the pixels already claimed by a
    higher-priority tile (used for the 36RTV/36RUV overlap audit).
    """
    rs, cs, bs, bcs = block_slice(canvas, ndvi, row_off, col_off)
    if rs.stop == rs.start or cs.stop == cs.start:
        return MergeResult(0, 0, None)
    ndvi_sub = ndvi[bs, bcs]
    valid_sub = valid[bs, bcs]
    claimed_region = claimed[rs, cs]
    keep_sub = keep[rs, cs]

    overlap_pixels = 0
    overlap_median: float | None = None
    both = valid_sub & claimed_region & keep_sub
    if both.any():
        overlap_pixels = int(both.sum())
        if overlap_pixels > 10_000:
            overlap_median = float(np.median(np.abs(ndvi_sub[both] - canvas[rs, cs][both])))

    write = valid_sub & ~claimed_region & keep_sub
    region = canvas[rs, cs]
    region[write] = ndvi_sub[write]
    claimed_region |= write
    return MergeResult(int(write.sum()), overlap_pixels, overlap_median)


def aggregate_canvas(
    canvas: np.ndarray,
    claimed: np.ndarray,
    total_px: np.ndarray,
    keep_cells: np.ndarray,
    min_valid_fraction: float,
    grid: Grid,
    seen_pixels: np.ndarray | None = None,
) -> dict[str, np.ndarray]:
    """10x10 block means to 100 m cells, flattened to kept cells."""
    shape = grid.nrows, PIXELS_PER_CELL, grid.ncols, PIXELS_PER_CELL
    counts = claimed.reshape(shape).sum(axis=(1, 3), dtype=np.int32)
    sums = np.where(claimed, canvas, 0.0).reshape(shape).sum(axis=(1, 3), dtype=np.float64)
    mean = np.divide(sums, counts, out=np.full(sums.shape, np.nan, dtype="float64"), where=counts > 0)

    denom = np.maximum(total_px, 1)
    valid_fraction = np.where(total_px > 0, counts / denom, 0.0)
    masked_pct = np.where(total_px > 0, 100.0 * (1.0 - counts / denom), 100.0)
    masked_pixels = np.maximum(total_px - counts, 0)
    is_ok = (total_px > 0) & (counts > 0) & (counts >= total_px * min_valid_fraction) & np.isfinite(mean)
    ndvi_cell = np.where(is_ok, mean, np.nan).astype("float32")

    if seen_pixels is not None:
        seen_counts = seen_pixels.reshape(shape).sum(axis=(1, 3), dtype=np.int32)
        no_data = (total_px == 0) | (seen_counts == 0)
    else:
        no_data = total_px == 0

    status_grid = np.where(
        is_ok,
        "ok",
        np.where(no_data, "no_data", np.where(counts == 0, "masked", "insufficient_valid_pixels")),
    )

    keep_flat = keep_cells.ravel()
    return {
        "ndvi": ndvi_cell.ravel()[keep_flat],
        "valid_pixels": counts.ravel()[keep_flat].astype("int16"),
        "total_pixels": total_px.ravel()[keep_flat].astype("int16"),
        "masked_pixels": masked_pixels.ravel()[keep_flat].astype("int16"),
        "valid_fraction": np.clip(valid_fraction.ravel()[keep_flat], 0.0, 1.0).astype("float32"),
        "masked_pct": np.clip(masked_pct.ravel()[keep_flat], 0.0, 100.0).astype("float32"),
        "status": status_grid.ravel()[keep_flat],
    }


def _cell_tile_ids(
    tile_contributions: list[tuple[str, np.ndarray]],
    keep_flat: np.ndarray,
    grid: Grid,
) -> list[str | None]:
    """Derive per-cell winning tile string (e.g. ``'36RTV'`` or ``'36RTV+36RUV'``)."""
    n_kept = int(keep_flat.sum())
    if not tile_contributions or n_kept == 0:
        return [None] * n_kept
    shape = grid.nrows, PIXELS_PER_CELL, grid.ncols, PIXELS_PER_CELL
    per_tile: list[tuple[str, np.ndarray]] = []
    for tile, written_mask in tile_contributions:
        cell_has_tile = written_mask.reshape(shape).any(axis=(1, 3)).ravel()[keep_flat]
        per_tile.append((tile, cell_has_tile))
    labels: list[str | None] = []
    for idx in range(n_kept):
        names = [tile for tile, mask in per_tile if mask[idx]]
        labels.append("+".join(names) if names else None)
    return labels


def process_date(
    day: date,
    tiles: dict[str, dict[str, bronze_reader.Asset]],
    grid: Grid,
    keep_cells: np.ndarray,
    pixel_mask: np.ndarray,
    total_px: np.ndarray,
    config: Config,
) -> DateOutcome:
    """Compute one date's 100 m NDVI rows (kept cells only) matching ``SILVER_NDVI_ARROW``."""
    masked_classes = config.silver.masked_scl_classes
    priority = list(config.silver.tile_priority)
    order = [t for t in priority if t in tiles] + sorted(t for t in tiles if t not in priority)

    canvas = np.full(grid.pixel_shape, np.nan, dtype="float32")
    claimed = np.zeros(grid.pixel_shape, dtype=bool)
    seen = np.zeros(grid.pixel_shape, dtype=bool)  # SCL counted once per ground pixel
    scl_counts = np.zeros(256, dtype=np.int64)
    overlap_pixels = 0
    overlap_medians: list[float] = []
    tile_contributions: list[tuple[str, np.ndarray]] = []

    for tile in order:
        bands = tiles[tile]
        red, red_transform = bronze_reader.read_band(bands["B04"], config.bbox)
        nir, _ = bronze_reader.read_band(bands["B08"], config.bbox)
        scl = bronze_reader.read_scl_on_grid(bands["SCL"], config.bbox, red_transform, red.shape)
        if scl.shape != red.shape:
            raise bronze_reader.LedgerError(f"SCL shape {scl.shape} != red shape {red.shape}")

        ndvi, valid = ndvi_with_mask(red, nir, scl, masked_classes)
        del red, nir
        row_off, col_off = bronze_reader.tile_offsets(red_transform, grid.x0, grid.y_top)
        before_claimed = claimed.copy()
        merged = merge_block(canvas, claimed, ndvi, valid, pixel_mask, row_off, col_off)
        tile_contributions.append((tile, claimed & ~before_claimed))
        del before_claimed
        overlap_pixels += merged.overlap_pixels
        if merged.overlap_median is not None:
            overlap_medians.append(merged.overlap_median)

        rs, cs, bs, bcs = block_slice(np.empty(grid.pixel_shape, dtype=np.uint8), scl, row_off, col_off)
        if rs.stop > rs.start and cs.stop > cs.start:
            fresh = pixel_mask[rs, cs] & ~seen[rs, cs]
            values = scl[bs, bcs][fresh]
            if values.size:
                scl_counts += np.bincount(values.ravel(), minlength=256)
            seen[rs, cs] |= pixel_mask[rs, cs]
        del scl, ndvi, valid

    arrays = aggregate_canvas(
        canvas,
        claimed,
        total_px,
        keep_cells,
        config.silver.min_valid_fraction,
        grid,
        seen_pixels=seen,
    )
    del canvas, claimed, seen

    keep_flat = keep_cells.ravel()
    n_rows = len(arrays["ndvi"])
    # NaN means "no value" for a cell; store it as a real Arrow NULL so SQL
    # `is null` works and downstream aggregates skip it naturally.
    raw_ndvi = pa.array(arrays["ndvi"], type=pa.float32())
    ndvi_array = pc.if_else(pc.is_nan(raw_ndvi), pa.scalar(None, pa.float32()), raw_ndvi)
    zones = cell_zones(grid)[keep_flat].tolist()
    tile_ids = _cell_tile_ids(tile_contributions, keep_flat, grid)

    table = pa.Table.from_arrays(
        [
            pa.array(cell_ids(grid)[keep_flat], type=pa.int32()),
            pa.array([day] * n_rows, type=pa.date32()),
            pa.array([day.year] * n_rows, type=pa.int32()),
            pa.array(zones, type=pa.string()),
            ndvi_array,
            pa.array(arrays["valid_pixels"], type=pa.int16()),
            pa.array(arrays["total_pixels"], type=pa.int16()),
            pa.array(arrays["masked_pixels"], type=pa.int16()),
            pa.array(arrays["valid_fraction"], type=pa.float32()),
            pa.array(arrays["masked_pct"], type=pa.float32()),
            pa.array(arrays["status"].tolist(), type=pa.string()),
            pa.array(tile_ids, type=pa.string()),
        ],
        schema=SILVER_NDVI_ARROW,
    )

    finite = arrays["ndvi"][np.isfinite(arrays["ndvi"])]
    stats = {
        "date": day,
        "tiles": ",".join(order),
        "rows": int(n_rows),
        "ndvi_p05": float(np.percentile(finite, 5)) if finite.size else None,
        "ndvi_p50": float(np.percentile(finite, 50)) if finite.size else None,
        "ndvi_p95": float(np.percentile(finite, 95)) if finite.size else None,
        "null_pct": float(100.0 * (1 - finite.size / max(n_rows, 1))),
        "masked_p50": float(np.percentile(arrays["masked_pct"], 50)) if n_rows else None,
        "masked_p90": float(np.percentile(arrays["masked_pct"], 90)) if n_rows else None,
        "masked_max": float(arrays["masked_pct"].max()) if n_rows else None,
        "overlap_median_abs_ndvi": float(np.median(overlap_medians)) if overlap_medians else None,
        "overlap_pixels": overlap_pixels,
    }
    return DateOutcome(table=table, stats=stats, scl_counts=scl_counts)


def write_parquet_atomic(table: pa.Table, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".parquet.tmp")
    try:
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, target)
    finally:
        tmp.unlink(missing_ok=True)


def is_valid_output(path: Path, expected_rows: int) -> bool:
    if not path.exists():
        return False
    try:
        return pq.ParquetFile(path).metadata.num_rows == expected_rows
    except Exception:  # noqa: BLE001 - a corrupt file is simply rebuilt
        return False


def upsert_report(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    """Merge new per-date rows into an existing report, keyed by date."""
    if not rows:
        return
    table = pa.Table.from_pylist(rows, schema=schema)
    if path.exists():
        existing = pq.read_table(path).to_pylist()
        merged = {row["date"]: row for row in existing}
        merged.update({row["date"]: row for row in table.to_pylist()})
        table = pa.Table.from_pylist(sorted(merged.values(), key=lambda r: r["date"]), schema=schema)
    write_parquet_atomic(table, path)


def _present_delta_dates(table_path: Path, config: Config, data_root: Path) -> dict[date, int]:
    """Return ``{date: row_count}`` currently stored in the ``silver/ndvi`` Delta table."""
    if not is_delta_table(table_path):
        return {}
    con = open_lakehouse_duckdb(config, data_root, load_delta=True)
    try:
        scan = delta_scan_sql(table_path)
        rows = con.execute(f"SELECT date, count(*) FROM {scan} GROUP BY date").fetchall()
        return {row[0]: int(row[1]) for row in rows if row[0] is not None}
    finally:
        con.close()


def build(
    dates: Iterable[date],
    config: Config,
    data_root: Path,
    keep_cells: np.ndarray,
    pixel_mask: np.ndarray,
    total_px: np.ndarray,
    grid: Grid,
    verify_checksum: bool = True,
    force: bool = False,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Process dates into partitioned Delta table ``silver/ndvi`` using ``replaceWhere``.

    Delta commit metadata stores ``input_hash`` per date so unchanged dates are
    skipped cleanly without file-level sidecars.
    """
    ledger = bronze_reader.load_ledger(data_root)
    table_path = ndvi_table_path(data_root)
    committed = latest_commit_metadata(table_path, "date")
    present_counts = _present_delta_dates(table_path, config, data_root)
    resolved_run_id = run_id or make_run_id()

    scl_by_year: dict[int, np.ndarray] = {}
    report_rows: list[dict[str, Any]] = []
    overlap_rows: list[dict[str, Any]] = []
    summary: dict[str, Any] = {
        "built": 0,
        "skipped": 0,
        "rebuilt_due_to_input_change": 0,
        "unfingerprinted": 0,
        "adopted": 0,
        "quarantined_rows": 0,
        "failed": 0,
        "errors": [],
    }
    started_all = time.monotonic()
    dates = list(dates)

    for index, day in enumerate(dates, start=1):
        day_iso = day.isoformat()
        started = time.monotonic()
        try:
            tiles, problems = bronze_reader.assets_for_date(ledger, data_root, day, verify_checksum=verify_checksum)
            if problems:
                raise bronze_reader.LedgerError("; ".join(problems))
            if not tiles:
                raise bronze_reader.LedgerError("no assets in ledger")
        except bronze_reader.LedgerError as exc:
            summary["failed"] += 1
            summary["errors"].append(f"{day}: LedgerError: {exc}")
            print(f"[{index}/{len(dates)}] {day} FAILED LedgerError: {exc}", flush=True)
            continue

        current_hash = compute_input_hash(tiles, grid, keep_cells, total_px, config)
        stored_meta = committed.get(day_iso)
        stored_hash = stored_meta.get("input_hash") if stored_meta is not None else None
        rebuild_reason: str | None = None

        if not force and day in present_counts and present_counts[day] > 0:
            if stored_hash == current_hash:
                summary["skipped"] += 1
                if index % 25 == 0:
                    print(f"[{index}/{len(dates)}] {day} skip (Delta commit metadata matches)", flush=True)
                continue
            rebuild_reason = "input changed"

        try:
            outcome = process_date(day, tiles, grid, keep_cells, pixel_mask, total_px, config)
        except bronze_reader.LedgerError as exc:
            summary["failed"] += 1
            summary["errors"].append(f"{day}: LedgerError: {exc}")
            print(f"[{index}/{len(dates)}] {day} FAILED LedgerError: {exc}", flush=True)
            continue
        except (TransientFailure, QualityFailure):
            raise
        except duckdb.IOException as exc:
            raise TransientFailure(f"DuckDB I/O failure on {day}") from exc
        except Exception as exc:  # noqa: BLE001 - any other per-date failure is a failed date
            exc_name = type(exc).__name__
            summary["failed"] += 1
            summary["errors"].append(f"{day}: {exc_name}: {exc}")
            print(f"[{index}/{len(dates)}] {day} FAILED {exc_name}: {exc}", flush=True)
            continue

        valid_table, _, dq_metrics = enforce_contract(
            outcome.table,
            SILVER_NDVI_CONTRACT,
            data_root=data_root,
            run_id=resolved_run_id,
            year=day.year,
            partition_key=f"year={day.year}/date={day_iso}",
            max_quarantine_ratio=config.lakehouse.max_quarantine_ratio,
        )
        summary["quarantined_rows"] += dq_metrics.quarantined_rows

        if valid_table.num_rows > 0:
            write_delta_replace_where(
                table_path,
                valid_table,
                predicate=f"year = {day.year} AND date = '{day_iso}'",
                partition_by=["year", "zone"],
                schema=SILVER_NDVI_ARROW,
                run_id=resolved_run_id,
                contract_version=SILVER_NDVI_CONTRACT.contract_version,
                metadata={
                    "date": day_iso,
                    "year": str(day.year),
                    "input_hash": current_hash,
                    "tiles": outcome.stats["tiles"],
                },
            )
            present_counts[day] = valid_table.num_rows
            committed[day_iso] = {"date": day_iso, "input_hash": current_hash}

        elapsed = time.monotonic() - started
        if rebuild_reason == "input changed":
            summary["rebuilt_due_to_input_change"] += 1
            print(
                f"[{index}/{len(dates)}] {day} rebuilt (input changed) "
                f"tiles={len(tiles)} rows={valid_table.num_rows} {elapsed:.2f}s",
                flush=True,
            )
        else:
            summary["built"] += 1
            print(
                f"[{index}/{len(dates)}] {day} built tiles={len(tiles)} rows={valid_table.num_rows} {elapsed:.2f}s",
                flush=True,
            )

        stats = dict(outcome.stats)
        stats["seconds"] = elapsed
        stats["peak_rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        report_rows.append(stats)
        scl_by_year.setdefault(day.year, np.zeros(256, dtype=np.int64))
        scl_by_year[day.year] += outcome.scl_counts
        if stats["overlap_median_abs_ndvi"] is not None:
            overlap_rows.append(
                {
                    "date": day,
                    "median_abs_ndvi_diff": stats["overlap_median_abs_ndvi"],
                    "pixels": stats["overlap_pixels"],
                }
            )

    if report_rows:
        upsert_report(reports_dir(data_root) / "dates.parquet", report_rows, REPORT_SCHEMA)
    if overlap_rows:
        upsert_report(
            reports_dir(data_root) / "tile_overlap.parquet",
            overlap_rows,
            pa.schema([("date", pa.date32()), ("median_abs_ndvi_diff", pa.float32()), ("pixels", pa.int64())]),
        )
    if scl_by_year:
        _write_scl_shares(data_root, scl_by_year)

    summary["wall_seconds"] = time.monotonic() - started_all
    summary["peak_rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    return summary


def _write_scl_shares(data_root: Path, scl_by_year: dict[int, np.ndarray]) -> None:
    """Per-year SCL class shares over in-AOI pixels, merged with earlier years."""
    path = reports_dir(data_root) / "scl_shares.parquet"
    schema = pa.schema(
        [("year", pa.int16()), ("scl_class", pa.int8()), ("pixels", pa.int64()), ("pct_of_aoi_pixels", pa.float32())]
    )
    rows: dict[tuple[int, int], dict[str, Any]] = {}
    if path.exists():
        for row in pq.read_table(path).to_pylist():
            rows[(row["year"], row["scl_class"])] = row
    for year, counts in scl_by_year.items():
        total = int(counts.sum())
        for scl_class in range(12):
            rows[(year, scl_class)] = {
                "year": year,
                "scl_class": scl_class,
                "pixels": int(counts[scl_class]),
                "pct_of_aoi_pixels": float(100.0 * counts[scl_class] / total) if total else 0.0,
            }
    table = pa.Table.from_pylist([rows[key] for key in sorted(rows)], schema=schema)
    write_parquet_atomic(table, path)
