"""Versioned Pandera + PyArrow data contracts for the medallion lakehouse.

Each table contract declares:
- an explicit ``pyarrow.Schema`` for Delta Lake storage enforcement,
- a matching ``pandera.pandas.DataFrameSchema`` using ``pd.ArrowDtype`` so exact
  Arrow types (including nullable integers, ``date32``, and ``float32``) validate
  without pandas type coercion,
- primary/composite key and partition metadata,
- cross-column row checks yielding deterministic reason codes.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd
import pandera.pandas as pda
import pyarrow as pa

CONTRACT_VERSION = "1.0.0"

VALID_ZONES: tuple[str, ...] = ("NW", "NE", "SW", "SE")
SILVER_NDVI_STATUSES: tuple[str, ...] = ("ok", "insufficient_valid_pixels", "no_data", "masked")
GOLD_WEEKLY_STATUSES: tuple[str, ...] = ("ok", "insufficient_observations", "too_cloudy", "not_yet_observed")
GOLD_ANOMALY_STATUSES: tuple[str, ...] = (
    "ok",
    "insufficient_observations",
    "too_cloudy",
    "not_yet_observed",
    "no_baseline",
)

MIN_VALID_DATE = date(2015, 1, 1)
MAX_VALID_DATE = date(2035, 12, 31)

# Deterministic quarantine reason codes documented in docs/architecture.md.
REASON_NDVI_OUT_OF_BOUNDS = "NDVI_OUT_OF_BOUNDS"
REASON_NON_FINITE_VALUE = "NON_FINITE_VALUE"
REASON_INVALID_PIXEL_COUNTS = "INVALID_PIXEL_COUNTS"
REASON_STATUS_NDVI_MISMATCH = "STATUS_NDVI_MISMATCH"
REASON_NULL_PRIMARY_KEY = "NULL_PRIMARY_KEY"
REASON_INVALID_DATE_RANGE = "INVALID_DATE_RANGE"
REASON_INVALID_COORDINATES = "INVALID_COORDINATES"
REASON_WEATHER_RANGE_VIOLATION = "WEATHER_RANGE_VIOLATION"
REASON_DUPLICATE_COMPOSITE_KEY = "DUPLICATE_COMPOSITE_KEY"
REASON_SCHEMA_MISMATCH = "SCHEMA_MISMATCH"

RowCheckFn = Callable[[pd.DataFrame], pd.Series]


@dataclass(frozen=True)
class TableContract:
    """Versioned schema and row-level validation rules for one lakehouse table."""

    name: str
    layer: str
    table: str
    contract_version: str
    arrow_schema: pa.Schema
    pandera_schema: pda.DataFrameSchema
    primary_key: tuple[str, ...]
    partition_keys: tuple[str, ...]
    date_column: str | None = None
    row_checks: tuple[tuple[str, RowCheckFn], ...] = ()

    @property
    def z_order_keys(self) -> tuple[str, ...]:
        """Default Z-ORDER columns matching the medallion table catalog."""
        if self.name == "silver/cells":
            return ("cell_id",)
        if self.name == "silver/ndvi":
            return ("cell_id", "date")
        if self.name in {"gold/weekly_ndvi", "gold/ndvi_anomaly", "gold/crop_stress_features"}:
            return ("cell_id", "week_start")
        return ()


def _float_arrays(series: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """Return ``(is_null, float64_values)`` preserving Arrow NULL vs IEEE NaN."""
    is_null = series.isna().to_numpy(dtype=bool)
    values = series.to_numpy(dtype="float64", na_value=np.nan)
    return is_null, values


def finite_check() -> pda.Check:
    """Reject IEEE NaN / +Inf / -Inf while allowing Arrow SQL NULL on nullable columns."""

    def _check(series: pd.Series) -> pd.Series:
        is_null, values = _float_arrays(series)
        ok = is_null | np.isfinite(values)
        return pd.Series(ok, index=series.index)

    return pda.Check(_check, name=REASON_NON_FINITE_VALUE, error=REASON_NON_FINITE_VALUE)


def range_check(
    low: float,
    high: float,
    reason_code: str,
    *,
    include_low: bool = True,
    include_high: bool = True,
) -> pda.Check:
    """Check finite values lie within ``[low, high]`` without double-flagging non-finite rows."""

    def _check(series: pd.Series) -> pd.Series:
        is_null, values = _float_arrays(series)
        non_finite = (~is_null) & (~np.isfinite(values))
        if np.any(np.isfinite(values)):
            lower_ok = values >= low if include_low else values > low
            upper_ok = values <= high if include_high else values < high
            in_bounds = lower_ok & upper_ok
        else:
            in_bounds = np.ones(len(values), dtype=bool)
        ok = is_null | non_finite | in_bounds
        return pd.Series(ok, index=series.index)

    return pda.Check(_check, name=reason_code, error=reason_code)


def spectral_bounds_check(
    low: float = -1.0,
    high: float = 1.0,
    reason_code: str = REASON_NDVI_OUT_OF_BOUNDS,
) -> list[pda.Check]:
    """Finite and bounded check list reusable for NDVI, EVI, and NDWI columns."""
    return [finite_check(), range_check(low, high, reason_code)]


def non_blank_string_check(reason_code: str = REASON_NULL_PRIMARY_KEY) -> pda.Check:
    """Reject empty or whitespace-only string values."""

    def _check(series: pd.Series) -> pd.Series:
        is_null = series.isna().to_numpy(dtype=bool)
        ok = np.ones(len(series), dtype=bool)
        for idx, value in enumerate(series.tolist()):
            if not is_null[idx] and (not isinstance(value, str) or not value.strip()):
                ok[idx] = False
        return pd.Series(ok, index=series.index)

    return pda.Check(_check, name=reason_code, error=reason_code)


def date_bounds_check(min_date: date = MIN_VALID_DATE, max_date: date = MAX_VALID_DATE) -> pda.Check:
    """Reject dates outside the configured satellite-monitoring era."""

    def _check(series: pd.Series) -> pd.Series:
        is_null = series.isna().to_numpy(dtype=bool)
        ok = np.ones(len(series), dtype=bool)
        for idx, value in enumerate(series.tolist()):
            if is_null[idx]:
                continue
            current = value.date() if hasattr(value, "date") and callable(value.date) else value
            if not isinstance(current, date) or current < min_date or current > max_date:
                ok[idx] = False
        return pd.Series(ok, index=series.index)

    return pda.Check(_check, name=REASON_INVALID_DATE_RANGE, error=REASON_INVALID_DATE_RANGE)


def _date_year_matches_column(date_col: str, year_col: str = "year") -> RowCheckFn:
    def _check(df: pd.DataFrame) -> pd.Series:
        ok = np.ones(len(df), dtype=bool)
        dates = df[date_col].tolist()
        years = df[year_col].tolist()
        for idx, (day_val, year_val) in enumerate(zip(dates, years)):
            if pd.isna(day_val) or pd.isna(year_val):
                continue
            actual_year = day_val.year if hasattr(day_val, "year") else None
            if actual_year is None or int(year_val) != int(actual_year):
                ok[idx] = False
        return pd.Series(ok, index=df.index)

    return _check


def _status_matches_non_null(status_col: str, value_col: str) -> RowCheckFn:
    def _check(df: pd.DataFrame) -> pd.Series:
        status_null = df[status_col].isna().to_numpy(dtype=bool)
        value_null = df[value_col].isna().to_numpy(dtype=bool)
        is_ok = (df[status_col] == "ok").fillna(False).to_numpy(dtype=bool)
        # Missing status is handled by its own column nullability check.
        # For ok rows, value must be non-null; for non-ok rows, value must be null.
        valid = status_null | (is_ok == (~value_null))
        return pd.Series(valid, index=df.index)

    return _check


def _silver_pixel_counts_ok(df: pd.DataFrame) -> pd.Series:
    valid_null = df["valid_pixels"].isna().to_numpy(dtype=bool)
    total_null = df["total_pixels"].isna().to_numpy(dtype=bool)
    masked_null = df["masked_pixels"].isna().to_numpy(dtype=bool)
    any_null = valid_null | total_null | masked_null
    valid_px = df["valid_pixels"].to_numpy(dtype="float64", na_value=0.0)
    total_px = df["total_pixels"].to_numpy(dtype="float64", na_value=0.0)
    masked_px = df["masked_pixels"].to_numpy(dtype="float64", na_value=0.0)
    ok = any_null | ((valid_px <= total_px) & (masked_px <= total_px) & ((valid_px + masked_px) <= total_px))
    return pd.Series(ok, index=df.index)


def _legacy_pixel_counts_ok(df: pd.DataFrame) -> pd.Series:
    valid_null = df["valid_pixels"].isna().to_numpy(dtype=bool)
    total_null = df["total_pixels"].isna().to_numpy(dtype=bool)
    any_null = valid_null | total_null
    valid_px = df["valid_pixels"].to_numpy(dtype="float64", na_value=0.0)
    total_px = df["total_pixels"].to_numpy(dtype="float64", na_value=0.0)
    ok = any_null | (valid_px <= total_px)
    return pd.Series(ok, index=df.index)


def _ordered_pair_ok(low_col: str, high_col: str) -> RowCheckFn:
    def _check(df: pd.DataFrame) -> pd.Series:
        low_null, low_vals = _float_arrays(df[low_col])
        high_null, high_vals = _float_arrays(df[high_col])
        skip = low_null | high_null | (~np.isfinite(low_vals)) | (~np.isfinite(high_vals))
        ok = skip | (low_vals <= high_vals)
        return pd.Series(ok, index=df.index)

    return _check


def _col(
    arrow_type: pa.DataType,
    *,
    nullable: bool = False,
    checks: list[pda.Check] | None = None,
) -> pda.Column:
    """Build a Pandera column typed with ``pd.ArrowDtype`` for exact Arrow matching."""
    return pda.Column(pd.ArrowDtype(arrow_type), nullable=nullable, checks=checks or [])


def _build_contract(
    *,
    name: str,
    arrow_schema: pa.Schema,
    columns: dict[str, pda.Column],
    primary_key: tuple[str, ...],
    partition_keys: tuple[str, ...],
    date_column: str | None = None,
    row_checks: tuple[tuple[str, RowCheckFn], ...] = (),
) -> TableContract:
    layer, table = name.split("/", 1)
    pandera_schema = pda.DataFrameSchema(columns, strict=True, coerce=False)
    return TableContract(
        name=name,
        layer=layer,
        table=table,
        contract_version=CONTRACT_VERSION,
        arrow_schema=arrow_schema,
        pandera_schema=pandera_schema,
        primary_key=primary_key,
        partition_keys=partition_keys,
        date_column=date_column,
        row_checks=row_checks,
    )


def _year_checks() -> list[pda.Check]:
    return [range_check(MIN_VALID_DATE.year, MAX_VALID_DATE.year, REASON_INVALID_DATE_RANGE)]


def _iso_week_checks() -> list[pda.Check]:
    return [range_check(1, 53, REASON_INVALID_DATE_RANGE)]


def _zone_check() -> pda.Check:
    return pda.Check.isin(VALID_ZONES, name=REASON_INVALID_COORDINATES, error=REASON_INVALID_COORDINATES)


def _status_check(allowed: tuple[str, ...]) -> pda.Check:
    return pda.Check.isin(allowed, name=REASON_STATUS_NDVI_MISMATCH, error=REASON_STATUS_NDVI_MISMATCH)


# ---------------------------------------------------------------------------
# Bronze Layer
# ---------------------------------------------------------------------------

BRONZE_INGESTION_LOG_ARROW = pa.schema(
    [
        pa.field("asset_key", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("ingested_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("collection", pa.string(), nullable=True),
        pa.field("item_id", pa.string(), nullable=True),
        pa.field("tile", pa.string(), nullable=True),
        pa.field("acquired_at", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("band", pa.string(), nullable=True),
        pa.field("path", pa.string(), nullable=False),
        pa.field("bytes", pa.int64(), nullable=False),
        pa.field("sha256", pa.string(), nullable=True),
        pa.field("cloud_cover", pa.float32(), nullable=True),
        pa.field("processing_baseline", pa.string(), nullable=True),
        pa.field("boa_offset_applied", pa.bool_(), nullable=True),
        pa.field("stac_href", pa.string(), nullable=True),
        pa.field("nodata_pct", pa.float32(), nullable=True),
        pa.field("resolution_m", pa.float32(), nullable=True),
        pa.field("duration_s", pa.float32(), nullable=True),
        pa.field("http_requests", pa.int32(), nullable=True),
    ]
)

BRONZE_INGESTION_LOG_CONTRACT = _build_contract(
    name="bronze/ingestion_log",
    arrow_schema=BRONZE_INGESTION_LOG_ARROW,
    columns={
        "asset_key": _col(pa.string(), checks=[non_blank_string_check(REASON_NULL_PRIMARY_KEY)]),
        "year": _col(pa.int32(), checks=_year_checks()),
        "ingested_at_utc": _col(pa.timestamp("us", tz="UTC")),
        "source": _col(pa.string(), checks=[non_blank_string_check(REASON_SCHEMA_MISMATCH)]),
        "collection": _col(pa.string(), nullable=True),
        "item_id": _col(pa.string(), nullable=True),
        "tile": _col(pa.string(), nullable=True),
        "acquired_at": _col(pa.timestamp("us", tz="UTC"), nullable=True),
        "band": _col(pa.string(), nullable=True),
        "path": _col(pa.string(), checks=[non_blank_string_check(REASON_SCHEMA_MISMATCH)]),
        "bytes": _col(pa.int64(), checks=[range_check(0, float("inf"), REASON_INVALID_PIXEL_COUNTS)]),
        "sha256": _col(pa.string(), nullable=True),
        "cloud_cover": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_COORDINATES)],
        ),
        "processing_baseline": _col(pa.string(), nullable=True),
        "boa_offset_applied": _col(pa.bool_(), nullable=True),
        "stac_href": _col(pa.string(), nullable=True),
        "nodata_pct": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
        "resolution_m": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, float("inf"), REASON_INVALID_COORDINATES, include_low=False)],
        ),
        "duration_s": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, float("inf"), REASON_INVALID_DATE_RANGE)],
        ),
        "http_requests": _col(
            pa.int32(),
            nullable=True,
            checks=[range_check(0, float("inf"), REASON_INVALID_PIXEL_COUNTS)],
        ),
    },
    primary_key=("asset_key",),
    partition_keys=("year",),
    date_column="acquired_at",
)

# ---------------------------------------------------------------------------
# Silver Layer
# ---------------------------------------------------------------------------

SILVER_CELLS_ARROW = pa.schema(
    [
        pa.field("cell_id", pa.int32(), nullable=False),
        pa.field("cell_row", pa.int16(), nullable=False),
        pa.field("cell_col", pa.int16(), nullable=False),
        pa.field("lon", pa.float64(), nullable=False),
        pa.field("lat", pa.float64(), nullable=False),
        pa.field("cropland_share", pa.float32(), nullable=True),
        pa.field("is_cropland", pa.bool_(), nullable=True),
        pa.field("worldcover_class", pa.int16(), nullable=False),
        pa.field("block_5km_id", pa.int32(), nullable=False),
        pa.field("zone", pa.string(), nullable=False),
    ]
)

SILVER_CELLS_CONTRACT = _build_contract(
    name="silver/cells",
    arrow_schema=SILVER_CELLS_ARROW,
    columns={
        "cell_id": _col(pa.int32(), checks=[range_check(0, float("inf"), REASON_NULL_PRIMARY_KEY)]),
        "cell_row": _col(pa.int16(), checks=[range_check(0, 32767, REASON_INVALID_COORDINATES)]),
        "cell_col": _col(pa.int16(), checks=[range_check(0, 32767, REASON_INVALID_COORDINATES)]),
        "lon": _col(
            pa.float64(),
            checks=[finite_check(), range_check(-180.0, 180.0, REASON_INVALID_COORDINATES)],
        ),
        "lat": _col(
            pa.float64(),
            checks=[finite_check(), range_check(-90.0, 90.0, REASON_INVALID_COORDINATES)],
        ),
        "cropland_share": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 1.0, REASON_INVALID_COORDINATES)],
        ),
        "is_cropland": _col(pa.bool_(), nullable=True),
        "worldcover_class": _col(pa.int16(), checks=[range_check(0, 255, REASON_INVALID_COORDINATES)]),
        "block_5km_id": _col(pa.int32(), checks=[range_check(0, float("inf"), REASON_INVALID_COORDINATES)]),
        "zone": _col(pa.string(), checks=[_zone_check()]),
    },
    primary_key=("cell_id",),
    partition_keys=(),
)

SILVER_NDVI_ARROW = pa.schema(
    [
        pa.field("cell_id", pa.int32(), nullable=False),
        pa.field("date", pa.date32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("zone", pa.string(), nullable=False),
        pa.field("ndvi", pa.float32(), nullable=True),
        pa.field("valid_pixels", pa.int16(), nullable=False),
        pa.field("total_pixels", pa.int16(), nullable=False),
        pa.field("masked_pixels", pa.int16(), nullable=False),
        pa.field("valid_fraction", pa.float32(), nullable=False),
        pa.field("masked_pct", pa.float32(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("tile_id", pa.string(), nullable=True),
    ]
)

SILVER_NDVI_CONTRACT = _build_contract(
    name="silver/ndvi",
    arrow_schema=SILVER_NDVI_ARROW,
    columns={
        "cell_id": _col(pa.int32()),
        "date": _col(pa.date32(), checks=[date_bounds_check()]),
        "year": _col(pa.int32(), checks=_year_checks()),
        "zone": _col(pa.string(), checks=[_zone_check()]),
        "ndvi": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "valid_pixels": _col(pa.int16(), checks=[range_check(0, 255, REASON_INVALID_PIXEL_COUNTS)]),
        "total_pixels": _col(pa.int16(), checks=[range_check(0, 255, REASON_INVALID_PIXEL_COUNTS)]),
        "masked_pixels": _col(pa.int16(), checks=[range_check(0, 255, REASON_INVALID_PIXEL_COUNTS)]),
        "valid_fraction": _col(
            pa.float32(),
            checks=[finite_check(), range_check(0.0, 1.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
        "masked_pct": _col(
            pa.float32(),
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
        "status": _col(pa.string(), checks=[_status_check(SILVER_NDVI_STATUSES)]),
        "tile_id": _col(pa.string(), nullable=True),
    },
    primary_key=("cell_id", "date"),
    partition_keys=("year", "zone"),
    date_column="date",
    row_checks=(
        (REASON_INVALID_PIXEL_COUNTS, _silver_pixel_counts_ok),
        (REASON_STATUS_NDVI_MISMATCH, _status_matches_non_null("status", "ndvi")),
        (REASON_INVALID_DATE_RANGE, _date_year_matches_column("date", "year")),
    ),
)

# Transitional 6-column schema matching the current pre-migration Silver NDVI Parquet layout.
SILVER_NDVI_LEGACY_ARROW = pa.schema(
    [
        pa.field("cell_id", pa.int32(), nullable=False),
        pa.field("date", pa.date32(), nullable=False),
        pa.field("ndvi", pa.float32(), nullable=True),
        pa.field("valid_pixels", pa.uint8(), nullable=False),
        pa.field("total_pixels", pa.uint8(), nullable=False),
        pa.field("masked_pct", pa.float32(), nullable=False),
    ]
)

SILVER_NDVI_LEGACY_CONTRACT = _build_contract(
    name="silver/ndvi_legacy",
    arrow_schema=SILVER_NDVI_LEGACY_ARROW,
    columns={
        "cell_id": _col(pa.int32()),
        "date": _col(pa.date32(), checks=[date_bounds_check()]),
        "ndvi": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "valid_pixels": _col(pa.uint8()),
        "total_pixels": _col(pa.uint8()),
        "masked_pct": _col(
            pa.float32(),
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
    },
    primary_key=("cell_id", "date"),
    partition_keys=(),
    date_column="date",
    row_checks=((REASON_INVALID_PIXEL_COUNTS, _legacy_pixel_counts_ok),),
)

SILVER_WEATHER_ARROW = pa.schema(
    [
        pa.field("date", pa.date32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("tmax_c", pa.float32(), nullable=False),
        pa.field("tmin_c", pa.float32(), nullable=False),
        pa.field("tmean_c", pa.float32(), nullable=False),
        pa.field("precip_mm", pa.float32(), nullable=False),
        pa.field("et0_mm", pa.float32(), nullable=True),
        pa.field("vpd_kpa_max", pa.float32(), nullable=True),
    ]
)

SILVER_WEATHER_CONTRACT = _build_contract(
    name="silver/weather",
    arrow_schema=SILVER_WEATHER_ARROW,
    columns={
        "date": _col(pa.date32(), checks=[date_bounds_check()]),
        "year": _col(pa.int32(), checks=_year_checks()),
        "tmax_c": _col(
            pa.float32(),
            checks=[finite_check(), range_check(-60.0, 60.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "tmin_c": _col(
            pa.float32(),
            checks=[finite_check(), range_check(-60.0, 60.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "tmean_c": _col(
            pa.float32(),
            checks=[finite_check(), range_check(-60.0, 60.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "precip_mm": _col(
            pa.float32(),
            checks=[finite_check(), range_check(0.0, 1000.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "et0_mm": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 30.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "vpd_kpa_max": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 15.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
    },
    primary_key=("date",),
    partition_keys=("year",),
    date_column="date",
    row_checks=(
        (REASON_WEATHER_RANGE_VIOLATION, _ordered_pair_ok("tmin_c", "tmax_c")),
        (REASON_INVALID_DATE_RANGE, _date_year_matches_column("date", "year")),
    ),
)

SILVER_ORBITS_ARROW = pa.schema(
    [
        pa.field("date", pa.date32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("relative_orbit", pa.int16(), nullable=False),
        pa.field("orbit_label", pa.string(), nullable=False),
        pa.field("sensing_time_utc", pa.string(), nullable=True),
        pa.field("tile_mix", pa.string(), nullable=False),
        pa.field("n_tiles", pa.int16(), nullable=False),
        pa.field("cloud_cover", pa.float32(), nullable=True),
        pa.field("processing_baseline", pa.string(), nullable=True),
        pa.field("fetched_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

SILVER_ORBITS_CONTRACT = _build_contract(
    name="silver/orbits",
    arrow_schema=SILVER_ORBITS_ARROW,
    columns={
        "date": _col(pa.date32(), checks=[date_bounds_check()]),
        "year": _col(pa.int32(), checks=_year_checks()),
        "relative_orbit": _col(pa.int16(), checks=[range_check(1, 175, REASON_INVALID_COORDINATES)]),
        "orbit_label": _col(pa.string(), checks=[non_blank_string_check(REASON_INVALID_COORDINATES)]),
        "sensing_time_utc": _col(pa.string(), nullable=True),
        "tile_mix": _col(pa.string(), checks=[non_blank_string_check(REASON_INVALID_COORDINATES)]),
        "n_tiles": _col(pa.int16(), checks=[range_check(1, 20, REASON_INVALID_PIXEL_COUNTS)]),
        "cloud_cover": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_COORDINATES)],
        ),
        "processing_baseline": _col(pa.string(), nullable=True),
        "fetched_at_utc": _col(pa.timestamp("us", tz="UTC")),
    },
    primary_key=("date",),
    partition_keys=("year",),
    date_column="date",
    row_checks=((REASON_INVALID_DATE_RANGE, _date_year_matches_column("date", "year")),),
)

# ---------------------------------------------------------------------------
# Gold Layer
# ---------------------------------------------------------------------------

GOLD_WEEKLY_NDVI_ARROW = pa.schema(
    [
        pa.field("cell_id", pa.int32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("iso_week", pa.int16(), nullable=False),
        pa.field("zone", pa.string(), nullable=False),
        pa.field("week_start", pa.date32(), nullable=False),
        pa.field("ndvi_median", pa.float32(), nullable=True),
        pa.field("ndvi_mean", pa.float32(), nullable=True),
        pa.field("ndvi_std", pa.float32(), nullable=True),
        pa.field("ndvi_iqr", pa.float32(), nullable=True),
        pa.field("n_obs", pa.int16(), nullable=False),
        pa.field("masked_pct_mean", pa.float32(), nullable=True),
        pa.field("status", pa.string(), nullable=False),
        pa.field("orbit_mix", pa.string(), nullable=True),
        pa.field("n_orbits", pa.int16(), nullable=False),
    ]
)

GOLD_WEEKLY_NDVI_CONTRACT = _build_contract(
    name="gold/weekly_ndvi",
    arrow_schema=GOLD_WEEKLY_NDVI_ARROW,
    columns={
        "cell_id": _col(pa.int32()),
        "year": _col(pa.int32(), checks=_year_checks()),
        "iso_week": _col(pa.int16(), checks=_iso_week_checks()),
        "zone": _col(pa.string(), checks=[_zone_check()]),
        "week_start": _col(pa.date32(), checks=[date_bounds_check()]),
        "ndvi_median": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_mean": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_std": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 2.0, REASON_NDVI_OUT_OF_BOUNDS)],
        ),
        "ndvi_iqr": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 2.0, REASON_NDVI_OUT_OF_BOUNDS)],
        ),
        "n_obs": _col(pa.int16(), checks=[range_check(0, 7, REASON_INVALID_PIXEL_COUNTS)]),
        "masked_pct_mean": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
        "status": _col(pa.string(), checks=[_status_check(GOLD_WEEKLY_STATUSES)]),
        "orbit_mix": _col(pa.string(), nullable=True),
        "n_orbits": _col(pa.int16(), checks=[range_check(0, 7, REASON_INVALID_PIXEL_COUNTS)]),
    },
    primary_key=("cell_id", "year", "iso_week"),
    partition_keys=("year", "zone"),
    date_column="week_start",
    row_checks=(
        (REASON_STATUS_NDVI_MISMATCH, _status_matches_non_null("status", "ndvi_mean")),
        (REASON_INVALID_DATE_RANGE, _date_year_matches_column("week_start", "year")),
    ),
)

GOLD_NDVI_ANOMALY_ARROW = pa.schema(
    [
        pa.field("cell_id", pa.int32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("iso_week", pa.int16(), nullable=False),
        pa.field("zone", pa.string(), nullable=False),
        pa.field("week_start", pa.date32(), nullable=False),
        pa.field("ndvi_mean", pa.float32(), nullable=True),
        pa.field("baseline_median", pa.float32(), nullable=True),
        pa.field("baseline_mad", pa.float32(), nullable=True),
        pa.field("anomaly", pa.float32(), nullable=True),
        pa.field("robust_zscore", pa.float32(), nullable=True),
        pa.field("n_baseline_years", pa.int16(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
    ]
)

GOLD_NDVI_ANOMALY_CONTRACT = _build_contract(
    name="gold/ndvi_anomaly",
    arrow_schema=GOLD_NDVI_ANOMALY_ARROW,
    columns={
        "cell_id": _col(pa.int32()),
        "year": _col(pa.int32(), checks=_year_checks()),
        "iso_week": _col(pa.int16(), checks=_iso_week_checks()),
        "zone": _col(pa.string(), checks=[_zone_check()]),
        "week_start": _col(pa.date32(), checks=[date_bounds_check()]),
        "ndvi_mean": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "baseline_median": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "baseline_mad": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 2.0, REASON_NDVI_OUT_OF_BOUNDS)],
        ),
        "anomaly": _col(pa.float32(), nullable=True, checks=spectral_bounds_check(-2.0, 2.0)),
        "robust_zscore": _col(pa.float32(), nullable=True, checks=[finite_check()]),
        "n_baseline_years": _col(pa.int16(), checks=[range_check(0, 100, REASON_INVALID_DATE_RANGE)]),
        "status": _col(pa.string(), checks=[_status_check(GOLD_ANOMALY_STATUSES)]),
    },
    primary_key=("cell_id", "year", "iso_week"),
    partition_keys=("year", "zone"),
    date_column="week_start",
    row_checks=(
        (REASON_STATUS_NDVI_MISMATCH, _status_matches_non_null("status", "anomaly")),
        (REASON_INVALID_DATE_RANGE, _date_year_matches_column("week_start", "year")),
    ),
)

GOLD_WEEKLY_WEATHER_ARROW = pa.schema(
    [
        pa.field("year", pa.int32(), nullable=False),
        pa.field("iso_week", pa.int16(), nullable=False),
        pa.field("week_start", pa.date32(), nullable=False),
        pa.field("temp_max_mean_c", pa.float32(), nullable=False),
        pa.field("temp_max_max_c", pa.float32(), nullable=False),
        pa.field("temp_min_mean_c", pa.float32(), nullable=False),
        pa.field("precip_sum_mm", pa.float32(), nullable=False),
        pa.field("et0_sum_mm", pa.float32(), nullable=True),
        pa.field("vpd_kpa_max", pa.float32(), nullable=True),
        pa.field("heatwave_days", pa.int16(), nullable=False),
        pa.field("n_days", pa.int16(), nullable=False),
    ]
)

GOLD_WEEKLY_WEATHER_CONTRACT = _build_contract(
    name="gold/weekly_weather",
    arrow_schema=GOLD_WEEKLY_WEATHER_ARROW,
    columns={
        "year": _col(pa.int32(), checks=_year_checks()),
        "iso_week": _col(pa.int16(), checks=_iso_week_checks()),
        "week_start": _col(pa.date32(), checks=[date_bounds_check()]),
        "temp_max_mean_c": _col(
            pa.float32(),
            checks=[finite_check(), range_check(-60.0, 60.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "temp_max_max_c": _col(
            pa.float32(),
            checks=[finite_check(), range_check(-60.0, 60.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "temp_min_mean_c": _col(
            pa.float32(),
            checks=[finite_check(), range_check(-60.0, 60.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "precip_sum_mm": _col(
            pa.float32(),
            checks=[finite_check(), range_check(0.0, 5000.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "et0_sum_mm": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 250.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "vpd_kpa_max": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 15.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "heatwave_days": _col(pa.int16(), checks=[range_check(0, 7, REASON_WEATHER_RANGE_VIOLATION)]),
        "n_days": _col(pa.int16(), checks=[range_check(1, 7, REASON_WEATHER_RANGE_VIOLATION)]),
    },
    primary_key=("year", "iso_week"),
    partition_keys=("year",),
    date_column="week_start",
    row_checks=(
        (REASON_WEATHER_RANGE_VIOLATION, _ordered_pair_ok("temp_min_mean_c", "temp_max_mean_c")),
        (REASON_WEATHER_RANGE_VIOLATION, _ordered_pair_ok("temp_max_mean_c", "temp_max_max_c")),
        (REASON_WEATHER_RANGE_VIOLATION, _ordered_pair_ok("heatwave_days", "n_days")),
        (REASON_INVALID_DATE_RANGE, _date_year_matches_column("week_start", "year")),
    ),
)

GOLD_CROP_STRESS_FEATURES_ARROW = pa.schema(
    [
        pa.field("cell_id", pa.int32(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("iso_week", pa.int16(), nullable=False),
        pa.field("zone", pa.string(), nullable=False),
        pa.field("week_start", pa.date32(), nullable=False),
        pa.field("ndvi_mean", pa.float32(), nullable=True),
        pa.field("ndvi_lag_1w", pa.float32(), nullable=True),
        pa.field("ndvi_roll_2w", pa.float32(), nullable=True),
        pa.field("ndvi_roll_4w", pa.float32(), nullable=True),
        pa.field("ndvi_slope_2w", pa.float32(), nullable=True),
        pa.field("ndvi_slope_4w", pa.float32(), nullable=True),
        pa.field("anomaly_lag_1w", pa.float32(), nullable=True),
        pa.field("heatwave_days_2w", pa.int16(), nullable=True),
        pa.field("heatwave_days_4w", pa.int16(), nullable=True),
        pa.field("vpd_kpa_max_2w", pa.float32(), nullable=True),
        pa.field("et0_sum_2w_mm", pa.float32(), nullable=True),
        pa.field("cropland_share", pa.float32(), nullable=True),
        pa.field("is_cropland", pa.bool_(), nullable=True),
        pa.field("block_5km_id", pa.int32(), nullable=False),
        pa.field("lon", pa.float64(), nullable=False),
        pa.field("lat", pa.float64(), nullable=False),
    ]
)

GOLD_CROP_STRESS_FEATURES_CONTRACT = _build_contract(
    name="gold/crop_stress_features",
    arrow_schema=GOLD_CROP_STRESS_FEATURES_ARROW,
    columns={
        "cell_id": _col(pa.int32()),
        "year": _col(pa.int32(), checks=_year_checks()),
        "iso_week": _col(pa.int16(), checks=_iso_week_checks()),
        "zone": _col(pa.string(), checks=[_zone_check()]),
        "week_start": _col(pa.date32(), checks=[date_bounds_check()]),
        "ndvi_mean": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_lag_1w": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_roll_2w": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_roll_4w": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_slope_2w": _col(pa.float32(), nullable=True, checks=spectral_bounds_check(-2.0, 2.0)),
        "ndvi_slope_4w": _col(pa.float32(), nullable=True, checks=spectral_bounds_check(-2.0, 2.0)),
        "anomaly_lag_1w": _col(pa.float32(), nullable=True, checks=spectral_bounds_check(-2.0, 2.0)),
        "heatwave_days_2w": _col(
            pa.int16(),
            nullable=True,
            checks=[range_check(0, 14, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "heatwave_days_4w": _col(
            pa.int16(),
            nullable=True,
            checks=[range_check(0, 28, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "vpd_kpa_max_2w": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 15.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "et0_sum_2w_mm": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 500.0, REASON_WEATHER_RANGE_VIOLATION)],
        ),
        "cropland_share": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 1.0, REASON_INVALID_COORDINATES)],
        ),
        "is_cropland": _col(pa.bool_(), nullable=True),
        "block_5km_id": _col(pa.int32(), checks=[range_check(0, float("inf"), REASON_INVALID_COORDINATES)]),
        "lon": _col(
            pa.float64(),
            checks=[finite_check(), range_check(-180.0, 180.0, REASON_INVALID_COORDINATES)],
        ),
        "lat": _col(
            pa.float64(),
            checks=[finite_check(), range_check(-90.0, 90.0, REASON_INVALID_COORDINATES)],
        ),
    },
    primary_key=("cell_id", "year", "iso_week"),
    partition_keys=("year", "zone"),
    date_column="week_start",
    row_checks=((REASON_INVALID_DATE_RANGE, _date_year_matches_column("week_start", "year")),),
)

GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW = pa.schema(
    [
        pa.field("year", pa.int32(), nullable=False),
        pa.field("zone", pa.string(), nullable=False),
        pa.field("iso_week", pa.int16(), nullable=False),
        pa.field("is_cropland", pa.bool_(), nullable=False),
        pa.field("week_start", pa.date32(), nullable=False),
        pa.field("active_cells", pa.int32(), nullable=False),
        pa.field("total_cells", pa.int32(), nullable=False),
        pa.field("coverage_pct", pa.float32(), nullable=False),
        pa.field("ndvi_mean", pa.float32(), nullable=True),
        pa.field("ndvi_p10", pa.float32(), nullable=True),
        pa.field("ndvi_p50", pa.float32(), nullable=True),
        pa.field("ndvi_p90", pa.float32(), nullable=True),
        pa.field("stressed_cropland_pct", pa.float32(), nullable=True),
        pa.field("heatwave_days", pa.int16(), nullable=True),
    ]
)

GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT = _build_contract(
    name="gold/regional_seasonal_summary",
    arrow_schema=GOLD_REGIONAL_SEASONAL_SUMMARY_ARROW,
    columns={
        "year": _col(pa.int32(), checks=_year_checks()),
        "zone": _col(pa.string(), checks=[_zone_check()]),
        "iso_week": _col(pa.int16(), checks=_iso_week_checks()),
        "is_cropland": _col(pa.bool_()),
        "week_start": _col(pa.date32(), checks=[date_bounds_check()]),
        "active_cells": _col(pa.int32(), checks=[range_check(0, float("inf"), REASON_INVALID_PIXEL_COUNTS)]),
        "total_cells": _col(pa.int32(), checks=[range_check(0, float("inf"), REASON_INVALID_PIXEL_COUNTS)]),
        "coverage_pct": _col(
            pa.float32(),
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
        "ndvi_mean": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_p10": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_p50": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "ndvi_p90": _col(pa.float32(), nullable=True, checks=spectral_bounds_check()),
        "stressed_cropland_pct": _col(
            pa.float32(),
            nullable=True,
            checks=[finite_check(), range_check(0.0, 100.0, REASON_INVALID_PIXEL_COUNTS)],
        ),
        "heatwave_days": _col(
            pa.int16(),
            nullable=True,
            checks=[range_check(0, 7, REASON_WEATHER_RANGE_VIOLATION)],
        ),
    },
    primary_key=("year", "zone", "iso_week", "is_cropland"),
    partition_keys=("year",),
    date_column="week_start",
    row_checks=(
        (REASON_INVALID_PIXEL_COUNTS, _ordered_pair_ok("active_cells", "total_cells")),
        (REASON_INVALID_DATE_RANGE, _date_year_matches_column("week_start", "year")),
    ),
)


CONTRACTS: dict[str, TableContract] = {
    contract.name: contract
    for contract in (
        BRONZE_INGESTION_LOG_CONTRACT,
        SILVER_CELLS_CONTRACT,
        SILVER_NDVI_CONTRACT,
        SILVER_NDVI_LEGACY_CONTRACT,
        SILVER_WEATHER_CONTRACT,
        SILVER_ORBITS_CONTRACT,
        GOLD_WEEKLY_NDVI_CONTRACT,
        GOLD_NDVI_ANOMALY_CONTRACT,
        GOLD_WEEKLY_WEATHER_CONTRACT,
        GOLD_CROP_STRESS_FEATURES_CONTRACT,
        GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
    )
}


def get_contract(name: str) -> TableContract:
    """Return the versioned contract registered under ``name``."""
    try:
        return CONTRACTS[name]
    except KeyError as exc:
        available = ", ".join(sorted(CONTRACTS))
        raise KeyError(f"Unknown data contract {name!r}; expected one of: {available}") from exc
