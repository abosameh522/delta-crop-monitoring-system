"""Silver weather Delta table from Bronze Open-Meteo JSON.

One row per local day partitioned by ``year``; validated through
``SILVER_WEATHER_CONTRACT`` and committed per year via Delta ``replaceWhere``.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pyarrow as pa

from delta_crops.config import Config
from delta_crops.contracts.quarantine import enforce_contract
from delta_crops.contracts.schemas import SILVER_WEATHER_ARROW, SILVER_WEATHER_CONTRACT
from delta_crops.engine.delta_io import make_run_id, write_delta_replace_where

REQUIRED_COLUMNS = {
    "temperature_2m_max": "tmax_c",
    "temperature_2m_min": "tmin_c",
    "temperature_2m_mean": "tmean_c",
    "precipitation_sum": "precip_mm",
}
OPTIONAL_COLUMNS = {
    "et0_fao_evapotranspiration": "et0_mm",
    "vapour_pressure_deficit_max": "vpd_kpa_max",
}

WEATHER_SCHEMA = SILVER_WEATHER_ARROW


def weather_table_path(data_root: Path) -> Path:
    """Delta Lake table path for ``data/silver/weather``."""
    return data_root / "silver" / "weather"


def build_weather(
    config: Config,
    data_root: Path,
    *,
    years: list[int] | None = None,
    allow_partial: bool = False,
    run_id: str | None = None,
) -> int:
    """Read season years from Bronze JSON, validate, and commit ``silver/weather`` Delta."""
    selected_years = list(years or config.seasons.years)
    resolved_run_id = run_id or make_run_id()
    target = weather_table_path(data_root)
    total_written = 0

    for year in selected_years:
        path = data_root / "bronze" / "weather" / f"year={year}" / "open_meteo_daily.json"
        if not path.exists():
            raise FileNotFoundError(f"missing Bronze weather for {year}: {path}")
        payload = json.loads(path.read_text(encoding="utf-8"))
        daily = payload["daily"]
        rows: list[dict[str, object]] = []
        seen: set[date] = set()
        for index, day_str in enumerate(daily["time"]):
            parsed = date.fromisoformat(day_str)
            if parsed in seen:
                raise ValueError(f"duplicate weather date {parsed}")
            seen.add(parsed)
            row: dict[str, object] = {"date": parsed, "year": int(parsed.year)}
            for source_name, column in REQUIRED_COLUMNS.items():
                value = daily[source_name][index]
                if value is None:
                    raise ValueError(f"null {source_name} on {parsed}")
                row[column] = float(value)
            for source_name, column in OPTIONAL_COLUMNS.items():
                values = daily.get(source_name)
                if values is not None and index < len(values) and values[index] is not None:
                    row[column] = float(values[index])
                else:
                    row[column] = None
            rows.append(row)

        rows.sort(key=lambda r: r["date"])
        start, end = config.seasons.bounds(year)
        expected = (end - start).days + 1
        if not allow_partial and len(rows) != expected:
            raise ValueError(f"weather {year} has {len(rows)} days, expected {expected}")

        table = pa.Table.from_pylist(rows, schema=SILVER_WEATHER_ARROW)
        valid_table, _, _ = enforce_contract(
            table,
            SILVER_WEATHER_CONTRACT,
            data_root=data_root,
            run_id=resolved_run_id,
            year=year,
            partition_key=f"year={year}",
            max_quarantine_ratio=config.lakehouse.max_quarantine_ratio,
        )
        if valid_table.num_rows > 0:
            write_delta_replace_where(
                target,
                valid_table,
                predicate=f"year = {year}",
                partition_by=["year"],
                schema=SILVER_WEATHER_ARROW,
                run_id=resolved_run_id,
                contract_version=SILVER_WEATHER_CONTRACT.contract_version,
                metadata={"year": str(year)},
            )
            total_written += valid_table.num_rows
    return total_written
