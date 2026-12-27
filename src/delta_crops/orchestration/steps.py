"""Shared orchestration helpers backed by Delta Lake audit tables."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

from delta_crops.contracts.audit import write_pipeline_run
from delta_crops.engine.delta_io import make_run_id


def record_pipeline_run(root: Path, record: Mapping[str, Any]) -> int:
    """Idempotently persist one pipeline run record into ``audit/pipeline_runs``."""
    payload = dict(record)
    if not payload.get("run_id"):
        payload["run_id"] = make_run_id()
    return write_pipeline_run(root, payload)


def is_complete_season(year: int, season_end: date, as_of: date, weather_dates: set[date], start: date) -> bool:
    """Return True when ``as_of`` has passed ``season_end`` with every daily weather record present."""
    del year
    return as_of >= season_end and len(weather_dates) == (season_end - start).days + 1


def week_status(week_start: date, as_of: date) -> str:
    """Classify an ISO week as ``evaluated`` or ``not_yet_observed`` relative to ``as_of``."""
    return "evaluated" if week_start.toordinal() + 6 <= as_of.toordinal() else "not_yet_observed"
