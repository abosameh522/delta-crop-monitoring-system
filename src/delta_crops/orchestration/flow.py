"""Prefect 3 flows for partitioned Delta Lake ELT, verification, and maintenance.

Tasks call each CLI ``main()`` in-process so the exit code contract is kept
without per-task interpreter startup overhead. Only exit code 3
(``TransientFailure`` / :class:`TransientError`) is retryable. Codes 4, 10, 11,
1, and anything unexpected become :class:`PipelineError` and fail fast.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from prefect import flow, task

from delta_crops.config import Config
from delta_crops.contracts.schemas import CONTRACT_VERSION
from delta_crops.engine.delta_io import make_run_id
from delta_crops.errors import TransientFailure
from delta_crops.gold.as_of import season_states

logger = logging.getLogger(__name__)

ELT_FLOW_NAME = "delta-crop-lakehouse"
VERIFY_FLOW_NAME = "delta-crop-bronze-verify"
VALID_MODES = frozenset({"incremental", "backfill"})

#: The only CLI exit code a Prefect task retries.
RETRYABLE_EXIT_CODES = frozenset({3})

#: Documented non-retryable codes, kept explicit for run records and docs.
NON_RETRYABLE_EXIT_CODES = frozenset({1, 4, 10, 11})

DEFAULT_RETRIES = 3
DEFAULT_RETRY_DELAYS = [1.0, 2.0, 4.0]


class TransientError(RuntimeError):
    """Task-level transient failure: the only error Prefect retries."""

    exit_code = 3


class PipelineError(RuntimeError):
    """Non-retryable task failure carrying the CLI exit code."""

    def __init__(self, task_name: str, exit_code: int, message: str | None = None) -> None:
        self.task_name = task_name
        self.exit_code = exit_code
        super().__init__(message or f"{task_name} failed with exit code {exit_code}")


def retry_codes() -> set[int]:
    """CLI exit codes that make a task retry: exactly {3}."""
    return set(RETRYABLE_EXIT_CODES)


def raise_for_exit_code(task_name: str, code: int) -> None:
    """Translate a CLI exit code into the task retry contract."""
    if code == 0:
        return
    message = f"{task_name} exited with code {code}"
    if code in RETRYABLE_EXIT_CODES:
        raise TransientError(message)
    raise PipelineError(task_name, code, message)


def retry_on_transient(_task: Any, _task_run: Any, state: Any) -> bool:
    """Prefect ``retry_condition_fn``: retry only exit-code-3 transient failures."""
    error = getattr(state, "data", None)
    if isinstance(error, (TransientError, TransientFailure)):
        return True
    return isinstance(getattr(error, "__cause__", None), (TransientError, TransientFailure))


def summary_path(root: Path, name: str) -> Path:
    """Per-run scratch path for a CLI summary; removes stale files from prior attempts."""
    path = root / "_logs" / "task_summaries" / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)
    return path


def read_summary(path: Path) -> dict[str, Any]:
    """Read a CLI summary JSON; missing or corrupt files return an empty dict."""
    if not path.is_file():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_run_record(
    years: list[int],
    config: Config,
    *,
    flow_name: str = ELT_FLOW_NAME,
    mode: str = "incremental",
    run_id: str | None = None,
) -> dict[str, Any]:
    """Initialize one run record aligned with ``audit/pipeline_runs``."""
    started_at = _now()
    return {
        "run_id": run_id or make_run_id(),
        "year": int(years[0]) if years else datetime.now(timezone.utc).year,
        "flow_name": flow_name,
        "mode": mode,
        "status": "running",
        "started_at_utc": started_at,
        "finished_at_utc": None,
        "start_utc": started_at,
        "end_utc": None,
        "duration_s": None,
        "years": list(years),
        "as_of": {},
        "tasks": {},
        "ingest": {},
        "silver": {},
        "quality": {},
        "gold": {},
        "gold_verify": "not_run",
        "gold_verify_summary": {},
        "bronze_verify": "not_run",
        "bronze_verify_years": {},
        "config_name": config.name,
        "config": config.name,
        "contract_version": CONTRACT_VERSION,
        "error_message": None,
    }


def finish_run_record(
    record: dict[str, Any],
    status: str,
    started: float,
    *,
    error_message: str | None = None,
) -> dict[str, Any]:
    """Finalize a run record with finish timestamp, duration, status, and optional error."""
    finished_at = _now()
    record["finished_at_utc"] = finished_at
    record["end_utc"] = finished_at
    record["status"] = status
    record["duration_s"] = round(time.monotonic() - started, 3)
    if error_message is not None:
        record["error_message"] = error_message
    return record


@task(retries=0)
def scheduled_noop(years: list[int], in_progress_year: int | None) -> dict[str, Any]:
    """Explicit scheduled no-op when no configured season is in progress."""
    return {"status": "no_op", "years": years, "in_progress_year": in_progress_year}


def in_progress_years(root: Path, config: Config) -> list[int]:
    """Configured years whose season is incomplete per ``silver/weather``."""
    states = season_states(root, config, list(config.seasons.years))
    return [year for year in config.seasons.years if not states[year].complete]


@flow(name=ELT_FLOW_NAME)
def lakehouse_elt_flow(
    data_dir: str,
    config_path: str | None = None,
    years: list[int] | None = None,
    as_of: str | None = None,
    mode: str = "incremental",
    reprocess_year: int | None = None,
    date_slice: str | None = None,
    retries: int = DEFAULT_RETRIES,
    retry_delays: list[float] | None = None,
) -> dict[str, Any]:
    """Run the partitioned Delta Lake ELT flow (``incremental`` or ``backfill``)."""
    from delta_crops.orchestration.pipeline import run_pipeline

    return run_pipeline(
        data_dir=data_dir,
        config_path=config_path,
        years=years,
        as_of=as_of,
        mode=mode,
        reprocess_year=reprocess_year,
        date_slice=date_slice,
        retries=retries,
        retry_delays=retry_delays if retry_delays is not None else DEFAULT_RETRY_DELAYS,
        scheduled=mode == "incremental",
    )


@flow(name=ELT_FLOW_NAME)
def lakehouse_maintenance_flow(
    data_dir: str,
    config_path: str | None = None,
    retention_hours: int | None = None,
    dry_run_vacuum: bool = False,
    enforce_retention_duration: bool = True,
    target_file_size: int | None = None,
) -> dict[str, Any]:
    """Run Delta Lake ``OPTIMIZE``, ``Z-ORDER``, ``VACUUM``, and health summary checks."""
    from delta_crops.orchestration.maintenance import run_maintenance

    return run_maintenance(
        data_dir=data_dir,
        config_path=config_path,
        retention_hours=retention_hours,
        dry_run_vacuum=dry_run_vacuum,
        enforce_retention_duration=enforce_retention_duration,
        target_file_size=target_file_size,
    )


@flow(name=VERIFY_FLOW_NAME)
def weekly_verify_flow(
    data_dir: str,
    config_path: str | None = None,
    years: list[int] | None = None,
) -> dict[str, Any]:
    """Weekly full-checksum Bronze verification (separate from scheduled ingest)."""
    from delta_crops.orchestration.pipeline import run_verify

    return run_verify(data_dir=data_dir, config_path=config_path, years=years)
