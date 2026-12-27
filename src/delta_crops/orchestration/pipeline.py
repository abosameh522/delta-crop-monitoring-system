"""Four-task Prefect ELT pipeline and Bronze checksum verification logic.

This module is imported lazily from :mod:`delta_crops.orchestration.flow` so
flow decorators remain importable without an active run context. Tasks invoke
real CLI ``main()`` functions in-process and persist run records idempotently
into the Delta table ``audit/pipeline_runs``.
"""

from __future__ import annotations

import logging
import time
from datetime import date
from pathlib import Path
from typing import Any

from prefect import task

from delta_crops.config import Config, load_config
from delta_crops.contracts.audit import pipeline_runs_path
from delta_crops.gold.as_of import season_states
from delta_crops.orchestration.flow import (
    DEFAULT_RETRIES,
    DEFAULT_RETRY_DELAYS,
    ELT_FLOW_NAME,
    VALID_MODES,
    VERIFY_FLOW_NAME,
    PipelineError,
    TransientError,
    finish_run_record,
    in_progress_years,
    new_run_record,
    raise_for_exit_code,
    read_summary,
    retry_on_transient,
    scheduled_noop,
    summary_path,
)
from delta_crops.orchestration.steps import record_pipeline_run

logger = logging.getLogger(__name__)

_GOLD_COUNT_KEYS = ("built", "skipped", "rebuilt_due_to_input_change", "quarantined_rows", "failed")


def _cli_argv(data_dir: str, config_path: str | None, *rest: str) -> list[str]:
    """Build argv with global options before the subcommand."""
    argv = ["--data-dir", data_dir]
    if config_path:
        argv += ["--config", config_path]
    return argv + list(rest)


def _merge_gold_build_summary(target: dict[str, Any], year_summary: dict[str, Any], year: int) -> None:
    target["years"].append(year)
    tables = year_summary.get("tables") or {}
    for table_name, counts in tables.items():
        bucket = target["tables"].setdefault(table_name, {key: 0 for key in _GOLD_COUNT_KEYS})
        for key in _GOLD_COUNT_KEYS:
            bucket[key] += int(counts.get(key, 0) or 0)


def _make_tasks(retries: int, retry_delays: list[float]):
    """Build the four ELT tasks with the configured exit-code-3 retry budget."""
    retry_kwargs: dict[str, Any] = {
        "retries": retries,
        "retry_delay_seconds": retry_delays,
        "retry_condition_fn": retry_on_transient,
    }

    @task(name="ingest", **retry_kwargs)
    def ingest_task(
        data_dir: str,
        config_path: str | None,
        years: list[int],
        allow_partial_years: list[int],
        date_slice: str | None = None,
    ) -> dict[str, Any]:
        """Download missing Bronze assets and weather for the selected slice."""
        from delta_crops.ingestion import cli as ingest_cli

        result: dict[str, Any] = {
            "exit_code": 0,
            "new": 0,
            "skipped": 0,
            "bytes": 0,
            "failed": 0,
            "weather": {},
            "years": {},
        }
        if date_slice is not None:
            year = date.fromisoformat(date_slice).year
            path = summary_path(Path(data_dir), f"ingest_{date_slice}")
            argv = _cli_argv(
                data_dir,
                config_path,
                "ingest",
                "--start",
                date_slice,
                "--end",
                date_slice,
                "--no-checksum",
                "--summary-json",
                str(path),
            )
            if year in allow_partial_years:
                argv += ["--allow-partial-weather-year", str(year)]
            code = int(ingest_cli.main(argv))
            summary = read_summary(path)
            result["years"][str(year)] = {"exit_code": code, "date_slice": date_slice, **summary}
            for key in ("new", "skipped", "bytes", "failed"):
                result[key] += int(summary.get(key, 0) or 0)
            result["weather"].update(summary.get("weather", {}))
            if code != 0:
                result["exit_code"] = code
                raise_for_exit_code("ingest", code)
            return result

        for year in years:
            path = summary_path(Path(data_dir), f"ingest_{year}")
            argv = _cli_argv(
                data_dir,
                config_path,
                "ingest",
                "--year",
                str(year),
                "--no-checksum",
                "--summary-json",
                str(path),
            )
            if year in allow_partial_years:
                argv += ["--allow-partial-weather-year", str(year)]
            code = int(ingest_cli.main(argv))
            summary = read_summary(path)
            result["years"][str(year)] = {"exit_code": code, **summary}
            for key in ("new", "skipped", "bytes", "failed"):
                result[key] += int(summary.get(key, 0) or 0)
            result["weather"].update(summary.get("weather", {}))
            if code != 0:
                result["exit_code"] = code
                raise_for_exit_code("ingest", code)
        return result

    @task(name="silver", **retry_kwargs)
    def silver_task(
        data_dir: str,
        config_path: str | None,
        years: list[int],
        *,
        date_slice: str | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        """Transform Bronze windows into partitioned Silver NDVI Delta tables."""
        from delta_crops.transform import cli as transform_cli

        result: dict[str, Any] = {
            "exit_code": 0,
            "built": 0,
            "skipped": 0,
            "rebuilt_due_to_input_change": 0,
            "unfingerprinted": 0,
            "quarantined_rows": 0,
            "failed": 0,
            "years": {},
        }
        if date_slice is not None:
            year = date.fromisoformat(date_slice).year
            path = summary_path(Path(data_dir), f"silver_{date_slice}")
            argv = _cli_argv(
                data_dir,
                config_path,
                "date",
                "--date",
                date_slice,
                "--no-verify-checksum",
                "--summary-json",
                str(path),
            )
            if force:
                argv.append("--force")
            code = int(transform_cli.main(argv))
            summary = read_summary(path)
            result["years"][str(year)] = {"exit_code": code, "date_slice": date_slice, **summary}
            for key in (
                "built",
                "skipped",
                "rebuilt_due_to_input_change",
                "unfingerprinted",
                "quarantined_rows",
                "failed",
            ):
                result[key] += int(summary.get(key, 0) or 0)
            if code != 0:
                result["exit_code"] = code
                raise_for_exit_code("silver", code)
            return result

        for year in years:
            path = summary_path(Path(data_dir), f"silver_{year}")
            argv = _cli_argv(
                data_dir,
                config_path,
                "year",
                "--year",
                str(year),
                "--no-verify-checksum",
                "--summary-json",
                str(path),
            )
            if force:
                argv.append("--force")
            code = int(transform_cli.main(argv))
            summary = read_summary(path)
            result["years"][str(year)] = {"exit_code": code, **summary}
            for key in (
                "built",
                "skipped",
                "rebuilt_due_to_input_change",
                "unfingerprinted",
                "quarantined_rows",
                "failed",
            ):
                result[key] += int(summary.get(key, 0) or 0)
            if code != 0:
                result["exit_code"] = code
                raise_for_exit_code("silver", code)
        return result

    @task(name="quality", retries=0)
    def quality_task(data_dir: str, config_path: str | None) -> dict[str, Any]:
        """Run critical Silver quality checks and contract gates. Never retried."""
        from delta_crops.quality import cli as quality_cli

        path = summary_path(Path(data_dir), "quality")
        code = int(quality_cli.main(_cli_argv(data_dir, config_path, "--summary-json", str(path))))
        summary = read_summary(path)
        if code != 0:
            raise_for_exit_code("quality", code)
        return {"exit_code": code, **summary}

    @task(name="gold", **retry_kwargs)
    def gold_task(
        data_dir: str,
        config_path: str | None,
        years: list[int],
        *,
        force: bool = False,
    ) -> dict[str, Any]:
        """Build Gold Delta marts for the target years and run verification."""
        from delta_crops.gold import cli as gold_cli

        merged_build: dict[str, Any] = {
            "status": "ok",
            "years": [],
            "tables": {},
        }
        for year in years:
            build_path = summary_path(Path(data_dir), f"gold_build_{year}")
            argv = _cli_argv(
                data_dir,
                config_path,
                "build",
                "--year",
                str(year),
                "--summary-json",
                str(build_path),
            )
            if force:
                argv.append("--force")
            code = int(gold_cli.main(argv))
            build = read_summary(build_path)
            if code != 0:
                detail = build.get("error")
                if detail and code not in {3}:
                    raise PipelineError("gold", code, f"gold exited with code {code}: {detail}")
                raise_for_exit_code("gold", code)
            _merge_gold_build_summary(merged_build, build, year)

        verify_path = summary_path(Path(data_dir), "gold_verify")
        verify_code = int(gold_cli.main(_cli_argv(data_dir, config_path, "verify", "--summary-json", str(verify_path))))
        verify = read_summary(verify_path)
        if verify_code != 0:
            raise_for_exit_code("gold_verify", verify_code)
        return {
            "exit_code": 0,
            "build": merged_build,
            "verify": verify,
            "gold_verify": verify.get("status", "ok"),
        }

    return ingest_task, silver_task, quality_task, gold_task


def _record_as_of(root: Path, config: Config, years: list[int], override: str | None = None) -> dict[str, str | None]:
    if override is not None:
        return {str(year): override for year in years}
    states = season_states(root, config, years)
    return {str(year): (states[year].as_of.isoformat() if states[year].as_of else None) for year in years}


def _resolve_slice(
    root: Path,
    config: Config,
    *,
    years: list[int] | None,
    as_of: str | None,
    mode: str,
    reprocess_year: int | None,
    date_slice: str | None,
) -> tuple[list[int], str, str | None, str | None]:
    if mode not in VALID_MODES:
        raise ValueError(f"mode must be one of {sorted(VALID_MODES)}, got {mode!r}")

    validated_as_of: str | None = None
    if as_of is not None:
        validated_as_of = date.fromisoformat(as_of).isoformat()

    validated_date: str | None = None
    if date_slice is not None:
        parsed_slice = date.fromisoformat(date_slice)
        validated_date = parsed_slice.isoformat()

    resolved_mode = mode
    if reprocess_year is not None:
        resolved_years = [int(reprocess_year)]
        resolved_mode = "backfill"
    elif validated_date is not None and years is None:
        resolved_years = [date.fromisoformat(validated_date).year]
        resolved_mode = "backfill"
    elif years is not None:
        resolved_years = sorted({int(year) for year in years})
    elif mode == "backfill":
        resolved_years = list(config.seasons.years)
    else:
        resolved_years = in_progress_years(root, config)

    return resolved_years, resolved_mode, validated_as_of, validated_date


def run_pipeline(
    data_dir: str,
    config_path: str | None = None,
    years: list[int] | None = None,
    as_of: str | None = None,
    mode: str = "incremental",
    reprocess_year: int | None = None,
    date_slice: str | None = None,
    retries: int = DEFAULT_RETRIES,
    retry_delays: list[float] | None = None,
    scheduled: bool = True,
) -> dict[str, Any]:
    """Run ingest -> Silver -> quality -> Gold and log the outcome to ``audit/pipeline_runs``."""
    root = Path(data_dir)
    config = load_config(config_path)
    delays = list(retry_delays if retry_delays is not None else DEFAULT_RETRY_DELAYS)
    started = time.monotonic()

    selected_years, resolved_mode, validated_as_of, validated_date = _resolve_slice(
        root,
        config,
        years=years,
        as_of=as_of,
        mode=mode,
        reprocess_year=reprocess_year,
        date_slice=date_slice,
    )

    record = new_run_record(selected_years, config, flow_name=ELT_FLOW_NAME, mode=resolved_mode)
    record["scheduled"] = scheduled
    record["reprocess_year"] = reprocess_year
    record["date_slice"] = validated_date

    audit_path = str(pipeline_runs_path(root))

    if not selected_years:
        record["as_of"] = {}
        record["in_progress_year"] = None
        scheduled_noop(list(config.seasons.years), None)
        finish_run_record(record, "no_op", started)
        record_pipeline_run(root, record)
        logger.info("No configured season is in progress; scheduled run is a no-op.")
        return {
            "status": "no_op",
            "mode": resolved_mode,
            "years": [],
            "run_id": record["run_id"],
            "audit_table": audit_path,
            "record": record,
        }

    record["in_progress_year"] = selected_years[0] if scheduled else None
    force_slice = resolved_mode == "backfill"
    current = "ingest"
    try:
        record["as_of"] = _record_as_of(root, config, selected_years, override=validated_as_of)
        states = season_states(root, config, selected_years)
        allow_partial_years = [year for year in selected_years if not states[year].complete]

        ingest_task, silver_task, quality_task, gold_task = _make_tasks(retries, delays)
        record["tasks"]["ingest"] = {"status": "running", "exit_code": None}
        ingest = ingest_task(data_dir, config_path, selected_years, allow_partial_years, date_slice=validated_date)
        record["ingest"] = ingest
        record["tasks"]["ingest"] = {"status": "ok", "exit_code": 0}

        current = "silver"
        record["tasks"]["silver"] = {"status": "running", "exit_code": None}
        silver = silver_task(data_dir, config_path, selected_years, date_slice=validated_date, force=force_slice)
        record["silver"] = silver
        record["tasks"]["silver"] = {"status": "ok", "exit_code": 0}

        current = "quality"
        record["tasks"]["quality"] = {"status": "running", "exit_code": None}
        quality = quality_task(data_dir, config_path)
        record["quality"] = quality
        record["tasks"]["quality"] = {"status": "ok", "exit_code": 0}

        current = "gold"
        record["tasks"]["gold"] = {"status": "running", "exit_code": None}
        gold = gold_task(data_dir, config_path, selected_years, force=force_slice)
        record["gold"] = gold.get("build", {})
        record["gold_verify"] = gold.get("gold_verify", "ok")
        record["gold_verify_summary"] = gold.get("verify", {})
        record["tasks"]["gold"] = {"status": "ok", "exit_code": 0}

        finish_run_record(record, "ok", started)
        return {
            "status": "ok",
            "mode": resolved_mode,
            "years": selected_years,
            "date_slice": validated_date,
            "run_id": record["run_id"],
            "audit_table": audit_path,
            "record": record,
        }
    except (PipelineError, TransientError) as error:
        code = int(getattr(error, "exit_code", 3))
        record["tasks"][current] = {"status": "failed", "exit_code": code}
        finish_run_record(record, "failed", started, error_message=str(error))
        logger.error("Pipeline failed in %s (exit %s): %s", current, code, error)
        raise
    except Exception as error:  # noqa: BLE001 - record failed state, then re-raise
        record["tasks"][current] = {"status": "failed", "exit_code": 1}
        finish_run_record(record, "failed", started, error_message=f"{type(error).__name__}: {error}")
        logger.error("Pipeline failed in %s: %s: %s", current, type(error).__name__, error)
        raise
    finally:
        if record.get("finished_at_utc") is None:
            finish_run_record(record, record.get("status", "failed"), started)
        record_pipeline_run(root, record)


def run_verify(
    data_dir: str,
    config_path: str | None = None,
    years: list[int] | None = None,
) -> dict[str, Any]:
    """Weekly full-checksum Bronze verification logged to ``audit/pipeline_runs``."""
    from delta_crops.ingestion import cli as ingest_cli

    root = Path(data_dir)
    config = load_config(config_path)
    selected = list(years if years is not None else config.seasons.years)
    record = new_run_record(selected, config, flow_name=VERIFY_FLOW_NAME, mode="verify")
    record["scheduled"] = True
    record["as_of"] = _record_as_of(root, config, selected)
    started = time.monotonic()
    audit_path = str(pipeline_runs_path(root))
    try:
        for year in selected:
            code = int(ingest_cli.main(_cli_argv(data_dir, config_path, "verify", "--year", str(year))))
            record["bronze_verify_years"][str(year)] = {"exit_code": code}
            if code != 0:
                raise_for_exit_code("verify", code)
        record["bronze_verify"] = "ok"
        record["tasks"]["bronze_verify"] = {"status": "ok", "exit_code": 0}
        finish_run_record(record, "ok", started)
        return {
            "status": "ok",
            "years": selected,
            "run_id": record["run_id"],
            "audit_table": audit_path,
            "record": record,
        }
    except (PipelineError, TransientError) as error:
        code = int(getattr(error, "exit_code", 3))
        record["bronze_verify"] = "failed"
        record["tasks"]["bronze_verify"] = {"status": "failed", "exit_code": code}
        finish_run_record(record, "failed", started, error_message=str(error))
        logger.error("Weekly Bronze verify failed (exit %s): %s", code, error)
        raise
    except Exception as error:  # noqa: BLE001 - record failed state, then re-raise
        record["bronze_verify"] = "failed"
        record["tasks"]["bronze_verify"] = {"status": "failed", "exit_code": 1}
        finish_run_record(record, "failed", started, error_message=f"{type(error).__name__}: {error}")
        raise
    finally:
        if record.get("finished_at_utc") is None:
            finish_run_record(record, record.get("status", "failed"), started)
        record_pipeline_run(root, record)
