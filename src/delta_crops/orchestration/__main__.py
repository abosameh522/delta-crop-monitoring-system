"""CLI entry point for the ``delta-crop-lakehouse`` ELT and maintenance flows.

Usage::

    python -m delta_crops.orchestration [elt] [--year YYYY ...] [--date YYYY-MM-DD] [--mode incremental|backfill]
    python -m delta_crops.orchestration maintain [--retention-hours H] [--dry-run-vacuum]
"""

from __future__ import annotations

import argparse
import sys

from delta_crops.config import data_dir
from delta_crops.orchestration.flow import (
    DEFAULT_RETRIES,
    PipelineError,
    TransientError,
    lakehouse_elt_flow,
    lakehouse_maintenance_flow,
)


def _run_elt(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m delta_crops.orchestration", description=__doc__)
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--config", default=None)
    parser.add_argument("--year", type=int, action="append", dest="years", default=None)
    parser.add_argument("--reprocess-year", type=int, default=None)
    parser.add_argument("--date", dest="date_slice", default=None, help="single ISO date slice (YYYY-MM-DD)")
    parser.add_argument("--as-of", dest="as_of", default=None, help="explicit ISO observation cutoff (YYYY-MM-DD)")
    parser.add_argument("--mode", choices=("incremental", "backfill"), default="incremental")
    parser.add_argument("--retries", type=int, default=DEFAULT_RETRIES)
    parser.add_argument("--retry-delay", type=float, default=1.0, help="base exponential delay in seconds")
    args = parser.parse_args(argv)

    delays = [args.retry_delay * (2**attempt) for attempt in range(args.retries)]
    try:
        result = lakehouse_elt_flow(
            data_dir=str(args.data_dir or data_dir()),
            config_path=args.config,
            years=args.years,
            as_of=args.as_of,
            mode=args.mode,
            reprocess_year=args.reprocess_year,
            date_slice=args.date_slice,
            retries=args.retries,
            retry_delays=delays,
        )
    except (PipelineError, TransientError) as error:
        print(f"Pipeline run failed: {error}", file=sys.stderr)
        return int(getattr(error, "exit_code", 1))
    print(f"Pipeline run: {result['status']}")
    return 0 if result["status"] in {"ok", "no_op"} else 1


def _run_maintain(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m delta_crops.orchestration maintain")
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--config", default=None)
    parser.add_argument("--retention-hours", type=int, default=None)
    parser.add_argument("--dry-run-vacuum", action="store_true")
    parser.add_argument("--no-enforce-retention", action="store_true")
    parser.add_argument("--target-file-size", type=int, default=None)
    args = parser.parse_args(argv)

    try:
        result = lakehouse_maintenance_flow(
            data_dir=str(args.data_dir or data_dir()),
            config_path=args.config,
            retention_hours=args.retention_hours,
            dry_run_vacuum=args.dry_run_vacuum,
            enforce_retention_duration=not args.no_enforce_retention,
            target_file_size=args.target_file_size,
        )
    except Exception as error:  # noqa: BLE001
        print(f"Maintenance run failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    health = result.get("health", {})
    print(
        f"Maintenance run: {result['status']} "
        f"(tables={health.get('existing_table_count', 0)}, "
        f"active_files={health.get('total_active_files', 0)})"
    )
    return 0 if result["status"] == "ok" else 1


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] in {"maintain", "maintenance"}:
        return _run_maintain(args[1:])
    if args and args[0] == "elt":
        return _run_elt(args[1:])
    return _run_elt(args)


if __name__ == "__main__":
    raise SystemExit(main())
