"""Serve the Prefect 3 lakehouse ELT and maintenance deployments.

Served deployments require a running Prefect server (``PREFECT_API_URL``)
because an ephemeral API does not run the scheduler service. Re-registering on
container start is idempotent (Prefect upserts each deployment by name).
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

from delta_crops.config import data_dir
from delta_crops.orchestration.flow import lakehouse_elt_flow, lakehouse_maintenance_flow

DEPLOYMENT_NAME = "scheduled-elt"
MAINTENANCE_DEPLOYMENT_NAME = "weekly-maintenance"
SCHEDULE_DAYS = 5
MAINTENANCE_SCHEDULE_DAYS = 7
GLOBAL_LIMIT = 1


def require_api_url() -> str:
    """Return PREFECT_API_URL or fail fast with the reason it is required."""
    api = os.environ.get("PREFECT_API_URL", "").strip()
    if not api:
        raise SystemExit(
            "PREFECT_API_URL must point at a running Prefect server. An ephemeral "
            "API does not run the scheduler, so a served deployment would never fire."
        )
    return api


def deployment_options(
    data_root: str | Path | None = None,
    config_path: str | None = None,
) -> dict[str, Any]:
    """Keyword arguments for ``lakehouse_elt_flow.serve`` (deployment ``delta-crop-lakehouse/scheduled-elt``)."""
    return {
        "name": DEPLOYMENT_NAME,
        "interval": timedelta(days=SCHEDULE_DAYS),
        "global_limit": GLOBAL_LIMIT,
        # Pause the schedule when the runner is stopped; resume on the next start.
        "pause_on_shutdown": True,
        "parameters": {
            "data_dir": str(data_root or data_dir()),
            "config_path": config_path,
        },
        "tags": ["scheduled", "elt"],
    }


def maintenance_deployment_options(
    data_root: str | Path | None = None,
    config_path: str | None = None,
) -> dict[str, Any]:
    """Keyword arguments for ``lakehouse_maintenance_flow.serve`` (``delta-crop-lakehouse/weekly-maintenance``)."""
    return {
        "name": MAINTENANCE_DEPLOYMENT_NAME,
        "interval": timedelta(days=MAINTENANCE_SCHEDULE_DAYS),
        "global_limit": GLOBAL_LIMIT,
        "pause_on_shutdown": True,
        "parameters": {
            "data_dir": str(data_root or data_dir()),
            "config_path": config_path,
        },
        "tags": ["scheduled", "maintenance"],
    }


def serve(
    data_root: str | Path | None = None,
    config_path: str | None = None,
    *,
    include_maintenance: bool = False,
    **overrides: Any,
) -> None:
    """Register the ELT deployment (and optionally maintenance) and block on schedule."""
    api_url = require_api_url()
    options = deployment_options(data_root, config_path)
    options.update(overrides)
    if include_maintenance:
        from prefect import serve as prefect_serve

        maint_options = maintenance_deployment_options(data_root, config_path)
        print(
            f"serving {options['name']} (every {SCHEDULE_DAYS}d) and {maint_options['name']} "
            f"(every {MAINTENANCE_SCHEDULE_DAYS}d) against {api_url}, "
            f"data_dir={options['parameters']['data_dir']}",
            flush=True,
        )
        prefect_serve(
            lakehouse_elt_flow.to_deployment(**options),
            lakehouse_maintenance_flow.to_deployment(**maint_options),
        )
        return

    print(
        f"serving {options['name']} against {api_url}: every {SCHEDULE_DAYS} days, "
        f"global_limit={options['global_limit']}, data_dir={options['parameters']['data_dir']}",
        flush=True,
    )
    lakehouse_elt_flow.serve(**options)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-dir",
        default=None,
        help="data lake root (default: $DELTA_CROPS_DATA_DIR or ./data)",
    )
    parser.add_argument("--config", default=None, help="AOI config path")
    parser.add_argument(
        "--with-maintenance",
        action="store_true",
        help="also register and serve the weekly-maintenance deployment",
    )
    args = parser.parse_args(argv)
    try:
        serve(args.data_dir, args.config, include_maintenance=args.with_maintenance)
    except KeyboardInterrupt:
        print("stopped", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
