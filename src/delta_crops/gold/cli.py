"""Command line entry point for the Gold Delta Lake layer.

python -m delta_crops.gold.cli gate        # NULL decomposition; stops if > cap
python -m delta_crops.gold.cli orbits      # silver/orbits Delta metadata table
python -m delta_crops.gold.cli weather     # gold/weekly_weather Delta table
python -m delta_crops.gold.cli weekly      # gold/weekly_ndvi Delta table
python -m delta_crops.gold.cli anomaly     # gold/ndvi_anomaly Delta table
python -m delta_crops.gold.cli features    # gold/crop_stress_features Delta mart
python -m delta_crops.gold.cli summary     # gold/regional_seasonal_summary Delta mart
python -m delta_crops.gold.cli build       # gate + all five Gold Delta marts
python -m delta_crops.gold.cli verify      # row counts, ranges, sample query
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from delta_crops.config import Config, data_dir, load_config, require_gold
from delta_crops.engine.delta_io import delta_scan_sql, is_delta_table
from delta_crops.engine.duckdb_engine import open_lakehouse_duckdb
from delta_crops.errors import SilverDateFailure, TransientFailure, WeeklyGateFailure, to_exit_code
from delta_crops.gold import anomaly, features, gate, orbits, summary, weather, weekly
from delta_crops.gold.queries import sample_query
from delta_crops.gold.weekly import (
    anomaly_table_path,
    features_table_path,
    summary_table_path,
    weather_table_path_gold,
    weekly_table_path,
)


def _years(args: argparse.Namespace, config: Config) -> list[int]:
    return [args.year] if getattr(args, "year", None) else list(config.seasons.years)


def _write_summary(path: Path | None, payload: dict) -> None:
    """Write a machine-readable Gold summary atomically; the flow reads it."""
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    tmp.replace(path)


def _table_counts(table_summary: dict) -> dict:
    """Keep only the fields the run log needs from one Gold table summary."""
    return {
        key: table_summary.get(key, 0)
        for key in ("built", "skipped", "rebuilt_due_to_input_change", "quarantined_rows", "failed")
    }


def cmd_gate(args: argparse.Namespace, config: Config, root: Path) -> int:
    report = gate.weekly_gate(root, config)
    print(gate.format_gate_table(report))
    print(f"\nreport: {report['report_path']}")
    for row in report["seasons"]:
        print(f"{row['year']} NULL cell-dates: {row['null_cell_dates']}")
    return 0


def cmd_orbits(args: argparse.Namespace, config: Config, root: Path) -> int:
    path = orbits.build_orbit_cache(root, config, _years(args, config), force=args.refresh)
    print(f"silver/orbits: {path}")
    if args.diagnose:
        result = orbits.cropland_orbit_diagnostic(root, config, path)
        print(orbits.format_orbit_diagnostic(result))
        directory = root / "gold" / "_reports"
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / "orbit_diagnostic.json"
        target.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(f"\ndiagnostic: {target}")
    return 0


def cmd_weekly(args: argparse.Namespace, config: Config, root: Path) -> int:
    try:
        result = weekly.build_weekly_ndvi(root, config, _years(args, config), force=args.force)
    except TransientFailure:
        raise
    except SilverDateFailure:
        return 4
    except Exception as exc:  # noqa: BLE001
        return to_exit_code(exc)
    print(json.dumps(result, indent=2, default=str))
    return 0


def cmd_anomaly(args: argparse.Namespace, config: Config, root: Path) -> int:
    try:
        result = anomaly.build_anomaly(root, config, _years(args, config), force=args.force)
    except TransientFailure:
        raise
    except SilverDateFailure:
        return 4
    except Exception as exc:  # noqa: BLE001
        return to_exit_code(exc)
    print(json.dumps(result, indent=2, default=str))
    return 0


def cmd_weather(args: argparse.Namespace, config: Config, root: Path) -> int:
    try:
        result = weather.build_weekly_weather(root, config, _years(args, config), force=args.force)
    except TransientFailure:
        raise
    except SilverDateFailure:
        return 4
    except Exception as exc:  # noqa: BLE001
        return to_exit_code(exc)
    print(json.dumps(result, indent=2, default=str))
    return 0


def cmd_features(args: argparse.Namespace, config: Config, root: Path) -> int:
    try:
        result = features.build_crop_stress_features(root, config, _years(args, config), force=args.force)
    except TransientFailure:
        raise
    except SilverDateFailure:
        return 4
    except Exception as exc:  # noqa: BLE001
        return to_exit_code(exc)
    print(json.dumps(result, indent=2, default=str))
    return 0


def cmd_summary(args: argparse.Namespace, config: Config, root: Path) -> int:
    try:
        result = summary.build_regional_seasonal_summary(root, config, _years(args, config), force=args.force)
    except TransientFailure:
        raise
    except SilverDateFailure:
        return 4
    except Exception as exc:  # noqa: BLE001
        return to_exit_code(exc)
    print(json.dumps(result, indent=2, default=str))
    return 0


def cmd_build(args: argparse.Namespace, config: Config, root: Path) -> int:
    require_gold(config)
    selected_years = _years(args, config)
    payload: dict = {"status": "running", "tables": {}, "years": selected_years}
    try:
        try:
            report = gate.weekly_gate(root, config)
        except TransientFailure:
            payload["status"] = "failed"
            raise
        except gate.WeeklyGateFailure as error:
            print(str(error))
            payload["status"] = "failed"
            payload["error"] = str(error)
            return 11
        print(gate.format_gate_table(report))
        orbits_dir = orbits.orbits_table_path(root)
        if not is_delta_table(orbits_dir):
            print(f"silver/orbits missing, building: {orbits.build_orbit_cache(root, config)}")
        try:
            weather_summary = weather.build_weekly_weather(root, config, selected_years, force=args.force)
            print(json.dumps(weather_summary, indent=2, default=str))
            weekly_summary = weekly.build_weekly_ndvi(root, config, selected_years, force=args.force)
            print(json.dumps(weekly_summary, indent=2, default=str))
            anomaly_summary = anomaly.build_anomaly(root, config, selected_years, force=args.force)
            print(json.dumps(anomaly_summary, indent=2, default=str))
            features_summary = features.build_crop_stress_features(root, config, selected_years, force=args.force)
            print(json.dumps(features_summary, indent=2, default=str))
            regional_summary = summary.build_regional_seasonal_summary(root, config, selected_years, force=args.force)
            print(json.dumps(regional_summary, indent=2, default=str))
        except TransientFailure:
            payload["status"] = "failed"
            raise
        except SilverDateFailure as exc:
            payload["status"] = "failed"
            payload["error"] = f"SilverDateFailure: {exc}"
            return 4
        except Exception as exc:  # noqa: BLE001
            payload["status"] = "failed"
            payload["error"] = f"{type(exc).__name__}: {exc}"
            return to_exit_code(exc)
        payload["tables"] = {
            "weekly_weather": _table_counts(weather_summary),
            "weekly_ndvi": _table_counts(weekly_summary),
            "ndvi_anomaly": _table_counts(anomaly_summary),
            "crop_stress_features": _table_counts(features_summary),
            "regional_seasonal_summary": _table_counts(regional_summary),
        }
        payload["status"] = "ok"
        return 0
    finally:
        _write_summary(getattr(args, "summary_json", None), payload)


def cmd_verify(args: argparse.Namespace, config: Config, root: Path) -> int:
    require_gold(config)
    con = open_lakehouse_duckdb(config, root, load_delta=True)
    payload: dict = {"status": "running", "years": {}}
    try:
        weekly_scan = delta_scan_sql(weekly_table_path(root))
        anomaly_scan = delta_scan_sql(anomaly_table_path(root))
        weather_scan = delta_scan_sql(weather_table_path_gold(root))
        has_features = is_delta_table(features_table_path(root))
        has_summary = is_delta_table(summary_table_path(root))
        features_scan = delta_scan_sql(features_table_path(root)) if has_features else None
        summary_scan = delta_scan_sql(summary_table_path(root)) if has_summary else None

        for year in config.seasons.years:
            row = con.execute(
                f"SELECT count(*), count(DISTINCT (cell_id, week_start)),"
                f" min(ndvi_mean), max(ndvi_mean),"
                f" count(*) FILTER (WHERE status = 'ok'),"
                f" count(*) FILTER (WHERE status = 'insufficient_observations'),"
                f" count(*) FILTER (WHERE status = 'too_cloudy'),"
                f" count(DISTINCT week_start),"
                f" count(*) FILTER (WHERE status <> 'ok' AND ndvi_mean IS NOT NULL),"
                f" count(*) FILTER (WHERE status = 'ok' AND ndvi_mean IS NULL),"
                f" count(*) FILTER (WHERE n_obs < 2 AND status NOT IN ('insufficient_observations', 'not_yet_observed'))"
                f" FROM {weekly_scan} WHERE year = {int(year)}"
            ).fetchall()[0]
            anomaly_row = con.execute(
                f"SELECT count(*), count(DISTINCT (cell_id, week_start)),"
                f" min(baseline_median), max(baseline_median), min(anomaly), max(anomaly),"
                f" count(*) FILTER (WHERE status = 'no_baseline'),"
                f" count(*) FILTER (WHERE status = 'ok' AND (anomaly IS NULL OR (robust_zscore IS NULL"
                f"   AND baseline_mad > 0)))"
                f" FROM {anomaly_scan} WHERE year = {int(year)}"
            ).fetchall()[0]
            weather_rows = con.execute(
                f"SELECT count(*), sum(heatwave_days) FROM {weather_scan} WHERE year = {int(year)}"
            ).fetchall()[0]
            feature_rows = (
                int(con.execute(f"SELECT count(*) FROM {features_scan} WHERE year = {int(year)}").fetchall()[0][0])
                if features_scan is not None
                else 0
            )
            summary_rows = (
                int(con.execute(f"SELECT count(*) FROM {summary_scan} WHERE year = {int(year)}").fetchall()[0][0])
                if summary_scan is not None
                else 0
            )
            print(
                f"{year} weekly: rows={row[0]:,} keys={row[1]:,} ndvi=[{row[2]}, {row[3]}]"
                f" ok={row[4]:,} insuff={row[5]:,} cloudy={row[6]:,} weeks={row[7]}"
                f" bad_null={row[8]} bad_ok={row[9]} bad_insuff={row[10]}"
            )
            print(
                f"{year} anomaly: rows={anomaly_row[0]:,} keys={anomaly_row[1]:,}"
                f" baseline=[{anomaly_row[2]}, {anomaly_row[3]}]"
                f" anomaly=[{anomaly_row[4]}, {anomaly_row[5]}] no_baseline={anomaly_row[6]:,}"
                f" ok_without_anomaly={anomaly_row[7]}"
            )
            print(
                f"{year} weather: rows={weather_rows[0]} heatwave_days={weather_rows[1]}"
                f" features={feature_rows:,} summary={summary_rows:,}"
            )
            payload["years"][str(year)] = {
                "weekly_rows": int(row[0]),
                "weekly_keys": int(row[1]),
                "anomaly_rows": int(anomaly_row[0]),
                "weather_rows": int(weather_rows[0]),
                "feature_rows": feature_rows,
                "summary_rows": summary_rows,
            }
        started = time.perf_counter()
        frame = con.execute(sample_query(root, config.seasons.focus)).df()
        seconds = time.perf_counter() - started
        print(f"\nsample query: {len(frame)} rows in {seconds:.3f} s")
        print(frame.to_string(index=False))
        payload["status"] = "ok"
        payload["sample_query_rows"] = len(frame)
        payload["sample_query_seconds"] = round(seconds, 3)
    finally:
        con.close()
        _write_summary(getattr(args, "summary_json", None), payload)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--config", type=Path, default=None)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("gate", "orbits", "weather", "weekly", "anomaly", "features", "summary", "build", "verify"):
        command = sub.add_parser(name)
        command.add_argument("--year", type=int, default=None)
        command.add_argument("--force", action="store_true")
        command.add_argument("--summary-json", type=Path, default=None, help="write a machine-readable Gold summary")
        if name == "orbits":
            command.add_argument("--refresh", action="store_true")
            command.add_argument("--diagnose", action="store_true")
    args = parser.parse_args(argv)
    root = args.data_dir or data_dir()
    config = load_config(args.config)
    handler = {
        "gate": cmd_gate,
        "orbits": cmd_orbits,
        "weather": cmd_weather,
        "weekly": cmd_weekly,
        "anomaly": cmd_anomaly,
        "features": cmd_features,
        "summary": cmd_summary,
        "build": cmd_build,
        "verify": cmd_verify,
    }[args.command]
    try:
        return handler(args, config, root)
    except WeeklyGateFailure as error:
        print(str(error))
        return 11
    except TransientFailure as error:
        print(f"Transient failure: {error}")
        return 3
    except SilverDateFailure:
        return 4
    except Exception as exc:  # noqa: BLE001
        return to_exit_code(exc)


if __name__ == "__main__":
    raise SystemExit(main())
