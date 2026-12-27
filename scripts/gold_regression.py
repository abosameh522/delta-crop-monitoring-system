#!/usr/bin/env python3
"""Delta Lake Gold regression suite.

Compares all five Gold Delta Lake marts (``weekly_ndvi``, ``ndvi_anomaly``,
``weekly_weather``, ``crop_stress_features``, ``regional_seasonal_summary``)
via bounded-memory DuckDB ``delta_scan`` with deterministic schema validation,
row-count checks, composite primary-key uniqueness checks, and float tolerance
(``--rtol`` / ``--atol``).

Supports three modes:
  1. Direct comparison: ``--baseline <dir> --candidate <dir>``
  2. Delta Time Travel comparison: ``--baseline <dir> --baseline-version N [--candidate-version M]``
  3. Rebuild-from-Silver regression: ``--baseline <dir> --data-dir <lake_root>``
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable

from delta_crops.config import Config, load_config
from delta_crops.contracts.schemas import (
    GOLD_CROP_STRESS_FEATURES_CONTRACT,
    GOLD_NDVI_ANOMALY_CONTRACT,
    GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
    GOLD_WEEKLY_NDVI_CONTRACT,
    GOLD_WEEKLY_WEATHER_CONTRACT,
    TableContract,
)
from delta_crops.engine.delta_io import delta_scan_sql, is_delta_table, table_version
from delta_crops.engine.duckdb_engine import open_duckdb
from delta_crops.gold import anomaly, features, summary, weather, weekly

GOLD_CONTRACTS: dict[str, TableContract] = {
    "weekly_ndvi": GOLD_WEEKLY_NDVI_CONTRACT,
    "ndvi_anomaly": GOLD_NDVI_ANOMALY_CONTRACT,
    "weekly_weather": GOLD_WEEKLY_WEATHER_CONTRACT,
    "crop_stress_features": GOLD_CROP_STRESS_FEATURES_CONTRACT,
    "regional_seasonal_summary": GOLD_REGIONAL_SEASONAL_SUMMARY_CONTRACT,
}
DEFAULT_TABLES: tuple[str, ...] = tuple(GOLD_CONTRACTS.keys())
DEFAULT_RTOL = 1e-5
DEFAULT_ATOL = 1e-6


def _resolve_gold_table(root: Path, table_name: str) -> Path:
    """Resolve ``<root>/<table>`` or ``<root>/gold/<table>``."""
    direct = root / table_name
    if is_delta_table(direct):
        return direct
    nested = root / "gold" / table_name
    if is_delta_table(nested):
        return nested
    return direct


def _schema_fields(schema: pa.Schema) -> list[tuple[str, str]]:
    """Normalize schema to ``[(name, arrow_type_str)]`` (normalizing string_view -> string)."""
    fields: list[tuple[str, str]] = []
    for field in schema:
        dtype = pa.string() if pa.types.is_string_view(field.type) else field.type
        fields.append((field.name, str(dtype)))
    return fields


def _delta_schema(table_path: Path, version: int | None = None) -> pa.Schema:
    dt = DeltaTable(str(table_path.resolve()), version=version)
    return pa.schema(dt.schema().to_arrow())


def _year_where_clause(years: list[int] | None, alias: str = "") -> str:
    if not years:
        return ""
    prefix = f"{alias}." if alias else ""
    joined = ", ".join(str(int(year)) for year in years)
    return f"WHERE {prefix}year IN ({joined})"


def _compare_delta_table(
    con,
    *,
    table_name: str,
    contract: TableContract,
    baseline_path: Path,
    candidate_path: Path,
    baseline_version: int | None,
    candidate_version: int | None,
    years: list[int] | None,
    rtol: float,
    atol: float,
) -> dict[str, Any]:
    """Compare one Gold Delta table out-of-core in DuckDB SQL."""
    result: dict[str, Any] = {
        "table": table_name,
        "status": "failed",
        "baseline_path": str(baseline_path),
        "candidate_path": str(candidate_path),
        "baseline_version": baseline_version,
        "candidate_version": candidate_version,
        "schema_matches_contract": False,
        "schema_matches_baseline": False,
        "baseline_rows": 0,
        "candidate_rows": 0,
        "baseline_duplicate_keys": 0,
        "candidate_duplicate_keys": 0,
        "only_in_baseline": 0,
        "only_in_candidate": 0,
        "value_mismatches": 0,
        "max_float_abs_diff": 0.0,
        "errors": [],
    }

    if not is_delta_table(baseline_path):
        result["errors"].append(f"missing baseline Delta table: {baseline_path}")
        return result
    if not is_delta_table(candidate_path):
        result["errors"].append(f"missing candidate Delta table: {candidate_path}")
        return result

    resolved_base_ver = baseline_version if baseline_version is not None else table_version(baseline_path)
    resolved_cand_ver = candidate_version if candidate_version is not None else table_version(candidate_path)
    result["baseline_version"] = resolved_base_ver
    result["candidate_version"] = resolved_cand_ver

    expected_fields = _schema_fields(contract.arrow_schema)
    baseline_schema = _delta_schema(baseline_path, version=baseline_version)
    candidate_schema = _delta_schema(candidate_path, version=candidate_version)
    base_fields = _schema_fields(baseline_schema)
    cand_fields = _schema_fields(candidate_schema)

    result["schema_matches_contract"] = cand_fields == expected_fields
    result["schema_matches_baseline"] = cand_fields == base_fields
    if not result["schema_matches_contract"]:
        result["errors"].append(f"candidate schema {cand_fields} != contract {expected_fields}")
    if not result["schema_matches_baseline"]:
        result["errors"].append(f"candidate schema {cand_fields} != baseline {base_fields}")
    if result["errors"]:
        return result

    base_scan = delta_scan_sql(baseline_path, version=baseline_version)
    cand_scan = delta_scan_sql(candidate_path, version=candidate_version)
    where_sql = _year_where_clause(years)

    pk_cols = contract.primary_key
    pk_tuple = ", ".join(pk_cols)

    base_counts = con.execute(f"SELECT count(*), count(DISTINCT ({pk_tuple})) FROM {base_scan} {where_sql}").fetchall()[
        0
    ]
    cand_counts = con.execute(f"SELECT count(*), count(DISTINCT ({pk_tuple})) FROM {cand_scan} {where_sql}").fetchall()[
        0
    ]

    result["baseline_rows"] = int(base_counts[0])
    result["baseline_duplicate_keys"] = int(base_counts[0]) - int(base_counts[1])
    result["candidate_rows"] = int(cand_counts[0])
    result["candidate_duplicate_keys"] = int(cand_counts[0]) - int(cand_counts[1])

    if result["baseline_duplicate_keys"] != 0:
        result["errors"].append(f"baseline has {result['baseline_duplicate_keys']} duplicate primary keys")
    if result["candidate_duplicate_keys"] != 0:
        result["errors"].append(f"candidate has {result['candidate_duplicate_keys']} duplicate primary keys")
    if result["baseline_rows"] != result["candidate_rows"]:
        result["errors"].append(
            f"row count mismatch: baseline={result['baseline_rows']}, candidate={result['candidate_rows']}"
        )

    join_cond = " AND ".join(f"b.{col} = c.{col}" for col in pk_cols)
    first_pk = pk_cols[0]

    non_pk_fields = [f for f in contract.arrow_schema if f.name not in pk_cols]
    mismatch_clauses: list[str] = []
    float_diff_exprs: list[str] = []

    for field in non_pk_fields:
        col = field.name
        if pa.types.is_floating(field.type):
            mismatch_clauses.append(
                f"((b.{col} IS NULL) <> (c.{col} IS NULL) OR "
                f"(b.{col} IS NOT NULL AND c.{col} IS NOT NULL AND ("
                f"NOT isfinite(CAST(b.{col} AS DOUBLE)) OR NOT isfinite(CAST(c.{col} AS DOUBLE)) OR "
                f"abs(CAST(b.{col} AS DOUBLE) - CAST(c.{col} AS DOUBLE)) > "
                f"({float(atol)} + {float(rtol)} * abs(CAST(b.{col} AS DOUBLE))))))"
            )
            float_diff_exprs.append(
                f"coalesce(CASE WHEN b.{col} IS NOT NULL AND c.{col} IS NOT NULL "
                f"AND isfinite(CAST(b.{col} AS DOUBLE)) AND isfinite(CAST(c.{col} AS DOUBLE)) "
                f"THEN abs(CAST(b.{col} AS DOUBLE) - CAST(c.{col} AS DOUBLE)) ELSE 0.0 END, 0.0)"
            )
        else:
            mismatch_clauses.append(f"(b.{col} IS DISTINCT FROM c.{col})")

    any_mismatch_expr = " OR ".join(mismatch_clauses) if mismatch_clauses else "FALSE"
    if len(float_diff_exprs) > 1:
        row_max_diff_expr = f"greatest({', '.join(float_diff_exprs)})"
    elif len(float_diff_exprs) == 1:
        row_max_diff_expr = float_diff_exprs[0]
    else:
        row_max_diff_expr = "0.0"

    diff_sql = f"""
    WITH b AS (
        SELECT * FROM {base_scan} {where_sql}
    ),
    c AS (
        SELECT * FROM {cand_scan} {where_sql}
    )
    SELECT
        CAST(count(*) FILTER (WHERE c.{first_pk} IS NULL) AS BIGINT) AS only_in_baseline,
        CAST(count(*) FILTER (WHERE b.{first_pk} IS NULL) AS BIGINT) AS only_in_candidate,
        CAST(count(*) FILTER (
            WHERE b.{first_pk} IS NOT NULL AND c.{first_pk} IS NOT NULL AND ({any_mismatch_expr})
        ) AS BIGINT) AS value_mismatches,
        CAST(coalesce(max(
            CASE WHEN b.{first_pk} IS NOT NULL AND c.{first_pk} IS NOT NULL THEN {row_max_diff_expr} ELSE 0.0 END
        ), 0.0) AS DOUBLE) AS max_float_abs_diff
    FROM b
    FULL OUTER JOIN c ON {join_cond}
    """
    diff_row = con.execute(diff_sql).fetchall()[0]
    result["only_in_baseline"] = int(diff_row[0])
    result["only_in_candidate"] = int(diff_row[1])
    result["value_mismatches"] = int(diff_row[2])
    result["max_float_abs_diff"] = float(diff_row[3])
    result["differing_columns"] = []
    result["sample_key"] = None
    result["sample_diff"] = {}

    if result["only_in_baseline"] > 0:
        result["errors"].append(f"{result['only_in_baseline']} key(s) present only in baseline")
    if result["only_in_candidate"] > 0:
        result["errors"].append(f"{result['only_in_candidate']} key(s) present only in candidate")
    if result["value_mismatches"] > 0:
        diag = _collect_mismatch_sample(
            con,
            base_scan=base_scan,
            cand_scan=cand_scan,
            where_sql=where_sql,
            join_cond=join_cond,
            pk_cols=pk_cols,
            non_pk_fields=non_pk_fields,
            mismatch_clauses=mismatch_clauses,
        )
        result["differing_columns"] = diag["differing_columns"]
        result["sample_key"] = diag["sample_key"]
        result["sample_diff"] = diag["sample_diff"]
        cols_label = ", ".join(diag["differing_columns"]) if diag["differing_columns"] else "unknown"
        sample_msg = ""
        if diag["sample_key"] is not None and diag["sample_diff"]:
            first_col = diag["differing_columns"][0]
            pair = diag["sample_diff"][first_col]
            sample_msg = (
                f"; sample key={diag['sample_key']} {first_col}="
                f"(baseline={pair['baseline']!r}, candidate={pair['candidate']!r})"
            )
        result["errors"].append(
            f"{result['value_mismatches']} row(s) exceed tolerance (rtol={rtol}, atol={atol}, "
            f"max_abs_diff={result['max_float_abs_diff']:.3e}, differing_columns=[{cols_label}]{sample_msg})"
        )

    result["status"] = "passed" if not result["errors"] else "failed"
    return result


def _collect_mismatch_sample(
    con,
    *,
    base_scan: str,
    cand_scan: str,
    where_sql: str,
    join_cond: str,
    pk_cols: tuple[str, ...],
    non_pk_fields: list[pa.Field],
    mismatch_clauses: list[str],
) -> dict[str, Any]:
    """Identify differing column names and one sample ``(baseline, candidate)`` row."""
    count_exprs = [f"CAST(count(*) FILTER (WHERE {clause}) AS BIGINT)" for clause in mismatch_clauses]
    counts_sql = f"""
    WITH b AS (SELECT * FROM {base_scan} {where_sql}),
         c AS (SELECT * FROM {cand_scan} {where_sql})
    SELECT {", ".join(count_exprs)}
    FROM b
    JOIN c ON {join_cond}
    """
    counts_row = con.execute(counts_sql).fetchall()[0]
    differing_columns = [field.name for field, count in zip(non_pk_fields, counts_row) if int(count or 0) > 0]
    if not differing_columns:
        return {"differing_columns": [], "sample_key": None, "sample_diff": {}}

    any_mismatch = " OR ".join(mismatch_clauses)
    order_by = ", ".join(f"b.{col}" for col in pk_cols)
    pk_select = ", ".join(f"b.{col} AS __pk_{col}" for col in pk_cols)
    diff_select = ", ".join(f"b.{col} AS __b_{col}, c.{col} AS __c_{col}" for col in differing_columns)
    sample_sql = f"""
    WITH b AS (SELECT * FROM {base_scan} {where_sql}),
         c AS (SELECT * FROM {cand_scan} {where_sql})
    SELECT {pk_select}, {diff_select}
    FROM b
    JOIN c ON {join_cond}
    WHERE {any_mismatch}
    ORDER BY {order_by}
    LIMIT 1
    """
    sample_rows = con.execute(sample_sql).fetchall()
    if not sample_rows:
        return {"differing_columns": differing_columns, "sample_key": None, "sample_diff": {}}
    row = sample_rows[0]
    n_pk = len(pk_cols)
    sample_key = {col: row[idx] for idx, col in enumerate(pk_cols)}
    sample_diff = {}
    for offset, col in enumerate(differing_columns):
        sample_diff[col] = {
            "baseline": row[n_pk + offset * 2],
            "candidate": row[n_pk + offset * 2 + 1],
        }
    return {
        "differing_columns": differing_columns,
        "sample_key": sample_key,
        "sample_diff": sample_diff,
    }


def rebuild_gold(temp_root: Path, data_root: Path, years: list[int], config: Config) -> None:
    """Rebuild all five Gold Delta tables into ``temp_root/gold`` using read-only Silver.

    Builds ``weekly_ndvi`` across all configured seasons so leave-one-year-out
    anomaly baselines remain intact when comparing a single ``--years`` slice.
    """
    (temp_root / "silver").symlink_to((data_root / "silver").resolve(), target_is_directory=True)
    all_baseline_years = sorted(set(config.seasons.years) | set(years))
    weather.build_weekly_weather(temp_root, config, years, force=True)
    weekly.build_weekly_ndvi(temp_root, config, all_baseline_years, force=True)
    anomaly.build_anomaly(temp_root, config, years, force=True)
    features.build_crop_stress_features(temp_root, config, years, force=True)
    summary.build_regional_seasonal_summary(temp_root, config, years, force=True)


def run_regression(
    baseline_root: Path,
    *,
    candidate_root: Path | None = None,
    data_root: Path | None = None,
    config_path: Path | None = None,
    years: list[int] | None = None,
    tables: list[str] | None = None,
    baseline_version: int | None = None,
    candidate_version: int | None = None,
    rtol: float = DEFAULT_RTOL,
    atol: float = DEFAULT_ATOL,
    memory_limit: str | None = None,
    threads: int | None = None,
) -> dict[str, Any]:
    """Compare candidate Gold Delta tables against a baseline root or Delta version."""
    selected_tables = list(tables or DEFAULT_TABLES)
    unknown = [name for name in selected_tables if name not in GOLD_CONTRACTS]
    if unknown:
        raise ValueError(f"Unknown Gold table(s): {unknown}; expected subset of {list(DEFAULT_TABLES)}")

    config = load_config(config_path)
    resolved_memory = memory_limit or config.lakehouse.duckdb_memory_limit
    resolved_threads = threads or config.lakehouse.duckdb_threads

    started = time.perf_counter()
    build_seconds = 0.0
    mode = (
        "version_compare"
        if (baseline_version is not None and candidate_root is None)
        else ("direct_compare" if candidate_root is not None else "rebuild_compare")
    )

    with TemporaryDirectory(prefix="gold_regression_") as tmp:
        temp_root = Path(tmp)
        spill_dir = temp_root / "_tmp" / "duckdb"

        if mode == "version_compare":
            effective_candidate_root = baseline_root
        elif mode == "direct_compare":
            assert candidate_root is not None
            effective_candidate_root = candidate_root
        else:
            if data_root is None:
                raise ValueError("data_root is required when rebuilding Gold")
            rebuild_years = list(years or config.seasons.years)
            build_started = time.perf_counter()
            rebuild_gold(temp_root, data_root, rebuild_years, config)
            build_seconds = round(time.perf_counter() - build_started, 3)
            effective_candidate_root = temp_root / "gold"

        con = open_duckdb(
            memory_limit=resolved_memory,
            threads=resolved_threads,
            temp_directory=spill_dir,
            preserve_insertion_order=False,
            load_delta=True,
        )
        try:
            table_results: list[dict[str, Any]] = []
            for table_name in selected_tables:
                contract = GOLD_CONTRACTS[table_name]
                base_path = _resolve_gold_table(baseline_root, table_name)
                cand_path = _resolve_gold_table(effective_candidate_root, table_name)
                table_results.append(
                    _compare_delta_table(
                        con,
                        table_name=table_name,
                        contract=contract,
                        baseline_path=base_path,
                        candidate_path=cand_path,
                        baseline_version=baseline_version,
                        candidate_version=candidate_version,
                        years=years,
                        rtol=rtol,
                        atol=atol,
                    )
                )
        finally:
            con.close()

    failed_tables = [entry["table"] for entry in table_results if entry["status"] != "passed"]
    return {
        "status": "passed" if not failed_tables else "failed",
        "mode": mode,
        "baseline_root": str(baseline_root),
        "candidate_root": str(candidate_root) if candidate_root is not None else None,
        "data_root": str(data_root) if data_root is not None else None,
        "years": years,
        "tolerance": {"rtol": rtol, "atol": atol},
        "engine": {"memory_limit": resolved_memory, "threads": resolved_threads},
        "build_seconds": build_seconds,
        "total_seconds": round(time.perf_counter() - started, 3),
        "tables": table_results,
        "failed_tables": failed_tables,
    }


def _print_summary(report: dict[str, Any]) -> None:
    lines = [
        f"Gold Delta Regression ({report['mode']})",
        "=" * 84,
        f"Baseline: {report['baseline_root']} | "
        f"Tolerance: rtol={report['tolerance']['rtol']}, atol={report['tolerance']['atol']} | "
        f"DuckDB: {report['engine']['memory_limit']} ({report['engine']['threads']} threads)",
        "-" * 84,
        f"{'Table':<28} {'Base Rows':>10} {'Cand Rows':>10} {'Mismatches':>11} {'MaxDiff':>11} {'Status':>8}",
        "-" * 84,
    ]
    for entry in report["tables"]:
        mismatches = entry["only_in_baseline"] + entry["only_in_candidate"] + entry["value_mismatches"]
        lines.append(
            f"{entry['table']:<28} {entry['baseline_rows']:>10,} {entry['candidate_rows']:>10,} "
            f"{mismatches:>11,} {entry['max_float_abs_diff']:>11.2e} {entry['status'].upper():>8}"
        )
        for err in entry["errors"]:
            lines.append(f"  ERROR ({entry['table']}): {err}")
    lines.extend(
        [
            "-" * 84,
            f"Total time: {report['total_seconds']:.3f}s (build {report['build_seconds']:.3f}s) | "
            f"Status: {report['status'].upper()}",
            "=" * 84,
        ]
    )
    print("\n".join(lines))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline",
        "--snapshot",
        dest="baseline",
        type=Path,
        default=Path("data/_regression/gold_before"),
        help="Root of the baseline Gold Delta tables (or lake root containing gold/)",
    )
    parser.add_argument(
        "--candidate",
        type=Path,
        default=None,
        help="Optional root of pre-built candidate Gold Delta tables (skips rebuild)",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Root of the data lake used to rebuild candidate Gold when --candidate is omitted",
    )
    parser.add_argument("--config", type=Path, default=None, help="Optional path to aoi.yaml")
    parser.add_argument("--years", type=int, nargs="+", default=None, help="Optional subset of years to compare")
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        choices=list(DEFAULT_TABLES),
        help="Optional subset of Gold tables to compare (default: all 5)",
    )
    parser.add_argument(
        "--baseline-version",
        type=int,
        default=None,
        help="Optional Delta version for baseline reads (enables single-root Delta version comparison)",
    )
    parser.add_argument(
        "--candidate-version",
        type=int,
        default=None,
        help="Optional Delta version for candidate reads",
    )
    parser.add_argument(
        "--rtol", type=float, default=DEFAULT_RTOL, help=f"Float relative tolerance (default: {DEFAULT_RTOL})"
    )
    parser.add_argument(
        "--atol", type=float, default=DEFAULT_ATOL, help=f"Float absolute tolerance (default: {DEFAULT_ATOL})"
    )
    parser.add_argument("--memory-limit", type=str, default=None, help="Optional DuckDB memory_limit override")
    parser.add_argument("--threads", type=int, default=None, help="Optional DuckDB threads override")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional path to write structured JSON report")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    if not args.baseline.is_dir():
        print(f"Baseline root not found: {args.baseline}", file=sys.stderr)
        return 2
    if args.candidate is not None and not args.candidate.is_dir():
        print(f"Candidate root not found: {args.candidate}", file=sys.stderr)
        return 2
    if args.candidate is None and args.baseline_version is None and not args.data_dir.is_dir():
        print(f"Data dir not found: {args.data_dir}", file=sys.stderr)
        return 2

    report = run_regression(
        args.baseline,
        candidate_root=args.candidate,
        data_root=args.data_dir if (args.candidate is None and args.baseline_version is None) else None,
        config_path=args.config,
        years=args.years,
        tables=args.tables,
        baseline_version=args.baseline_version,
        candidate_version=args.candidate_version,
        rtol=args.rtol,
        atol=args.atol,
        memory_limit=args.memory_limit,
        threads=args.threads,
    )
    _print_summary(report)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
