#!/usr/bin/env bash
# Partitioned Delta Lake backfill runner using the delta-crop-lakehouse flow.
#
# Examples:
#   bash scripts/backfill.sh                    # backfill default years 2019-2023
#   bash scripts/backfill.sh 2021 2022          # backfill selected years
#   bash scripts/backfill.sh --date 2023-05-01  # backfill one ISO date slice
#   bash scripts/backfill.sh --with-maintenance # run OPTIMIZE/Z-ORDER/VACUUM after backfill
#   bash scripts/backfill.sh --maintain         # run maintenance flow only
#
# Re-running any slice is idempotent via Delta replaceWhere overwrites.
set -uo pipefail

cd "$(dirname "$0")/.." || exit 1

PYTHON_BIN="${PYTHON_BIN:-.venv/bin/python}"
DATA_DIR="${DELTA_CROPS_DATA_DIR:-data}"
CONFIG_ARGS=()
if [ -n "${DELTA_CROPS_CONFIG:-}" ]; then
  CONFIG_ARGS=(--config "$DELTA_CROPS_CONFIG")
fi

mkdir -p "${DATA_DIR}/_logs"

run_maintenance=0
maintenance_only=0
date_slice=""
years=()

while [ "$#" -gt 0 ]; do
  case "$1" in
    --date)
      if [ "$#" -lt 2 ]; then
        echo "error: --date requires an ISO date argument (YYYY-MM-DD)" >&2
        exit 2
      fi
      date_slice="$2"
      shift 2
      ;;
    --with-maintenance)
      run_maintenance=1
      shift
      ;;
    --maintain|--maintenance)
      maintenance_only=1
      shift
      ;;
    --)
      shift
      while [ "$#" -gt 0 ]; do
        years+=("$1")
        shift
      done
      ;;
    -h|--help)
      sed -n '2,11p' "$0"
      exit 0
      ;;
    *)
      years+=("$1")
      shift
      ;;
  esac
done

failed=0

if [ "$maintenance_only" -eq 0 ]; then
  if [ -n "$date_slice" ]; then
    echo "=== delta-crop-lakehouse backfill date=${date_slice} $(date -Is) ==="
    if ! "$PYTHON_BIN" -m delta_crops.orchestration elt \
        --data-dir "$DATA_DIR" "${CONFIG_ARGS[@]}" \
        --mode backfill --date "$date_slice" \
        2>&1 | tee "${DATA_DIR}/_logs/backfill_date_${date_slice}.log"; then
      echo "FAILED: date=${date_slice} (re-run the same command to retry)" >&2
      failed=1
    fi
  else
    if [ "${#years[@]}" -eq 0 ]; then
      years=(2019 2020 2021 2022 2023)
    fi
    for y in "${years[@]}"; do
      echo "=== delta-crop-lakehouse backfill year=${y} $(date -Is) ==="
      if ! "$PYTHON_BIN" -m delta_crops.orchestration elt \
          --data-dir "$DATA_DIR" "${CONFIG_ARGS[@]}" \
          --mode backfill --year "$y" \
          2>&1 | tee "${DATA_DIR}/_logs/backfill_${y}.log"; then
        echo "FAILED: year=${y} (re-run the same command to retry)" >&2
        failed=1
      fi
    done
  fi
fi

if [ "$maintenance_only" -eq 1 ] || [ "$run_maintenance" -eq 1 ]; then
  echo "=== delta-crop-lakehouse maintenance $(date -Is) ==="
  if ! "$PYTHON_BIN" -m delta_crops.orchestration maintain \
      --data-dir "$DATA_DIR" "${CONFIG_ARGS[@]}" \
      2>&1 | tee "${DATA_DIR}/_logs/maintenance.log"; then
    echo "FAILED: lakehouse maintenance" >&2
    failed=1
  fi
fi

echo "=== backfill script finished $(date -Is) (failed=$failed) ==="
exit "$failed"
