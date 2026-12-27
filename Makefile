.PHONY: setup sync lint format test verify-spill verify-pruning verify-e2e verify-regression verify-all docker-build docker-up docker-down docker-test hygiene

UV ?= uv
HOST_UID ?= 1000
HOST_GID ?= 1000
BASELINE ?= data/_regression/gold_before
DATA_DIR ?= data

setup: sync

sync:
	$(UV) sync --frozen --extra dev

lint:
	$(UV) run ruff check src tests scripts
	$(UV) run ruff format --check src tests scripts

format:
	$(UV) run ruff format src tests scripts

test:
	$(UV) run pytest --cov=delta_crops --cov-fail-under=85

verify-spill:
	$(UV) run python scripts/verify_out_of_core.py

verify-pruning:
	$(UV) run python scripts/verify_pruning.py

verify-e2e:
	$(UV) run python scripts/e2e_lakehouse.py

verify-regression:
	$(UV) run python scripts/gold_regression.py --baseline "$(BASELINE)" --data-dir "$(DATA_DIR)"

verify-all: lint test verify-spill verify-pruning verify-e2e

docker-build:
	HOST_UID=$(HOST_UID) HOST_GID=$(HOST_GID) docker compose build
	docker build --target test --build-arg UID=$(HOST_UID) --build-arg GID=$(HOST_GID) -t delta-crops:test .

docker-up:
	mkdir -p .prefect data
	HOST_UID=$(HOST_UID) HOST_GID=$(HOST_GID) docker compose up -d --build

docker-down:
	docker compose down

docker-test:
	docker build --target runtime --build-arg UID=$(HOST_UID) --build-arg GID=$(HOST_GID) -t delta-crops:local .
	docker build --target test --build-arg UID=$(HOST_UID) --build-arg GID=$(HOST_GID) -t delta-crops:test .
	docker run --rm --memory=2g --cpus=2 --network=none delta-crops:local python -c "import pyarrow as pa; from delta_crops.engine.delta_io import write_delta; from delta_crops.engine.duckdb_engine import open_duckdb; write_delta('/tmp/smoke_delta', pa.table({'id': [1, 2, 3], 'val': [0.1, 0.2, 0.3]}), mode='overwrite'); con = open_duckdb(memory_limit='256MB', threads=1, temp_directory='/tmp/duckdb_spill', auto_install_delta=False); row = con.execute(\"SELECT COUNT(*) FROM delta_scan('/tmp/smoke_delta')\").fetchall()[0]; con.close(); assert row == (3,), row; print('offline delta_scan ok:', row[0])"
	HOST_UID=$(HOST_UID) HOST_GID=$(HOST_GID) docker compose --profile test run --rm --no-deps tests

hygiene:
	@! rg -i -n '([p]hase[ _-]?[0-9]+[a-z]?|[t]ier[ _-]?[12]|\b([e]xecutor|[o]rchestrator|[a]rchitect)\b|[p]roduction-grade|[b]ulletproof|[f]lagship|[c]utting-edge|[z]ero-compromise|[p]ublication-grade|[e]nterprise-grade|[w]orld-class|[b]attle-tested|[n]ext-gen|[s]eamless)' --glob '!uv.lock' --glob '!.git/*' --glob '!.venv/*' .
	@! rg -i -n '(\.parquet\.[f]ingerprint\.json|[B]UILD_TASKS\.md|[B]UILD_RULES\.md|[P]ROGRESS\.md|[P]ROJECT\.md)' --glob '!uv.lock' --glob '!.git/*' --glob '!.venv/*' .
	@test -z "$$(find . -not -path './.git/*' -not -path './.venv/*' \( -iname '*[p]hase*' -o -iname '*[t]ier*' -o -iname '*[o]rchestrator*' -o -iname '[p]rogress.md' -o -iname '[p]roject.md' -o -iname '[b]uild_tasks.md' -o -iname '[b]uild_rules.md' \))"
	@echo "hygiene checks passed"
