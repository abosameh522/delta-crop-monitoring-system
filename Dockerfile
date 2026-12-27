# syntax=docker/dockerfile:1
# Two shipped targets: `runtime` (default) and `test` (adds dev dependencies).
# The runtime image never carries test code or dev tools.

# ---------------------------------------------------------------- base ----
FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7 AS base

# Host uid/gid so the container user owns bind-mounted data/ and .prefect/.
ARG UID=1000
ARG GID=1000

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv \
    DELTA_CROPS_DUCKDB_EXTENSION_DIR=/app/.duckdb/extensions \
    DUCKDB_EXTENSION_DIRECTORY=/app/.duckdb/extensions

# Runtime shared libraries required by rasterio, pyarrow, and duckdb wheels.
# ca-certificates supports HTTPS calls to Earth Search STAC and Open-Meteo.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libexpat1 libgomp1 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.13.9@sha256:d3b601f0c7b118bc1753febf7c41cc80981df678445e0254284eecf84db79a7d /uv /uvx /bin/

RUN groupadd --gid "${GID}" app \
 && useradd --uid "${UID}" --gid "${GID}" --create-home --shell /usr/sbin/nologin app

WORKDIR /app

# ------------------------------------------------------------- runtime ----
FROM base AS runtime

# Install locked dependencies before copying source so edits reuse this layer.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
COPY config ./config

RUN uv sync --frozen --no-dev \
 && mkdir -p /app/data /var/lib/prefect /app/.duckdb/extensions /tmp/duckdb_spill \
 && /app/.venv/bin/python -c "\
import duckdb; \
con = duckdb.connect(':memory:', config={'extension_directory': '/app/.duckdb/extensions'}); \
con.execute('INSTALL delta'); \
con.execute('LOAD delta'); \
con.close()" \
 && /app/.venv/bin/python -c "\
import duckdb; \
con = duckdb.connect(':memory:', config={'extension_directory': '/app/.duckdb/extensions', 'autoinstall_known_extensions': 'false'}); \
con.execute(\"SET extension_directories = ['/app/.duckdb/extensions']\"); \
con.execute('LOAD delta'); \
con.close()" \
 && chown -R app:app /app /var/lib/prefect /tmp/duckdb_spill

ENV PATH=/app/.venv/bin:$PATH \
    DELTA_CROPS_DUCKDB_TEMP_DIR=/tmp/duckdb_spill

USER app

HEALTHCHECK --interval=60s --timeout=10s --start-period=60s --retries=3 \
  CMD ["python", "-m", "delta_crops.orchestration.healthcheck", \
       "--api-url", "http://server:4200/api", \
       "--deployment", "delta-crop-lakehouse/scheduled-elt"]

# No ENTRYPOINT so `docker compose run ... python -m ...` reaches venv python directly.
CMD ["python", "-m", "delta_crops.orchestration.serve"]

# ---------------------------------------------------------------- test ----
# Dev dependencies live only in this stage; the runtime image has no pytest/ruff.
FROM runtime AS test

# Signals host-only packaging tests to skip when repository root files are absent.
ENV DELTA_CROPS_IN_TEST_IMAGE=1

USER root
RUN uv sync --frozen --extra dev \
 && chown -R app:app /app
USER app

HEALTHCHECK NONE

CMD ["pytest", "-q", "-m", "not slow and not flow"]
