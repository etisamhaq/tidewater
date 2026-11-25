# syntax=docker/dockerfile:1.7
FROM python:3.12.11-slim-bookworm AS base
COPY --from=ghcr.io/astral-sh/uv:0.7.13 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv UV_HTTP_TIMEOUT=300 \
    PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1
WORKDIR /app
RUN useradd --system --uid 10001 firehose

# --- streaming services: ingest, writer, lake-metrics (small image) ---------
FROM base AS runtime
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev
USER 10001
ENTRYPOINT ["firehose"]

# --- orchestration: Dagster + dbt ------------------------------------------
FROM base AS orchestration
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --group orchestration --no-install-project
COPY src ./src
COPY dbt ./dbt
COPY orchestration ./orchestration
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --group orchestration \
 && cd /app/dbt && dbt parse --profiles-dir . \
 && rm -rf logs && chown -R 10001 /app/dbt
ENV DAGSTER_HOME=/opt/dagster DAGSTER_STORAGE_DIR=/opt/dagster/storage \
    DBT_PROJECT_DIR=/app/dbt PYTHONPATH=/app/orchestration
RUN mkdir -p $DAGSTER_STORAGE_DIR && cp orchestration/dagster.yaml $DAGSTER_HOME/ && chown -R 10001 $DAGSTER_HOME
USER 10001
WORKDIR /app/orchestration
