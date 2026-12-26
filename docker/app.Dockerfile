# syntax=docker/dockerfile:1.7
FROM python:3.12.11-slim-bookworm AS base
# The base image's Debian packages lag behind security fixes; take them at
# build time. CI rebuilds this stage on every run (no-cache-filters: base), so
# a fix published upstream reaches the next image, and Trivy gates the rest.
RUN apt-get update && apt-get upgrade -y --no-install-recommends && rm -rf /var/lib/apt/lists/*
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
RUN mkdir -p $DAGSTER_STORAGE_DIR $DAGSTER_HOME/postgres && cp orchestration/dagster.yaml $DAGSTER_HOME/ \
 && cp orchestration/dagster-postgres.yaml $DAGSTER_HOME/postgres/dagster.yaml && chown -R 10001 $DAGSTER_HOME
USER 10001
WORKDIR /app/orchestration

# --- spark: the daily rollup (PySpark local mode + Iceberg) -----------------
# Its own image because Spark bundles hundreds of Hadoop-era jars with known
# vulnerabilities that only a Spark release can fix: they stay out of the
# Dagster image, which is gated on fixable findings. On Kubernetes the daemon
# starts it as a pod per run (Dagster Pipes); it opens no port.
FROM base AS spark
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*
# Jars are fetched with curl, not ADD <url>: BuildKit re-requests an ADD URL on
# every build to check its cache, and Maven Central rate-limits GitHub's shared
# runners (429). A RUN is cached by its text (URL + SHA-256), so cached builds
# make no request; a cold build retries 429s and verifies every jar.
RUN mkdir -p /opt/jars && cd /opt/jars \
 && fetch() { curl -fsSL --retry 8 --retry-delay 10 -o "${2##*/}" "$2" && echo "$1  ${2##*/}" | sha256sum -c -; } \
 && fetch 081a420a912e1f926890b2ceb345d3c234903f04e6a7f45b52615a1f708eb8da \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.1/iceberg-spark-runtime-3.5_2.12-1.9.1.jar \
 && fetch ea5b6fec1b547e2fe936f804c737943f5ee322d038560f63a8261deb766def1b \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.1/iceberg-aws-bundle-1.9.1.jar \
 && chmod 644 /opt/jars/*.jar
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_JOBS_DIR=/app/spark/jobs
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --group spark --no-install-project
COPY src ./src
COPY spark ./spark
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --group spark
USER 10001
ENTRYPOINT ["python"]

# --- orchestration-local: Compose's Dagster daemon -------------------------
# Locally there is no Kubernetes to start a pod, so the daemon runs the rollup
# as a subprocess and needs Spark itself. Never pushed or deployed.
FROM orchestration AS orchestration-local
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*
COPY --from=spark /opt/jars /opt/jars
COPY spark /app/spark
RUN --mount=type=cache,target=/root/.cache/uv cd /app \
 && uv sync --frozen --no-dev --group orchestration --group spark
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_JOBS_DIR=/app/spark/jobs
USER 10001
