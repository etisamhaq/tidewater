# Superset with the drivers it needs: Trino (the lake) and Postgres (its own
# metadata database). Config and the dashboards-as-code bundle are baked in,
# so what runs is what was reviewed.
# The Python 3.12 build: the current Trino client needs 3.11 or later.
FROM apache/superset:6.1.0-py312
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache \
      "trino[sqlalchemy]==0.341.0" "psycopg2-binary==2.9.13"
COPY infra/superset/superset_config.py /app/firehose/superset_config.py
COPY infra/superset/bootstrap.sh /app/firehose/bootstrap.sh
COPY infra/superset/assets /app/firehose/assets
ENV SUPERSET_CONFIG_PATH=/app/firehose/superset_config.py
USER superset
