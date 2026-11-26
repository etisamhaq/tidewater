"""Daily batch: exact rollup with Spark, verified by Trino.

Division of labour (docs/adr/0008-airflow-and-spark.md): Dagster owns the
5-minute streaming-adjacent transform; Airflow owns this once-a-day batch. They
write different tables, so the two schedulers never contend.

    wait_for_complete_day  ->  spark_daily_rollup  ->  reconcile_with_trino

For logical date D (Airflow's {{ ds }}), the run starts after D has ended.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.python import PythonSensor

from firehose.config import Settings
from firehose.sparkconf import spark_conf

# Silver must have been built past the end of the day, plus the dbt lookback,
# before the day is final. Late events inside that margin are included.
SETTLE = timedelta(minutes=30)


def _day_is_complete(ds: str) -> bool:
    import trino

    s = Settings()
    conn = trino.dbapi.connect(
        host=s.trino_host, port=s.trino_port, user=s.trino_user, catalog="lake"
    )
    cur = conn.cursor()
    cur.execute(
        "SELECT max(_ingested_at) > TIMESTAMP '" + ds + " 00:00:00 UTC' "
        f"+ INTERVAL '1' DAY + INTERVAL '{int(SETTLE.total_seconds() // 60)}' MINUTE "
        "FROM lake.silver.events"
    )
    return bool(cur.fetchone()[0])


def _reconcile(ds: str) -> dict:
    from datetime import date

    from firehose.reconcile import reconcile_day

    return reconcile_day(Settings(), date.fromisoformat(ds))


with DAG(
    dag_id="daily_batch",
    description="Exact daily rollup (PySpark on Iceberg), reconciled against Trino",
    schedule="30 0 * * *",  # 00:30 UTC: the previous day is closed
    start_date=datetime(2026, 11, 25),
    catchup=True,  # backfills every missed day; the job is idempotent per day
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["spark", "iceberg", "batch"],
) as dag:
    wait = PythonSensor(
        task_id="wait_for_complete_day",
        python_callable=_day_is_complete,
        op_kwargs={"ds": "{{ ds }}"},
        mode="reschedule",  # frees the worker slot between pokes
        poke_interval=300,
        timeout=6 * 3600,
    )

    rollup = SparkSubmitOperator(
        task_id="spark_daily_rollup",
        conn_id="spark_default",
        application="/opt/spark-jobs/daily_rollup.py",
        application_args=["--day", "{{ ds }}"],
        conf=spark_conf(Settings(), driver_host="airflow-scheduler"),
        name="daily_rollup_{{ ds }}",
        deploy_mode="client",
        driver_memory="768m",
        execution_timeout=timedelta(hours=1),
    )

    reconcile = PythonOperator(
        task_id="reconcile_with_trino",
        python_callable=_reconcile,
        op_kwargs={"ds": "{{ ds }}"},
    )

    wait >> rollup >> reconcile
