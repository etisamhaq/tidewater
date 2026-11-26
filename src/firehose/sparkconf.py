"""Spark configuration for reading and writing the Iceberg lake.

One function so that Airflow's SparkSubmitOperator, a manual spark-submit and
tests all build the same session. Stdlib only: it is imported inside the
Airflow image, which does not install the rest of the package.
"""

from __future__ import annotations

from firehose.config import Settings

ICEBERG_JARS = [
    "/opt/jars/iceberg-spark-runtime-3.5_2.12-1.9.1.jar",
    "/opt/jars/iceberg-aws-bundle-1.9.1.jar",
]

# Same S3 checksum opt-out as every other client (docs/runbooks/storage.md),
# for the driver JVM and for every executor JVM.
_JAVA_OPTS = (
    "-Daws.requestChecksumCalculation=WHEN_REQUIRED -Daws.responseChecksumValidation=WHEN_REQUIRED"
)


def spark_conf(s: Settings, *, driver_host: str | None = None) -> dict[str, str]:
    cat = "spark.sql.catalog.lake"
    conf = {
        "spark.jars": ",".join(ICEBERG_JARS),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"{cat}": "org.apache.iceberg.spark.SparkCatalog",
        f"{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{cat}.client.region": s.s3_region,
        "spark.sql.session.timeZone": "UTC",
        "spark.driver.extraJavaOptions": _JAVA_OPTS,
        "spark.executor.extraJavaOptions": _JAVA_OPTS,
        # Small, predictable footprint: the whole stack shares one laptop.
        "spark.executor.memory": "768m",
        "spark.executor.cores": "2",
        "spark.cores.max": "2",
        "spark.sql.shuffle.partitions": "8",
    }
    if s.catalog_type == "glue":
        conf[f"{cat}.type"] = "glue"
    else:
        conf[f"{cat}.type"] = "rest"
        conf[f"{cat}.uri"] = s.rest_uri
    if s.s3_endpoint:
        conf[f"{cat}.s3.endpoint"] = s.s3_endpoint
        conf[f"{cat}.s3.path-style-access"] = "true"
    if s.s3_access_key:
        conf[f"{cat}.s3.access-key-id"] = s.s3_access_key
        conf[f"{cat}.s3.secret-access-key"] = s.s3_secret_key
    if driver_host:
        # Client mode: executors on the Spark worker must reach the driver,
        # which runs inside the Airflow task. Fixed ports keep that routable.
        conf |= {
            "spark.driver.host": driver_host,
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.driver.port": "7078",
            "spark.blockManager.port": "7079",
        }
    return conf


def as_submit_flags(s: Settings) -> str:
    """For a manual run: spark-submit $(python -m firehose.sparkconf) job.py"""
    return " ".join(
        f"--conf {k}={v!r}" if " " in v else f"--conf {k}={v}" for k, v in spark_conf(s).items()
    )


if __name__ == "__main__":
    print(as_submit_flags(Settings()))
