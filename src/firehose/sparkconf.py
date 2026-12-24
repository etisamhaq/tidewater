"""Spark configuration for reading and writing the Iceberg lake.

The daily batch runs Spark in local mode inside one process (a subprocess of
the Dagster daemon locally, its own pod on Kubernetes): one day is ~1M rows,
which one JVM processes in under a minute. No standalone cluster to run.
"""

from __future__ import annotations

import os
from pathlib import Path

from firehose.config import Settings

ICEBERG_VERSION = "1.9.1"
JARS_DIR = Path(os.environ.get("SPARK_JARS_DIR", "/opt/jars"))
ICEBERG_JARS = [
    JARS_DIR / f"iceberg-spark-runtime-3.5_2.12-{ICEBERG_VERSION}.jar",
    JARS_DIR / f"iceberg-aws-bundle-{ICEBERG_VERSION}.jar",
]
ICEBERG_PACKAGES = [
    f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
]

# Same S3 checksum opt-out as every other client (docs/runbooks/storage.md).
_JAVA_OPTS = (
    "-Daws.requestChecksumCalculation=WHEN_REQUIRED -Daws.responseChecksumValidation=WHEN_REQUIRED"
)


def spark_conf(s: Settings) -> dict[str, str]:
    cat = "spark.sql.catalog.lake"
    conf = {
        "spark.master": os.environ.get("SPARK_MASTER", "local[2]"),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        f"{cat}": "org.apache.iceberg.spark.SparkCatalog",
        f"{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{cat}.client.region": s.s3_region,
        "spark.sql.session.timeZone": "UTC",
        "spark.driver.extraJavaOptions": _JAVA_OPTS,
        "spark.driver.memory": os.environ.get("SPARK_DRIVER_MEMORY", "1g"),
        "spark.sql.shuffle.partitions": "8",
        "spark.ui.enabled": "false",
    }
    # The image ships the jars; elsewhere (CI, a laptop) Spark fetches them.
    if all(j.exists() for j in ICEBERG_JARS):
        conf["spark.jars"] = ",".join(str(j) for j in ICEBERG_JARS)
    else:
        conf["spark.jars.packages"] = ",".join(ICEBERG_PACKAGES)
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
    return conf
