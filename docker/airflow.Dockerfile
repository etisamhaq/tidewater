# Airflow 2.10 + the Spark client. In client mode the Spark driver runs inside
# the Airflow task and ships the Iceberg jars to the executors, so the Spark
# master/worker containers stay on the stock apache/spark image.
FROM apache/airflow:2.10.5-python3.12
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.1/iceberg-spark-runtime-3.5_2.12-1.9.1.jar /opt/jars/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.1/iceberg-aws-bundle-1.9.1.jar /opt/jars/
RUN chmod 644 /opt/jars/*.jar
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
# Pinned against Airflow's own constraints file so the provider and its
# dependencies are a combination Airflow has tested.
RUN pip install --no-cache-dir \
      "apache-airflow==2.10.5" \
      "apache-airflow-providers-apache-spark==5.0.0" \
      "pyspark==3.5.4" \
      "trino==0.332.0" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"
# Only the stdlib/trino-only modules are needed (config, sparkconf, reconcile).
COPY --chown=airflow src/firehose /opt/firehose/firehose
COPY --chown=airflow spark/jobs /opt/spark-jobs
COPY --chown=airflow airflow/dags /opt/airflow/dags
ENV PYTHONPATH=/opt/firehose
