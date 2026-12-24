# Flink 1.20 with the Kafka SQL connector and the Iceberg sink (REST catalog,
# S3FileIO; Iceberg's Flink runtime needs Hadoop's client classes, not a Hadoop
# cluster). Jobs are Flink SQL, submitted by flink-submit through the SQL client.
FROM flink:1.20.1-scala_2.12-java17
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/
# The topics are zstd-compressed (the ingest producer's choice); the connector
# jar does not bundle the codec, so fetches failed with NoClassDefFoundError.
ADD https://repo1.maven.org/maven2/com/github/luben/zstd-jni/1.5.6-4/zstd-jni-1.5.6-4.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.1/iceberg-flink-runtime-1.20-1.9.1.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.1/iceberg-aws-bundle-1.9.1.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar /opt/flink/lib/
RUN chmod 644 /opt/flink/lib/*.jar
COPY flink/jobs /opt/flink/jobs
# Owned by the flink user, so a fresh named volume mounted here inherits it.
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
