# Flink 1.20 with the Kafka SQL connector and the Iceberg sink (REST catalog,
# S3FileIO; Iceberg's Flink runtime needs Hadoop's client classes, not a Hadoop
# cluster). Jobs are Flink SQL, submitted by flink-submit through the SQL client.
FROM flink:1.20.1-scala_2.12-java17
# Jars are fetched with curl, not ADD <url>: BuildKit re-requests an ADD URL on
# every build to check its cache, and Maven Central rate-limits GitHub's shared
# runners (429). A RUN is cached by its text (URL + SHA-256), so cached builds
# make no request; a cold build retries 429s and verifies every jar.
# The topics are zstd-compressed (the ingest producer's choice); the connector
# jar does not bundle the codec, so fetches failed with NoClassDefFoundError.
RUN mkdir -p /opt/flink/lib/ && cd /opt/flink/lib/ \
 && fetch() { curl -fsSL --retry 8 --retry-delay 10 -o "${2##*/}" "$2" && echo "$1  ${2##*/}" | sha256sum -c -; } \
 && fetch 1086f3eee73d727e234860fcd03adafc0d76f2fc70a25d39c36427693fff749d \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar \
 && fetch 793ca8734aa15687e7e64564eab8b6ae9ee2720eae27aa663074682144b1c386 \
    https://repo1.maven.org/maven2/com/github/luben/zstd-jni/1.5.6-4/zstd-jni-1.5.6-4.jar \
 && fetch 06dc2cceae731028111404eed6193ae89c9317a788eca712e3689357e2527d28 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.1/iceberg-flink-runtime-1.20-1.9.1.jar \
 && fetch ea5b6fec1b547e2fe936f804c737943f5ee322d038560f63a8261deb766def1b \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.1/iceberg-aws-bundle-1.9.1.jar \
 && fetch a964d4daa054c9615bbafb4553efbb140fa7fb9ac6f358a24393f183a5703438 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar \
 && fetch f6a800a159f918670db533606d33560d6c13b7e13f14eda493280ae33b9eeb2f \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar \
 && chmod 644 /opt/flink/lib/*.jar
COPY flink/jobs /opt/flink/jobs
# Owned by the flink user, so a fresh named volume mounted here inherits it.
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
