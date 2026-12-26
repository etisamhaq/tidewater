# The reference Iceberg REST catalog ships only the SQLite JDBC driver. SQLite
# serialises every commit through one file lock, and under concurrent commits
# (writer + Trino DELETE/OPTIMIZE + dbt table swaps) it failed with
# SQLITE_BUSY. Adding the Postgres driver lets the catalog use a real database.
FROM apache/iceberg-rest-fixture:1.9.1
USER root
# Jars are fetched with curl, not ADD <url>: BuildKit re-requests an ADD URL on
# every build to check its cache, and Maven Central rate-limits GitHub's shared
# runners (429). A RUN is cached by its text (URL + SHA-256), so cached builds
# make no request; a cold build retries 429s and verifies every jar.
RUN curl -fsSL --retry 8 --retry-delay 10 -o /usr/lib/iceberg-rest/postgresql.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
 && echo "188976721ead8e8627eb6d8389d500dccc0c9bebd885268a3047180274a6031e  /usr/lib/iceberg-rest/postgresql.jar" | sha256sum -c - \
 && chmod 644 /usr/lib/iceberg-rest/postgresql.jar  # the image runs as "iceberg"
USER iceberg
ENTRYPOINT ["java", "-cp", "/usr/lib/iceberg-rest/iceberg-rest-adapter.jar:/usr/lib/iceberg-rest/postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
