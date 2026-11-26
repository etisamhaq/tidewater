# The reference Iceberg REST catalog ships only the SQLite JDBC driver. SQLite
# serialises every commit through one file lock, and under concurrent commits
# (writer + Trino DELETE/OPTIMIZE + dbt table swaps) it failed with
# SQLITE_BUSY. Adding the Postgres driver lets the catalog use a real database.
FROM apache/iceberg-rest-fixture:1.9.1
USER root
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /usr/lib/iceberg-rest/postgresql.jar
# ADD --chmod is ignored by the classic builder; the image runs as "iceberg".
RUN chmod 644 /usr/lib/iceberg-rest/postgresql.jar
USER iceberg
ENTRYPOINT ["java", "-cp", "/usr/lib/iceberg-rest/iceberg-rest-adapter.jar:/usr/lib/iceberg-rest/postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
