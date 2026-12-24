"""Runtime configuration, read once from the environment.

Every service reads the same variables, so a value can never disagree between
the ingest service, the lake writer and the orchestration code.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # Source
    jetstream_url: str = field(
        default_factory=lambda: _env(
            "JETSTREAM_URL", "wss://jetstream.us-east.bsky.network/subscribe"
        )
    )
    # Kafka
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:29092"))
    raw_topic: str = field(default_factory=lambda: _env("RAW_TOPIC", "jetstream.raw"))
    dlq_topic: str = field(default_factory=lambda: _env("DLQ_TOPIC", "jetstream.dlq"))
    writer_group: str = field(default_factory=lambda: _env("WRITER_GROUP", "lake-writer"))
    # Kafka static membership (group.instance.id): a writer restarted under the
    # same id gets its partitions back without a rebalance. Must be unique per
    # writer (Kubernetes sets the pod name); empty means dynamic membership.
    writer_instance_id: str = field(default_factory=lambda: _env("WRITER_INSTANCE_ID", ""))
    # Lake. catalog_type "rest" (local: Iceberg REST) or "glue" (AWS Glue Data Catalog).
    catalog_type: str = field(default_factory=lambda: _env("CATALOG_TYPE", "rest"))
    rest_uri: str = field(default_factory=lambda: _env("ICEBERG_REST_URI", "http://localhost:8181"))
    # Empty endpoint/keys = real AWS S3 with the pod's IAM role (IRSA).
    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://localhost:8333"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "lakeadmin"))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "lakeadmin-secret"))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    bucket: str = field(default_factory=lambda: _env("LAKE_BUCKET", "lake"))
    bronze_table: str = field(default_factory=lambda: _env("BRONZE_TABLE", "bronze.events"))
    # Writer batching: the main freshness-vs-file-size knob (see ADR 0003).
    batch_max_rows: int = field(default_factory=lambda: int(_env("WRITER_BATCH_ROWS", "50000")))
    batch_max_seconds: float = field(
        default_factory=lambda: float(_env("WRITER_BATCH_SECONDS", "60"))
    )
    # PLAINTEXT locally; SSL on MSK, which requires TLS from clients.
    kafka_security_protocol: str = field(
        default_factory=lambda: _env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    )
    # Trino
    trino_host: str = field(default_factory=lambda: _env("TRINO_HOST", "localhost"))
    trino_port: int = field(default_factory=lambda: int(_env("TRINO_PORT", "8080")))
    trino_user: str = field(default_factory=lambda: _env("TRINO_USER", "pipeline"))
    # Deployed Trino authenticates: a JWT (on EKS, the pod's projected service
    # account token) over TLS, verified against this CA bundle. Unset locally.
    trino_jwt_file: str = field(default_factory=lambda: _env("TRINO_JWT_FILE", ""))
    trino_ca_file: str = field(default_factory=lambda: _env("TRINO_CA_FILE", ""))
    # Observability
    metrics_port: int = field(default_factory=lambda: int(_env("METRICS_PORT", "9100")))

    @property
    def kafka_client(self) -> dict[str, str]:
        """Connection settings shared by every Kafka client."""
        return {
            "bootstrap.servers": self.kafka_bootstrap,
            "security.protocol": self.kafka_security_protocol,
        }


def get_settings() -> Settings:
    # SeaweedFS (and several other S3-compatible stores) do not decode the
    # aws-chunked framing that recent AWS SDKs use for default checksums: the
    # framing bytes get stored inside the object and every file is corrupt.
    # Opt out before any SDK client is created. See docs/runbooks/storage.md.
    os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
    os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")
    return Settings()
