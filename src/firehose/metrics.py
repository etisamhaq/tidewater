"""Prometheus metrics. One module so names stay consistent with the alert rules."""

from prometheus_client import Counter, Gauge, Histogram, start_http_server

# ingest
EVENTS_IN = Counter("firehose_ingest_events_total", "Events received from Jetstream", ["kind"])
BYTES_IN = Counter("firehose_ingest_bytes_total", "Raw bytes received from Jetstream")
SOURCE_LAG = Gauge(
    "firehose_ingest_source_lag_seconds", "Wall clock minus the newest event's Jetstream time"
)
CONNECTED = Gauge("firehose_ingest_connected", "1 while the Jetstream socket is open")
RECONNECTS = Counter("firehose_ingest_reconnects_total", "Jetstream reconnects", ["reason"])
BACKPRESSURE = Counter(
    "firehose_ingest_backpressure_seconds_total", "Time spent waiting on a full producer queue"
)
PRODUCE_ERRORS = Counter("firehose_ingest_produce_errors_total", "Kafka delivery failures")

# writer
ROWS_WRITTEN = Counter("firehose_writer_rows_total", "Rows committed to bronze")
DLQ_EVENTS = Counter("firehose_writer_dlq_total", "Events rejected by the contract")
COMMIT_SECONDS = Histogram(
    "firehose_writer_commit_seconds",
    "Iceberg commit latency",
    buckets=(0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32),
)
COMMIT_RETRIES = Counter("firehose_writer_commit_retries_total", "Optimistic-concurrency retries")
FENCED = Counter("firehose_writer_fenced_total", "Batches dropped because another writer moved")
LAST_COMMIT = Gauge("firehose_writer_last_commit_timestamp", "Unix time of the last commit")
OFFSET_REGRESSIONS = Counter(
    "firehose_writer_offset_regressions_total", "Kafka offsets went backwards (writer stopped)"
)
OFFSET_GAPS = Counter(
    "firehose_writer_offset_gaps_total", "Kafka expired events before bronze (writer stopped)"
)
CONSUMER_LAG = Gauge("firehose_writer_consumer_lag", "Messages not yet in bronze", ["partition"])

# lake (exported by `firehose lake-metrics`, computed from Trino)
LAKE_FRESHNESS = Gauge("firehose_lake_freshness_seconds", "Now minus newest event_ts", ["table"])
LAKE_FILES = Gauge("firehose_lake_data_files", "Live data files", ["table"])
LAKE_AVG_FILE_MB = Gauge("firehose_lake_avg_file_mb", "Average data file size", ["table"])
LAKE_DELETE_FILES = Gauge("firehose_lake_delete_files", "Live delete files", ["table"])
ERASURE_PENDING = Gauge("firehose_erasure_pending", "Delete events not yet applied to every layer")
ERASURE_OLDEST_PENDING = Gauge(
    "firehose_erasure_oldest_pending_seconds", "Age of the oldest unapplied delete event"
)
LAKE_COLLECTION_EVENTS = Gauge(
    "firehose_lake_collection_events_last_hour",
    "Bronze commit events in the last complete hour, per app.bsky collection",
    ["collection"],
)
LAKE_NULL_RATIO = Gauge(
    "firehose_lake_null_ratio",
    "Share of rows processed into silver in the last hour with this extracted field null",
    ["table", "column"],
)
LAKE_COLLECTIONS_SEEN = Gauge(
    "firehose_lake_collections_seen", "Distinct record collections ever observed"
)
LAKE_SCRAPE_ERRORS = Counter("firehose_lake_scrape_errors_total", "Failed lake metric queries")
AUDIT_ROWS = Counter(
    "firehose_audit_queries_total", "Trino queries recorded in governance.query_log"
)
AUDIT_LAST_COMMIT = Gauge(
    "firehose_audit_last_commit_timestamp", "When the audit consumer last committed to the lake"
)


def serve(port: int) -> None:
    """Expose /metrics on `port`; 0 lets the OS pick a free one (tests)."""
    start_http_server(port)
