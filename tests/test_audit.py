"""Parsing Trino's completed-query events into governance.query_log rows."""

import hashlib
from datetime import UTC, datetime

from firehose.audit import parse_event

QUERY = "SELECT count(*) FROM lake.silver.posts WHERE did = 'did:plc:test123'"
EVENT = {
    "eventPayload": {
        "metadata": {"queryId": "q1", "query": QUERY, "queryState": "FINISHED"},
        "context": {
            "user": "analyst",
            "principal": "analyst",
            "source": "superset",
            "userAgent": "trino-python",
            "resourceGroupId": ["global", "bi"],
            "queryType": "SELECT",
        },
        "statistics": {"outputRows": 1, "physicalInputBytes": 2048},
        "ioMetadata": {
            "inputs": [
                {
                    "catalogName": "lake",
                    "schema": "silver",
                    "table": "posts",
                    "columns": [{"name": "did"}, {"name": "event_ts"}],
                },
                {
                    "catalogName": "lake",
                    "schema": "silver",
                    "table": "accounts",
                    "columns": [{"name": "did"}, {"name": "status"}],
                },
            ]
        },
        "createTime": "2026-12-24T21:11:10.887Z",
        "endTime": "2026-12-24T21:11:19.799Z",
    }
}


def test_who_read_what():
    row = parse_event(EVENT)
    assert row["user"] == "analyst"
    assert row["source"] == "superset"
    assert row["resource_group"] == "global.bi"
    assert row["tables"] == ["lake.silver.accounts", "lake.silver.posts"]
    assert "lake.silver.posts.did" in row["columns"]
    assert row["created_at"] == datetime(2026, 12, 24, 21, 11, 10, 887000, tzinfo=UTC)


def test_query_text_is_not_kept():
    row = parse_event(EVENT)
    assert "did:plc:test123" not in repr(row)
    assert row["query_sha256"] == hashlib.sha256(QUERY.encode()).hexdigest()


def test_failed_query_records_its_error():
    failed = {
        "eventPayload": {
            **EVENT["eventPayload"],
            "failureInfo": {"errorCode": {"name": "PERMISSION_DENIED"}},
        }
    }
    failed["eventPayload"]["metadata"] = {
        **EVENT["eventPayload"]["metadata"],
        "queryState": "FAILED",
    }
    row = parse_event(failed)
    assert (row["state"], row["error_code"]) == ("FAILED", "PERMISSION_DENIED")
