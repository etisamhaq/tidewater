import json
from datetime import UTC, datetime

import pytest

from firehose.contracts import BRONZE_SCHEMA, ContractError, parse, to_bronze_row
from firehose.ingest import REWIND_US, build_url
from tests import synthetic as syn

NOW = datetime(2026, 11, 25, tzinfo=UTC)


def row(ev: dict) -> dict:
    return to_bronze_row(json.dumps(ev).encode(), partition=0, offset=0, ingested_at=NOW)


def test_create_post_maps_to_bronze_row():
    r = row(syn.commit(1))
    assert r["kind"] == "commit" and r["operation"] == "create"
    assert json.loads(r["record_json"])["text"] == "synthetic post 1"
    assert set(r) == set(BRONZE_SCHEMA.names)


def test_event_time_is_exact_to_the_microsecond():
    ev = syn.commit(1)
    ev["time_us"] = 1_795_593_685_653_077
    assert row(ev)["event_ts"].microsecond == 653_077


def test_delete_has_no_record():
    r = row(syn.commit(2, op="delete"))
    assert r["operation"] == "delete" and r["record_json"] is None


def test_account_event():
    r = row(syn.account(3, author=5, active=False, status="deleted"))
    assert r["account_active"] is False and r["account_status"] == "deleted"


def test_event_id_ignores_instance_cursor():
    # Same commit served by two Jetstream instances carries different cursors.
    a, b = syn.commit(4), syn.commit(4)
    b["cursor"] = 999
    assert row(a)["event_id"] == row(b)["event_id"]


def test_event_id_distinguishes_operations_on_same_record():
    create = syn.commit(5)
    delete = syn.commit(5, op="delete")
    assert row(create)["event_id"] != row(delete)["event_id"]


def test_unknown_collections_and_fields_pass_through():
    ev = syn.commit(6, collection="fm.teal.feed.play")
    ev["commit"]["record"]["newField"] = {"x": 1}
    ev["futureEnvelopeField"] = True
    assert json.loads(row(ev)["record_json"])["newField"] == {"x": 1}


@pytest.mark.parametrize(
    "mutate, where",
    [
        (lambda e: e.pop("did"), "did"),
        (lambda e: e.update(did="not-a-did"), "did"),
        (lambda e: e.update(time_us=1_700_000_000), "time_us"),  # seconds, not microseconds
        (lambda e: e.update(kind="mystery"), "kind"),
        (lambda e: e["commit"].pop("record"), "commit"),
        (lambda e: e["commit"].update(operation="upsert"), "commit.operation"),
        (lambda e: e.pop("commit"), ""),
    ],
)
def test_envelope_violations_are_rejected(mutate, where):
    ev = syn.commit(7)
    mutate(ev)
    with pytest.raises(ContractError) as err:
        parse(json.dumps(ev).encode())
    assert str(err.value).startswith(where)


def test_non_json_is_rejected():
    with pytest.raises(ContractError):
        parse(b"\x00garbage")


def test_resume_url_prefers_exact_sequence():
    base = "wss://example/subscribe"
    assert build_url(base, seq=41, time_us=10**15) == f"{base}?cursor=42"
    assert build_url(base, seq=None, time_us=10**15) == f"{base}?cursor={10**15 - REWIND_US}"
    assert build_url(base, seq=None, time_us=None) == base
