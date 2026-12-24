"""Partition predicates used for per-partition compaction."""

from firehose.maintenance import _predicate

TYPES = {
    "event_ts": "timestamp(6) with time zone",
    "kind": "varchar",
    "day": "date",
    "n": "integer",
}


def test_day_transform_selects_one_utc_day():
    assert _predicate("day(event_ts)", "2026-11-26", TYPES) == (
        "event_ts >= TIMESTAMP '2026-11-26 00:00:00 UTC' "
        "AND event_ts < TIMESTAMP '2026-11-27 00:00:00 UTC'"
    )


def test_identity_literals_are_typed_and_quoted():
    assert _predicate("kind", "commit", TYPES) == "kind = 'commit'"
    assert _predicate("kind", "o'neil", TYPES) == "kind = 'o''neil'"
    assert _predicate("day", "2026-11-26", TYPES) == "day = DATE '2026-11-26'"
    assert _predicate("n", 3, TYPES) == "n = 3"
    assert _predicate("kind", None, TYPES) == "kind IS NULL"


def test_unhandled_transforms_fall_back_to_whole_table():
    assert _predicate("bucket(did, 16)", 3, TYPES) is None
    assert _predicate("hour(event_ts)", 493000, TYPES) is None
