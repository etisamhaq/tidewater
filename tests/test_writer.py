"""Offset-integrity checks of the writer, without Kafka or a catalog."""

import pytest

from firehose.writer import (
    Batch,
    LakeWriter,
    OffsetGapError,
    OffsetRegressionError,
    check_stored_offset,
)


def writer(expected: dict[int, int | None]) -> LakeWriter:
    w = LakeWriter.__new__(LakeWriter)  # skip __init__: no Kafka, no catalog
    w.topic, w.expected, w.batch = "t", dict(expected), Batch()
    return w


def test_stored_offset_inside_kafka_range_is_fine():
    assert check_stored_offset("t", 0, stored=50, low=10, high=100) is None
    assert check_stored_offset("t", 0, stored=100, low=10, high=100) is None  # caught up
    assert check_stored_offset("t", 0, stored=10, low=10, high=100) is None


def test_stored_offset_beyond_topic_end_is_a_regression():
    assert isinstance(check_stored_offset("t", 0, 150, 10, 100), OffsetRegressionError)


def test_stored_offset_already_expired_is_a_gap():
    # Writer down longer than retention: Kafka now starts after the table's offset.
    err = check_stored_offset("t", 3, stored=40, low=60, high=100)
    assert isinstance(err, OffsetGapError)
    assert "20 events expired" in str(err)


def test_contiguous_offsets_pass():
    w = writer({0: 5})
    for off in (5, 6, 7):
        w._check_continuity(0, off)
        w.batch.next_offsets[0] = off + 1


def test_jump_forward_is_a_gap():
    w = writer({0: 5})
    with pytest.raises(OffsetGapError, match="3 events are missing"):
        w._check_continuity(0, 8)


def test_jump_forward_inside_a_batch_is_a_gap():
    w = writer({0: 5})
    w.batch.next_offsets[0] = 9  # already holds 5..8 in this batch
    with pytest.raises(OffsetGapError):
        w._check_continuity(0, 10)


def test_going_backwards_is_a_regression():
    w = writer({0: 5})
    with pytest.raises(OffsetRegressionError):
        w._check_continuity(0, 4)


def test_partition_never_committed_starts_anywhere():
    w = writer({0: None})
    w._check_continuity(0, 1234)
