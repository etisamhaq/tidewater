# 0002: Exactly-once bronze through table-held offsets and fencing

**Status:** accepted

## Context
Kafka consumer-group offsets and Iceberg commits are two systems. Any ordering
of "commit offsets" and "commit data" loses or duplicates a batch when the
process dies between them. Kafka transactions do not help, because the sink is
not Kafka.

## Decision
The Iceberg table is the only source of truth for progress:

1. Each batch is committed in **one Iceberg transaction** that appends the data
   files and sets the table property `firehose.offsets.<topic>` to the next
   offset per partition. Both become visible together or not at all.
2. On partition assignment the writer seeks to the offsets in the table, never
   to the consumer group's.
3. **Fencing:** before committing, the writer re-reads the table and requires
   that the stored offset for each of its partitions is exactly the one it
   started the batch from. If anything else committed in between (a zombie
   after a rebalance, a second deployment), the batch is dropped and the writer
   re-seeks. Optimistic-concurrency failures from unrelated commits (Trino
   maintenance, erasure) are retried after the same check.
4. An offset the table has but Kafka no longer has is a **hard stop**
   (`OffsetRegressionError`), not an automatic reset.

Offsets live in a table *property* rather than a snapshot summary so that
Trino's own commits (DELETE, OPTIMIZE), which do not carry them, never hide them.

## Evidence
- `test_survives_repeated_sigkill`: 60,000 events arriving at 2,000/s, five
  SIGKILLs while the writer is making progress, final table equals the topic
  exactly (row count, distinct ids, offsets).
- `test_zombie_writer_is_fenced`: two writers in different consumer groups
  both read every partition; fencing fires (asserted from logs) and the result
  is still exact. This test first passed *vacuously* (one writer finished before
  the other started) and then exposed a table-creation race; both are fixed.
- The live stack hit an offset regression when Kafka was recreated with its data
  in the container's `/tmp`. Before the fix the writer silently rewound to 0.

## Consequences
- Every commit rewrites table metadata (the property), which is cheap at one
  commit per minute.
- Commits to one table serialize. With three writers, throughput rose only from
  24.6k to 30.2k events/s ([benchmarks](../benchmarks.md)). Fine at ~99× the
  live rate; the fix if ever needed is a table per writer or cooperative
  rebalancing plus pipelined commits.
