# 0003: Writer batches of 60 seconds or 50,000 rows

**Status:** accepted

## Context
Each writer commit creates at least one Parquet file per partition touched
(`day × kind`, so usually three). Smaller batches mean fresher bronze and more,
smaller files. Small files cost query planning and S3 requests.

## Decision
Flush on 60 s or 50,000 rows, whichever comes first (`WRITER_BATCH_SECONDS`,
`WRITER_BATCH_ROWS`). At the live rate that is about 15,000 rows per commit and
~3 files per minute. Hourly maintenance compacts them.

## Evidence
`scripts/bench_compaction.py`, 178,856 real events written in 2,000-row
batches: 108 files averaging 0.3 MB. After `OPTIMIZE`: 3 files, 8.7 MB average,
4.4 s to run. Query medians got 1.2× to 3.6× faster (the largest gain on a
full-scan aggregation). At this volume the cost of small files is real but
modest; it grows with file count, which is why the alert
`SmallFilesAccumulating` watches the count.

## Consequences
Bronze freshness is bounded by ~60 s plus commit time; silver by the 5-minute
transform schedule on top.
