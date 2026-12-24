-- NOTE: the Flink SQL client mis-parses comments, so flink-submit strips
-- comment lines before running this file. Keep comments on their own lines.
--
-- Trending posts: likes + reposts per post over a 5-minute window that slides
-- every minute, top 10 per window, on EVENT time (Jetstreams time_us), so a
-- replay or a slow consumer produces the same windows as live processing.
--
-- Output, both exactly once and committed on the same Flink checkpoints:
-- * Kafka topic trending.posts (transactional producer, read with
--   isolation.level=read_committed): the live feed;
-- * Iceberg table lake.gold.trending_windows: queryable history (created by
--   firehose init; erasure and the analyst masks cover it).
-- ${...} placeholders are filled in by flink-submit from the environment.

SET 'pipeline.name' = 'trending-posts';
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
-- Quiet partitions must not stall the watermark.
SET 'table.exec.source.idle-timeout' = '30s';

-- One STRING column per message: the payload shape varies by record type
-- (a follows subject is a string, a likes is an object), so fields are
-- extracted with JSON_VALUE instead of a fixed nested schema.
CREATE TABLE raw_events (
    msg STRING,
    ts AS TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(msg, '$.time_us') AS BIGINT) / 1000, 3),
    WATERMARK FOR ts AS ts - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'jetstream.raw',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-trending',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'latest',
    'format' = 'raw'
);

CREATE TABLE trending_posts (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    `rank`       BIGINT,
    post_uri     STRING,
    likes        BIGINT,
    reposts      BIGINT,
    score        BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'trending.posts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.transaction.timeout.ms' = '600000',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'trending-posts',
    'format' = 'json'
);

CREATE CATALOG lake WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = '${ICEBERG_REST_URI}',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint' = '${S3_ENDPOINT}',
    's3.path-style-access' = 'true',
    's3.access-key-id' = '${S3_ACCESS_KEY}',
    's3.secret-access-key' = '${S3_SECRET_KEY}',
    'client.region' = 'us-east-1'
);

-- Engagement events are a WITH clause below. A TEMPORARY VIEW here hits a Flink
-- SQL client planner bug (relational expression from a different planner).

-- The history: what was published to trending.posts (committed transactions
-- only), copied into Iceberg. Reading the topic back, rather than computing the
-- windows twice, keeps the table equal to the feed.
CREATE TABLE trending_feed (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    `rank`       BIGINT,
    post_uri     STRING,
    likes        BIGINT,
    reposts      BIGINT,
    score        BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'trending.posts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-trending-history',
    'properties.isolation.level' = 'read_committed',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json'
);

-- One job, both sinks committed on the same checkpoints.
EXECUTE STATEMENT SET
BEGIN

INSERT INTO trending_posts
WITH engagement AS (
    SELECT
        JSON_VALUE(msg, '$.commit.record.subject.uri') AS post_uri,
        JSON_VALUE(msg, '$.commit.collection')         AS collection,
        ts
    FROM raw_events
    WHERE JSON_VALUE(msg, '$.kind') = 'commit'
      AND JSON_VALUE(msg, '$.commit.operation') = 'create'
      AND JSON_VALUE(msg, '$.commit.collection') IN ('app.bsky.feed.like', 'app.bsky.feed.repost')
      AND JSON_VALUE(msg, '$.commit.record.subject.uri') LIKE 'at://%/app.bsky.feed.post/%'
)
SELECT window_start, window_end, rn, post_uri, likes, reposts, score
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY score DESC) AS rn
    FROM (
        SELECT
            window_start, window_end, post_uri,
            COUNT(*) FILTER (WHERE collection = 'app.bsky.feed.like')   AS likes,
            COUNT(*) FILTER (WHERE collection = 'app.bsky.feed.repost') AS reposts,
            COUNT(*)                                                    AS score
        FROM TABLE(HOP(TABLE engagement, DESCRIPTOR(ts), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE))
        GROUP BY window_start, window_end, post_uri
    )
)
WHERE rn <= 10;

INSERT INTO lake.gold.trending_windows
SELECT CAST(window_start AS TIMESTAMP_LTZ(6)), CAST(window_end AS TIMESTAMP_LTZ(6)),
       `rank`, post_uri, likes, reposts, score
FROM trending_feed;

END;
