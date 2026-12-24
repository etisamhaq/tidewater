{# Bronze rows to (re)process on this run.

   Lower bound: this model's high-water mark minus the lookback (ADR 0004),
   or just the mark while catching up (see below).
   Upper bound: the ingested_at of the `max_batch_rows`-th *matching* bronze row
   newer than the mark. Without it, one run after an outage tries to merge the
   whole backlog in a single query and exceeds Trino's memory, every time, so
   the pipeline never recovers (2.9M rows did it on the local stack). Rows, not
   hours: when the writer itself catches up it commits over a million rows in an
   hour. Counting only matching rows guarantees progress across long gaps and for
   models whose rows are rare (accounts). Repeated runs drain any backlog.

   `match` must repeat the model's own filter on bronze; `max_rows` overrides
   the budget for models with wide rows. #}
{% macro bronze_window(match='true', watermark_column='_ingested_at', max_rows=none) -%}
  {#- Bounds are looked up first and inlined as literals: as scalar subqueries
      Trino cannot push them into the scan, so it read all of bronze (payloads
      included) before filtering, and ran out of memory on a backlog. -#}
  {%- if not execute -%}
    true
  {%- else -%}
    {%- set epoch = "1970-01-01 00:00:00.000000 UTC" -%}
    {%- set mark, lower = epoch, epoch -%}
    {%- if is_incremental() -%}
      {%- set cols = adapter.get_columns_in_relation(this) | map(attribute='name') | list -%}
      {#- The lookback only matters for rows that can still become visible: those
          stamped less than the lookback before the previous run read bronze
          (_processed_at). While catching up, the watermark is far behind that,
          and re-reading the lookback is pure cost: during the writer's own
          catch-up 5 minutes of bronze held over 400k likes. -#}
      {%- set prev = "max(_processed_at)" if "_processed_at" in cols else "cast(null as timestamp(6) with time zone)" -%}
      {%- set row = run_query(
            "select cast(m as varchar), cast(greatest(m - interval '" ~ var("lookback_minutes")
            ~ "' minute, least(m, coalesce(p, m) - interval '" ~ var("lookback_minutes")
            ~ "' minute)) as varchar) from (select max(" ~ watermark_column ~ ") as m, "
            ~ prev ~ " as p from " ~ this ~ ")"
          ).rows[0] -%}
      {%- if row[0] is not none -%}
        {%- set mark, lower = row[0], row[1] -%}
      {%- endif -%}
    {%- endif -%}
    {%- set upper = run_query(
          "select cast(max(ingested_at) as varchar) from (select ingested_at from "
          ~ source('bronze', 'events')
          ~ " where ingested_at > timestamp '" ~ mark ~ "' and (" ~ match ~ ")"
          ~ " order by ingested_at limit " ~ (max_rows or var("max_batch_rows")) ~ ")"
        ).columns[0].values()[0] -%}
    {%- if upper is none -%}
      false
    {%- else -%}
      ingested_at > timestamp '{{ lower }}' and ingested_at <= timestamp '{{ upper }}'
    {%- endif -%}
  {%- endif -%}
{%- endmacro %}

{# at:// URI of a record. #}
{% macro at_uri(did, collection, rkey) -%}
  'at://' || {{ did }} || '/' || {{ collection }} || '/' || {{ rkey }}
{%- endmacro %}

{# AT Protocol timestamps are client-supplied and sometimes garbage; never fail a run on them. #}
{% macro safe_ts(expr) -%}
  cast(try(from_iso8601_timestamp({{ expr }})) as timestamp(6) with time zone)
{%- endmacro %}

{# Gold: recompute every hour that received new silver events since the last
   build. Clamped to 2 days so one absurdly late event cannot force a full
   rescan; Jetstream stamps time_us on receipt, so real lateness is seconds. #}
{% macro gold_since(ts_col='event_ts') -%}
  {% if is_incremental() %}
    {{ ts_col }} >= greatest(
      (select date_trunc('hour', min(event_ts)) from {{ ref('events') }}
        where _ingested_at > (select max(_watermark) - interval '{{ var("lookback_minutes") }}' minute
                              from {{ this }})),
      date_trunc('hour', current_timestamp - interval '2' day)
    )
  {% else %}
    true
  {% endif %}
{%- endmacro %}

{#- Star-schema facts read silver rows merged since the fact's own high-water
    mark, minus the usual lookback (silver stamps every merged row with
    _processed_at). Merges are keyed, so re-reading is idempotent. -#}
{% macro silver_since() -%}
  {% if is_incremental() %}
    _processed_at > (select coalesce(max(_processed_at), timestamp '1970-01-01 00:00:00 UTC')
                     from {{ this }}) - interval '{{ var("lookback_minutes") }}' minute
  {% else %}
    true
  {% endif %}
{%- endmacro %}
