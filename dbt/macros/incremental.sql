{# Bronze rows to (re)process on this run. #}
{% macro bronze_window(watermark_column='_ingested_at') -%}
  {% if is_incremental() %}
    ingested_at > (
      select coalesce(max({{ watermark_column }}), timestamp '1970-01-01 00:00:00 UTC')
             - interval '{{ var("lookback_minutes") }}' minute
      from {{ this }}
    )
  {% else %}
    true
  {% endif %}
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
