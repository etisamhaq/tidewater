{{ config(materialized='table') }}
-- Calendar dimension. Facts join on date_day (their event date, UTC).
select
    d as date_day,
    year(d) as year,
    quarter(d) as quarter,
    month(d) as month,
    date_format(d, '%M') as month_name,
    week(d) as iso_week,
    day_of_week(d) as iso_day_of_week,
    date_format(d, '%W') as day_name,
    day_of_week(d) in (6, 7) as is_weekend
from unnest(sequence(date '2024-01-01', date '2030-12-31', interval '1' day)) as t(d)
