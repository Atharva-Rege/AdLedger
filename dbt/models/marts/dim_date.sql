{{ config(materialized='table') }}

select
    date_day,
    extract(year from date_day) as year,
    extract(month from date_day) as month,
    extract(day from date_day) as day_of_month,
    format_date('%A', date_day) as day_name,
    extract(dayofweek from date_day) in (1, 7) as is_weekend,
    date_trunc(date_day, week (monday)) as week_start,
    date_trunc(date_day, month) as month_start
from unnest(
    generate_date_array(date_sub(current_date(), interval {{ var('lookback_days') }} day), current_date())
) as date_day
