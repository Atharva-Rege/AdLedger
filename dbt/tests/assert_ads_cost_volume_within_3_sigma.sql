{{ config(severity='warn') }}

-- Volume anomaly: flag a day whose row count is more than 3 standard deviations away
-- from the mean of the previous 7 days. A warning, not an error: volume can move for
-- real reasons, so a human (or the triage agent) looks before anything is blocked.
with daily as (
    select
        cost_date,
        count(*) as row_count
    from {{ source('raw', 'ads_cost') }}
    where cost_date >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
    group by cost_date
),

scored as (
    select
        cost_date,
        row_count,
        avg(row_count) over trailing as trailing_mean,
        stddev(row_count) over trailing as trailing_stddev,
        count(*) over trailing as trailing_days
    from daily
    window trailing as (order by unix_date(cost_date) range between 7 preceding and 1 preceding)
)

select *
from scored
where
    trailing_days >= 5
    and abs(row_count - trailing_mean) > 3 * greatest(trailing_stddev, 0.01 * trailing_mean)
