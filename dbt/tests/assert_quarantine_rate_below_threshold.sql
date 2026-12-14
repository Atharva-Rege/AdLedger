-- Quarantine rate: rejected rows per landing day versus rows loaded for that day.
-- The generator injects ~0.5% bad rows on purpose; above 2% something upstream broke
-- (a format change, a time zone shift, a bad export) and the day's spend is incomplete.
with quarantined as (
    select
        landing_date,
        count(*) as quarantined_rows,
        approx_top_count(dq_reason, 3) as top_reasons
    from {{ source('raw', 'ads_cost_quarantine') }}
    where landing_date >= date_sub(current_date(), interval {{ var('lookback_days') }} day)
    group by landing_date
),

loaded as (
    select
        cost_date,
        written_rows
    from {{ source('raw', 'ads_cost_load_metrics') }}
)

select
    quarantined.landing_date,
    quarantined.quarantined_rows,
    loaded.written_rows,
    safe_divide(quarantined.quarantined_rows, loaded.written_rows) as quarantine_rate,
    to_json_string(quarantined.top_reasons) as top_reasons
from quarantined
left join loaded
    on quarantined.landing_date = loaded.cost_date
where coalesce(safe_divide(quarantined.quarantined_rows, loaded.written_rows), 1) > 0.02
