-- SCD Type 2 user dimension, built without MERGE (the sandbox has no DML).
-- 1. one snapshot per user per active day (latest device and country that day)
-- 2. flag days where the tracked attributes changed versus the previous snapshot
-- 3. a running sum of the flags numbers the versions
-- 4. collapse each version to one row with valid_from / valid_to
-- A full rebuild is cheap at this size; at Google scale this becomes a MERGE-based
-- snapshot that only touches users seen since the last run (see docs/design_doc.md).
with daily as (
    select
        user_pseudo_id,
        event_dt as snapshot_date,
        array_agg(device_category ignore nulls order by event_ts desc limit 1)[safe_offset(0)] as device_category,
        array_agg(country ignore nulls order by event_ts desc limit 1)[safe_offset(0)] as country
    from {{ ref('stg_ga4__events') }}
    group by user_pseudo_id, event_dt
),

flagged as (
    select
        *,
        case
            when
                lag(to_json_string(struct(device_category, country)))
                    over (partition by user_pseudo_id order by snapshot_date)
                = to_json_string(struct(device_category, country))
                then 0
            else 1
        end as is_change
    from daily
),

grouped as (
    select
        *,
        sum(is_change) over (partition by user_pseudo_id order by snapshot_date) as version
    from flagged
),

versions as (
    select
        user_pseudo_id,
        version,
        any_value(device_category) as device_category,
        any_value(country) as country,
        min(snapshot_date) as valid_from,
        max(snapshot_date) as last_seen_in_version
    from grouped
    group by user_pseudo_id, version
)

select
    to_hex(md5(concat(user_pseudo_id, '|', cast(version as string)))) as user_sk,
    user_pseudo_id,
    version,
    device_category,
    country,
    valid_from,
    coalesce(date_sub(lead(valid_from) over w, interval 1 day), date '9999-12-31') as valid_to,
    lead(valid_from) over w is null as is_current,
    last_seen_in_version
from versions
window w as (partition by user_pseudo_id order by valid_from)
