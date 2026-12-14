-- The rate Spark applied must be the rate in the FX seed for that day. Catches Spark
-- running with a stale or different FX file than the one dbt published.
select
    cost.cost_date,
    cost.currency_code,
    cost.usd_rate as applied_rate,
    fx.usd_rate as seed_rate,
    count(*) as rows_affected
from {{ ref('stg_ads__cost') }} as cost
left join {{ ref('fx_rates') }} as fx
    on cost.cost_date = fx.date and cost.currency_code = fx.currency
where fx.usd_rate is null or abs(cost.usd_rate - fx.usd_rate) > 1e-9
group by 1, 2, 3, 4
