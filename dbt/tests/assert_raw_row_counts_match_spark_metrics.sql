-- Reconciliation: the rows BigQuery holds for each date equal the rows the Spark job
-- reported writing (raw.ads_cost_load_metrics, loaded with each partition).
-- Catches a double load, a dropped partition, or a partial load.
with raw_counts as (
    select
        cost_date,
        count(*) as raw_rows
    from {{ source('raw', 'ads_cost') }}
    group by cost_date
),

spark_counts as (
    select
        cost_date,
        written_rows,
        spark_run_ds
    from {{ source('raw', 'ads_cost_load_metrics') }}
)

select
    coalesce(raw_counts.cost_date, spark_counts.cost_date) as cost_date,
    raw_counts.raw_rows,
    spark_counts.written_rows as spark_written_rows,
    spark_counts.spark_run_ds
from raw_counts
full outer join spark_counts
    on raw_counts.cost_date = spark_counts.cost_date
where coalesce(raw_counts.raw_rows, 0) != coalesce(spark_counts.written_rows, 0)
