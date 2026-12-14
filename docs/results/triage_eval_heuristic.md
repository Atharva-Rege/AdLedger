# Triage evaluation: heuristic

Run 20261214T125135Z, faults injected on ds=2026-12-13.

**Correct (layer and cause): 7 of 10.** Layer only: 10 of 10. Detected by the pipeline: 10 of 10.

| fault | expected layer | triggered by | agent layer | layer ok | cause ok | agent root cause |
|---|---|---|---|---|---|---|
| spark_dedupe_removed | spark | dbt tests | spark | yes | yes | Duplicate ads rows reached BigQuery: dedupe did not run. |
| double_load | load | dbt tests | load | yes | yes | BigQuery row counts differ from Spark written counts (double or missing load). |
| dropped_partition | load | dbt tests | load | yes | yes | BigQuery row counts differ from Spark written counts (double or missing load). |
| wrong_fx_rate | seed | dbt tests | seed | yes | yes | FX rates are out of the plausible range. |
| renamed_column | generator | task spark | generator | yes | yes | Landing file header does not match the expected schema (renamed column). |
| timezone_shift | generator | dbt tests | generator | yes | no | Unusually many rows were quarantined: bad landing data. |
| campaign_missing_from_seed | seed | dbt tests | seed | yes | yes | A campaign is missing from the campaign_map seed. |
| staging_skips_fx | dbt_model | dbt tests | dbt_model | yes | no | A model between raw and the marts changes totals. |
| attribution_inner_join | dbt_model | dbt tests | dbt_model | yes | no | A model between raw and the marts changes totals. |
| scd2_valid_to_overlap | dbt_model | dbt tests | dbt_model | yes | yes | dim_user SCD2 versions are inconsistent. |
