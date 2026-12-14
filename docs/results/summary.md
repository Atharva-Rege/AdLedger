# Results

Measured numbers. Regenerate with `make numbers`.

| metric | value |
|---|---|
| ad-cost rows generated (landing CSVs, incl. duplicates and restatements) | 12,726,478 |
| rows quarantined | 63,635 (bad_date: 15,961, clicks_gt_impressions: 15,897, negative_clicks: 15,967, null_campaign: 15,810) |
| rows removed by dedupe / restatement resolution | 3,020,788 |
| clean rows written by Spark (= loaded to BigQuery) | 9,642,055 |
| Spark runs | 56 |
| Spark runtime per 4-day window (median) | 17.9 s |
| dbt models | 17 |
| dbt tests | 71 |
| dbt seeds | 2 |
| GA4 events (rebased window) | 2,450,798 |
| GA4 users | 177,275 |
| sessions | 225,233 |
| orders | 3,098 |
| ad-cost rows in BigQuery | 9,642,055 |
| see also | [spark_tuning.md](spark_tuning.md) |
| see also | [bytes_scanned.md](bytes_scanned.md) |
| see also | [idempotency.md](idempotency.md) |
| triage evaluation | [triage_eval_heuristic.md](triage_eval_heuristic.md) |
