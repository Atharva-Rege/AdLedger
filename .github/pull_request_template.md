## What changed

## Why

## How it was tested
- [ ] `make test` (pytest) and `make lint` (sqlfluff) pass
- [ ] `dbt build` on the affected models (paste the summary line)

## Data impact
Row counts / totals before and after for the affected tables (paste the query and numbers):

| table | rows before | rows after | spend / revenue before | after |
|---|---|---|---|---|

## Rollback
How to undo this if it goes wrong (revert the commit, then `make backfill` / rerun which days?).
