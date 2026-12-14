-- Looker Studio page 3: test pass rate per dbt run over time.
select
    run_id,
    min(invocation_started_at) as run_started_at,
    count(*) as tests,
    countif(status = 'pass') as passed,
    countif(status = 'warn') as warned,
    countif(status in ('fail', 'error')) as failed,
    safe_divide(countif(status = 'pass'), count(*)) as pass_rate
from {{ source('dq', 'test_results') }}
group by run_id
