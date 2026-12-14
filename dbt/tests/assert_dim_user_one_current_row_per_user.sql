-- SCD2: every user has exactly one current version.
select
    user_pseudo_id,
    countif(is_current) as current_rows
from {{ ref('dim_user') }}
group by user_pseudo_id
having countif(is_current) != 1
