-- SCD2: a user's versions never overlap, so an as-of-date lookup finds at most one row.
select
    a.user_pseudo_id,
    a.version as version_a,
    b.version as version_b,
    a.valid_from as a_from,
    a.valid_to as a_to,
    b.valid_from as b_from,
    b.valid_to as b_to
from {{ ref('dim_user') }} as a
inner join {{ ref('dim_user') }} as b
    on
        a.user_pseudo_id = b.user_pseudo_id
        and a.version < b.version
        and a.valid_from <= b.valid_to
        and a.valid_to >= b.valid_from
