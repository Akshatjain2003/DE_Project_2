select a.customer_id, a.valid_from_lsn
from {{ ref('dim_customers') }} as a
inner join {{ ref('dim_customers') }} as b
    on a.customer_id = b.customer_id
    and a.valid_from_lsn < b.valid_from_lsn
    and (a.valid_to_lsn is null or a.valid_to_lsn > b.valid_from_lsn)
