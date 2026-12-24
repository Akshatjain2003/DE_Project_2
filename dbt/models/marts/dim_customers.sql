-- One row per customer version. Names and emails stay out of gold: nothing here needs them.
select
    concat(customer_id, '-', valid_from_lsn) as customer_version_id,
    customer_id,
    city,
    risk_tier,
    valid_from_lsn,
    valid_to_lsn,
    valid_from,
    valid_to,
    valid_to_lsn is null as is_current
from {{ ref('stg_customer_versions') }}
