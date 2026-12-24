select customer_id, city, risk_tier, valid_from_lsn, valid_to_lsn, valid_from, valid_to
from {{ published('customers_history') }}
where not _is_deleted
