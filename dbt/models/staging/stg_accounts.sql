select account_id, customer_id, status, opening_balance_paise, balance_paise, _commit_lsn as commit_lsn
from {{ published('accounts') }}
where not _is_deleted
