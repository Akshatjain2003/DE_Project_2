select
    transfer_id, from_account_id, to_account_id, amount_paise, status, created_at,
    _created_commit_lsn as created_commit_lsn
from {{ published('transfers') }}
where not _is_deleted
