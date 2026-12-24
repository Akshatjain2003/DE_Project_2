-- The balance the bank reports next to the balance its own payments add up to.
with moves as (
    select from_account_id as account_id, -amount_paise as move
    from {{ ref('stg_transfers') }} where status = 'settled'
    union all
    select to_account_id as account_id, amount_paise as move
    from {{ ref('stg_transfers') }} where status = 'settled'
),

moved as (
    select account_id, sum(move) as moved_paise, count(*) as settled_transfers
    from moves group by account_id
)

select
    a.account_id,
    a.customer_id,
    a.opening_balance_paise,
    a.balance_paise,
    cast(a.opening_balance_paise + coalesce(m.moved_paise, 0) as bigint) as recomputed_balance_paise,
    coalesce(m.settled_transfers, 0) as settled_transfers
from {{ ref('stg_accounts') }} as a
left join moved as m on a.account_id = m.account_id
