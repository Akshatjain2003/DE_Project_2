select * from {{ ref('fct_account_balances') }}
where balance_paise <> recomputed_balance_paise
