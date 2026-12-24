-- Payments move money, they do not create it. Any difference is an error.
select sum(balance_paise) as now_paise, sum(opening_balance_paise) as opening_paise
from {{ ref('fct_account_balances') }}
having sum(balance_paise) <> sum(opening_balance_paise)
