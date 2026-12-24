select
    transfer_date,
    payer_risk_tier,
    count(*) as transfers,
    count_if(status = 'reversed') as reversed_transfers,
    cast(coalesce(sum(amount_paise) filter (where status = 'settled'), 0) as bigint) as settled_paise,
    round(count_if(status = 'reversed') / count(*), 4) as reversal_rate
from {{ ref('fct_transfers') }}
group by transfer_date, payer_risk_tier
