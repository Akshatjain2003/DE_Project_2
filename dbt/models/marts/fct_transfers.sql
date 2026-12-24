-- Each payment with its payer as the payer was at that moment, not as the payer is today.
-- The join uses commit positions, which put all transactions in one exact order. Clocks can tie or jump.
select
    t.transfer_id,
    t.from_account_id,
    t.to_account_id,
    t.amount_paise,
    t.status,
    t.created_at,
    cast(t.created_at as date) as transfer_date,
    a.customer_id as payer_customer_id,
    c.customer_version_id as payer_version_id,
    -- A payer deleted before paying has no version; the payment still has to be counted.
    coalesce(c.risk_tier, 'unknown') as payer_risk_tier,
    coalesce(c.city, 'unknown') as payer_city
from {{ ref('stg_transfers') }} as t
inner join {{ ref('stg_accounts') }} as a
    on t.from_account_id = a.account_id
left join {{ ref('dim_customers') }} as c
    on a.customer_id = c.customer_id
    and t.created_commit_lsn >= c.valid_from_lsn
    and (t.created_commit_lsn < c.valid_to_lsn or c.valid_to_lsn is null)
