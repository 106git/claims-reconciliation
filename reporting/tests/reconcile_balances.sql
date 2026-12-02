select * from {{ ref('mart_claim_balance') }}
where incurred_cents!=net_paid_cents+outstanding_cents
union all
select * from {{ ref('mart_claim_balance') }} where incurred_cents<0
