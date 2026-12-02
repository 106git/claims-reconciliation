select r.* from {{ ref('fact_payment') }} r
left join {{ ref('fact_payment') }} p on r.reverses_payment_id=p.payment_id
where r.kind='reversal' and (p.payment_id is null or p.kind!='payment' or r.amount_cents!=p.amount_cents
    or r.claim_key!=p.claim_key or r.net_cents != -p.net_cents)
