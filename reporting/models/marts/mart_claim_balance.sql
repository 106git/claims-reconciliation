with paid as (
    select claim_key,sum(net_cents) as net_paid_cents,count(*) as payment_count
    from {{ ref('fact_payment') }} group by claim_key
)
select c.*,d.state,d.customer_name,p.product,p.policy_id,
       coalesce(b.net_paid_cents,0) as net_paid_cents,
       c.incurred_cents-coalesce(b.net_paid_cents,0) as outstanding_cents,
       coalesce(b.payment_count,0) as payment_count,
       case when coalesce(b.net_paid_cents,0)>c.incurred_cents then 'overpaid'
            when c.status='closed' and c.incurred_cents!=coalesce(b.net_paid_cents,0) then 'closed_unsettled'
            else 'balanced' end as financial_status,
       dense_rank() over(partition by p.product order by c.incurred_cents desc) as exposure_rank_in_product,
       sum(c.incurred_cents) over(partition by p.product order by c.valuation_date,c.claim_id
           rows between unbounded preceding and current row) as cumulative_product_incurred_cents
from {{ ref('fact_claim') }} c
join {{ ref('dim_customer') }} d using(customer_key)
join {{ ref('dim_policy') }} p using(policy_key)
left join paid b using(claim_key)
