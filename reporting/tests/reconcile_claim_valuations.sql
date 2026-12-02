with expected as (
    select count(*) as n,sum(incurred_cents) as amount from (
        select *,row_number() over(partition by claim_id order by revision desc) as r
        from {{ ref('stg_claims') }}
    ) where r=1
), actual as (select count(*) as n,sum(incurred_cents) as amount from {{ ref('fact_claim') }})
select * from expected e cross join actual a where e.n!=a.n or e.amount!=a.amount
