with expected as (
    select count(*) as n,sum(case when kind='reversal' then -amount_cents else amount_cents end) as amount
    from {{ ref('stg_payments') }}
), actual as (select count(*) as n,sum(net_cents) as amount from {{ ref('fact_payment') }})
select * from expected e cross join actual a where e.n!=a.n or e.amount!=a.amount
