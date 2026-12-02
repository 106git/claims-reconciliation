{{ config(materialized='incremental', unique_key='payment_key', incremental_strategy='delete+insert') }}
with joined as (
    select md5(p.payment_id) as payment_key,p.payment_id,c.claim_key,c.claim_id,c.customer_key,c.policy_key,
           cast(strftime(p.effective_at,'%Y%m%d') as integer) as date_key,
           p.effective_at as payment_date,p.kind,p.bank_reference,p.reverses_payment_id,p.raw_id,p.amount_cents,
           case when p.kind='reversal' then -p.amount_cents else p.amount_cents end as net_cents,
           md5(p.source_hash || c.customer_key || c.policy_key) as source_hash
    from {{ ref('stg_payments') }} p join {{ ref('fact_claim') }} c on p.claim_id=c.claim_id
)
select *,current_timestamp as model_updated_at from joined j
{% if is_incremental() %}
where not exists (select 1 from {{ this }} t where t.payment_key=j.payment_key and t.source_hash=j.source_hash)
{% endif %}
