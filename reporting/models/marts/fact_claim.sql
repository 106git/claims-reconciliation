{{ config(materialized='incremental', unique_key='claim_key', incremental_strategy='delete+insert') }}
with latest as (
    select *,row_number() over(partition by claim_id order by revision desc) as latest_rank
    from {{ ref('stg_claims') }}
), joined as (
    select md5(c.claim_id) as claim_key,c.claim_id,c.revision,c.status,c.raw_id,
           p.policy_key,d.customer_key,cast(strftime(c.effective_at,'%Y%m%d') as integer) as date_key,
           c.effective_at as valuation_date,c.incurred_cents,
           md5(c.source_hash || p.policy_key || d.customer_key) as source_hash
    from latest c
    join {{ ref('dim_policy') }} p on c.policy_id=p.policy_id and c.effective_at>=p.valid_from
        and (p.valid_to is null or c.effective_at<p.valid_to)
    join {{ ref('dim_customer') }} d on p.customer_id=d.customer_id and c.effective_at>=d.valid_from
        and (d.valid_to is null or c.effective_at<d.valid_to)
    where c.latest_rank=1
)
select *,current_timestamp as model_updated_at from joined j
{% if is_incremental() %}
where not exists (select 1 from {{ this }} t where t.claim_key=j.claim_key and t.source_hash=j.source_hash)
{% endif %}
