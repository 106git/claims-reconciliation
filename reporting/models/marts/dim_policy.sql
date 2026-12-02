select md5(policy_id || ':' || revision) as policy_key,
       policy_id, customer_id, revision, product, premium_cents, raw_id,
       effective_at as valid_from,
       lead(effective_at) over(partition by policy_id order by effective_at,revision) as valid_to,
       row_number() over(partition by policy_id order by effective_at desc,revision desc)=1 as is_current
from {{ ref('stg_policies') }}
