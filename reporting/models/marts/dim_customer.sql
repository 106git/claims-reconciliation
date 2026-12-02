select md5(customer_id || ':' || revision) as customer_key,
       customer_id, revision, customer_name, state, raw_id,
       effective_at as valid_from,
       lead(effective_at) over(partition by customer_id order by effective_at,revision) as valid_to,
       row_number() over(partition by customer_id order by effective_at desc,revision desc)=1 as is_current
from {{ ref('stg_customers') }}
