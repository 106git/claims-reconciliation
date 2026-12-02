select raw_id, effective_payload->>'customer_id' as customer_id,
       cast(effective_payload->>'revision' as integer) as revision,
       cast(effective_payload->>'effective_at' as date) as effective_at,
       effective_payload->>'name' as customer_name, effective_payload->>'state' as state,
       md5(cast(effective_payload as varchar)) as source_hash
from {{ source('raw','bronze') }} where source='customers' and accepted
