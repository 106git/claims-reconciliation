select raw_id, effective_payload->>'policy_id' as policy_id,
       effective_payload->>'customer_id' as customer_id,
       cast(effective_payload->>'revision' as integer) as revision,
       cast(effective_payload->>'effective_at' as date) as effective_at,
       effective_payload->>'product' as product,
       cast(effective_payload->>'premium_cents' as bigint) as premium_cents,
       md5(cast(effective_payload as varchar)) as source_hash
from {{ source('raw','bronze') }} where source='policies' and accepted
