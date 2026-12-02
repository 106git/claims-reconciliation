select raw_id, effective_payload->>'claim_id' as claim_id,
       effective_payload->>'policy_id' as policy_id,
       cast(effective_payload->>'revision' as integer) as revision,
       cast(effective_payload->>'effective_at' as date) as effective_at,
       effective_payload->>'status' as status,
       cast(effective_payload->>'incurred_cents' as bigint) as incurred_cents,
       md5(cast(effective_payload as varchar)) as source_hash
from {{ source('raw','bronze') }} where source='claims' and accepted
