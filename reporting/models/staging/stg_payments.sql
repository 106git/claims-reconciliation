select raw_id, effective_payload->>'payment_id' as payment_id,
       effective_payload->>'claim_id' as claim_id,
       cast(effective_payload->>'effective_at' as date) as effective_at,
       effective_payload->>'kind' as kind,
       effective_payload->>'reference' as bank_reference,
       effective_payload->>'reverses_payment_id' as reverses_payment_id,
       cast(effective_payload->>'amount_cents' as bigint) as amount_cents,
       md5(cast(effective_payload as varchar)) as source_hash
from {{ source('raw','bronze') }} where source='payments' and accepted
