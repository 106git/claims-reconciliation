select md5(claim_id) as claim_key,claim_id,status,revision
from {{ ref('stg_claims') }}
qualify row_number() over(partition by claim_id order by revision desc)=1
