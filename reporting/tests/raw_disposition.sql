select * from {{ source('raw','bronze') }} where accepted=(rejection_reason is not null)
