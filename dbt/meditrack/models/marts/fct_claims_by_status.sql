select
    status,
    claim_count,
    total_billed,
    total_allowed,
    total_paid,
    avg_billed_amount,
    pct_of_all_claims
from {{ source('gold', 'claims_by_status') }}
