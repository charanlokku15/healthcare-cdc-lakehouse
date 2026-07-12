-- Categorizes each provider into a review-risk tier based on their claim
-- denial rate and appointment no-show rate. This is genuine dbt-side
-- business logic layered on top of Gold's raw metrics, not a re-computation
-- of anything Spark already did.

with base as (
    select
        provider_id,
        first_name,
        last_name,
        specialty,
        network_status,
        total_claims,
        approval_rate_pct,
        denial_rate_pct,
        total_appointments,
        appointment_completion_rate_pct,
        no_show_rate_pct
    from {{ source('gold', 'provider_performance') }}
)

select
    *,
    case
        when total_claims = 0 then 'no_activity'
        when denial_rate_pct >= 15 or no_show_rate_pct >= 15 then 'high_review_priority'
        when denial_rate_pct >= 8 or no_show_rate_pct >= 8 then 'moderate_review_priority'
        else 'low_review_priority'
    end as review_priority
from base
