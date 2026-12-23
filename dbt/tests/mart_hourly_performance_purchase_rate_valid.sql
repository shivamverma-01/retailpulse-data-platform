-- Business test:
-- Purchase rate must be between 0 and 1.

SELECT
    window_start,
    window_end,
    purchase_event_rate

FROM {{ ref('mart_hourly_performance') }}

WHERE purchase_event_rate < 0
   OR purchase_event_rate > 1