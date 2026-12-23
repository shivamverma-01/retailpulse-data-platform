-- Mart model for hourly ecommerce performance.
--
-- This model exposes hourly KPIs in a format
-- designed for dashboards and analytical consumption.
--
-- Business grain:
-- one row per time window.

SELECT
    window_start,
    window_end,

    -- Activity
    total_events,
    views,
    add_to_carts,
    purchases,

    -- Revenue
    revenue,
    revenue_per_purchase,

    -- User activity
    unique_users,

    -- Purchase behavior
    purchase_event_rate,

    -- Activities behavior
    view_to_cart_rate,
    view_to_purchase_rate,
    events_per_user

FROM {{ ref('int_hourly_metrics') }}