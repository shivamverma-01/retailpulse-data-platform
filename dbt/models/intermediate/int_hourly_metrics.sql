-- Intermediate model for hourly ecommerce analytics.
--
-- This model builds on the staging layer and prepares
-- reusable hourly metrics for downstream marts.
--
-- Business grain:
-- one row per one-hour time window.
--
-- Grain:
-- (window_start, window_end)

SELECT
    window_start,
    window_end,

    -- Event activity
    total_events,
    views,
    add_to_carts,
    purchases,

    -- Revenue
    revenue,

    -- User activity
    unique_users,

    -- Purchase rate.
    --
    -- This represents the proportion of all events
    -- that are purchase events.
    CASE
        WHEN total_events > 0
        THEN purchases::NUMERIC / total_events
        ELSE 0.0
    END AS purchase_event_rate,

    -- Add-to-cart events as a proportion of views.
    CASE
        WHEN views > 0
        THEN add_to_carts::NUMERIC / views
        ELSE 0.0
    END AS view_to_cart_rate,

    -- Purchase events as a proportion of views.
    CASE
        WHEN views > 0
        THEN purchases::NUMERIC / views
        ELSE 0.0
    END AS view_to_purchase_rate,

    -- Average revenue generated per purchase.
    CASE
        WHEN purchases > 0
        THEN revenue / purchases
        ELSE 0.0
    END AS revenue_per_purchase,

    -- Average number of events per unique user.
    CASE
        WHEN unique_users > 0
        THEN total_events::NUMERIC / unique_users
        ELSE 0.0
    END AS events_per_user

FROM {{ ref('stg_hourly_metrics') }}