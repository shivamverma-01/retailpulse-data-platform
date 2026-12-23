-- Intermediate model for product-level ecommerce analytics.
--
-- This model builds on the staging layer and prepares
-- reusable product-level metrics for downstream marts.

SELECT
    -- Product and time dimensions
    window_start,
    window_end,
    product_id,

    -- Event volume
    total_events,
    views,
    add_to_carts,
    purchases,

    -- Revenue
    revenue,

    -- User metrics
    unique_users,
    unique_viewers,
    unique_buyers,

    -- Existing conversion metric
    conversion_rate,

    -- Number of purchases relative to all events.
    CASE
        WHEN total_events > 0
        THEN purchases::NUMERIC / total_events
        ELSE 0.0
    END AS purchase_event_rate,

    -- Add-to-cart events as a proportion of view events.
    CASE
        WHEN views > 0
        THEN add_to_carts::NUMERIC / views
        ELSE 0.0
    END AS view_to_cart_rate,

    -- Purchase events as a proportion of add-to-cart events.
    CASE
        WHEN add_to_carts > 0
        THEN purchases::NUMERIC / add_to_carts
        ELSE 0.0
    END AS cart_to_purchase_rate,

    -- Average revenue generated per purchase.
    CASE
        WHEN purchases > 0
        THEN revenue / purchases
        ELSE 0.0
    END AS revenue_per_purchase,

    -- Average revenue generated per estimated unique buyer.
    CASE
        WHEN unique_buyers > 0
        THEN revenue / unique_buyers
        ELSE 0.0
    END AS revenue_per_buyer,

    -- Revenue generated relative to the number of view events.
    CASE
        WHEN views > 0
        THEN revenue / views
        ELSE 0.0
    END AS revenue_per_view,

    -- Average number of events generated per user.
    CASE
        WHEN unique_users > 0
        THEN total_events::NUMERIC / unique_users
        ELSE 0.0
    END AS events_per_user

FROM {{ ref('stg_product_metrics') }}