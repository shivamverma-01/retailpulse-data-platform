# Import python packages
import streamlit as st
import os

from snowflake.snowpark.context import get_active_session

# ============================================================
# PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="E-commerce Analytics",
    page_icon="📊",
    layout="wide"
)

# ============================================================
# SNOWFLAKE CONNECTION
# ============================================================

session = get_active_session()

HOURLY_TABLE = "ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_HOURLY"
PRODUCT_TABLE = "ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_PRODUCT"
USER_TABLE = "ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_USER"


# ============================================================
# HEADER
# ============================================================

st.title("📊 E-commerce Analytics")
st.caption("Real-Time Data Engineering & Analytics Pipeline")

st.divider()


# ============================================================
# DATE FILTER
# ============================================================

date_bounds_query = f"""
SELECT
    MIN(TO_DATE(WINDOW_START)) AS MIN_DATE,
    MAX(TO_DATE(WINDOW_START)) AS MAX_DATE
FROM {HOURLY_TABLE}
"""

date_bounds = session.sql(date_bounds_query).to_pandas()

min_date = date_bounds.iloc[0]["MIN_DATE"]
max_date = date_bounds.iloc[0]["MAX_DATE"]

if min_date is None or max_date is None:
    st.warning("No data available in MART_HOURLY.")
    st.stop()

col_filter, col_info = st.columns([2, 4])

with col_filter:
    selected_dates = st.date_input(
        "Select analysis period",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date
    )

if not isinstance(selected_dates, tuple) or len(selected_dates) != 2:
    st.info("Please select a start date and an end date.")
    st.stop()

start_date, end_date = selected_dates

# ============================================================
# KPI QUERIES
# ============================================================

kpi_query = f"""
WITH hourly AS (
    SELECT
        SUM(TOTAL_EVENTS) AS TOTAL_EVENTS,
        SUM(VIEWS) AS TOTAL_VIEWS,
        SUM(ADD_TO_CARTS) AS TOTAL_ADD_TO_CARTS,
        SUM(PURCHASES) AS TOTAL_PURCHASES,
        ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE
    FROM {HOURLY_TABLE}
    WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
      AND WINDOW_START < DATEADD(
          DAY, 1, TO_TIMESTAMP_NTZ('{end_date}')
      )
),

users AS (
    SELECT
        COUNT(DISTINCT USER_ID) AS UNIQUE_USERS
    FROM {USER_TABLE}
    WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
      AND WINDOW_START < DATEADD(
          DAY, 1, TO_TIMESTAMP_NTZ('{end_date}')
      )
)

SELECT
    h.TOTAL_EVENTS,
    u.UNIQUE_USERS,
    h.TOTAL_VIEWS,
    h.TOTAL_ADD_TO_CARTS,
    h.TOTAL_PURCHASES,
    h.TOTAL_REVENUE
FROM hourly h
CROSS JOIN users u
"""

kpi_df = session.sql(kpi_query).to_pandas()

kpis = kpi_df.iloc[0]


# ============================================================
# KPI DISPLAY
# ============================================================

st.subheader("Business Overview")

kpi1, kpi2, kpi3 = st.columns(3)
kpi4, kpi5, kpi6 = st.columns(3)

kpi1.metric(
    "Total Events",
    f"{int(kpis['TOTAL_EVENTS'] or 0):,}"
)

kpi2.metric(
    "Unique Users",
    f"{int(kpis['UNIQUE_USERS'] or 0):,}"
)

kpi3.metric(
    "Total Views",
    f"{int(kpis['TOTAL_VIEWS'] or 0):,}"
)

kpi4.metric(
    "Add to Carts",
    f"{int(kpis['TOTAL_ADD_TO_CARTS'] or 0):,}"
)

kpi5.metric(
    "Purchases",
    f"{int(kpis['TOTAL_PURCHASES'] or 0):,}"
)

kpi6.metric(
    "Total Revenue",
    f"{float(kpis['TOTAL_REVENUE'] or 0):,.2f}"
)

st.divider()


# ============================================================
# HOURLY ACTIVITY
# ============================================================

activity_query = f"""
SELECT
    WINDOW_START,
    SUM(TOTAL_EVENTS) AS TOTAL_EVENTS,
    SUM(VIEWS) AS VIEWS,
    SUM(ADD_TO_CARTS) AS ADD_TO_CARTS,
    SUM(PURCHASES) AS PURCHASES
FROM {HOURLY_TABLE}
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY, 1, TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY WINDOW_START
ORDER BY WINDOW_START
"""

activity_df = session.sql(activity_query).to_pandas()

st.subheader("Hourly Activity")
st.caption("Evolution of events, views, add-to-carts and purchases.")

st.line_chart(
    activity_df,
    x="WINDOW_START",
    y=["TOTAL_EVENTS", "VIEWS", "ADD_TO_CARTS", "PURCHASES"],
    width="stretch"
)


# ============================================================
# REVENUE EVOLUTION
# ============================================================

revenue_query = f"""
SELECT
    WINDOW_START,
    ROUND(SUM(REVENUE), 2) AS REVENUE
FROM {HOURLY_TABLE}
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY, 1, TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY WINDOW_START
ORDER BY WINDOW_START
"""

revenue_df = session.sql(revenue_query).to_pandas()

st.subheader("Revenue Evolution")
st.caption("Hourly revenue generated by the e-commerce activity.")

st.line_chart(
    revenue_df,
    x="WINDOW_START",
    y="REVENUE",
    width="stretch"
)


# ============================================================
# PRODUCT ANALYTICS
# TOP 10 PRODUCTS BY REVENUE
# ============================================================

st.subheader("Top 10 Products by Revenue")

product_revenue_query = f"""
SELECT
    PRODUCT_ID,
    ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_PRODUCT
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY,
      1,
      TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY PRODUCT_ID
ORDER BY TOTAL_REVENUE DESC
LIMIT 10
"""

product_revenue_df = session.sql(product_revenue_query).to_pandas()

st.bar_chart(
    product_revenue_df,
    x="PRODUCT_ID",
    y="TOTAL_REVENUE",
    # horizontal=True,
    width="stretch"
)


# ============================================================
# TOP 10 PRODUCTS BY PURCHASES
# ============================================================

st.subheader("Top 10 Products by Purchases")

product_purchases_query = f"""
SELECT
    PRODUCT_ID,
    SUM(PURCHASES) AS TOTAL_PURCHASES
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_PRODUCT
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY,
      1,
      TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY PRODUCT_ID
ORDER BY TOTAL_PURCHASES DESC
LIMIT 10
"""

product_purchases_df = session.sql(product_purchases_query).to_pandas()

st.bar_chart(
    product_purchases_df,
    x="PRODUCT_ID",
    y="TOTAL_PURCHASES",
    horizontal=True,
    width="stretch"
)


# ============================================================
# PRODUCT PERFORMANCE
# ============================================================

st.subheader("Product Performance")

product_performance_query = f"""
SELECT
    PRODUCT_ID,
    SUM(VIEWS) AS TOTAL_VIEWS,
    SUM(ADD_TO_CARTS) AS TOTAL_ADD_TO_CARTS,
    SUM(PURCHASES) AS TOTAL_PURCHASES,
    ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE,
    ROUND(
        SUM(REVENUE) / NULLIF(SUM(PURCHASES), 0),
        2
    ) AS REVENUE_PER_PURCHASE
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_PRODUCT
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY,
      1,
      TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY PRODUCT_ID
ORDER BY TOTAL_REVENUE DESC
"""

product_performance_df = session.sql(
    product_performance_query
).to_pandas()

st.dataframe(
    product_performance_df,
    width="stretch",
    hide_index=True
)


# ============================================================
# USER ANALYTICS
# TOP 10 USERS BY REVENUE
# ============================================================

st.header("User Analytics")

st.subheader("Top 10 Users by Revenue")

user_revenue_query = f"""
SELECT
    USER_ID,
    ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE,
    SUM(PURCHASES) AS TOTAL_PURCHASES
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_USER
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY,
      1,
      TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY USER_ID
ORDER BY TOTAL_REVENUE DESC
LIMIT 10
"""

user_revenue_df = session.sql(user_revenue_query).to_pandas()

st.bar_chart(
    user_revenue_df,
    x="USER_ID",
    y="TOTAL_REVENUE",
    # horizontal=True,
    width="stretch"
)


# ============================================================
# TOP 10 USERS BY PURCHASES
# ============================================================

st.subheader("Top 10 Users by Purchases")

user_purchases_query = f"""
SELECT
    USER_ID,
    SUM(PURCHASES) AS TOTAL_PURCHASES,
    ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_USER
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY,
      1,
      TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY USER_ID
ORDER BY TOTAL_PURCHASES DESC
LIMIT 10
"""

user_purchases_df = session.sql(user_purchases_query).to_pandas()

st.bar_chart(
    user_purchases_df,
    x="USER_ID",
    y="TOTAL_PURCHASES",
    horizontal=True,
    width="stretch"
)


# ============================================================
# USER PERFORMANCE
# ============================================================

st.subheader("User Performance")

user_performance_query = f"""
SELECT
    USER_ID,
    SUM(TOTAL_EVENTS) AS TOTAL_EVENTS,
    SUM(UNIQUE_PRODUCTS) AS TOTAL_UNIQUE_PRODUCTS,
    SUM(VIEWS) AS TOTAL_VIEWS,
    SUM(ADD_TO_CARTS) AS TOTAL_ADD_TO_CARTS,
    SUM(PURCHASES) AS TOTAL_PURCHASES,
    ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE,
    ROUND(
        SUM(REVENUE) / NULLIF(SUM(PURCHASES), 0),
        2
    ) AS REVENUE_PER_PURCHASE
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_USER
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ('{start_date}')
  AND WINDOW_START < DATEADD(
      DAY,
      1,
      TO_TIMESTAMP_NTZ('{end_date}')
  )
GROUP BY USER_ID
ORDER BY TOTAL_REVENUE DESC
"""

user_performance_df = session.sql(
    user_performance_query
).to_pandas()

st.dataframe(
    user_performance_df,
    width="stretch",
    hide_index=True
)

# ============================================================
# FOOTER
# ============================================================

st.divider()

st.caption(
    "Data source: Snowflake | "
    "DBT_PIPELINE_MARTS | "
    "Orchestrated with Apache Airflow | "
    "Author: Abass KABORE | " 
    "Repository: https://github.com/absonkab/data-engineering-ecommerce | " 
)