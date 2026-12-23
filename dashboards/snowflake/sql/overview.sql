-- ============================================================
-- E-COMMERCE ANALYTICS
-- PAGE: OVERVIEW
-- SOURCE: DBT_PIPELINE_MARTS
-- ============================================================

USE DATABASE ECOMMERCE_DB;
USE SCHEMA DBT_PIPELINE_MARTS;

-- ============================================================
-- 0. ANALYSIS PERIOD
-- ============================================================

-- Modify these dates to change the analysis period.

SET START_DATE = '2026-11-27';
SET END_DATE   = '2026-11-30';


-- ============================================================
-- 1. BUSINESS KPIs
-- ============================================================

WITH hourly AS (
    SELECT
        SUM(TOTAL_EVENTS) AS TOTAL_EVENTS,
        SUM(VIEWS) AS TOTAL_VIEWS,
        SUM(ADD_TO_CARTS) AS TOTAL_ADD_TO_CARTS,
        SUM(PURCHASES) AS TOTAL_PURCHASES,
        ROUND(SUM(REVENUE), 2) AS TOTAL_REVENUE
    FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_HOURLY
    WHERE WINDOW_START >= TO_TIMESTAMP_NTZ($START_DATE)
      AND WINDOW_START < DATEADD(
          DAY, 1, TO_TIMESTAMP_NTZ($END_DATE)
      )
),

users AS (
    SELECT
        COUNT(DISTINCT USER_ID) AS UNIQUE_USERS
    FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_USER
    WHERE WINDOW_START >= TO_TIMESTAMP_NTZ($START_DATE)
      AND WINDOW_START < DATEADD(
          DAY, 1, TO_TIMESTAMP_NTZ($END_DATE)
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
CROSS JOIN users u;


-- ============================================================
-- 2. HOURLY ACTIVITY
-- ============================================================

SELECT
    WINDOW_START,
    SUM(TOTAL_EVENTS) AS TOTAL_EVENTS,
    SUM(VIEWS) AS VIEWS,
    SUM(ADD_TO_CARTS) AS ADD_TO_CARTS,
    SUM(PURCHASES) AS PURCHASES
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_HOURLY
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ($START_DATE)
  AND WINDOW_START < DATEADD(
      DAY, 1, TO_TIMESTAMP_NTZ($END_DATE)
  )
GROUP BY WINDOW_START
ORDER BY WINDOW_START;

-- ============================================================
-- 3. REVENUE EVOLUTION
-- ============================================================

SELECT
    WINDOW_START,
    ROUND(SUM(REVENUE), 2) AS REVENUE
FROM ECOMMERCE_DB.DBT_PIPELINE_MARTS.MART_HOURLY
WHERE WINDOW_START >= TO_TIMESTAMP_NTZ($START_DATE)
  AND WINDOW_START < DATEADD(
      DAY, 1, TO_TIMESTAMP_NTZ($END_DATE)
  )
GROUP BY WINDOW_START
ORDER BY WINDOW_START;