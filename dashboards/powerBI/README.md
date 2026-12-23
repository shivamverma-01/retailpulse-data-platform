# RetailPulse | Power BI reporting

[Back to project](../../README.md#power-bi-e-commerce-analytics-dashboard)

The two supplied report files provide the same reporting concept against different data platforms:

| Report | Connection |
| --- | --- |
| [ecommerce_analytics_postgres.pbix](ecommerce_analytics_postgres.pbix) | Local PostgreSQL dbt marts |
| [ecommerce_analytics_snowflake.pbix](ecommerce_analytics_snowflake.pbix) | Snowflake dbt marts |

## Configure your data source

Open a report in Power BI Desktop and replace any original connection details with your own authorized data source. Refresh the model only after the corresponding Airflow pipeline and dbt transformations have completed.

| Model query | PostgreSQL: ecommerce.analytics | Snowflake: ECOMMERCE_DB.DBT_PIPELINE_MARTS |
| --- | --- | --- |
| MART_HOURLY | mart_hourly_performance | MART_HOURLY |
| MART_PRODUCT | mart_product_performance | MART_PRODUCT |
| MART_USER | mart_user_activity | MART_USER |

For PostgreSQL, use the configured host port (default localhost:5432), database, username and password. For Snowflake, use your own server/account, warehouse, user and role. Connection helpers are provided in `settings.sql` and the Snowflake dashboard SQL folder.

Maintain the existing Power Query names so the shipped model's calculated columns, DAX measures, relationships and visuals remain compatible.

## Report model

The shared date dimension connects to the Date column in each fact query with a one-to-many, single-direction relationship. Use the date dimension for period filtering across all report pages.

The retained DAX definitions are available here:

- [Date dimension](dax/dim_date.dax)
- [Fact date columns](dax/fact_date_columns.dax)
- [Measures](dax/measures.dax)

Validate date/time fields and keep user/product identifiers as text. Hourly distinct counts are not additive: use a distinct count over the user identifiers for the global user KPI.

## Report pages

### Business overview

Events, unique users, views, carts, purchases, revenue and activity over time.

![Supplied overview example](screenshots/overview.png)

### Product performance

Top products by revenue and purchases, plus detailed product metrics.

![Supplied product example](screenshots/product_analytics.png)

### Customer activity

Top users by revenue and purchases, plus engagement and transactional metrics.

![Supplied customer example](screenshots/user_analytics.png)

The PBIX files and screenshots are original supplied artifacts; preview values are not new results. Inspect saved connection details and report data before publishing. See [provenance](../../docs/UPSTREAM.md).
