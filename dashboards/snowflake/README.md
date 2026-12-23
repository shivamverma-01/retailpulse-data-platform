# RetailPulse | Snowflake analytics

[Back to project](../../README.md#snowflake-e-commerce-analytics-dashboard)

The supplied Streamlit application is a business analytics interface built on the Snowflake dbt marts. It uses the curated warehouse data rather than querying live Kafka events.

## Inputs

| Source model | Analysis |
| --- | --- |
| DBT_PIPELINE_MARTS.MART_HOURLY | Events, sales and engagement by hour |
| DBT_PIPELINE_MARTS.MART_PRODUCT | Product-level metrics |
| DBT_PIPELINE_MARTS.MART_USER | Customer activity and purchase metrics |

These models are under the `ECOMMERCE_DB` database in the supplied runtime configuration.

## Run in your environment

1. Configure your Snowflake account and role using the [operations guide](../../docs/OPERATIONS.md).
2. Execute the export and dbt DAG and confirm the three marts are accessible.
3. Open a Streamlit application in your authorized Snowflake environment and use the supplied [streamlit_app.py](streamlit_app.py).
4. Grant only necessary access to the marts and compute.
5. Select a date range and confirm the displayed metrics against the analytical SQL.

The application is intended for Streamlit in Snowflake. Review the retained source before deploying it to a different environment; the original repository reference in its footer remains unchanged.

## Dashboard sections

### Overview

Activity and revenue over time, with overall engagement and purchase indicators.

![Supplied overview example](screenshots/overview.png)

### Product insights

Revenue and purchase rankings, with detailed product performance.

![Supplied product example](screenshots/product_analytics.png)

### User insights

User-level spending and engagement, with detailed metrics.

![Supplied user example](screenshots/user_analytics.png)

## SQL reference

- [Overview](sql/overview.sql)
- [Product analytics](sql/product_analytics.sql)
- [User analytics](sql/user_analytics.sql)
- [Connection settings](sql/settings.sql)

The SQL can be reviewed and executed in Snowflake Worksheets. Set any date-range variables for your own data. The screenshots are retained upstream examples, not new run results. See [provenance](../../docs/UPSTREAM.md).
