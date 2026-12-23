# Architecture and data contracts

[Project overview](../README.md)

## Data flow

```mermaid
flowchart LR
    subgraph Ingestion
      A[Python producer] --> B[Kafka]
    end
    subgraph Lake
      B --> C[Bronze Parquet]
      C --> D[Silver Parquet]
      C --> Q[Quarantine]
      D --> E[Gold Parquet]
    end
    E --> P[PostgreSQL]
    E --> X[Parquet export]
    X --> S[Snowflake]
    P --> M[dbt marts]
    S --> N[dbt marts]
    M --> R[Power BI]
    N --> R
    N --> T[Streamlit]
```

The ingestion and streaming containers create the data products continuously. Airflow coordinates the downstream batch operations; it does not act as the stream processor.

## Event contract

The synthetic producer publishes to `ecommerce_events`.

| Field | Spark type | Meaning |
| --- | --- | --- |
| event_id | string | Event identifier |
| user_id | integer | Synthetic customer identifier |
| product_id | integer | Synthetic item identifier |
| event_type | string | Retail activity type |
| price | double | Purchase amount, when applicable |
| timestamp | timestamp | Event time |

The producer can generate missing fields, invalid values, late arrivals and duplicate events. The Bronze schema adds Kafka topic, partition, offset and timestamp metadata. Silver performs validation and deduplication with a watermark; quarantine preserves invalid records for review.

## Gold contracts

| Dataset | Grain | PostgreSQL serving table |
| --- | --- | --- |
| hourly_metrics | Time window | gold_hourly_metrics |
| product_metrics | Time window + product | gold_product_metrics |
| user_metrics | Time window + user | gold_user_metrics |

The lake is mounted at `/lake` in the relevant containers. The shared source configuration in `config/config.py` controls paths and stream settings.

## Snowflake warehouse path

1. Verify the three Gold datasets.
2. Check available Spark worker resources.
3. Consolidate the datasets into Parquet exports.
4. Validate exported files.
5. Load the internal stage and temporary tables.
6. Validate record counts and refresh the permanent RAW tables transactionally.
7. Build and test dbt models.
8. Generate the dbt documentation artifacts.

The final marts reside in `ECOMMERCE_DB.DBT_PIPELINE_MARTS` with the supplied runtime profile.

## Data model guidance

Additive metrics such as revenue and event counts can be aggregated across windows. Distinct users, products, buyers and viewers are measured at their underlying grain and must not be summed across windows as global distinct counts.

## Original reference artifacts

The supplied architecture image and execution screenshots remain unchanged in `docs/images/`. They are upstream reference material, not evidence of a new deployment.
