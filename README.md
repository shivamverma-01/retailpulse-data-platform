# Real-Time E-commerce Data Platform

An end-to-end data engineering project that converts simulated e-commerce activity into analytics-ready datasets for business reporting.

The platform ingests events in real time using Kafka, processes them with Apache Spark, and publishes analytical data to PostgreSQL and Snowflake. Apache Airflow orchestrates batch workflows, dbt transforms and validates the data, and Power BI and Streamlit provide reporting.

## Project at a glance

| **3** Data lake layers | **2** Analytical pipelines | **18** dbt models | **185** Previously passing dbt tests |
| :---: | :---: | :---: | :---: |
| Bronze, Silver, Gold | PostgreSQL and Snowflake | 9 models per database | 54 PostgreSQL + 131 Snowflake |

> The test counts reflect recorded results from the original project. They should be verified in your own environment.

## Contents

- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [How the data pipeline works](#how-the-data-pipeline-works)
- [Airflow orchestration](#airflow-orchestration)
- [Data quality and testing](#data-quality-and-testing)
- [Getting started](#getting-started)
- [Validation and documentation](#validation-and-documentation)
- [BI dashboards](#bi-dashboards)
- [Project structure](#project-structure)
- [Troubleshooting](#troubleshooting)

## Architecture

<p align="center">
  <img src="docs/images/00_architecture.png" width="80%">
</p>

<p align="center">
  <em>High-level architecture</em>
</p>

The architecture separates continuous stream processing from scheduled analytical workflows:

```text
Python Event Generator
        |
        v
 Apache Kafka
        |
        v
 Spark Structured Streaming
        |
        v
 Bronze --> Silver --> Gold (Parquet)
                         |
             +-----------+-----------+
             |                       |
             v                       v
         PostgreSQL              Snowflake
             |                       |
             v                       v
         dbt Models              dbt Models
             |                       |
             v                       v
          Power BI          Power BI / Streamlit

 Airflow orchestrates the downstream batch workflows.
```

### Data lake layers

| Layer | Purpose |
| --- | --- |
| **Bronze** | Ingests events from Kafka, parses JSON, and preserves Kafka metadata. |
| **Silver** | Cleans, validates and deduplicates events. Invalid records go to quarantine. |
| **Gold** | Aggregates clean events into hourly, product and user metrics. |

## Technology stack

| Technology | Role in the project |
| --- | --- |
| Python | Synthetic event generation and automation |
| Apache Kafka | Streaming event ingestion |
| Apache Spark 3.5.1 (PySpark) | Streaming transformations and aggregations |
| Parquet | Columnar storage for the data lake |
| PostgreSQL 15 | Local analytical serving layer |
| Snowflake | Cloud data warehouse |
| dbt Core | SQL-based data modeling and quality tests |
| Apache Airflow 2.10.5 | Batch workflow orchestration |
| Docker Compose | Reproducible local infrastructure |
| pgAdmin | PostgreSQL database administration |
| Power BI and Streamlit | Business dashboards and data visualization |

## How the data pipeline works

### 1. Ingest e-commerce events

A Python producer continuously generates simulated customer activity and publishes it as JSON to the Kafka topic `ecommerce_events`.

Each event represents a product view, add-to-cart action or purchase. The generator also intentionally introduces missing, invalid, late and duplicate records to exercise the pipeline's quality checks.

- Event generation interval: **0.5–2 seconds**
- Configured anomaly probability: **20%**
- Event-time watermark: **10 minutes**

### 2. Process events through Spark

Spark Structured Streaming reads Kafka records and writes them to the Bronze layer. The Silver job normalizes and validates the data, applies deduplication, and routes invalid events to the quarantine dataset with rejection reasons.

The Gold jobs aggregate valid events into one-hour windows and store the results as Parquet files:

```text
lake/
├── bronze/
├── silver/
├── quarantine/
├── checkpoints/
└── gold/
    ├── hourly_metrics/
    ├── product_metrics/
    └── user_metrics/
```

### 3. Publish analytical metrics

The Gold datasets feed two independent analytical destinations.

| Dataset | Grain | Example metrics |
| --- | --- | --- |
| Hourly metrics | One-hour window | Revenue, events, views and purchases |
| Product metrics | Product and hour | Product revenue, views and conversion indicators |
| User metrics | User and hour | Customer activity, purchases and engagement |

**PostgreSQL pipeline**

Spark publishes the Gold datasets to three serving tables using key-based upserts, allowing new records to be inserted and matching records to be updated.

- `gold_hourly_metrics`
- `gold_product_metrics`
- `gold_user_metrics`

**Snowflake pipeline**

1. Confirm Gold data and Spark worker resources are available.
2. Consolidate the three Gold datasets into Parquet exports.
3. Validate the exported files and upload them to an internal Snowflake stage.
4. Load and validate temporary tables.
5. Refresh the three permanent RAW tables in a single transaction.

If the transactional refresh fails, the pipeline rolls back the changes.

```text
ECOMMERCE_DB.RAW
├── RAW_HOURLY_METRICS
├── RAW_PRODUCT_METRICS
└── RAW_USER_METRICS
```

### 4. Transform data with dbt

Each database has a separate dbt project with its own configuration and connection.

| Model layer | Responsibility |
| --- | --- |
| Staging | Standardize the source records and data types |
| Intermediate | Calculate reusable business metrics and ratios |
| Marts | Expose analytics-ready datasets for dashboards |

| Analytics mart | PostgreSQL | Snowflake |
| --- | --- | --- |
| Hourly | `mart_hourly_performance` | `MART_HOURLY` |
| Product | `mart_product_performance` | `MART_PRODUCT` |
| User | `mart_user_activity` | `MART_USER` |

## Airflow orchestration

Airflow coordinates both analytical workflows. Kafka ingestion and Spark streaming jobs run independently outside the DAGs.

![Airflow PostgreSQL DAG](docs/images/09_airflow_dags.png)

Both main DAGs are configured to run hourly (`0 * * * *`), with `catchup=False` and `max_active_runs=1` to avoid backfilling historical runs and overlapping executions.

### PostgreSQL DAG — `ecommerce_pipeline`

| Task | Responsibility |
| --- | --- |
| `run_gold` | Verify the Gold datasets exist. |
| `Create_gold_tables_if_not_exist` | Prepare PostgreSQL serving tables. |
| `run_serving` | Publish Gold datasets to PostgreSQL. |
| `dbt_postgres_run` | Build the analytical models. |
| `dbt_postgres_test` | Execute dbt quality tests. |
| `dbt_postgres_docs` | Generate dbt documentation. |

![Airflow PostgreSQL DAG](docs/images/10_airflow_postgres_dag.png)

### Snowflake DAG — `snowflake_export_pipeline`

| Task | Responsibility |
| --- | --- |
| `check_gold_datasets` | Verify Gold data availability. |
| `check_spark_worker` | Check minimum Spark resources. |
| `run_spark_export` | Export consolidated Parquet files. |
| `validate_snowflake_exports` | Validate the exported datasets. |
| `load_data_into_snowflake` | Load and refresh the Snowflake RAW tables. |
| `run_dbt_snowflake_models` | Build the Snowflake analytical models. |
| `test_dbt_snowflake_models` | Run data quality tests. |
| `generate_dbt_snowflake_docs` | Generate dbt documentation. |

![Airflow Snowflake DAG](docs/images/11_airflow_snowflake_dag.png)

## Data quality and testing

Validation occurs throughout the pipeline, rather than only at the reporting stage.

| Stage | Checks |
| --- | --- |
| Silver | Mandatory fields, valid identifiers, event types, purchase prices and duplicates |
| Gold / export | Dataset availability, Spark capacity and non-empty Parquet files |
| Snowflake loading | Temporary and permanent RAW row counts, transactional validation |
| dbt | Uniqueness, non-negative metrics, consistency and valid business calculations |

Recorded dbt test results:

| dbt project | Models | Passing tests |
| --- | ---: | ---: |
| PostgreSQL | 9 | 54 |
| Snowflake | 9 | 131 |
| **Total** | **18** | **185** |

```text
Snowflake: PASS=131 WARN=0 ERROR=0 SKIP=0 TOTAL=131
```

These are previously recorded results, not guarantees for future runs.

Run the Python unit tests after starting the Spark job container:

```bash
docker compose exec spark-job pytest -v /opt/spark/tests/unit
```

The repository also contains integration tests for PostgreSQL JDBC operations, Snowflake exports and the Airflow Spark batch pool.

## Getting started

Start with the local PostgreSQL pipeline. Snowflake can be configured separately once local event processing is working.

### Prerequisites

- Docker Desktop or Docker Engine with Docker Compose v2.
- Git, if cloning the repository.
- Sufficient CPU and memory to run Kafka, Spark, Airflow and PostgreSQL. The example Spark worker uses 6 CPU cores and 6 GB RAM; the other services need additional resources.
- For Snowflake: an authorized account, warehouse, database, schemas, role, service user and RSA key pair.

### Step 1 — Clone the repository

```bash
git clone https://github.com/absonkab/data-engineering-ecommerce.git
cd data-engineering-ecommerce
```

### Step 2 — Configure the environment

Copy the example environment file:

**Linux/macOS**

```bash
cp .env.example .env
```

**Windows PowerShell**

```powershell
Copy-Item .env.example .env
```

Set your PostgreSQL and Airflow credentials, ports, Spark resource settings, and any required Snowflake values in `.env`. Replace the default example passwords and secret key.

> Important: The existing Compose and Python configurations reference `data-engineering-ecommerce` as the project name. If you renamed the folder, add `COMPOSE_PROJECT_NAME=data-engineering-ecommerce` to your local `.env` to preserve compatibility.

Never commit `.env`, private keys or sensitive configuration to Git.

### Step 3 — Build and start the local services

Run these commands from the project root, in order:

```bash
# Validate the Compose configuration
docker compose config --quiet

# Start the data infrastructure and create the Kafka topic
docker compose up -d postgres zookeeper kafka
docker compose up kafka-init

# Build the Spark job image and start the cluster
docker compose up -d --build spark spark-worker spark-job

# Launch the five streaming jobs
docker compose up -d bronze-stream silver-stream gold-hourly gold-product gold-user

# Start the event generator and local dbt runtime
docker compose up -d --build ingestion dbt

# Initialize and start Airflow
docker compose up -d airflow-init airflow-webserver airflow-scheduler

# Optional: PostgreSQL administration interface
docker compose up -d pgadmin
```

### Step 4 — Verify ingestion and streaming

```bash
docker compose ps
docker compose logs --tail=50 kafka-init ingestion
docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --list
```

Confirm that the `ecommerce_events` topic exists and that the local `lake/` directory is being populated.

Gold jobs write completed hourly windows using a 10-minute watermark, so the Gold files may not appear immediately after startup.

### Step 5 — Configure Snowflake (optional)

Until your Snowflake resources are configured, pause the Snowflake DAG to avoid failed scheduled runs.

1. Review the provisioning and loading SQL in the `snowflake/` directory. Configure the database, RAW schema, file format, stage, tables, warehouse and service-user privileges in your own account. Some scripts assume these resources or staged files already exist.
2. Configure RSA key-pair authentication for the service user.
3. Place the private key in the following local directory and configure the matching environment variables:

```text
secrets/
└── snowflake/
    ├── rsa_key.p8
    └── rsa_key.pub
```

The private key is mounted read-only into the appropriate container. Keep the private key out of version control.

4. Confirm the Snowflake runtime profile in `dbt_snowflake/runtime/profiles.yml` matches your database, role and warehouse.

```bash
docker compose up -d --build dbt-snowflake
docker compose exec dbt-snowflake dbt debug --target dev
```

The supplied SQL API integration references the upstream GitHub account. Review account-specific configuration before running administrative SQL. Snowflake compute and storage may incur charges.

### Step 6 — Run a pipeline

| Interface | Default local URL |
| --- | --- |
| Spark master UI | http://localhost:8080 |
| pgAdmin | http://localhost:5050 |
| PostgreSQL dbt docs (when started) | http://localhost:8081 |
| Airflow | http://localhost:8082 |

1. Open the Airflow interface.
2. Select `ecommerce_pipeline` or, if configured, `snowflake_export_pipeline`.
3. Enable the DAG and trigger a run once all required Gold datasets are available.
4. Open the Graph view.
5. Confirm each task completes successfully; inspect any failed task's logs.

## Validation and documentation

### Verify PostgreSQL serving tables

```bash
docker compose exec postgres psql -U data_user -d ecommerce -c "\dt gold_*"
```

Replace the username and database with your configured values if they differ.

The expected tables are `gold_hourly_metrics`, `gold_product_metrics`, and `gold_user_metrics`.

### Verify Snowflake RAW tables

```sql
SELECT COUNT(*) FROM ECOMMERCE_DB.RAW.RAW_HOURLY_METRICS;
SELECT COUNT(*) FROM ECOMMERCE_DB.RAW.RAW_PRODUCT_METRICS;
SELECT COUNT(*) FROM ECOMMERCE_DB.RAW.RAW_USER_METRICS;
```

![Snowflake RAW tables]()

### Run dbt manually

**PostgreSQL**

```bash
docker compose exec dbt dbt run
docker compose exec dbt dbt test
docker compose exec dbt dbt docs generate
```

**Snowflake**

```bash
docker compose exec dbt-snowflake dbt ls --resource-type model
docker compose exec dbt-snowflake dbt run --target dev
docker compose exec dbt-snowflake dbt test --target dev
docker compose exec dbt-snowflake dbt docs generate --target dev
```

<p align="center">
  <img src="docs/images/04_snowflake_marts.png" width="49%">
  <img src="docs/images/08_dbt_tests_summary.png" width="49%">
</p>

### Analytical mart outputs

| Hourly mart | Product mart | User mart |
|----------|----------|----------|
| ![Hourly mart](docs/images/05_mart_hourly_data.png) | ![Product mart](docs/images/06_mart_product_data.png) | ![User mart](docs/images/07_mart_user_data.png) |

### Browse the generated dbt documentation

The generated documentation includes model dependencies, schema metadata, model relationships and test results. Files such as `index.html`, `manifest.json`, `catalog.json` and `run_results.json` are stored in each dbt project's `target/` directory.

To serve the PostgreSQL documentation locally:

```bash
docker compose exec dbt dbt docs serve --host 0.0.0.0 --port 8080
```

Visit http://localhost:8081. For Snowflake dbt documentation, a separate host port mapping is required.

## BI dashboards

The analytical marts support reporting on revenue, purchases, product views, conversion indicators, customer engagement and other retail KPIs.

### Snowflake e-commerce analytics dashboard

Interactive Streamlit analytics based on curated Snowflake marts.

[View Snowflake dashboard documentation](./dashboards/snowflake/README.md)

### Power BI e-commerce analytics dashboard

Includes Power BI reports for both PostgreSQL and Snowflake sources, with overview, product and user analytics.

[View Power BI dashboard documentation](./dashboards/powerBI/README.md)

## Project structure

```text
data-engineering-ecommerce/
├── airflow/            # DAGs, plugins and orchestration scripts
├── config/             # Central configuration
├── dashboards/         # Streamlit and Power BI reports
├── dbt/                # PostgreSQL data models and tests
├── dbt_snowflake/      # Snowflake data models and tests
├── docs/               # Architecture and original screenshots
├── ingestion/          # Python Kafka producer
├── snowflake/          # Warehouse provisioning and loader
├── spark/              # Bronze, Silver, Gold and serving jobs
├── sql/serving/        # PostgreSQL table definitions
├── tests/              # Unit and integration tests
├── .env.example       # Environment variable template
└── docker-compose.yml # Docker infrastructure
```

## Troubleshooting

| Problem | What to check |
| --- | --- |
| Kafka topic is missing | Check Kafka and kafka-init logs; list topics. |
| Spark image is missing | Build spark-job and keep the original Compose project name. |
| Gold files are missing | Check streaming logs, worker resources and wait for hourly windows to close. |
| PostgreSQL tables are missing | Check database health, initialization scripts and the PostgreSQL DAG. |
| Airflow DAG fails | Inspect the failed task's logs and scheduler logs. |
| Snowflake load fails | Verify credentials, RSA key paths, role privileges and RAW-stage resources. |
| dbt tests fail | Check source data and the failed model/test logs. |

```bash
docker compose ps
docker compose logs --tail=100
docker compose logs --tail=100 airflow-scheduler
docker compose exec airflow-scheduler airflow dags list-import-errors
```

### Data persistence and shutdown

The lake and checkpoints are stored in a local bind mount, while Kafka and ZooKeeper use Docker named volumes. Back up important database data before removing containers or volumes.

To stop the project:

```bash
docker compose down
```

To restart:

```bash
docker compose up -d
```

Avoid `docker compose down -v` unless you intentionally want to delete Compose-managed volumes.

## Future improvements

- Add data freshness monitoring and automated alerts.
- Improve late-event handling and Spark resource management.
- Automate CI/CD checks for Python and dbt transformations.
- Implement additional observability and cloud deployment options.


