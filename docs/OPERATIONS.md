# Local operations guide

[Project overview](../README.md) · [Architecture](ARCHITECTURE.md)

## Service access

| Service | Default address |
| --- | --- |
| Airflow | http://localhost:8082 |
| Spark master UI | http://localhost:8080 |
| pgAdmin (optional) | http://localhost:5050 |
| PostgreSQL | localhost:5432 |
| PostgreSQL dbt documentation server | http://localhost:8081 when started |

Always keep the Compose project name `data-engineering-ecommerce` when using the unchanged infrastructure definitions from the renamed directory.

## Optional Snowflake setup

Snowflake requires an account, warehouse, database, service user, role, schemas, privileges and an RSA key pair configured for your account. Review `snowflake/01_database_setup.sql` through `snowflake/05_load_data.sql` before running individual statements; some assume resources or staged files already exist. Review and adapt account-specific settings before executing any administrative SQL. The supplied `06_api_integration.sql` references the upstream GitHub owner and should not be run unchanged to connect a different repository.

The runtime dbt profile is `dbt_snowflake/runtime/profiles.yml`. It expects the ECOMMERCE_DB database, ECOMMERCE_WH warehouse and ECOMMERCE_PIPELINE_ROLE role. Create and grant appropriate access in your own account.

Store the private key locally at `secrets/snowflake/rsa_key.p8`, set the matching environment variables in `.env`, and configure the public key on your service user. Never publish the private key. Follow the mount path in the provided template.

Start the additional runtime:

```bash
docker compose -p data-engineering-ecommerce up -d --build dbt-snowflake
docker compose -p data-engineering-ecommerce exec dbt-snowflake dbt debug --target dev
```

After confirming warehouse provisioning and Gold data, enable or trigger the Snowflake DAG. Monitor its tasks in Airflow and check the RAW tables and marts. Snowflake usage can incur costs; monitor consumption in your account.

## Monitoring and checks

```bash
docker compose -p data-engineering-ecommerce ps
docker compose -p data-engineering-ecommerce logs --tail=100 ingestion
docker compose -p data-engineering-ecommerce logs --tail=100 bronze-stream silver-stream
docker compose -p data-engineering-ecommerce logs --tail=100 gold-hourly gold-product gold-user
docker compose -p data-engineering-ecommerce exec kafka kafka-topics --bootstrap-server kafka:9092 --list
docker compose -p data-engineering-ecommerce exec airflow-scheduler airflow dags list-import-errors
docker compose -p data-engineering-ecommerce exec postgres psql -U data_user -d ecommerce -c "\dt gold_*"
```

Change the PostgreSQL username/database if you configured alternatives. Gold files must exist before either analytic DAG can complete.

## dbt workflows

```bash
docker compose -p data-engineering-ecommerce exec dbt dbt run
docker compose -p data-engineering-ecommerce exec dbt dbt test
docker compose -p data-engineering-ecommerce exec dbt dbt docs generate
docker compose -p data-engineering-ecommerce exec dbt dbt docs serve --host 0.0.0.0 --port 8080
```

For Snowflake, use the `dbt-snowflake` service with `--target dev`:

```bash
docker compose -p data-engineering-ecommerce exec dbt-snowflake dbt run --target dev
docker compose -p data-engineering-ecommerce exec dbt-snowflake dbt test --target dev
docker compose -p data-engineering-ecommerce exec dbt-snowflake dbt docs generate --target dev
```

Generated dbt artifacts are in each project's `target/` directory. The supplied Compose configuration maps the PostgreSQL docs port, not the Snowflake docs port.

## Common failure modes

| Symptom | Check |
| --- | --- |
| Spark image not found | Use the Compose project name above and build spark-job before streaming services. |
| Kafka topic absent | Inspect kafka-init status and Kafka logs before starting ingestion. |
| Gold files missing | Check Spark streaming applications, worker capacity and lake directories. |
| DAG import errors | Run the Airflow check above and inspect scheduler logs. |
| Snowflake login error | Verify account, service user, RSA key permissions, role and environment variables. |
| dbt tests fail | Inspect the failed model/test and confirm the source tables are populated. |

## Shutdown

```bash
docker compose -p data-engineering-ecommerce down
```

Back up important data before deleting or recreating containers or volumes. Never use `down -v` unless you intend to delete named volumes. The lake is stored via a local bind mount. PostgreSQL has no explicitly named data volume in the supplied Compose file; do not rely on it as a durable production database.

## Deployment scope

This Compose setup is intended for local development. It includes a Docker socket mount for Airflow and plaintext Kafka for local processing. Do not expose these services to untrusted networks or treat this as a hardened production deployment.
