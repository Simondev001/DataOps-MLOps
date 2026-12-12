# Airflow local

Airflow shares the project-level `.env` and runs DAG tasks in Docker. Start all
commands below from the repository root so Compose can read that file.

## Prerequisites

- Docker Desktop with Docker Compose v2 running.
- A root `.env` created from `.env.example` and configured for local PostgreSQL.

## Start the services

Start Kafka and the application PostgreSQL first. This also creates the
`infra_default` network used by the Airflow worker:

```powershell
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

Validate and build the Airflow image, then initialize and start Airflow:

```powershell
docker compose --env-file .env -f airflow/docker-compose.yaml config --quiet
docker compose --env-file .env -f airflow/docker-compose.yaml build
docker compose --env-file .env -f airflow/docker-compose.yaml up airflow-init
docker compose --env-file .env -f airflow/docker-compose.yaml up -d
```

Open the Airflow UI at <http://localhost:8080>. The local default login is
`airflow` / `airflow`; change it with `_AIRFLOW_WWW_USER_USERNAME` and
`_AIRFLOW_WWW_USER_PASSWORD` in the root `.env` before starting Airflow.

## Connections used by the DATA-06 DAG

The worker receives these Airflow connections through `AIRFLOW_CONN_*`
environment variables. They are built from the root `.env`, so no manual
connection creation in the UI is needed:

- `air_quality_postgres`: application database at `air-quality-postgres:5432`,
  using `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD`.
- `air_quality_kafka`: Kafka bootstrap address `kafka:9094` on the shared
  Docker network.

Environment-defined Airflow connections are resolved at task runtime and do
not appear in the Connections UI. See the [Airflow connection documentation](https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/connection.html#storing-connections-in-environment-variables).

The Compose file defaults `ENV_FILE_PATH` to `../.env`. To use a different
configuration file, set `ENV_FILE_PATH` explicitly; paths are resolved relative
to `airflow/docker-compose.yaml`.
