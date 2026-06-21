# Advanced Production Airflow DAG

A production-style dynamic ETL DAG with:

- Dynamic tasks generated from a source configuration
- Three retries with exponential backoff
- Task-level SLAs and an SLA miss callback
- Failure and success monitoring callbacks
- Dependency chains across four TaskGroups
- Daily execution at 2:00 AM (`0 2 * * *`)
- `max_active_runs=1` and `catchup=False`

## Project structure

```text
dags/advanced_production_dag.py  # Real Airflow DAG
local_runner.py                  # Runs equivalent pipeline logic without Airflow
Dockerfile                       # Airflow 2.11.1 image
Docker-compose.yml               # Local Airflow UI and scheduler setup
tests/test_dag.py                # DagBag and structure tests
```

## Run the pipeline logic immediately

```bash
python local_runner.py
```

Output is written to `data/output/`, including `metrics/latest.json`.

## Run with Airflow

```bash
docker compose up --build
```

Open `http://localhost:8080` and sign in with `admin` / `admin`. Enable and trigger `advanced_production_pipeline`.

## Validate the Airflow DAG

Inside the container:

```bash
airflow dags list-import-errors
airflow dags test advanced_production_pipeline 2026-06-21
pytest -q
```

## Compatibility note

This project pins Airflow 2.11.1 because it supports the requested task-level `sla` option. Airflow 3 uses Deadline Alerts as the newer replacement for SLAs.
