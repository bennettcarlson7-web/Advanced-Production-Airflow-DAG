from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

DAG_ID = "advanced_production_pipeline"
BASE_DIR = Path("/opt/airflow/data")
SOURCES = {
    "customers": [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Linus"}],
    "orders": [{"id": 101, "customer_id": 1, "amount": 125.50}],
    "products": [{"id": 501, "name": "Keyboard", "active": True}],
}


def notify_failure(context: dict[str, Any]) -> None:
    task_instance = context.get("task_instance")
    logging.error(
        "MONITORING_ALERT dag_id=%s task_id=%s run_id=%s try_number=%s",
        context.get("dag").dag_id if context.get("dag") else "unknown",
        task_instance.task_id if task_instance else "unknown",
        context.get("run_id", "unknown"),
        task_instance.try_number if task_instance else "unknown",
    )


def notify_success(context: dict[str, Any]) -> None:
    logging.info(
        "PIPELINE_SUCCESS dag_id=%s run_id=%s",
        context.get("dag").dag_id if context.get("dag") else "unknown",
        context.get("run_id", "unknown"),
    )


def extract_source(source_name: str, records: list[dict[str, Any]]) -> str:
    raw_dir = BASE_DIR / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    destination = raw_dir / f"{source_name}.json"
    destination.write_text(json.dumps(records, indent=2), encoding="utf-8")
    logging.info("Extracted %s records from %s", len(records), source_name)
    return str(destination)


def validate_source(source_name: str) -> str:
    source_file = BASE_DIR / "raw" / f"{source_name}.json"
    if not source_file.exists():
        raise AirflowException(f"Missing extracted file: {source_file}")
    records = json.loads(source_file.read_text(encoding="utf-8"))
    if not isinstance(records, list) or not records:
        raise AirflowException(f"No valid records found for {source_name}")
    logging.info("Validated %s records for %s", len(records), source_name)
    return str(source_file)


def transform_source(source_name: str) -> str:
    source_file = BASE_DIR / "raw" / f"{source_name}.json"
    records = json.loads(source_file.read_text(encoding="utf-8"))
    transformed = [
        {**record, "source": source_name, "processed_at": datetime.now(UTC).isoformat()}
        for record in records
    ]
    processed_dir = BASE_DIR / "processed"
    processed_dir.mkdir(parents=True, exist_ok=True)
    destination = processed_dir / f"{source_name}.json"
    destination.write_text(json.dumps(transformed, indent=2), encoding="utf-8")
    logging.info("Transformed %s records for %s", len(transformed), source_name)
    return str(destination)


def load_source(source_name: str) -> str:
    source_file = BASE_DIR / "processed" / f"{source_name}.json"
    records = json.loads(source_file.read_text(encoding="utf-8"))
    warehouse_dir = BASE_DIR / "warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    destination = warehouse_dir / f"{source_name}.jsonl"
    with destination.open("w", encoding="utf-8") as output:
        for record in records:
            output.write(json.dumps(record) + "\n")
    logging.info("Loaded %s records into %s", len(records), destination)
    return str(destination)


def publish_metrics() -> None:
    warehouse_dir = BASE_DIR / "warehouse"
    files = sorted(warehouse_dir.glob("*.jsonl"))
    metrics = {
        "datasets_loaded": len(files),
        "records_loaded": sum(
            len(path.read_text(encoding="utf-8").splitlines()) for path in files
        ),
        "published_at": datetime.now(UTC).isoformat(),
    }
    metrics_dir = BASE_DIR / "metrics"
    metrics_dir.mkdir(parents=True, exist_ok=True)
    (metrics_dir / "latest.json").write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )
    logging.info("Published metrics: %s", metrics)


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    logging.error(
        "SLA_MISS dag_id=%s tasks=%s blocking_tasks=%s",
        dag.dag_id,
        task_list,
        blocking_task_list,
    )


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id=DAG_ID,
    description="Production-style dynamic ETL pipeline with retries, SLA, monitoring, and task groups",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["production", "dynamic", "etl", "monitoring"],
    sla_miss_callback=sla_miss_callback,
    on_success_callback=notify_success,
) as dag:
    start = EmptyOperator(task_id="start")

    with TaskGroup(group_id="extract_and_validate") as extract_and_validate:
        for source_name, records in SOURCES.items():
            extract = PythonOperator(
                task_id=f"extract_{source_name}",
                python_callable=extract_source,
                op_kwargs={"source_name": source_name, "records": records},
                sla=timedelta(minutes=5),
            )
            validate = PythonOperator(
                task_id=f"validate_{source_name}",
                python_callable=validate_source,
                op_kwargs={"source_name": source_name},
                sla=timedelta(minutes=8),
            )
            extract >> validate

    with TaskGroup(group_id="transform") as transform:
        transform_tasks = [
            PythonOperator(
                task_id=f"transform_{source_name}",
                python_callable=transform_source,
                op_kwargs={"source_name": source_name},
                sla=timedelta(minutes=12),
            )
            for source_name in SOURCES
        ]

    with TaskGroup(group_id="load") as load:
        load_tasks = [
            PythonOperator(
                task_id=f"load_{source_name}",
                python_callable=load_source,
                op_kwargs={"source_name": source_name},
                sla=timedelta(minutes=15),
            )
            for source_name in SOURCES
        ]

    with TaskGroup(group_id="monitoring") as monitoring:
        publish = PythonOperator(
            task_id="publish_metrics",
            python_callable=publish_metrics,
            sla=timedelta(minutes=20),
        )
        complete = EmptyOperator(task_id="complete")
        publish >> complete

    start >> extract_and_validate
    extract_and_validate >> transform
    transform >> load
    load >> monitoring
