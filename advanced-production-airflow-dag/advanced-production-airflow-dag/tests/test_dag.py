from airflow.models import DagBag


def test_dag_loads_without_import_errors():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    assert not dag_bag.import_errors
    assert "advanced_production_pipeline" in dag_bag.dags


def test_dag_structure():
    dag = DagBag(dag_folder="dags", include_examples=False).get_dag(
        "advanced_production_pipeline"
    )
    assert dag is not None
    assert len(dag.tasks) == 15
    assert dag.schedule == "0 2 * * *"
    assert dag.max_active_runs == 1
    assert all(task.retries == 3 for task in dag.tasks)
