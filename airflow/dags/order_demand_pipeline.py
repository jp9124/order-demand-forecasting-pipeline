"""End-to-end Airflow DAG for incremental order ETL, ML training, and Redis caching."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-science",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="order_demand_pipeline",
    description="Incremental PySpark ETL -> Spark MLlib model training/evaluation -> Redis prediction caching",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["demand-forecasting", "pyspark", "ml", "redis"],
) as dag:

    incremental_etl = BashOperator(
        task_id="incremental_etl",
        bash_command="PYTHONPATH=/opt python3 -m src.etl.incremental_aggregation",
    )

    train_and_evaluate = BashOperator(
        task_id="train_and_evaluate_model",
        bash_command="PYTHONPATH=/opt python3 -m src.ml.train",
    )

    cache_predictions = BashOperator(
        task_id="cache_predictions_to_redis",
        bash_command="PYTHONPATH=/opt python3 -m src.ml.cache_predictions",
    )

    incremental_etl >> train_and_evaluate >> cache_predictions
