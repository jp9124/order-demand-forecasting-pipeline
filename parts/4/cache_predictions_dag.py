from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    "cache_predictions_pipeline",
    default_args=default_args,
    schedule_interval=timedelta(seconds=20),
    catchup=False,
) as dag:

    cache_predictions = BashOperator(
        task_id="cache_predictions",
        bash_command="python3 /opt/processing/ml/cache_predictions.py"
    )
