from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "start_date": datetime(2024, 1, 1),
}
with DAG(
    "incremental_aggregation",
    default_args=default_args,
    schedule_interval=timedelta(seconds=4),   # runs every 4 seconds
    catchup=False,
) as dag:

    run_incremental = BashOperator(
        task_id="run_incremental",
        bash_command="python3 /opt/processing/incremental/incremental_aggregate.py",
    )
