from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    "ml_training_pipeline",
    default_args=default_args,
    schedule_interval=timedelta(seconds=20),
    catchup=False,
) as dag:

    train_model = BashOperator(
        task_id="train_model",
        bash_command="python3 /opt/processing/ml/train.py"
    )
