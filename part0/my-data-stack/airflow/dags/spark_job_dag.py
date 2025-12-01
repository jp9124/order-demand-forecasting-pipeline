from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {"owner": "user", "start_date": datetime(2023, 1, 1)}

with DAG(
    "spark_job_dag",
    default_args=default_args,
    schedule_interval=None,
) as dag:

    run_spark = BashOperator(
        task_id="run_spark_job",
        bash_command="""
        docker exec spark-master \
        spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/app/wordcount.py
        """
    )

run_spark
