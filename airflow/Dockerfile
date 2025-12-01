FROM apache/airflow:2.8.1-python3.10

USER root
RUN apt-get update && apt-get install -y python3-pip

# Install Spark so Airflow DAGs can trigger spark jobs
RUN pip3 install pyspark redis

USER airflow
