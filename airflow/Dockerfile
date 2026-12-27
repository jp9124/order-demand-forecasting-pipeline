FROM apache/airflow:2.8.1-python3.10

USER root

# Install Java (architecture-independent path via /usr/lib/jvm/default-java)
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jdk-headless && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"
ENV PYTHONPATH=/opt

USER airflow

RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    redis==5.2.0
