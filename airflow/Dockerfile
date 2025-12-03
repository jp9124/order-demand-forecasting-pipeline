FROM apache/airflow:2.8.1-python3.10

USER root

# Install Java 17 and set JAVA_HOME to the correct directory
RUN apt-get update && apt-get install -y default-jdk

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Install Python packages as airflow user
USER airflow
RUN pip install pyspark redis
