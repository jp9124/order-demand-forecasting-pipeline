FROM apache/spark:4.1.0-preview4-scala2.13-java21-python3-r-ubuntu

# Spark image already includes Python and PySpark
USER root
RUN apt-get update && apt-get install -y python3-pip

# Install extra Python libraries you need
RUN pip3 install pandas redis pyspark

WORKDIR /opt
