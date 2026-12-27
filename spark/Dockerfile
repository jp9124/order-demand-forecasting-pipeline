FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

RUN pip install --no-cache-dir \
    "redis>=5.0,<6" \
    "fastapi>=0.115,<1" \
    "uvicorn>=0.30,<1" \
    "pytest>=8.0,<9" \
    "httpx>=0.27,<1"

WORKDIR /opt
ENV PYTHONPATH=/opt
