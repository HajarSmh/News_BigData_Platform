FROM apache/airflow:2.8.0

USER root
RUN apt-get update && apt-get install -y \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install apache-airflow-providers-apache-spark
RUN pip install --no-cache-dir \
    requests \
    beautifulsoup4 \
    scrapy \
    kafka-python \
    boto3 \
    minio \
    psycopg2-binary \
    pandas \
    lxml \
    langdetect \
    python-dotenv \
    pyarrow \
    great-expectations==0.18.8