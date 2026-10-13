FROM ghcr.io/mlflow/mlflow:v3.5.0

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "boto3>=1.40,<2"

COPY init_buckets.py /opt/init_buckets.py

