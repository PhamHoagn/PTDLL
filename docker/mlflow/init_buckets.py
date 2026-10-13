import os
import time

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError


endpoint = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://minio:9000")
client = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    config=Config(s3={"addressing_style": "path"}),
)

for attempt in range(30):
    try:
        existing = {bucket["Name"] for bucket in client.list_buckets()["Buckets"]}
        for name in ("bronze", "silver", "gold", "mlflow"):
            if name not in existing:
                client.create_bucket(Bucket=name)
        print("MinIO buckets are ready")
        raise SystemExit(0)
    except (BotoCoreError, ClientError, EndpointConnectionError) as exc:
        if attempt == 29:
            raise
        print(f"Waiting for MinIO: {exc}")
        time.sleep(2)
