import io
import os
from datetime import datetime, timezone

import boto3
import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()

DATASET_URL = (
    "https://d37ci6vzurychx.cloudfront.net/"
    "trip-data/yellow_tripdata_2023-01.parquet"
)

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_RAW = os.getenv("S3_RAW_PREFIX", "raw/")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
MAX_ROWS = int(os.getenv("MAX_ROWS_PER_RUN", "50000"))

REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

if not S3_BUCKET:
    raise ValueError("S3_BUCKET_NAME is missing from the environment")

if not S3_RAW:
    raise ValueError("S3_RAW_PREFIX is missing from the environment")

s3 = boto3.client("s3", region_name=AWS_REGION)


def lambda_handler(event, context):
    """Download, sample, convert and upload the NYC taxi dataset."""

    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    s3_key = f"{S3_RAW}dataset_{run_date}.csv"

    print(f"Starting extraction for {run_date}")
    print(f"Downloading from {DATASET_URL}")

    response = requests.get(DATASET_URL, timeout=120)
    response.raise_for_status()

    download_size_mb = len(response.content) / (1024 * 1024)
    print(f"Download complete - {download_size_mb:.1f} MB")

    df = pd.read_parquet(
        io.BytesIO(response.content),
        columns=REQUIRED_COLUMNS,
        engine="pyarrow",
    )

    print(f"Parquet loaded - {len(df)} total rows")

    if len(df) > MAX_ROWS:
        df = df.sample(n=MAX_ROWS, random_state=42)

    print(f"Sampled to {len(df)} rows")

    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    csv_bytes = csv_buffer.getvalue().encode("utf-8")

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=csv_bytes,
        ContentType="text/csv",
    )

    uploaded_size_mb = len(csv_bytes) / (1024 * 1024)

    print(f"Uploaded to s3://{S3_BUCKET}/{s3_key}")
    print(f"Uploaded file size - {uploaded_size_mb:.1f} MB")

    return {
        "statusCode": 200,
        "s3_key": s3_key,
        "rows_extracted": len(df),
        "run_date": run_date,
    }