import io
import os
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_RAW_PREFIX = os.getenv("S3_RAW_PREFIX", "raw/")
S3_PROCESSED_PREFIX = os.getenv("S3_PROCESSED_PREFIX", "processed/")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
CLOUDWATCH_NAMESPACE = os.getenv("CLOUDWATCH_NAMESPACE", "DataFlowAI")

if not S3_BUCKET:
    raise ValueError("S3_BUCKET_NAME is missing from the environment")

s3 = boto3.client("s3", region_name=AWS_REGION)
cloudwatch = boto3.client("cloudwatch", region_name=AWS_REGION)


def apply_cleaning_rules(
    df: pd.DataFrame,
) -> tuple[pd.DataFrame, int, int, int]:
    required_columns = [
        "trip_distance",
        "fare_amount",
        "passenger_count",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "total_amount",
    ]

    missing_columns = [
        column for column in required_columns if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            "Raw CSV is missing required columns: "
            + ", ".join(missing_columns)
        )

    rows_before = len(df)
    clean_df = df.copy()

    numeric_columns = [
        "trip_distance",
        "fare_amount",
        "passenger_count",
        "total_amount",
    ]

    for column in numeric_columns:
        clean_df[column] = pd.to_numeric(
            clean_df[column],
            errors="coerce",
        )

    clean_df = clean_df[
        (clean_df["trip_distance"] > 0)
        & (clean_df["trip_distance"] <= 200)
    ].copy()
    print(f"After Rule 1: {len(clean_df)} rows")

    clean_df = clean_df[
        (clean_df["fare_amount"] > 0)
        & (clean_df["fare_amount"] <= 1000)
    ].copy()
    print(f"After Rule 2: {len(clean_df)} rows")

    clean_df = clean_df[
        (clean_df["passenger_count"] >= 1)
        & (clean_df["passenger_count"] <= 8)
    ].copy()
    print(f"After Rule 3: {len(clean_df)} rows")

    clean_df["tpep_pickup_datetime"] = pd.to_datetime(
        clean_df["tpep_pickup_datetime"],
        errors="coerce",
    )
    clean_df["tpep_dropoff_datetime"] = pd.to_datetime(
        clean_df["tpep_dropoff_datetime"],
        errors="coerce",
    )

    clean_df = clean_df.dropna(
        subset=["tpep_pickup_datetime"]
    ).copy()
    print(f"After Rule 4: {len(clean_df)} rows")

    clean_df = clean_df.dropna(
        subset=["tpep_dropoff_datetime"]
    ).copy()

    clean_df = clean_df[
        clean_df["tpep_dropoff_datetime"]
        > clean_df["tpep_pickup_datetime"]
    ].copy()
    print(f"After Rule 5: {len(clean_df)} rows")

    clean_df = clean_df[
        clean_df["total_amount"] >= clean_df["fare_amount"]
    ].copy()
    print(f"After Rule 6: {len(clean_df)} rows")

    clean_df = clean_df.drop_duplicates(
        keep="first"
    ).copy()
    print(f"After Rule 7: {len(clean_df)} rows")

    rows_after = len(clean_df)
    rows_rejected = rows_before - rows_after

    print(
        f"Cleaning complete: {rows_before} input, "
        f"{rows_after} kept, {rows_rejected} rejected"
    )

    return clean_df, rows_before, rows_after, rows_rejected


def publish_metrics(
    rows_after: int,
    rows_rejected: int,
    run_date: str,
) -> None:
    cloudwatch.put_metric_data(
        Namespace=CLOUDWATCH_NAMESPACE,
        MetricData=[
            {
                "MetricName": "RowsCleaned",
                "Value": rows_after,
                "Unit": "Count",
                "Dimensions": [
                    {
                        "Name": "RunDate",
                        "Value": run_date,
                    }
                ],
            },
            {
                "MetricName": "RowsRejected",
                "Value": rows_rejected,
                "Unit": "Count",
                "Dimensions": [
                    {
                        "Name": "RunDate",
                        "Value": run_date,
                    }
                ],
            },
        ],
    )

    print("Published transformer metrics to CloudWatch")


def get_source_key(
    event: dict,
    run_date: str,
) -> str:
    try:
        encoded_key = event["Records"][0]["s3"]["object"]["key"]
        source_key = unquote_plus(encoded_key)
        print(f"S3 event source key: {source_key}")
        return source_key

    except (KeyError, IndexError, TypeError):
        source_key = f"{S3_RAW_PREFIX}dataset_{run_date}.csv"
        print(f"Manual fallback source key: {source_key}")
        return source_key


def lambda_handler(event: dict, context) -> dict:
    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    source_key = get_source_key(
        event=event,
        run_date=run_date,
    )

    output_key = (
        f"{S3_PROCESSED_PREFIX}"
        f"clean_{run_date}.csv"
    )

    print(f"Reading s3://{S3_BUCKET}/{source_key}")

    response = s3.get_object(
        Bucket=S3_BUCKET,
        Key=source_key,
    )

    raw_csv_bytes = response["Body"].read()
    df = pd.read_csv(io.BytesIO(raw_csv_bytes))

    print(f"Loaded {len(df)} rows")

    (
        clean_df,
        rows_before,
        rows_after,
        rows_rejected,
    ) = apply_cleaning_rules(df)

    csv_buffer = io.StringIO()
    clean_df.to_csv(csv_buffer, index=False)
    clean_csv_bytes = csv_buffer.getvalue().encode("utf-8")

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=output_key,
        Body=clean_csv_bytes,
        ContentType="text/csv",
    )

    print(f"Uploaded s3://{S3_BUCKET}/{output_key}")

    publish_metrics(
        rows_after=rows_after,
        rows_rejected=rows_rejected,
        run_date=run_date,
    )

    rejection_percentage = (
        rows_rejected / rows_before * 100
        if rows_before > 0
        else 0
    )

    return {
        "statusCode": 200,
        "source_key": source_key,
        "output_key": output_key,
        "rows_before": rows_before,
        "rows_after": rows_after,
        "rows_rejected": rows_rejected,
        "rejection_percentage": round(rejection_percentage, 2),
        "run_date": run_date,
    }