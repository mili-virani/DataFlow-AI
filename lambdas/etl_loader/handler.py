import io
import os
from datetime import datetime, timezone
from typing import Any
from urllib.parse import unquote_plus

import boto3
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import text

from db import get_engine

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_PROCESSED_PREFIX = os.getenv(
    "S3_PROCESSED_PREFIX",
    "processed/",
)
CLOUDWATCH_NAMESPACE = os.getenv(
    "CLOUDWATCH_NAMESPACE",
    "DataFlowAI",
)
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

if not S3_BUCKET:
    raise ValueError(
        "S3_BUCKET_NAME is missing from environment variables"
    )

s3 = boto3.client("s3", region_name=AWS_REGION)
cloudwatch = boto3.client(
    "cloudwatch",
    region_name=AWS_REGION,
)

COLUMN_MAPPING = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "total_amount": "total_amount",
}

DATABASE_COLUMNS = [
    "pipeline_run_date",
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

def get_s3_source(
    event: dict[str, Any],
    run_date: str,
) -> tuple[str, str]:
    """Get the bucket and object key from S3 or EventBridge events."""

    # Direct S3 notification or Lambda console test event
    try:
        record = event["Records"][0]["s3"]
        bucket = record["bucket"]["name"]
        key = unquote_plus(record["object"]["key"])

        print(
            f"Triggered by direct S3 event: "
            f"s3://{bucket}/{key}"
        )

        return bucket, key

    except (KeyError, IndexError, TypeError):
        pass

    # EventBridge event created from an S3 Object Created event
    try:
        detail = event["detail"]
        bucket = detail["bucket"]["name"]
        key = unquote_plus(detail["object"]["key"])

        print(
            f"Triggered by EventBridge: "
            f"s3://{bucket}/{key}"
        )

        return bucket, key

    except (KeyError, TypeError):
        pass

    # Manual invocation with no S3 or EventBridge event
    key = (
        f"{S3_PROCESSED_PREFIX}"
        f"clean_{run_date}.csv"
    )

    print(
        f"Manual invocation: using "
        f"s3://{S3_BUCKET}/{key}"
    )

    return S3_BUCKET, key


def prepare_dataframe(
    dataframe: pd.DataFrame,
    run_date: str,
) -> pd.DataFrame:
    """Validate and prepare the cleaned dataframe for MySQL."""

    if dataframe.empty:
        raise ValueError(
            "The processed CSV is empty"
        )

    missing_source_columns = [
        column
        for column in COLUMN_MAPPING
        if column not in dataframe.columns
    ]

    if missing_source_columns:
        raise ValueError(
            "Processed CSV is missing required columns: "
            + ", ".join(missing_source_columns)
        )

    prepared = dataframe.rename(
        columns=COLUMN_MAPPING
    ).copy()

    prepared["pipeline_run_date"] = run_date

    prepared["pickup_datetime"] = pd.to_datetime(
        prepared["pickup_datetime"],
        errors="raise",
    )

    prepared["dropoff_datetime"] = pd.to_datetime(
        prepared["dropoff_datetime"],
        errors="raise",
    )

    return prepared[DATABASE_COLUMNS]


def publish_metrics(
    rows_loaded: int,
    duration_ms: int,
    run_date: str,
) -> None:
    """Publish loader metrics to CloudWatch."""

    cloudwatch.put_metric_data(
        Namespace=CLOUDWATCH_NAMESPACE,
        MetricData=[
            {
                "MetricName": "RowsLoaded",
                "Dimensions": [
                    {
                        "Name": "RunDate",
                        "Value": run_date,
                    }
                ],
                "Value": rows_loaded,
                "Unit": "Count",
            },
            {
                "MetricName": "PipelineDurationMs",
                "Dimensions": [
                    {
                        "Name": "RunDate",
                        "Value": run_date,
                    }
                ],
                "Value": duration_ms,
                "Unit": "Milliseconds",
            },
        ],
    )

    print(
        f"Published RowsLoaded={rows_loaded} and "
        f"PipelineDurationMs={duration_ms}"
    )


def lambda_handler(
    event: dict[str, Any],
    context: Any,
) -> dict[str, Any]:
    """Load a cleaned S3 CSV into RDS MySQL."""

    start_time = datetime.now(timezone.utc)
    run_date = start_time.strftime("%Y-%m-%d")

    bucket, source_key = get_s3_source(
        event,
        run_date,
    )

    if not source_key.startswith(
        S3_PROCESSED_PREFIX
    ):
        raise ValueError(
            f"Unexpected S3 key: {source_key}. "
            f"Expected prefix: {S3_PROCESSED_PREFIX}"
        )

    print(
        f"Reading cleaned CSV from "
        f"s3://{bucket}/{source_key}"
    )

    response = s3.get_object(
        Bucket=bucket,
        Key=source_key,
    )

    dataframe = pd.read_csv(
        io.BytesIO(
            response["Body"].read()
        )
    )

    print(
        f"Loaded {len(dataframe)} rows and "
        f"{len(dataframe.columns)} columns"
    )

    prepared_dataframe = prepare_dataframe(
        dataframe,
        run_date,
    )

    print("Connecting to RDS MySQL")

    engine = get_engine()

    with engine.begin() as connection:
        # Make retries idempotent for the current run date.
        deleted_rows = connection.execute(
            text(
                """
                DELETE FROM nyc_taxi_clean
                WHERE pipeline_run_date = :run_date
                """
            ),
            {"run_date": run_date},
        ).rowcount

        if deleted_rows:
            print(
                f"Removed {deleted_rows} existing rows "
                f"for run date {run_date}"
            )

        prepared_dataframe.to_sql(
            name="nyc_taxi_clean",
            con=connection,
            if_exists="append",
            index=False,
            chunksize=1000,
            method="multi",
        )

        end_time = datetime.now(timezone.utc)

        duration_ms = int(
            (
                end_time - start_time
            ).total_seconds()
            * 1000
        )

        connection.execute(
            text(
                """
                INSERT INTO pipeline_runs (
                    run_date,
                    rows_after_cleaning,
                    pipeline_status,
                    duration_seconds
                )
                VALUES (
                    :run_date,
                    :rows_after_cleaning,
                    :pipeline_status,
                    :duration_seconds
                )
                """
            ),
            {
                "run_date": run_date,
                "rows_after_cleaning": len(
                    prepared_dataframe
                ),
                "pipeline_status": "success",
                "duration_seconds": max(
                    1,
                    duration_ms // 1000,
                ),
            },
        )

    print(
        f"Inserted {len(prepared_dataframe)} rows "
        f"into nyc_taxi_clean"
    )

    print(
        "Inserted pipeline execution record "
        "into pipeline_runs"
    )

    publish_metrics(
        rows_loaded=len(prepared_dataframe),
        duration_ms=duration_ms,
        run_date=run_date,
    )

    engine.dispose()

    print(
        f"Loader completed successfully in "
        f"{duration_ms} ms"
    )

    return {
        "statusCode": 200,
        "run_date": run_date,
        "bucket": bucket,
        "source_key": source_key,
        "rows_loaded": len(
            prepared_dataframe
        ),
        "duration_ms": duration_ms,
    }
