import io
import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import numpy as np
import pandas as pd
from dotenv import load_dotenv

from deepseek_client import get_quality_report

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_REPORTS_PREFIX = os.getenv(
    "S3_REPORTS_PREFIX",
    "reports/",
)
AWS_REGION = os.getenv(
    "AWS_REGION",
    "us-east-1",
)
CLOUDWATCH_NAMESPACE = os.getenv(
    "CLOUDWATCH_NAMESPACE",
    "DataFlowAI",
)

SAMPLE_ROWS_FOR_STATS = 200
SAMPLE_ROWS_FOR_PROMPT = 10

if not S3_BUCKET:
    raise ValueError(
        "S3_BUCKET_NAME is missing from the environment"
    )

if not S3_REPORTS_PREFIX:
    raise ValueError(
        "S3_REPORTS_PREFIX is missing from the environment"
    )

s3 = boto3.client(
    "s3",
    region_name=AWS_REGION,
)

cloudwatch = boto3.client(
    "cloudwatch",
    region_name=AWS_REGION,
)


def compute_quality_stats(df: pd.DataFrame) -> dict:
    if df.empty:
        raise ValueError(
            "The processed CSV contains no rows"
        )

    required_columns = [
        "fare_amount",
        "trip_distance",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            "Processed CSV is missing required columns: "
            + ", ".join(missing_columns)
        )

    sample = df.sample(
        n=min(SAMPLE_ROWS_FOR_STATS, len(df)),
        random_state=42,
    ).copy()

    row_count = len(df)

    null_rate_pct = round(
        float(sample.isnull().mean().mean() * 100),
        3,
    )

    duplicate_rate_pct = round(
        float(sample.duplicated().mean() * 100),
        3,
    )

    outlier_mask = pd.Series(
        False,
        index=sample.index,
    )

    numeric_summary = {}

    for column in required_columns:
        numeric_values = pd.to_numeric(
            sample[column],
            errors="coerce",
        )

        valid_values = numeric_values.dropna()

        if valid_values.empty:
            numeric_summary[column] = {
                "mean": None,
                "std": None,
                "min": None,
                "max": None,
            }
            continue

        mean = float(valid_values.mean())
        std = float(valid_values.std(ddof=0))
        minimum = float(valid_values.min())
        maximum = float(valid_values.max())

        numeric_summary[column] = {
            "mean": round(mean, 2),
            "std": round(std, 2),
            "min": round(minimum, 2),
            "max": round(maximum, 2),
        }

        if std > 0:
            z_scores = np.abs(
                (numeric_values - mean) / std
            )

            outlier_mask |= z_scores > 3

    outlier_rate_pct = round(
        float(outlier_mask.mean() * 100),
        3,
    )

    return {
        "row_count": row_count,
        "null_rate_pct": null_rate_pct,
        "duplicate_rate_pct": duplicate_rate_pct,
        "outlier_rate_pct": outlier_rate_pct,
        "numeric_summary": numeric_summary,
    }


def publish_quality_score(
    quality_score: float,
) -> None:
    cloudwatch.put_metric_data(
        Namespace=CLOUDWATCH_NAMESPACE,
        MetricData=[
            {
                "MetricName": "QualityScore",
                "Value": quality_score,
                "Unit": "None",
                "Timestamp": datetime.now(timezone.utc),
            }
        ],
    )

    print(
        f"Published QualityScore={quality_score} "
        f"to {CLOUDWATCH_NAMESPACE}"
    )


def get_s3_event_details(
    event: dict,
) -> tuple[str, str]:
    try:
        record = event["Records"][0]

        bucket_name = record["s3"]["bucket"]["name"]

        source_key = unquote_plus(
            record["s3"]["object"]["key"]
        )

        return bucket_name, source_key

    except (
        KeyError,
        IndexError,
        TypeError,
    ) as error:
        raise ValueError(
            "A valid S3 event is required"
        ) from error


def lambda_handler(
    event: dict,
    context,
) -> dict:
    start_time = time.time()
    run_date = datetime.now(
        timezone.utc
    ).strftime("%Y-%m-%d")

    source_bucket, source_key = get_s3_event_details(
        event
    )

    report_key = (
        f"{S3_REPORTS_PREFIX}"
        f"quality_{run_date}.json"
    )

    print(
        f"Reading cleaned CSV from "
        f"s3://{source_bucket}/{source_key}"
    )

    response = s3.get_object(
        Bucket=source_bucket,
        Key=source_key,
    )

    csv_bytes = response["Body"].read()

    df = pd.read_csv(
        io.BytesIO(csv_bytes)
    )

    print(
        f"Loaded {len(df)} rows and "
        f"{len(df.columns)} columns"
    )

    stats = compute_quality_stats(df)

    print(
        "Computed quality statistics: "
        + json.dumps(stats, indent=2)
    )

    prompt_sample = df.sample(
        n=min(SAMPLE_ROWS_FOR_PROMPT, len(df)),
        random_state=42,
    )

    sample_csv = prompt_sample.to_csv(
        index=False
    )

    print("Calling DeepSeek API")

    ai_report = get_quality_report(
        stats=stats,
        sample_csv=sample_csv,
    )

    quality_score = float(
        ai_report["quality_score"]
    )

    full_report = {
        "run_date": run_date,
        "source_file": source_key,
        "stats": stats,
        "ai_report": ai_report,
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    report_bytes = json.dumps(
        full_report,
        indent=2,
    ).encode("utf-8")

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=report_key,
        Body=report_bytes,
        ContentType="application/json",
    )

    print(
        f"Uploaded quality report to "
        f"s3://{S3_BUCKET}/{report_key}"
    )

    publish_quality_score(
        quality_score
    )

    duration_ms = int(
        (time.time() - start_time) * 1000
    )

    print(
        f"Quality checker completed in "
        f"{duration_ms} ms with score "
        f"{quality_score}"
    )

    return {
        "statusCode": 200,
        "source_key": source_key,
        "report_s3_key": report_key,
        "quality_score": quality_score,
        "duration_ms": duration_ms,
    }