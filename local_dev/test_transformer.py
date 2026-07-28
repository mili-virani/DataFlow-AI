import os
import sys
import traceback

import boto3
from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

TRANSFORMER_PATH = os.path.join(
    PROJECT_ROOT,
    "lambdas",
    "etl_transformer",
)

sys.path.insert(0, TRANSFORMER_PATH)

from handler import lambda_handler

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_RAW_PREFIX = os.getenv("S3_RAW_PREFIX", "raw/")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")


def find_latest_raw_csv() -> str:
    if not S3_BUCKET:
        raise ValueError("S3_BUCKET_NAME is missing from .env")

    s3 = boto3.client(
        "s3",
        region_name=AWS_REGION,
    )

    response = s3.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix=S3_RAW_PREFIX,
    )

    csv_objects = [
        obj
        for obj in response.get("Contents", [])
        if obj["Key"].lower().endswith(".csv")
    ]

    if not csv_objects:
        raise FileNotFoundError(
            f"No CSV files found in "
            f"s3://{S3_BUCKET}/{S3_RAW_PREFIX}"
        )

    latest_object = max(
        csv_objects,
        key=lambda obj: obj["LastModified"],
    )

    return latest_object["Key"]


def main() -> None:
    print("=" * 50)
    print("TESTING etl_transformer locally")
    print("=" * 50)

    try:
        source_key = find_latest_raw_csv()

        mock_event = {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {
                            "name": S3_BUCKET,
                        },
                        "object": {
                            "key": source_key,
                        },
                    },
                }
            ]
        }

        result = lambda_handler(
            mock_event,
            None,
        )

        print("\nRESULT:")
        print(f"  Status        : {result['statusCode']}")
        print(f"  Source key    : {result['source_key']}")
        print(f"  Output key    : {result['output_key']}")
        print(f"  Rows before   : {result['rows_before']}")
        print(f"  Rows after    : {result['rows_after']}")
        print(f"  Rows rejected : {result['rows_rejected']}")
        print(
            f"  Rejection %   : "
            f"{result['rejection_percentage']:.2f}%"
        )

        if result["rows_after"] > result["rows_before"]:
            raise AssertionError(
                "rows_after cannot exceed rows_before"
            )

        if (
            result["rows_before"]
            != result["rows_after"]
            + result["rows_rejected"]
        ):
            raise AssertionError(
                "Row counts are inconsistent"
            )

        print("\nTest PASSED - check S3 processed/")

    except Exception:
        print("\nTest FAILED")
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()