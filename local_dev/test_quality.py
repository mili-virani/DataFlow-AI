import os
import sys
import traceback

import boto3
from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = os.path.abspath(
    os.path.join(
        os.path.dirname(__file__),
        "..",
    )
)

QUALITY_CHECKER_PATH = os.path.join(
    PROJECT_ROOT,
    "lambdas",
    "ai_quality_checker",
)

sys.path.insert(
    0,
    QUALITY_CHECKER_PATH,
)

from handler import lambda_handler

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_PROCESSED_PREFIX = os.getenv(
    "S3_PROCESSED_PREFIX",
    "processed/",
)
AWS_REGION = os.getenv(
    "AWS_REGION",
    "us-east-1",
)


def find_latest_processed_csv() -> str:
    if not S3_BUCKET:
        raise ValueError(
            "S3_BUCKET_NAME is missing from .env"
        )

    s3 = boto3.client(
        "s3",
        region_name=AWS_REGION,
    )

    response = s3.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix=S3_PROCESSED_PREFIX,
    )

    csv_objects = [
        item
        for item in response.get("Contents", [])
        if item["Key"].lower().endswith(".csv")
    ]

    if not csv_objects:
        raise FileNotFoundError(
            f"No processed CSV files found in "
            f"s3://{S3_BUCKET}/{S3_PROCESSED_PREFIX}"
        )

    latest_object = max(
        csv_objects,
        key=lambda item: item["LastModified"],
    )

    return latest_object["Key"]


def main() -> None:
    print("=" * 55)
    print("TESTING ai_quality_checker locally")
    print("=" * 55)

    try:
        source_key = find_latest_processed_csv()

        print(
            f"Using processed file: "
            f"s3://{S3_BUCKET}/{source_key}"
        )

        fake_event = {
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
            fake_event,
            None,
        )

        print("\nRESULT:")
        print(
            f"  Status        : "
            f"{result['statusCode']}"
        )
        print(
            f"  Source key    : "
            f"{result['source_key']}"
        )
        print(
            f"  Report key    : "
            f"{result['report_s3_key']}"
        )
        print(
            f"  Quality score : "
            f"{result['quality_score']}"
        )
        print(
            f"  Duration      : "
            f"{result['duration_ms']} ms"
        )

        if result["statusCode"] != 200:
            raise AssertionError(
                "Quality checker did not return status 200"
            )

        if not 0 <= result["quality_score"] <= 100:
            raise AssertionError(
                "Quality score is outside the 0-100 range"
            )

        print(
            "\nTest PASSED - check the S3 reports/ prefix."
        )

    except Exception:
        print("\nTest FAILED")
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()