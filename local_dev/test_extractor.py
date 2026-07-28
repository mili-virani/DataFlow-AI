import os
import sys
import traceback

PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

EXTRACTOR_PATH = os.path.join(
    PROJECT_ROOT,
    "lambdas",
    "etl_extractor",
)

sys.path.insert(0, EXTRACTOR_PATH)

from handler import lambda_handler


def main():
    print("=" * 50)
    print("TESTING etl_extractor locally")
    print("=" * 50)

    try:
        result = lambda_handler({}, None)

        print("\nRESULT:")
        print(f"  Status   : {result['statusCode']}")
        print(f"  S3 key   : {result['s3_key']}")
        print(f"  Rows     : {result['rows_extracted']}")
        print(f"  Run date : {result['run_date']}")
        print("\nTest PASSED - check your S3 bucket.")

    except Exception:
        print("\nTest FAILED")
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()