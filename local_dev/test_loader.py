import os
import sys
import traceback

PROJECT_ROOT = os.path.abspath(
    os.path.join(
        os.path.dirname(__file__),
        "..",
    )
)

LOADER_PATH = os.path.join(
    PROJECT_ROOT,
    "lambdas",
    "etl_loader",
)

sys.path.insert(0, LOADER_PATH)

from handler import lambda_handler


def main() -> None:
    print("=" * 60)
    print("TESTING etl_loader LOCALLY")
    print("=" * 60)

    mock_event = {
        "Records": [
            {
                "s3": {
                    "bucket": {
                        "name": "dataflow-ai-bucket"
                    },
                    "object": {
                        "key": (
                            "processed/"
                            "clean_2026-07-27.csv"
                        )
                    },
                }
            }
        ]
    }

    try:
        result = lambda_handler(
            mock_event,
            None,
        )

        print("\nRESULT")
        print("-" * 60)
        print(
            f"Status      : "
            f"{result['statusCode']}"
        )
        print(
            f"Run date    : "
            f"{result['run_date']}"
        )
        print(
            f"Source key  : "
            f"{result['source_key']}"
        )
        print(
            f"Rows loaded : "
            f"{result['rows_loaded']}"
        )
        print(
            f"Duration    : "
            f"{result['duration_ms']} ms"
        )

        if result["statusCode"] != 200:
            raise AssertionError(
                "Loader did not return statusCode 200"
            )

        if result["rows_loaded"] <= 0:
            raise AssertionError(
                "Loader did not insert any rows"
            )

        print("\nTest PASSED")

    except Exception:
        print("\nTest FAILED")
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
mysql -h dataflow-ai-db.cmdwa6miw2or.us-east-1.rds.amazonaws.com -u admin -p dataflow_db -e "SELECT COUNT(*) FROM nyc_taxi_clean;"
