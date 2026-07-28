import os

from dotenv import load_dotenv
from sqlalchemy import URL, create_engine
from sqlalchemy.engine import Engine

load_dotenv()


def get_engine() -> Engine:
    """Create and return a SQLAlchemy engine for RDS MySQL."""

    host = os.getenv("RDS_HOST")
    port = int(os.getenv("RDS_PORT", "3306"))
    database = os.getenv("RDS_DATABASE", "dataflow_db")
    username = os.getenv("RDS_USERNAME", "admin")
    password = os.getenv("RDS_PASSWORD")

    missing = []

    if not host:
        missing.append("RDS_HOST")

    if not password:
        missing.append("RDS_PASSWORD")

    if missing:
        raise ValueError(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    connection_url = URL.create(
        drivername="mysql+pymysql",
        username=username,
        password=password,
        host=host,
        port=port,
        database=database,
    )

    return create_engine(
        connection_url,
        pool_pre_ping=True,
        pool_recycle=300,
        connect_args={
            "connect_timeout": 10,
            "read_timeout": 60,
            "write_timeout": 60,
        },
    )
