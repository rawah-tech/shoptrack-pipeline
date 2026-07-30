import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LANDING_DIR = PROJECT_ROOT / "data" / "landing"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
VALIDATED_DIR = PROCESSED_DIR / "validated"

EXPECTED_FILES = [
    "sales_north.csv",
    "sales_south.csv",
    "sales_west.csv",
]

TARGET_DATABASE_ENV_VARS = (
    "SHOPTRACK_DB_HOST",
    "SHOPTRACK_DB_PORT",
    "SHOPTRACK_DB_NAME",
    "SHOPTRACK_DB_USER",
    "SHOPTRACK_DB_PASSWORD",
)


class ConfigurationError(ValueError):
    """Raised when required runtime configuration is missing or invalid."""


@dataclass(frozen=True)
class TargetDatabaseConfig:
    """Validated PostgreSQL connection settings for the warehouse load task."""

    host: str
    port: int
    name: str
    user: str
    password: str = field(repr=False)


def load_target_database_config(
    environ: Mapping[str, str] | None = None,
) -> TargetDatabaseConfig:
    """
    Read and validate warehouse connection settings at task execution time.

    Delaying validation keeps the Airflow DAG importable without database
    credentials while ensuring the load task fails with a clear message.
    """
    values = os.environ if environ is None else environ
    missing = [
        variable
        for variable in TARGET_DATABASE_ENV_VARS
        if not values.get(variable, "").strip()
    ]

    if missing:
        raise ConfigurationError(
            "Missing required database environment variables: "
            + ", ".join(missing)
        )

    raw_port = values["SHOPTRACK_DB_PORT"].strip()
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise ConfigurationError(
            "SHOPTRACK_DB_PORT must be an integer between 1 and 65535."
        ) from exc

    if not 1 <= port <= 65535:
        raise ConfigurationError(
            "SHOPTRACK_DB_PORT must be an integer between 1 and 65535."
        )

    return TargetDatabaseConfig(
        host=values["SHOPTRACK_DB_HOST"].strip(),
        port=port,
        name=values["SHOPTRACK_DB_NAME"].strip(),
        user=values["SHOPTRACK_DB_USER"].strip(),
        password=values["SHOPTRACK_DB_PASSWORD"],
    )
