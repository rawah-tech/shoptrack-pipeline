from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd
from airflow.exceptions import AirflowException

from shoptrack.config import EXPECTED_FILES, LANDING_DIR


def collect_input_file_paths() -> list[str]:
    """
    Validate that all expected input files exist and return their full paths.
    """
    file_paths: list[str] = []

    for filename in EXPECTED_FILES:
        file_path = LANDING_DIR / filename

        if not file_path.exists():
            raise AirflowException(f"Expected input file not found: {file_path}")

        file_paths.append(str(file_path))

    return file_paths


def log_input_file_summaries(file_paths: list[str]) -> None:
    """
    Read each CSV file and log a lightweight summary.
    """
    for file_path_str in file_paths:
        file_path = Path(file_path_str)
        df = pd.read_csv(file_path)

        logging.info("Read file: %s", file_path)
        logging.info("Row count for %s: %s", file_path.name, len(df))
        logging.info("Columns for %s: %s", file_path.name, list(df.columns))


def ingest_files_task(**context) -> None:
    """
    Airflow task wrapper for ingest stage.
    """
    ti = context["ti"]

    file_paths = collect_input_file_paths()
    log_input_file_summaries(file_paths)

    ti.xcom_push(key="file_paths", value=file_paths)
    logging.info("Pushed file paths to XCom: %s", file_paths)