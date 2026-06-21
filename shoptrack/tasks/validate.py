from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from shoptrack.config import VALIDATED_DIR


def validate_and_clean_file(file_path_str: str) -> dict:
    """
    Validate one input CSV file, drop invalid rows, write a cleaned copy,
    and return a summary dictionary.
    """
    file_path = Path(file_path_str)
    VALIDATED_DIR.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(file_path)

    null_quantity_mask = df["quantity"].isna()
    negative_price_mask = df["unit_price"] < 0
    duplicate_transaction_mask = df["transaction_id"].duplicated(keep="first")

    null_quantity_count = int(null_quantity_mask.sum())
    negative_price_count = int(negative_price_mask.sum())
    duplicate_transaction_count = int(duplicate_transaction_mask.sum())

    invalid_row_mask = (
        null_quantity_mask
        | negative_price_mask
        | duplicate_transaction_mask
    )

    removed_row_count = int(invalid_row_mask.sum())
    cleaned_df = df.loc[~invalid_row_mask].copy()

    if removed_row_count == 0:
        logging.info("File %s passed all checks.", file_path.name)
    else:
        logging.info(
            "File %s failed checks -> null quantity: %s, negative unit_price: %s, duplicate transaction_id: %s",
            file_path.name,
            null_quantity_count,
            negative_price_count,
            duplicate_transaction_count,
        )
        logging.info(
            "Removed %s invalid rows from %s",
            removed_row_count,
            file_path.name,
        )

    cleaned_file_path = VALIDATED_DIR / file_path.name
    cleaned_df.to_csv(cleaned_file_path, index=False)

    logging.info("Wrote cleaned file to %s", cleaned_file_path)
    logging.info("Cleaned row count for %s: %s", file_path.name, len(cleaned_df))

    return {
        "source_file": str(file_path),
        "cleaned_file": str(cleaned_file_path),
        "original_rows": int(len(df)),
        "removed_rows": removed_row_count,
        "cleaned_rows": int(len(cleaned_df)),
        "null_quantity_rows": null_quantity_count,
        "negative_price_rows": negative_price_count,
        "duplicate_transaction_rows": duplicate_transaction_count,
    }

def validate_data_task(**context) -> None:
    """
    Airflow task wrapper for validation stage.
    Pull raw file paths from XCom, validate each file, and push cleaned file paths
    plus validation summaries back to XCom.
    """
    ti = context["ti"]

    file_paths = ti.xcom_pull(task_ids="ingest_files", key="file_paths")

    if not file_paths:
        raise ValueError("No input file paths were received from ingest_files via XCom.")

    cleaned_file_paths = []
    validation_summaries = []

    for file_path in file_paths:
        result = validate_and_clean_file(file_path)
        cleaned_file_paths.append(result["cleaned_file"])
        validation_summaries.append(result)

    ti.xcom_push(key="cleaned_file_paths", value=cleaned_file_paths)
    ti.xcom_push(key="validation_summaries", value=validation_summaries)

    logging.info("Pushed cleaned file paths to XCom: %s", cleaned_file_paths)
    logging.info("Pushed validation summaries to XCom.")