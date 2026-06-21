from __future__ import annotations
from airflow.exceptions import AirflowException

import logging
from pathlib import Path

import pandas as pd

from shoptrack.config import PROCESSED_DIR



def check_output_quality(combined_file_path: str) -> dict:
    """
    Validate the combined transaction-level output before loading.
    """
    file_path = Path(combined_file_path)

    if not file_path.exists():
        raise AirflowException(f"Combined output file does not exist: {file_path}")

    df = pd.read_csv(file_path)

    if df.empty:
        raise AirflowException(f"Quality check failed: combined file is empty: {file_path}")

    distinct_branches = sorted(df["branch"].dropna().unique().tolist())

    if len(distinct_branches) != 3:
        raise AirflowException(
            f"Quality check failed: expected exactly 3 distinct branches, found {len(distinct_branches)} -> {distinct_branches}"
        )

    if df["revenue"].isna().any():
        raise AirflowException("Quality check failed: revenue column contains null values.")

    if (df["revenue"] <= 0).any():
        raise AirflowException("Quality check failed: revenue column contains zero or negative values.")

    result = {
        "combined_file": str(file_path),
        "row_count": int(len(df)),
        "distinct_branches": distinct_branches,
        "column_count": int(len(df.columns)),
    }

    logging.info("Quality check passed: %s", result)
    return result


def derive_branch_from_filename(file_path_str: str) -> str:
    """
    Infer branch name from a cleaned file path.
    """
    file_name = Path(file_path_str).name.lower()

    if "north" in file_name:
        return "North"
    if "south" in file_name:
        return "South"
    if "west" in file_name:
        return "West"

    raise ValueError(f"Could not determine branch from filename: {file_path_str}")


def combine_cleaned_files(cleaned_file_paths: list[str], run_date: str) -> dict:
    """
    Combine validated branch files into one enriched dataset and write it to disk.
    """
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    dataframes = []

    for file_path_str in cleaned_file_paths:
        file_path = Path(file_path_str)
        df = pd.read_csv(file_path)

        branch = derive_branch_from_filename(file_path_str)
        df["branch"] = branch
        df["revenue"] = df["quantity"] * df["unit_price"]

        logging.info("Read cleaned file: %s", file_path)
        logging.info("Branch assigned for %s: %s", file_path.name, branch)
        logging.info("Row count for %s: %s", file_path.name, len(df))

        dataframes.append(df)

    if not dataframes:
        raise ValueError("No cleaned files were provided for combination.")

    combined_df = pd.concat(dataframes, ignore_index=True)

    output_file_path = PROCESSED_DIR / f"combined_sales_{run_date}.csv"
    combined_df.to_csv(output_file_path, index=False)

    logging.info("Wrote combined file to %s", output_file_path)
    logging.info("Combined row count: %s", len(combined_df))
    logging.info("Combined columns: %s", list(combined_df.columns))

    return {
        "combined_file": str(output_file_path),
        "combined_rows": int(len(combined_df)),
        "source_file_count": int(len(cleaned_file_paths)),
        "columns": list(combined_df.columns),
    }

def combine_and_clean_task(**context) -> None:
    """
    Airflow task wrapper for transform stage.
    Pull cleaned file paths from XCom, combine and enrich them,
    then push the resulting combined file path and summary back to XCom.
    """
    ti = context["ti"]
    run_date = context["ds"]

    cleaned_file_paths = ti.xcom_pull(
        task_ids="validate_data",
        key="cleaned_file_paths",
    )

    if not cleaned_file_paths:
        raise ValueError("No cleaned file paths were received from validate_data via XCom.")

    result = combine_cleaned_files(cleaned_file_paths, run_date=run_date)

    ti.xcom_push(key="combined_file", value=result["combined_file"])
    ti.xcom_push(key="transform_summary", value=result)

    logging.info("Pushed combined file to XCom: %s", result["combined_file"])
    logging.info("Pushed transform summary to XCom.")

    