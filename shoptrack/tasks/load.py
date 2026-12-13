from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd
import psycopg2

from shoptrack.config import load_target_database_config


def load_daily_sales_summary(combined_file_path: str, run_date: str) -> dict:
    """
    Read the combined transaction-level CSV, aggregate it by branch,
    and upsert the summary rows into Postgres.
    """
    file_path = Path(combined_file_path)
    df = pd.read_csv(file_path)

    summary_df = (
        df.groupby("branch", as_index=False)
        .agg(
            total_revenue=("revenue", "sum"),
            transaction_count=("transaction_id", "count"),
        )
    )

    summary_df["summary_date"] = run_date

    ordered_columns = [
        "summary_date",
        "branch",
        "total_revenue",
        "transaction_count",
    ]
    summary_df = summary_df[ordered_columns]

    # Load credentials when the task executes, never during DAG import.
    # The config dataclass hides its password from repr/log output.
    settings = load_target_database_config()
    conn = psycopg2.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.name,
        user=settings.user,
        password=settings.password,
    )

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS daily_sales_summary (
                        summary_date DATE NOT NULL,
                        branch TEXT NOT NULL,
                        total_revenue NUMERIC(18, 2),
                        transaction_count INTEGER,
                        PRIMARY KEY (summary_date, branch)
                    );
                    """
                )

                for row in summary_df.itertuples(index=False):
                    cur.execute(
                        """
                        INSERT INTO daily_sales_summary
                            (summary_date, branch, total_revenue, transaction_count)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (summary_date, branch)
                        DO UPDATE SET
                            total_revenue = EXCLUDED.total_revenue,
                            transaction_count = EXCLUDED.transaction_count;
                        """,
                        (
                            row.summary_date,
                            row.branch,
                            float(row.total_revenue),
                            int(row.transaction_count),
                        ),
                    )

                cur.execute(
                    """
                    SELECT summary_date, branch, total_revenue, transaction_count
                    FROM daily_sales_summary
                    WHERE summary_date = %s
                    ORDER BY branch;
                    """,
                    (run_date,),
                )

                inserted_rows = cur.fetchall()

    finally:
        conn.close()

    logging.info("Loaded summary rows into Postgres for run_date=%s", run_date)
    logging.info("Inserted/updated row count: %s", len(inserted_rows))
    logging.info("Inserted/updated rows: %s", inserted_rows)

    return {
        "combined_file": str(file_path),
        "summary_date": run_date,
        "inserted_row_count": int(len(inserted_rows)),
        "inserted_rows": inserted_rows,
    }

def load_to_database_task(**context) -> None:
    """
    Airflow task wrapper for load stage.
    Pull the combined file path from XCom, load the daily summary into Postgres,
    and push the load summary back to XCom.
    """
    ti = context["ti"]
    run_date = context["ds"]

    combined_file = ti.xcom_pull(
        task_ids="combine_and_clean",
        key="combined_file",
    )

    if not combined_file:
        raise ValueError("No combined file path was received from combine_and_clean via XCom.")

    result = load_daily_sales_summary(
        combined_file_path=combined_file,
        run_date=run_date,
    )

    ti.xcom_push(key="load_summary", value={
        "combined_file": result["combined_file"],
        "summary_date": result["summary_date"],
        "inserted_row_count": result["inserted_row_count"],
    })

    logging.info("Pushed load summary to XCom: %s", {
        "combined_file": result["combined_file"],
        "summary_date": result["summary_date"],
        "inserted_row_count": result["inserted_row_count"],
    })