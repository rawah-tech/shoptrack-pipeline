from datetime import datetime, timedelta
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG
from airflow.operators.python import PythonOperator

from shoptrack.tasks.ingest import ingest_files_task
from shoptrack.tasks.validate import validate_data_task
from shoptrack.tasks.transform import combine_and_clean_task
from shoptrack.tasks.load import load_to_database_task


default_args = {
    "owner": "shoptrack",
    "email": ["admin@example.com"],
}

with DAG(
    dag_id="shoptrack_daily_pipeline",
    description="Daily ShopTrack pipeline to ingest, validate, combine, and load branch sales data.",
    start_date=datetime(2026, 4, 21),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    doc_md="""
    ### ShopTrack Daily Pipeline

    This DAG orchestrates the daily processing of sales files from the North,
    South, and West branches. It ingests raw CSV files, validates and cleans them,
    combines them into a daily summary, and loads the results into a database.
    """,
    tags=["shoptrack", "sales", "learning"],
) as dag:

    ingest_files = PythonOperator(
        task_id="ingest_files",
        python_callable=ingest_files_task,
        retries=1,
    )

    validate_data = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data_task,
        retries=1,
    )

    combine_and_clean = PythonOperator(
        task_id="combine_and_clean",
        python_callable=combine_and_clean_task,
        retries=1,
    )

    load_to_database = PythonOperator(
        task_id="load_to_database",
        python_callable=load_to_database_task,
        retries=2,
        retry_delay=timedelta(minutes=2),
    )

    ingest_files >> validate_data >> combine_and_clean >> load_to_database