# ShopTrack Airflow Pipeline

ShopTrack is a small Apache Airflow pipeline that ingests branch sales CSV files, validates and cleans the data, combines branch data into a daily dataset, and loads a daily branch summary into PostgreSQL.

## Pipeline

The DAG is defined in `dags/shoptrack_pipeline.py`.

Task order:

```text
ingest_files -> validate_data -> combine_and_clean -> load_to_database
```

What each task does:

- `ingest_files`: checks that the expected branch CSV files exist in `data/landing`.
- `validate_data`: removes rows with null quantity, negative unit price, or duplicate transaction IDs.
- `combine_and_clean`: combines cleaned files, assigns branch names, calculates revenue, and writes a combined CSV.
- `load_to_database`: aggregates sales by branch and upserts rows into the `daily_sales_summary` PostgreSQL table.

## Prerequisites

Use Linux or WSL for Airflow. The existing helper script uses Linux paths and the checked-in local virtualenv should not be reused.

Required services:

- Python 3.12
- PostgreSQL
- Redis, only if using `CeleryExecutor`

Required Python packages:

- `apache-airflow`
- `pandas`
- `faker`
- `psycopg2-binary`
- Airflow Celery/Postgres/Redis extras if running with Celery

## Local Setup

Create a fresh virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
```

Install Airflow and project dependencies. Pick an Airflow version that matches your environment and install it with the official constraints file:

```bash
export AIRFLOW_VERSION=2.10.5
export PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
export CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

pip install "apache-airflow[celery,postgres,redis]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
pip install pandas faker psycopg2-binary
```

Set Airflow environment variables:

```bash
export AIRFLOW_HOME="$(pwd)"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
```

For CeleryExecutor, also configure PostgreSQL and Redis. `scripts/airflow_env.sh` is a local example, but update credentials before using it.

## Database Setup

Create one PostgreSQL database for Airflow metadata and one for the ShopTrack warehouse.

Example SQL:

```sql
CREATE DATABASE airflow_meta;
CREATE DATABASE shoptrack_warehouse;

CREATE USER airflow_user WITH PASSWORD 'change-me';
CREATE USER shoptrack_user WITH PASSWORD 'change-me';

GRANT ALL PRIVILEGES ON DATABASE airflow_meta TO airflow_user;
GRANT ALL PRIVILEGES ON DATABASE shoptrack_warehouse TO shoptrack_user;
```

Update database settings through environment variables, Airflow Connections, or a secrets backend. Avoid committing real credentials.

The current code reads warehouse settings from `shoptrack/config.py`.

## Generate Sample Data

The sample data generator creates the expected landing files:

```bash
python scripts/generate_data.py
```

Expected files:

```text
data/landing/sales_north.csv
data/landing/sales_south.csv
data/landing/sales_west.csv
```

## Initialize Airflow

Run database migrations:

```bash
airflow db migrate
```

Create an admin user:

```bash
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com
```

Start Airflow:

```bash
airflow webserver --port 8080
airflow scheduler
```

If using `CeleryExecutor`, start Redis and a worker as well:

```bash
airflow celery worker
```

## Run the DAG

Trigger from the UI at `http://localhost:8080`, or from the CLI:

```bash
airflow dags trigger shoptrack_daily_pipeline
```

For a one-off local test:

```bash
airflow dags test shoptrack_daily_pipeline 2026-05-01
```

Successful runs write a combined CSV to:

```text
data/processed/combined_sales_<run_date>.csv
```

The load task upserts summary rows into:

```text
daily_sales_summary
```

## Validation

Basic syntax check:

```bash
python -m compileall dags shoptrack scripts
```

Airflow DAG import check:

```bash
python -c "from airflow.models import DagBag; db = DagBag(dag_folder='dags', include_examples=False); print(db.import_errors)"
```

The import check should print an empty dictionary.

## Git Notes

Runtime files are intentionally ignored:

- `.venv`
- `logs`
- Airflow generated config and PID files
- local SQLite/database backups
- generated CSV data
- Python cache files

Before pushing, review tracked files:

```bash
git status --short
git add README.md .gitignore dags shoptrack scripts
git commit -m "Add ShopTrack Airflow pipeline"
git push
```
