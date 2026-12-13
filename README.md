# ShopTrack Data Pipeline

ShopTrack is an Apache Airflow ETL pipeline that validates multi-branch sales
files, transforms transaction data into daily revenue metrics, and idempotently
loads the results into PostgreSQL.

It demonstrates practical data-engineering concerns: orchestration, data-quality
checks, deterministic sample data, environment-based configuration, XCom task
coordination, aggregation, and conflict-safe warehouse loading.

## Pipeline at a glance

```mermaid
flowchart LR
    A["Branch CSV files"] --> B["Ingest"]
    B --> C["Validate"]
    C --> D["Transform"]
    D --> E[("PostgreSQL")]
```

| Stage | Responsibility |
| --- | --- |
| Ingest | Verifies that the North, South, and West branch files exist and records their paths in XCom. |
| Validate | Removes rows with null quantities, negative prices, or duplicate transaction IDs. |
| Transform | Combines clean files, derives branch names, calculates transaction revenue, and checks the final dataset. |
| Load | Aggregates daily branch revenue and transaction counts, then upserts the summary into PostgreSQL. |

The load is repeatable. The target table uses `(summary_date, branch)` as its
primary key, and `ON CONFLICT` updates an existing daily summary instead of
inserting a duplicate.

## Technology stack

| Technology | Version | Purpose |
| --- | --- | --- |
| Python | 3.12 | Pipeline and data-processing runtime |
| Apache Airflow | 2.10.5 | DAG scheduling and task orchestration |
| pandas | 2.1.4 | CSV validation, transformation, and aggregation |
| PostgreSQL | User-provided local instance | Warehouse storage |
| psycopg2-binary | 2.9.10 | PostgreSQL driver |
| Faker | 30.8.2 | Deterministic synthetic sales data |

Direct dependencies are pinned in `requirements.txt`. The same file references
Airflow's official Python 3.12 constraints, which also makes the compatible
transitive dependency set reproducible.

## Project structure

```text
.
├── dags/
│   └── shoptrack_pipeline.py
├── scripts/
│   ├── airflow_env.sh
│   └── generate_data.py
├── shoptrack/
│   ├── config.py
│   └── tasks/
│       ├── ingest.py
│       ├── load.py
│       ├── transform.py
│       └── validate.py
├── tests/
│   └── test_pipeline_tasks.py
├── .env.example
├── requirements-dev.txt
└── requirements.txt
```

Airflow configuration, logs, metadata databases, generated CSV files, local
credentials, and virtual environments are runtime artifacts and are intentionally
excluded from version control. The CSV inputs are recreated with
`python scripts/generate_data.py` rather than committed.

## Prerequisites

- Linux or WSL
- Python 3.12
- PostgreSQL
- Git

Redis and Celery are not required for the local portfolio setup. It uses
Airflow's `SequentialExecutor` by default.

## Quick start

### 1. Clone and install

```bash
git clone https://github.com/rawah-tech/shoptrack-pipeline.git
cd shoptrack-pipeline

python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### 2. Create the PostgreSQL database

Open PostgreSQL as an administrator:

```bash
sudo -u postgres psql
```

Create a dedicated local role and database. Choose your own password:

```sql
CREATE ROLE shoptrack_user WITH LOGIN PASSWORD 'choose-a-local-password';
CREATE DATABASE shoptrack_warehouse OWNER shoptrack_user;
\q
```

Do not reuse a personal, shared, or production password.

### 3. Configure the application

```bash
cp .env.example .env
```

Edit `.env` and replace the username and password placeholders with the local
PostgreSQL values created above. Then load the environment:

```bash
source scripts/airflow_env.sh
```

The helper script:

- resolves the repository path dynamically;
- loads the untracked `.env` file;
- activates `.venv`;
- keeps Airflow runtime state under the ignored `.airflow/` directory;
- disables example DAGs; and
- selects `SequentialExecutor` for a simple local setup.

### 4. Generate deterministic input data

```bash
python scripts/generate_data.py
```

This creates:

```text
data/landing/sales_north.csv
data/landing/sales_south.csv
data/landing/sales_west.csv
```

The generator uses fixed random seeds, so reviewers can reproduce the same
portfolio dataset and its intentional quality problems.

### 5. Start Airflow

For a local demonstration, Airflow's standalone command initializes its metadata
database, creates a local administrator, and starts the required components:

```bash
airflow standalone
```

The terminal prints the generated local administrator credentials. Open
`http://localhost:8080`, sign in, and enable `shoptrack_daily_pipeline`.

In a second terminal:

```bash
cd shoptrack-pipeline
source scripts/airflow_env.sh
airflow dags trigger shoptrack_daily_pipeline
```

You can also execute a bounded one-off DAG test:

```bash
airflow dags test shoptrack_daily_pipeline 2026-05-01
```

## Verify the result

Successful runs write the transaction-level combined file to:

```text
data/processed/combined_sales_<run_date>.csv
```

They also create or update `daily_sales_summary` in PostgreSQL. Query it with:

```bash
PGPASSWORD="${SHOPTRACK_DB_PASSWORD}" psql \
  --host "${SHOPTRACK_DB_HOST}" \
  --port "${SHOPTRACK_DB_PORT}" \
  --username "${SHOPTRACK_DB_USER}" \
  --dbname "${SHOPTRACK_DB_NAME}" \
  --command "SELECT * FROM daily_sales_summary ORDER BY summary_date, branch;"
```

## Configuration

Warehouse settings are read only when the load task runs. This keeps DAG parsing
independent from database availability while still failing clearly if required
configuration is absent.

| Variable | Required | Purpose |
| --- | --- | --- |
| `SHOPTRACK_DB_HOST` | Yes | PostgreSQL hostname or IP address |
| `SHOPTRACK_DB_PORT` | Yes | PostgreSQL port, validated as `1-65535` |
| `SHOPTRACK_DB_NAME` | Yes | Target warehouse database |
| `SHOPTRACK_DB_USER` | Yes | Dedicated application role |
| `SHOPTRACK_DB_PASSWORD` | Yes | Application-role password |

No database credential is stored in Python source code. The password is also
excluded from the configuration object's representation to reduce accidental
logging.

## Verified execution in GitHub Actions

The [pipeline test workflow](.github/workflows/pipeline-tests.yml) uses
Python 3.12, the pinned Apache Airflow dependencies and a disposable PostgreSQL
16 service. It imports the four-task DAG, executes unit tests and runs a
synthetic three-branch dataset through ingest, validation, transformation,
and PostgreSQL loading **twice** to verify upsert idempotency.

The warehouse connection is read from environment variables **when the load
task executes**; no password is stored in the DAG or in tracked files.
Synthetic test output is ignored by Git. The workflow does not use your local
PostgreSQL database, Airflow metadata, or deployment credentials.

This is a code-path integration test, not a full Airflow scheduler and
Celery/Redis distributed-executor deployment test. Live deployments require
separate operational acceptance tests.

## Validation and tests

Run the fast unit tests without PostgreSQL or Airflow services:

```bash
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

Check Python syntax:

```bash
python -m compileall -q dags shoptrack scripts tests
```

Run the pinned linter:

```bash
ruff check dags shoptrack scripts tests
```

After installing the pinned dependencies, verify that Airflow can parse the DAG:

```bash
airflow dags list-import-errors
airflow dags list | grep shoptrack_daily_pipeline
```

The import-error command should report no errors.

## Data-quality rules

The validation and transform stages currently enforce:

- all three expected branch files must exist;
- `quantity` must not be null;
- `unit_price` must not be negative;
- `transaction_id` must be unique within each branch file;
- the combined dataset must not be empty;
- exactly three branches must be present; and
- calculated revenue must be non-null and greater than zero.

Each validation task records original, removed, and cleaned row counts so the
reason for rejected data is visible in Airflow logs and XCom metadata.

## Tracked runtime-data cleanup (December 2026)

A repository audit found and removed **255 Airflow log files (~269 MB)**, five
generated runtime/configuration/database files (including an Airflow SQLite
metadata backup), and eight generated sales CSVs from the current Git tree.
The pipeline's DAG, Python modules, tests, requirements, and data generator
were retained. Use the generator in Quick start to recreate input data.

The old scripts/airflow_env.sh also contained a database username/password
inside PostgreSQL connection URLs. It now reads configuration from the
ignored local .env file and defaults to local SequentialExecutor; users of
CeleryExecutor must configure their own broker and result backend outside
version control. Never reuse the previously published password; rotate it
in any database where it was active. Treat Airflow webserver signing secrets
and metadata database credentials from earlier commits as potentially exposed.

**History warning:** Removing tracked files in a new commit does not erase
them from older Git commits, clones, tags or forks. Before sharing credentials
or real data, review exposure, rotate any live secrets, and arrange a
coordinated history rewrite if required. Do not force-push shared history
without coordinating with collaborators. A GitHub branch cleanup does not
delete files from a developer's existing untracked local workspace.

The repository hygiene GitHub Actions check verifies that generated data,
Airflow logs, runtime configuration and .env files are never tracked again.

## Security and repository hygiene

- PostgreSQL credentials are supplied at runtime through an ignored `.env` file.
- `.env.example` contains variable names and replaceable local placeholders only.
- The application uses a dedicated PostgreSQL role rather than the database
  administrator.
- Airflow-generated configuration, secrets, logs, PID files, SQLite metadata,
  and generated datasets are not source artifacts and are excluded from Git.

If any credential previously used in a public commit was also used elsewhere,
rotate it. Removing a value from the current branch does not erase old Git
history.

## Current limitations

- File paths are passed through XCom, so a distributed executor would require
  shared storage or object storage.
- The load task creates its table at runtime; a larger system should manage
  warehouse DDL through versioned migrations.
- Data-quality failures are logged but are not yet persisted to a quarantine
  table.
- The portfolio dataset contains three fictional branches and is not intended to
  model production scale.
- This repository is a local portfolio demonstration, not a production
  deployment.

## What this project demonstrates

- Building and scheduling an end-to-end Airflow DAG
- Separating orchestration from reusable Python task logic
- Applying explicit data-quality gates before warehouse loading
- Designing idempotent PostgreSQL upserts
- Passing task metadata safely through XCom
- Generating deterministic synthetic test data
- Managing credentials through validated runtime configuration
- Reproducing a Python/Airflow environment with pinned dependencies
