#!/usr/bin/env bash
# Source with: source scripts/airflow_env.sh
# Never commit secrets to this script; use the ignored .env file.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  echo "Source this script: source scripts/airflow_env.sh" >&2
  exit 1
fi

SHOPTRACK_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ ! -f "$SHOPTRACK_ROOT/.env" ]]; then
  echo "Missing .env. Copy .env.example to .env and set your own credentials." >&2
  return 1
fi

# .env is a trusted local, untracked shell-format file.
set -a
# shellcheck source=/dev/null
source "$SHOPTRACK_ROOT/.env"
set +a

export AIRFLOW_HOME="${AIRFLOW_HOME:-$SHOPTRACK_ROOT/.airflow}"
export AIRFLOW__CORE__DAGS_FOLDER="${AIRFLOW__CORE__DAGS_FOLDER:-$SHOPTRACK_ROOT/dags}"
export AIRFLOW__CORE__EXECUTOR="${AIRFLOW__CORE__EXECUTOR:-SequentialExecutor}"
export AIRFLOW__CORE__LOAD_EXAMPLES="${AIRFLOW__CORE__LOAD_EXAMPLES:-False}"

if [[ ! -f "$SHOPTRACK_ROOT/.venv/bin/activate" ]]; then
  echo "Missing .venv; create it as documented in README." >&2
  return 1
fi
# shellcheck source=/dev/null
source "$SHOPTRACK_ROOT/.venv/bin/activate"
