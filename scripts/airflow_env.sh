#!/usr/bin/env bash

export AIRFLOW_HOME=~/shoptrack-pipeline

export AIRFLOW__CORE__EXECUTOR=CeleryExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg2://airflow_user:Airflow123!@127.0.0.1:5432/airflow_meta'
export AIRFLOW__CELERY__BROKER_URL='redis://127.0.0.1:6379/0'
export AIRFLOW__CELERY__RESULT_BACKEND='db+postgresql://airflow_user:Airflow123!@127.0.0.1:5432/airflow_meta'

source ~/shoptrack-pipeline/.venv/bin/activate