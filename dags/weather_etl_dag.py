import logging
import os
from datetime import timedelta

import pendulum
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from weather.pipeline import extract, transform, load


def alert(context):
    ti = context["task_instance"]
    message = f"Failed: {ti.dag_id}.{ti.task_id} run={ti.run_id}. Inspect the task log in Airflow."
    logging.getLogger(__name__).error(message)
    webhook = os.getenv("WEATHER_ALERT_WEBHOOK")
    if webhook:
        try:
            requests.post(webhook, json={"text": message}, timeout=8).raise_for_status()
        except requests.RequestException:
            logging.getLogger(__name__).error(
                "Weather alert delivery failed; check webhook configuration"
            )


def fetch_interval(data_interval_start, data_interval_end, run_id, **_):
    # Archived weather can arrive several days after the observation window.
    lag = timedelta(days=7)
    return extract(data_interval_start - lag, data_interval_end - lag, run_id)


with DAG(
    "weather_etl",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule="0 */6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=3),
        "on_failure_callback": alert,
    },
    tags=["weather", "duckdb"],
) as dag:
    fetch = PythonOperator(task_id="extract_weather", python_callable=fetch_interval)
    clean = PythonOperator(
        task_id="transform_hourly",
        python_callable=transform,
        op_kwargs={"raw": fetch.output},
    )
    publish = PythonOperator(
        task_id="load_and_verify",
        python_callable=load,
        op_kwargs={"staged": clean.output},
    )
