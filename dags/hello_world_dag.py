import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def greet():
    print("Hello from the Airflow weather stack")


with DAG(
    "hello_world",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["tutorial"],
) as dag:
    clock = BashOperator(task_id="print_utc_time", bash_command="date -u")
    hello = PythonOperator(task_id="say_hello", python_callable=greet)
    clock >> hello
