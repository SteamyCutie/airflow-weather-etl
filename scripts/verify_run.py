"""Wait for real LocalExecutor tasks, then reconcile their CSV against DuckDB."""

import csv
import sys
import time

import duckdb
from airflow.models import DagRun, XCom
from airflow.utils.session import create_session

dag_id, run_id = "weather_etl", sys.argv[1]
for attempt in range(150):
    with create_session() as session:
        run = session.query(DagRun).filter_by(dag_id=dag_id, run_id=run_id).one()
        states = {
            ti.task_id: ti.state for ti in run.get_task_instances(session=session)
        }
        if run.state == "success":
            assert states == dict.fromkeys(
                ["extract_weather", "transform_hourly", "load_and_verify"], "success"
            ), states
            staged = XCom.get_one(
                run_id=run_id,
                dag_id=dag_id,
                task_id="transform_hourly",
                key="return_value",
                session=session,
            )
            break
        if run.state == "failed" or "up_for_retry" in states.values():
            raise RuntimeError(f"{run_id}: {states}")
    time.sleep(2)
else:
    raise TimeoutError(f"{run_id}: {states}")

with open(staged) as f:
    rows = list(csv.DictReader(f))
assert len(rows) == 6
with duckdb.connect("/opt/airflow/data/weather.duckdb", read_only=True) as db:
    result = db.execute(
        """select count(*),count(distinct hour_utc) from weather_hourly
        where city=? and hour_utc between ?::TIMESTAMPTZ and ?::TIMESTAMPTZ""",
        [rows[0]["city"], rows[0]["hour_utc"], rows[-1]["hour_utc"]],
    ).fetchone()
    assert result == (6, 6), result
print(run_id, rows[0]["hour_utc"], rows[-1]["hour_utc"], result)
