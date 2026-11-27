# NYC hourly weather ETL with Apache Airflow

Every six hours, Airflow retrieves six hours of New York City weather from Open-Meteo, stages the readings as CSV, and publishes them to DuckDB. The pipeline reads historical model estimates with a seven-day lag so the archive has time to populate. Each row represents one city and one UTC hour.

![Weather DAG in Airflow](docs/screenshots/graph.png)

[Airflow run details](docs/screenshots/details.png) · [Live integration checks](https://github.com/SteamyCutie/airflow-weather-etl/actions/workflows/verify.yml)

## Run the stack

Use Docker with Compose v2 and at least 4 GB of Docker memory. Run from the repository root:

```sh
cp .env.example .env
# Set AIRFLOW_ADMIN_PASSWORD in .env before starting.
docker compose up --build -d --wait scheduler webserver
docker compose exec scheduler airflow dags unpause weather_etl
```

Open **http://localhost:8080**, sign in as `admin` with the password from `.env`, and select **weather_etl**. To run the five-minute Bash/Python demo, unpause **hello_world**. Both DAGs initially start paused. The scheduler runs only while the stack is online. You can set `AIRFLOW_UID` to your Linux user ID; the default is 50000.

The Compose setup uses the official Apache Airflow image, PostgreSQL for orchestration metadata, and LocalExecutor workers launched by the scheduler. Named volumes share staging files and task logs across processes and persist them across restarts. DuckDB lives in the weather volume. The UI binds to the loopback interface. This setup targets one Docker host with one warehouse writer.

```mermaid
flowchart LR
    S[Airflow scheduler] --> E[extract_weather]
    A[Open-Meteo archive] --> E
    E -->|Raw JSON path via XCom| T[transform_hourly]
    T -->|CSV path via XCom| L[load_and_verify]
    L --> D[(DuckDB weather_hourly)]
    S <--> M[(PostgreSQL metadata)]
    UI[Airflow webserver] --> M
```

## Data contract and scheduling

The API supplies hourly 2 m temperature in degrees Celsius and precipitation in millimetres for coordinates 40.71, −74.01. The extractor requests calendar dates in UTC. The transform selects the exact half-open six-hour interval, enforces units and matching array lengths, and requires one finite reading per expected hour and nonnegative precipitation. A null measurement fails validation. Data attribution: [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api).

For an Airflow interval beginning June 8 at 00:00 UTC and ending at 06:00 UTC, the target weather timestamps are June 1 at 00:00 through 05:00 UTC. Manual triggers use Airflow’s inferred data interval. The run ID identifies a separate staging directory; XCom carries file paths and a small load count. The raw JSON and cleaned CSV remain available for inspection in `/opt/airflow/data/runs/`. On a long-lived host, archive or prune old staging directories after their retry window.

DuckDB stores `city`, `hour_utc` (timestamp with time zone), `temperature_c`, and `precipitation_mm`. The composite primary key is `(city, hour_utc)`. Within one transaction, the loader checks staging cardinality, replaces matching rows, and compares the staged values against the warehouse before committing. Replay updates revised estimates without adding rows. Only one active weather DAG run is permitted at a time.

## Operate and inspect

```sh
docker compose exec scheduler airflow dags list
docker compose exec scheduler airflow dags trigger weather_etl
docker compose logs -f scheduler
docker compose exec scheduler python -c "import duckdb; db=duckdb.connect('/opt/airflow/data/weather.duckdb', read_only=True); print(db.sql('select * from weather_hourly order by hour_utc desc limit 6'))"
docker compose stop
```

Use the Grid to inspect the task state and attempts. Select a task and open **Logs** for the failed stage. Each weather task gets three retries five minutes apart and a three-minute execution timeout. The API call has separate connection and read timeouts. Invalid batches leave the existing warehouse intact. After the final failure a callback writes a scheduler error and optionally POSTs a JSON `text` field to the URL in `WEATHER_ALERT_WEBHOOK`. Supply a compatible incoming webhook via the ignored `.env` and recreate the containers when changing it. Clear a failed task after fixing the cause to retry the same interval.

Catchup is disabled. Downtime can leave gaps; replay missed intervals deliberately. A standalone DuckDB reader may briefly contend with the loader's file lock. Query after a successful run. For multiple hosts or concurrent writers, replace the shared local storage with an object store and a warehouse designed for concurrent writes.

## Verification

The [recorded Docker run](https://github.com/SteamyCutie/airflow-weather-etl/actions/runs/46081172142) executed the extract, transform and load tasks twice for June 1, 2025, 00:00–05:00 UTC. Both runs finished with six rows and six distinct hours in that interval.

```sh
docker compose exec scheduler python -m unittest discover -s /verify/tests -v
```

The tests cover incomplete arrays, duplicate hours, missing readings, unit changes, revised measurements and rollback. GitHub Actions also builds the stack, unpauses the weather DAG, triggers two runs targeting the same historical interval, waits for all three tasks to succeed in both runs, checks the six warehouse keys, and captures the authenticated Airflow grid and graph. The API is a live dependency in this check. The project has no cloud account, API key or hosted warehouse requirement.

[Airflow Docker setup](https://airflow.apache.org/docs/apache-airflow/2.11.0/howto/docker-compose/index.html)
