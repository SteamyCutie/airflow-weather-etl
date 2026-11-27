"""Airflow-independent extraction, validation and transactional publication."""

import csv
import hashlib
import json
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb
import requests

URL = "https://archive-api.open-meteo.com/v1/archive"
CITY = "new_york"
HEADER = ["city", "hour_utc", "temperature_c", "precipitation_mm"]
ROOT = Path(os.getenv("WEATHER_DATA_DIR", "/opt/airflow/data"))


def extract(start, end, run_id, root=ROOT):
    if (
        end - start != timedelta(hours=6)
        or start.minute
        or start.second
        or start.microsecond
    ):
        raise ValueError("Expected a six-hour interval beginning on the hour")
    start = start.astimezone(timezone.utc)
    last = start + timedelta(hours=5)
    params = dict(
        latitude=40.71,
        longitude=-74.01,
        hourly="temperature_2m,precipitation",
        timezone="UTC",
        start_date=str(start.date()),
        end_date=str(last.date()),
    )
    response = requests.get(URL, params=params, timeout=(5, 45))
    response.raise_for_status()
    folder = root / "runs" / hashlib.sha256(run_id.encode()).hexdigest()
    folder.mkdir(parents=True, exist_ok=True)
    raw = folder / "raw.json"
    with NamedTemporaryFile(dir=folder, mode="w", encoding="utf8", delete=False) as tmp:
        json.dump({"start": start.isoformat(), "source": response.json()}, tmp)
    os.replace(tmp.name, raw)
    return str(raw)


def normalize(payload, start):
    units = payload["hourly_units"]
    if (
        payload["utc_offset_seconds"] != 0
        or units["temperature_2m"] != "°C"
        or units["precipitation"] != "mm"
    ):
        raise ValueError("Expected UTC, degrees Celsius and millimetres")
    hourly = payload["hourly"]
    expected = {
        (start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(6)
    }
    rows = {}
    for hour, temp, rain in zip(
        hourly["time"], hourly["temperature_2m"], hourly["precipitation"], strict=True
    ):
        if hour not in expected:
            continue
        if (
            hour in rows
            or any(
                type(v) not in (float, int) or not math.isfinite(v)
                for v in (temp, rain)
            )
            or rain < 0
        ):
            raise ValueError(f"Duplicate or invalid weather reading for {hour}")
        rows[hour] = (CITY, hour + ":00+00:00", temp, rain)
    if rows.keys() != expected:
        raise ValueError("Incomplete six-hour weather window")
    return [rows[hour] for hour in sorted(rows)]


def transform(raw):
    path = Path(raw)
    batch = json.loads(path.read_text(encoding="utf8"))
    rows = normalize(batch["source"], datetime.fromisoformat(batch["start"]))
    target = path.with_name("weather_staging.csv")
    with NamedTemporaryFile(
        dir=path.parent, mode="w", newline="", encoding="utf8", delete=False
    ) as tmp:
        writer = csv.writer(tmp)
        writer.writerow(HEADER)
        writer.writerows(rows)
    os.replace(tmp.name, target)
    return str(target)


def load(staged, root=ROOT):
    with duckdb.connect(str(root / "weather.duckdb")) as db:
        db.execute("BEGIN")
        db.execute("""CREATE TABLE IF NOT EXISTS weather_hourly (
            city VARCHAR, hour_utc TIMESTAMPTZ, temperature_c DOUBLE NOT NULL,
            precipitation_mm DOUBLE NOT NULL CHECK (precipitation_mm >= 0),
            PRIMARY KEY (city, hour_utc))""")
        db.execute(
            """CREATE TEMP TABLE batch AS SELECT city, hour_utc::TIMESTAMPTZ AS hour_utc,
            temperature_c::DOUBLE AS temperature_c, precipitation_mm::DOUBLE AS precipitation_mm
            FROM read_csv(?, header=true, all_varchar=true)""",
            [staged],
        )
        count, distinct = db.execute(
            "SELECT count(*), count(DISTINCT (city,hour_utc)) FROM batch"
        ).fetchone()
        if (count, distinct) != (6, 6):
            raise ValueError("Staging must contain six unique readings")
        db.execute("INSERT OR REPLACE INTO weather_hourly SELECT * FROM batch")
        missing = db.execute(
            "SELECT count(*) FROM (SELECT * FROM batch EXCEPT SELECT * FROM weather_hourly)"
        ).fetchone()[0]
        if missing:
            raise ValueError("Published values differ from staging")
        db.execute("COMMIT")
    return count
