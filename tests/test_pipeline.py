import csv
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from weather.pipeline import HEADER, load, normalize


def sample():
    return {
        "utc_offset_seconds": 0,
        "hourly_units": {"temperature_2m": "°C", "precipitation": "mm"},
        "hourly": {
            "time": [f"2025-06-01T{h:02}:00" for h in range(24)],
            "temperature_2m": [21.0] * 24,
            "precipitation": [0.0] * 24,
        },
    }


class PipelineTest(unittest.TestCase):
    start = datetime(2025, 6, 1, tzinfo=timezone.utc)

    def test_missing_null_duplicate_units_and_misalignment(self):
        for change in ("missing", "duplicate", "null", "unit", "length"):
            with self.subTest(change=change):
                data = sample()
                h = data["hourly"]
                if change == "missing":
                    h["time"][2] = "2025-05-31T23:00"
                elif change == "duplicate":
                    h["time"][2] = h["time"][0]
                elif change == "null":
                    h["temperature_2m"][0] = None
                elif change == "unit":
                    data["hourly_units"]["precipitation"] = "inch"
                else:
                    h["precipitation"].pop()
                with self.assertRaises(ValueError):
                    normalize(data, self.start)

    def test_revised_batch_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            csv_path = root / "stage.csv"
            data = sample()

            def write(rows):
                with csv_path.open("w", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(HEADER)
                    writer.writerows(rows)

            write(normalize(data, self.start))
            self.assertEqual(load(str(csv_path), root), 6)
            data["hourly"]["temperature_2m"][0] = 10
            rows = normalize(data, self.start)
            write(rows)
            self.assertEqual(load(str(csv_path), root), 6)
            write(rows[:-1])
            with self.assertRaises(ValueError):
                load(str(csv_path), root)
            with duckdb.connect(str(root / "weather.duckdb"), read_only=True) as db:
                self.assertEqual(
                    db.execute(
                        "select count(*), min(temperature_c) from weather_hourly"
                    ).fetchone(),
                    (6, 10),
                )
