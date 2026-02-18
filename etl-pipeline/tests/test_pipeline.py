"""
Unit & Integration Tests for Weather ETL Pipeline
==================================================
Run with: python -m pytest tests/ -v
"""

import pytest
import sqlite3
import pandas as pd
from unittest.mock import patch, MagicMock
from etl_pipeline import extract, transform, load, create_schema, _weather_label, _heat_index

# ─── Sample Data ───────────────────────────────────────────────────────────────

SAMPLE_API_RESPONSE = {
    "hourly": {
        "time": ["2026-02-17T00:00", "2026-02-17T01:00", "2026-02-17T02:00"],
        "temperature_2m":        [32.5, 31.2, 30.8],
        "relative_humidity_2m":  [78,   80,   82],
        "precipitation":         [0.0,  0.1,  0.0],
        "windspeed_10m":         [10.2, 12.1, 9.8],
        "weathercode":           [3,    61,   1],
    }
}

SAMPLE_CITY = {"name": "Test City", "latitude": 40.0, "longitude": -74.0}


# ─── Transform Tests ───────────────────────────────────────────────────────────

class TestTransform:
    def test_returns_dataframe(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        assert isinstance(df, pd.DataFrame)

    def test_correct_columns(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        expected = ["city", "timestamp", "temperature_f", "humidity_pct",
                    "precipitation_in", "windspeed_mph", "temperature_c",
                    "heat_index", "weather_label", "date", "hour"]
        for col in expected:
            assert col in df.columns, f"Missing column: {col}"

    def test_city_name_populated(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        assert (df["city"] == "Test City").all()

    def test_celsius_conversion(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        expected_c = round((32.5 - 32) * 5 / 9, 2)
        assert df["temperature_c"].iloc[0] == expected_c

    def test_drops_invalid_temperatures(self):
        bad_data = {
            "hourly": {
                "time":                ["2026-02-17T00:00", "2026-02-17T01:00"],
                "temperature_2m":      [999, 32.5],   # 999°F is invalid
                "relative_humidity_2m":[78, 78],
                "precipitation":       [0.0, 0.0],
                "windspeed_10m":       [10.0, 10.0],
                "weathercode":         [0, 0],
            }
        }
        df = transform(bad_data, "Test City")
        assert len(df) == 1
        assert df["temperature_f"].iloc[0] == 32.5

    def test_drops_invalid_humidity(self):
        bad_data = {
            "hourly": {
                "time":                ["2026-02-17T00:00", "2026-02-17T01:00"],
                "temperature_2m":      [72.0, 72.0],
                "relative_humidity_2m":[-5, 78],      # -5% humidity is invalid
                "precipitation":       [0.0, 0.0],
                "windspeed_10m":       [10.0, 10.0],
                "weathercode":         [0, 0],
            }
        }
        df = transform(bad_data, "Test City")
        assert len(df) == 1

    def test_weather_label_assigned(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        assert df["weather_label"].iloc[0] == "Overcast"
        assert df["weather_label"].iloc[1] == "Slight Rain"
        assert df["weather_label"].iloc[2] == "Mainly Clear"


# ─── Weather Label Tests ───────────────────────────────────────────────────────

class TestWeatherLabel:
    def test_known_codes(self):
        assert _weather_label(0)  == "Clear Sky"
        assert _weather_label(3)  == "Overcast"
        assert _weather_label(61) == "Slight Rain"
        assert _weather_label(95) == "Thunderstorm"

    def test_unknown_code(self):
        result = _weather_label(999)
        assert "Unknown" in result


# ─── Heat Index Tests ──────────────────────────────────────────────────────────

class TestHeatIndex:
    def test_below_80_returns_temperature(self):
        row = pd.Series({"temperature_f": 75.0, "humidity_pct": 80})
        assert _heat_index(row) == 75.0

    def test_above_80_returns_higher(self):
        row = pd.Series({"temperature_f": 95.0, "humidity_pct": 80})
        result = _heat_index(row)
        assert result > 95.0


# ─── Load & Schema Tests ───────────────────────────────────────────────────────

class TestLoad:
    def setup_method(self):
        self.conn = sqlite3.connect(":memory:")
        create_schema(self.conn)

    def teardown_method(self):
        self.conn.close()

    def test_schema_creates_tables(self):
        cursor = self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [r[0] for r in cursor.fetchall()]
        assert "weather_hourly" in tables
        assert "weather_daily_summary" in tables
        assert "pipeline_runs" in tables

    def test_load_inserts_records(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        load(df, self.conn)
        count = self.conn.execute("SELECT COUNT(*) FROM weather_hourly").fetchone()[0]
        assert count == len(df)

    def test_load_creates_daily_summary(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        load(df, self.conn)
        count = self.conn.execute("SELECT COUNT(*) FROM weather_daily_summary").fetchone()[0]
        assert count >= 1

    def test_daily_summary_aggregates_correctly(self):
        df = transform(SAMPLE_API_RESPONSE, "Test City")
        load(df, self.conn)
        row = self.conn.execute(
            "SELECT max_temp_f, min_temp_f FROM weather_daily_summary WHERE city='Test City'"
        ).fetchone()
        assert row[0] >= row[1]  # max >= min


# ─── Extract Tests (Mocked) ────────────────────────────────────────────────────

class TestExtract:
    @patch("etl_pipeline.requests.get")
    def test_successful_extract(self, mock_get):
        mock_response = MagicMock()
        mock_response.json.return_value = SAMPLE_API_RESPONSE
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response

        result = extract(SAMPLE_CITY)
        assert result is not None
        assert "hourly" in result

    @patch("etl_pipeline.requests.get")
    def test_failed_extract_returns_none(self, mock_get):
        import requests
        mock_get.side_effect = requests.exceptions.ConnectionError("Network error")
        result = extract(SAMPLE_CITY)
        assert result is None
