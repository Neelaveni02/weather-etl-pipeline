"""
ETL Pipeline - Weather Data Ingestion & Analytics
==================================================
Extracts weather data from Open-Meteo public API (no API key required),
transforms and validates the data, then loads it into a SQLite database.

Author: Neelaveni Ushakela
Tech: Python, SQLite, Pandas, Requests, Logging
"""

import requests
import pandas as pd
import sqlite3
import logging
import os
import json
from datetime import datetime, timedelta

# ─── Config ────────────────────────────────────────────────────────────────────

CITIES = [
    {"name": "New York",    "latitude": 40.7128,  "longitude": -74.0060},
    {"name": "Chicago",     "latitude": 41.8781,  "longitude": -87.6298},
    {"name": "Los Angeles", "latitude": 34.0522,  "longitude": -118.2437},
    {"name": "Houston",     "latitude": 29.7604,  "longitude": -95.3698},
    {"name": "Philadelphia","latitude": 39.9526,  "longitude": -75.1652},
]

API_BASE_URL = "https://api.open-meteo.com/v1/forecast"
DB_PATH      = "output/weather_data.db"
LOG_PATH     = "logs/etl_pipeline.log"
OUTPUT_CSV   = "output/weather_summary.csv"

# ─── Logging Setup ─────────────────────────────────────────────────────────────

os.makedirs("logs",   exist_ok=True)
os.makedirs("output", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)


# ─── EXTRACT ───────────────────────────────────────────────────────────────────

def extract(city: dict) -> dict | None:
    """Fetch 7-day hourly weather forecast from Open-Meteo API."""
    params = {
        "latitude":       city["latitude"],
        "longitude":      city["longitude"],
        "hourly":         "temperature_2m,relative_humidity_2m,precipitation,windspeed_10m,weathercode",
        "temperature_unit": "fahrenheit",
        "windspeed_unit": "mph",
        "timezone":       "America/New_York",
        "forecast_days":  7,
    }
    try:
        log.info(f"Extracting data for {city['name']}...")
        response = requests.get(API_BASE_URL, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        log.info(f"  ✓ Extracted {len(data['hourly']['time'])} hourly records for {city['name']}")
        return data
    except requests.exceptions.RequestException as e:
        log.error(f"  ✗ Failed to extract data for {city['name']}: {e}")
        return None


# ─── TRANSFORM ─────────────────────────────────────────────────────────────────

def transform(raw_data: dict, city_name: str) -> pd.DataFrame:
    """Transform raw API response into a clean, validated DataFrame."""
    log.info(f"Transforming data for {city_name}...")

    hourly = raw_data["hourly"]
    df = pd.DataFrame({
        "city":              city_name,
        "timestamp":         pd.to_datetime(hourly["time"]),
        "temperature_f":     hourly["temperature_2m"],
        "humidity_pct":      hourly["relative_humidity_2m"],
        "precipitation_in":  hourly["precipitation"],
        "windspeed_mph":     hourly["windspeed_10m"],
        "weather_code":      hourly["weathercode"],
    })

    # Data quality checks
    initial_count = len(df)
    df = df.dropna(subset=["temperature_f", "humidity_pct"])
    df = df[df["temperature_f"].between(-60, 140)]   # valid °F range
    df = df[df["humidity_pct"].between(0, 100)]
    df = df[df["windspeed_mph"] >= 0]

    # Derived columns
    df["temperature_c"]   = ((df["temperature_f"] - 32) * 5 / 9).round(2)
    df["heat_index"]      = df.apply(_heat_index, axis=1)
    df["weather_label"]   = df["weather_code"].apply(_weather_label)
    df["date"]            = df["timestamp"].dt.date
    df["hour"]            = df["timestamp"].dt.hour
    df["ingested_at"]     = datetime.utcnow().isoformat()

    dropped = initial_count - len(df)
    if dropped:
        log.warning(f"  ⚠ Dropped {dropped} invalid records for {city_name}")
    log.info(f"  ✓ Transformed {len(df)} clean records for {city_name}")
    return df


def _heat_index(row) -> float:
    """Simplified heat index calculation."""
    t, h = row["temperature_f"], row["humidity_pct"]
    if t < 80:
        return round(t, 1)
    hi = (-42.379 + 2.04901523*t + 10.14333127*h
          - 0.22475541*t*h - 0.00683783*t*t
          - 0.05481717*h*h + 0.00122874*t*t*h
          + 0.00085282*t*h*h - 0.00000199*t*t*h*h)
    return round(hi, 1)


def _weather_label(code: int) -> str:
    """Map WMO weather code to human-readable label."""
    mapping = {
        0: "Clear Sky", 1: "Mainly Clear", 2: "Partly Cloudy", 3: "Overcast",
        45: "Foggy", 48: "Icy Fog",
        51: "Light Drizzle", 53: "Moderate Drizzle", 55: "Dense Drizzle",
        61: "Slight Rain", 63: "Moderate Rain", 65: "Heavy Rain",
        71: "Slight Snow", 73: "Moderate Snow", 75: "Heavy Snow",
        80: "Slight Showers", 81: "Moderate Showers", 82: "Violent Showers",
        95: "Thunderstorm", 96: "Thunderstorm w/ Hail", 99: "Heavy Thunderstorm",
    }
    return mapping.get(code, f"Unknown ({code})")


# ─── LOAD ──────────────────────────────────────────────────────────────────────

def load(df: pd.DataFrame, conn: sqlite3.Connection) -> None:
    """Load transformed data into SQLite database."""
    city = df["city"].iloc[0]
    log.info(f"Loading data for {city} into database...")

    df.to_sql("weather_hourly", conn, if_exists="append", index=False)

    # Upsert daily summary
    daily = (
        df.groupby(["city", "date"])
        .agg(
            avg_temp_f    = ("temperature_f",    "mean"),
            max_temp_f    = ("temperature_f",    "max"),
            min_temp_f    = ("temperature_f",    "min"),
            avg_humidity  = ("humidity_pct",     "mean"),
            total_precip  = ("precipitation_in", "sum"),
            avg_wind_mph  = ("windspeed_mph",    "mean"),
            max_wind_mph  = ("windspeed_mph",    "max"),
        )
        .reset_index()
    )
    daily["avg_temp_f"]   = daily["avg_temp_f"].round(1)
    daily["avg_humidity"] = daily["avg_humidity"].round(1)
    daily["total_precip"] = daily["total_precip"].round(3)
    daily["avg_wind_mph"] = daily["avg_wind_mph"].round(1)
    daily.to_sql("weather_daily_summary", conn, if_exists="append", index=False)

    log.info(f"  ✓ Loaded {len(df)} hourly + {len(daily)} daily records for {city}")


def create_schema(conn: sqlite3.Connection) -> None:
    """Create tables if they don't exist."""
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS weather_hourly (
            city             TEXT,
            timestamp        TEXT,
            temperature_f    REAL,
            humidity_pct     REAL,
            precipitation_in REAL,
            windspeed_mph    REAL,
            weather_code     INTEGER,
            temperature_c    REAL,
            heat_index       REAL,
            weather_label    TEXT,
            date             TEXT,
            hour             INTEGER,
            ingested_at      TEXT
        );

        CREATE TABLE IF NOT EXISTS weather_daily_summary (
            city          TEXT,
            date          TEXT,
            avg_temp_f    REAL,
            max_temp_f    REAL,
            min_temp_f    REAL,
            avg_humidity  REAL,
            total_precip  REAL,
            avg_wind_mph  REAL,
            max_wind_mph  REAL
        );

        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at  TEXT,
            finished_at TEXT,
            cities      INTEGER,
            records     INTEGER,
            status      TEXT
        );
    """)
    conn.commit()


# ─── ANALYTICS QUERIES ─────────────────────────────────────────────────────────

def run_analytics(conn: sqlite3.Connection) -> None:
    """Run summary analytics and export to CSV."""
    log.info("Running analytics queries...")

    queries = {
        "hottest_days": """
            SELECT city, date, max_temp_f, avg_humidity, total_precip
            FROM weather_daily_summary
            ORDER BY max_temp_f DESC
            LIMIT 10
        """,
        "city_weekly_avg": """
            SELECT city,
                   ROUND(AVG(avg_temp_f), 1)   AS weekly_avg_temp_f,
                   ROUND(AVG(avg_humidity), 1)  AS weekly_avg_humidity,
                   ROUND(SUM(total_precip), 3)  AS total_weekly_precip,
                   ROUND(AVG(avg_wind_mph), 1)  AS weekly_avg_wind
            FROM weather_daily_summary
            GROUP BY city
            ORDER BY weekly_avg_temp_f DESC
        """,
        "weather_distribution": """
            SELECT city, weather_label, COUNT(*) as hours
            FROM weather_hourly
            GROUP BY city, weather_label
            ORDER BY city, hours DESC
        """,
    }

    all_results = []
    for name, query in queries.items():
        df = pd.read_sql_query(query, conn)
        df["report"] = name
        all_results.append(df)
        log.info(f"  ✓ Query '{name}' returned {len(df)} rows")
        print(f"\n{'='*55}")
        print(f"  {name.upper().replace('_',' ')}")
        print('='*55)
        print(df.to_string(index=False))

    # Export full summary
    summary_df = pd.read_sql_query(queries["city_weekly_avg"], conn)
    summary_df.to_csv(OUTPUT_CSV, index=False)
    log.info(f"  ✓ Weekly summary exported to {OUTPUT_CSV}")


# ─── PIPELINE ORCHESTRATOR ─────────────────────────────────────────────────────

def run_pipeline() -> None:
    started_at = datetime.utcnow().isoformat()
    log.info("=" * 55)
    log.info("  WEATHER ETL PIPELINE STARTED")
    log.info(f"  {started_at}")
    log.info("=" * 55)

    conn = sqlite3.connect(DB_PATH)
    create_schema(conn)

    all_frames = []
    failed     = []

    for city in CITIES:
        raw = extract(city)
        if raw is None:
            failed.append(city["name"])
            continue
        df = transform(raw, city["name"])
        load(df, conn)
        all_frames.append(df)

    total_records = sum(len(f) for f in all_frames)
    finished_at   = datetime.utcnow().isoformat()
    status        = "SUCCESS" if not failed else f"PARTIAL - failed: {', '.join(failed)}"

    conn.execute(
        "INSERT INTO pipeline_runs (started_at, finished_at, cities, records, status) VALUES (?,?,?,?,?)",
        (started_at, finished_at, len(all_frames), total_records, status)
    )
    conn.commit()

    run_analytics(conn)
    conn.close()

    log.info("=" * 55)
    log.info(f"  PIPELINE COMPLETE — {len(all_frames)}/{len(CITIES)} cities, {total_records:,} records")
    log.info(f"  Status : {status}")
    log.info(f"  DB     : {DB_PATH}")
    log.info(f"  CSV    : {OUTPUT_CSV}")
    log.info("=" * 55)


if __name__ == "__main__":
    run_pipeline()
