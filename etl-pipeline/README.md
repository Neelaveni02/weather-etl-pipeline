# 🌦️ Weather ETL Pipeline

A production-style **ETL (Extract, Transform, Load)** data pipeline that ingests real-time weather forecast data for major US cities, validates and transforms it, loads it into a structured SQLite database, and generates analytical summaries.

Built to demonstrate core data engineering skills: pipeline design, data quality enforcement, schema management, automated scheduling, and analytics query layers.

---

## 🏗️ Architecture

```
┌─────────────────┐    ┌──────────────────────┐    ┌─────────────────────┐
│   EXTRACT        │    │   TRANSFORM           │    │   LOAD              │
│                 │    │                      │    │                     │
│ Open-Meteo API  │───▶│ • Validate & clean   │───▶│ SQLite Database     │
│ (5 US cities)   │    │ • Type enforcement   │    │ • weather_hourly    │
│ 7-day forecast  │    │ • Derived columns    │    │ • weather_daily_    │
│ Hourly data     │    │   (°C, heat index,   │    │   summary           │
│                 │    │    weather labels)   │    │ • pipeline_runs     │
└─────────────────┘    │ • Drop invalid rows  │    └─────────────────────┘
                       └──────────────────────┘              │
                                                             ▼
                                                  ┌─────────────────────┐
                                                  │   ANALYTICS         │
                                                  │ • Hottest days      │
                                                  │ • City weekly avgs  │
                                                  │ • Weather patterns  │
                                                  │ • CSV export        │
                                                  └─────────────────────┘
```

---

## ✨ Features

- **Real API integration** — pulls live data from [Open-Meteo](https://open-meteo.com/) (no API key needed)
- **Data validation** — enforces temperature ranges, humidity bounds, null checks
- **Derived columns** — Celsius conversion, heat index calculation, WMO weather code labels
- **Dual-layer storage** — hourly raw records + daily aggregated summaries
- **Pipeline audit log** — every run tracked in `pipeline_runs` table
- **Analytics queries** — hottest days, city comparisons, weather distribution
- **CSV export** — weekly summary exported for BI tools (Power BI, Tableau)
- **Automated scheduling** — run on a 6-hour schedule or trigger manually
- **Unit tested** — 15 tests covering transform logic, validation, load, and mocked API calls

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.10+ |
| Data Processing | Pandas |
| HTTP Client | Requests |
| Database | SQLite (swappable for SQL Server / PostgreSQL) |
| Testing | Pytest + unittest.mock |
| Scheduling | schedule library |
| Logging | Python logging (file + console) |
| Export | CSV (Power BI / Tableau ready) |

---

## 📁 Project Structure

```
etl-pipeline/
├── etl_pipeline.py        # Core ETL pipeline (extract, transform, load)
├── scheduler.py           # Schedule-based pipeline runner
├── requirements.txt       # Python dependencies
├── tests/
│   └── test_pipeline.py   # Unit & integration tests (15 tests)
├── output/
│   ├── weather_data.db    # SQLite database (generated on run)
│   └── weather_summary.csv # Weekly analytics export (generated on run)
└── logs/
    └── etl_pipeline.log   # Pipeline run logs (generated on run)
```

---

## 🚀 Getting Started

### 1. Clone the repo
```bash
git clone https://github.com/Neelaveni02/weather-etl-pipeline.git
cd weather-etl-pipeline
```

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Run the pipeline
```bash
python etl_pipeline.py
```

### 4. Run on a schedule (every 6 hours)
```bash
python scheduler.py
```

### 5. Run tests
```bash
python -m pytest tests/ -v
```

---

## 📊 Sample Output

```
=======================================================
  CITY WEEKLY AVERAGES
=======================================================
         city  weekly_avg_temp_f  weekly_avg_humidity  total_weekly_precip  weekly_avg_wind
  Los Angeles               62.4                 64.2                0.021              8.3
      Houston               58.1                 71.8                0.412             11.2
     New York               38.6                 72.1                0.187             14.8
      Chicago               34.2                 68.4                0.203             17.6
 Philadelphia               37.1                 74.3                0.156             13.1
```

---

## 🗄️ Database Schema

### `weather_hourly`
| Column | Type | Description |
|--------|------|-------------|
| city | TEXT | City name |
| timestamp | TEXT | ISO datetime |
| temperature_f | REAL | Temperature (°F) |
| humidity_pct | REAL | Relative humidity (%) |
| precipitation_in | REAL | Precipitation (inches) |
| windspeed_mph | REAL | Wind speed (mph) |
| temperature_c | REAL | Derived: temp in Celsius |
| heat_index | REAL | Derived: felt temperature |
| weather_label | TEXT | Human-readable weather condition |
| ingested_at | TEXT | Pipeline run timestamp |

### `weather_daily_summary`
Aggregated daily stats: avg/max/min temp, avg humidity, total precipitation, avg/max wind speed.

### `pipeline_runs`
Audit log: run start/end times, cities processed, records loaded, status.

---

## 🔌 Extending This Pipeline

This project is designed to be easily extended:

- **Swap SQLite → SQL Server / Azure SQL**: Change the `sqlite3.connect()` call to `pyodbc` or `sqlalchemy`
- **Add Azure Data Factory**: Export this logic as a Python activity in an ADF pipeline
- **Connect Power BI**: Point Power BI directly at `weather_data.db` or the exported CSV
- **Add more cities**: Extend the `CITIES` list in the config section
- **Add alerts**: Extend the monitoring section to send email/Slack alerts on data quality failures

---

## 👩‍💻 Author

**Neelaveni Ushakela**  
M.S. Computer Science — Stevens Institute of Technology  
[LinkedIn](https://linkedin.com/in/ushakela-neelaveni) | [GitHub](https://github.com/Neelaveni02)
