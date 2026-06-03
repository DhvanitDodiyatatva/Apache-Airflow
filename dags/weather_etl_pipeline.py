"""
weather_etl_pipeline.py
========================
Apache Airflow DAG — Weather ETL Pipeline
Assignment: Data Engineering with Apache Airflow

Pipeline Overview
-----------------
Extracts hourly weather data for London from the Open-Meteo Forecast API,
validates and transforms the raw JSON into clean analytics-ready records,
and loads them into a PostgreSQL table (weather_data).

Schedule  : Every 1 hour  →  cron: "0 * * * *"
City      : London (lat=51.5072, lon=-0.1276)
Source    : https://open-meteo.com  (free, no API key required)
Destination: PostgreSQL → weather_db.weather_data

DAG Structure (task dependencies)
----------------------------------
extract_weather >> validate_data >> transform_data >> load_to_postgres

Airflow Concepts Used
---------------------
• DAG          : The directed acyclic graph that defines the workflow
• Task         : A single unit of work (one Python function decorated with @task)
• Dependency   : The >> operator that sets the execution order between tasks
• XCom         : Automatic data passing between tasks via return values (TaskFlow API)
• Schedule     : A cron expression that tells Airflow when to run the DAG
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

import psycopg2
import requests
from airflow.decorators import dag, task

# ---------------------------------------------------------------------------
# Logger — writes to Airflow task logs (visible in the Grid / Log view)
# ---------------------------------------------------------------------------
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# API Configuration
# ---------------------------------------------------------------------------
CITY = "London"
LATITUDE = 51.5072
LONGITUDE = -0.1276
API_URL = (
    "https://api.open-meteo.com/v1/forecast"
    f"?latitude={LATITUDE}&longitude={LONGITUDE}"
    "&hourly=temperature_2m,relative_humidity_2m,rain,wind_speed_10m"
    "&forecast_days=1"
)

# ---------------------------------------------------------------------------
# PostgreSQL Configuration  (injected from docker-compose environment vars)
# ---------------------------------------------------------------------------
PG_HOST = os.environ.get("PG_HOST", "host.docker.internal")
PG_PORT = int(os.environ.get("PG_PORT", 5432))
PG_USER = os.environ.get("PG_USER", "postgres")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "1234")
PG_DATABASE = os.environ.get("PG_DATABASE", "weather_db")

# ---------------------------------------------------------------------------
# SQL statements
# ---------------------------------------------------------------------------
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS weather_data (
    id            SERIAL PRIMARY KEY,
    city          VARCHAR(100)     NOT NULL,
    weather_time  TIMESTAMP        NOT NULL,
    temperature_c NUMERIC(5, 2),
    humidity_pct  INTEGER,
    rain_mm       NUMERIC(6, 2),
    wind_speed_kmh NUMERIC(6, 2),
    loaded_at     TIMESTAMP        NOT NULL,
    UNIQUE (city, weather_time)          -- prevents duplicate inserts on re-run
);
"""

INSERT_SQL = """
INSERT INTO weather_data
    (city, weather_time, temperature_c, humidity_pct, rain_mm, wind_speed_kmh, loaded_at)
VALUES
    (%(city)s, %(weather_time)s, %(temperature_c)s, %(humidity_pct)s,
     %(rain_mm)s, %(wind_speed_kmh)s, %(loaded_at)s)
ON CONFLICT (city, weather_time) DO UPDATE
    SET temperature_c  = EXCLUDED.temperature_c,
        humidity_pct   = EXCLUDED.humidity_pct,
        rain_mm        = EXCLUDED.rain_mm,
        wind_speed_kmh = EXCLUDED.wind_speed_kmh,
        loaded_at      = EXCLUDED.loaded_at;
"""


# ===========================================================================
# DAG Definition — TaskFlow API
# ===========================================================================
@dag(
    dag_id="weather_etl_pipeline",
    description="Hourly ETL: Extract London weather from Open-Meteo → PostgreSQL",
    schedule="0 * * * *",          # Every hour  (cron expression)
    start_date=datetime(2024, 1, 1),
    catchup=False,                  # Do NOT back-fill missed runs
    max_active_runs=1,              # Only one run at a time
    tags=["weather", "etl", "open-meteo", "postgresql"],
)
def weather_etl_pipeline():
    """
    ### Weather ETL Pipeline
    Extracts hourly weather data for **London** from the Open-Meteo API,
    validates and transforms it, then loads clean records into PostgreSQL.

    **Source API:** https://open-meteo.com  (free, no key required)
    **Destination:** PostgreSQL → `weather_db.weather_data`
    **Schedule:** Every 1 hour (`0 * * * *`)
    """

    # -----------------------------------------------------------------------
    # TASK 1 — Extract
    # -----------------------------------------------------------------------
    @task(task_id="extract_weather")
    def extract_weather() -> dict:
        """
        Extract: Fetch raw hourly weather JSON from the Open-Meteo Forecast API.

        Returns the full API response as a dictionary which Airflow automatically
        serialises and passes to the next task via XCom.
        """
        log.info("=== EXTRACT: Calling Open-Meteo API ===")
        log.info("URL: %s", API_URL)

        response = requests.get(API_URL, timeout=30)
        response.raise_for_status()          # Raises HTTPError for 4xx/5xx

        raw_data = response.json()

        # Log how many hourly records were returned
        hourly_count = len(raw_data.get("hourly", {}).get("time", []))
        log.info("✅ EXTRACT SUCCESS — Fetched %d hourly records for %s", hourly_count, CITY)
        log.info("API response keys: %s", list(raw_data.keys()))

        return raw_data

    # -----------------------------------------------------------------------
    # TASK 2 — Validate
    # -----------------------------------------------------------------------
    @task(task_id="validate_data")
    def validate_data(raw_data: dict) -> dict:
        """
        Validate: Check that required fields exist and arrays are consistent.

        Raises ValueError (which Airflow marks as task FAILED) if:
        - The 'hourly' key is missing from the API response
        - Any of the four required field arrays are missing
        - Array lengths are inconsistent or empty

        This demonstrates how Airflow detects and surfaces task failures
        in the Grid view (red task), and how logs help debug them.
        """
        log.info("=== VALIDATE: Checking API response structure ===")

        required_fields = [
            "time",
            "temperature_2m",
            "relative_humidity_2m",
            "rain",
            "wind_speed_10m",
        ]

        # Check top-level 'hourly' key
        if "hourly" not in raw_data:
            raise ValueError(
                "VALIDATION FAILED: 'hourly' key missing from API response. "
                f"Available keys: {list(raw_data.keys())}"
            )

        hourly = raw_data["hourly"]

        # Check all required sub-fields exist
        missing = [f for f in required_fields if f not in hourly]
        if missing:
            raise ValueError(
                f"VALIDATION FAILED: Missing required fields in 'hourly': {missing}"
            )

        # Check all arrays have the same length and are not empty
        lengths = {field: len(hourly[field]) for field in required_fields}
        if len(set(lengths.values())) != 1:
            raise ValueError(
                f"VALIDATION FAILED: Field array lengths are inconsistent: {lengths}"
            )

        record_count = lengths["time"]
        if record_count == 0:
            raise ValueError("VALIDATION FAILED: API returned 0 hourly records.")

        log.info("✅ VALIDATE SUCCESS — All fields present. %d records to process.", record_count)
        log.info("Field lengths: %s", lengths)

        return raw_data

    # -----------------------------------------------------------------------
    # TASK 3 — Transform
    # -----------------------------------------------------------------------
    @task(task_id="transform_data")
    def transform_data(validated_data: dict) -> list[dict]:
        """
        Transform: Convert raw API arrays into clean, flat row dictionaries.

        Each record maps to one row in the weather_data table:
        - city          : "London"
        - weather_time  : ISO 8601 timestamp string from the API
        - temperature_c : Temperature at 2m height (°C)
        - humidity_pct  : Relative humidity (%)
        - rain_mm       : Rainfall (mm)
        - wind_speed_kmh: Wind speed at 10m height (km/h)
        - loaded_at     : UTC timestamp of when this pipeline run processed the record
        """
        log.info("=== TRANSFORM: Building clean records ===")

        hourly = validated_data["hourly"]
        loaded_at = datetime.now(timezone.utc).isoformat()

        records = []
        for i, timestamp in enumerate(hourly["time"]):
            record = {
                "city": CITY,
                "weather_time": timestamp,
                "temperature_c": hourly["temperature_2m"][i],
                "humidity_pct": hourly["relative_humidity_2m"][i],
                "rain_mm": hourly["rain"][i],
                "wind_speed_kmh": hourly["wind_speed_10m"][i],
                "loaded_at": loaded_at,
            }
            records.append(record)

        # Log a sample of transformed records for debugging
        log.info("✅ TRANSFORM SUCCESS — %d records transformed.", len(records))
        log.info("--- Sample: first 3 records ---")
        for rec in records[:3]:
            log.info(
                "  city=%-10s | time=%-20s | temp=%5.1f°C | humidity=%3d%% | "
                "rain=%4.2fmm | wind=%5.1f km/h",
                rec["city"],
                rec["weather_time"],
                rec["temperature_c"] if rec["temperature_c"] is not None else 0.0,
                rec["humidity_pct"] if rec["humidity_pct"] is not None else 0,
                rec["rain_mm"] if rec["rain_mm"] is not None else 0.0,
                rec["wind_speed_kmh"] if rec["wind_speed_kmh"] is not None else 0.0,
            )
        log.info("--- End of sample ---")

        return records

    # -----------------------------------------------------------------------
    # TASK 4 — Load
    # -----------------------------------------------------------------------
    @task(task_id="load_to_postgres")
    def load_to_postgres(records: list[dict]) -> None:
        """
        Load: Insert the clean records into the PostgreSQL weather_data table.

        Steps:
        1. Connect to pgAdmin PostgreSQL using host.docker.internal
        2. CREATE TABLE IF NOT EXISTS (idempotent — safe to re-run)
        3. INSERT / UPDATE all records using ON CONFLICT DO UPDATE
        4. Log extracted vs inserted counts for audit trail
        5. Commit and close the connection
        """
        log.info("=== LOAD: Connecting to PostgreSQL ===")
        log.info(
            "Host=%s | Port=%d | User=%s | DB=%s",
            PG_HOST, PG_PORT, PG_USER, PG_DATABASE,
        )

        conn = psycopg2.connect(
            host=PG_HOST,
            port=PG_PORT,
            user=PG_USER,
            password=PG_PASSWORD,
            dbname=PG_DATABASE,
        )

        try:
            with conn.cursor() as cur:
                # Step 1: Create table if it doesn't exist
                log.info("Creating weather_data table (if not exists)...")
                cur.execute(CREATE_TABLE_SQL)

                # Step 2: Insert / upsert all records
                log.info("Inserting %d records into weather_data...", len(records))
                cur.executemany(INSERT_SQL, records)

                # Step 3: Confirm row count
                cur.execute("SELECT COUNT(*) FROM weather_data WHERE city = %s;", (CITY,))
                total_rows = cur.fetchone()[0]

            conn.commit()

            log.info("✅ LOAD SUCCESS")
            log.info("  Records extracted from API : %d", len(records))
            log.info("  Records now in weather_data: %d (total for %s)", total_rows, CITY)
            log.info("--- Inserted record preview ---")
            for rec in records[:3]:
                log.info(
                    "  [DB ROW] city=%-10s | weather_time=%-20s | temp=%s°C | "
                    "humidity=%s%% | rain=%smm | wind=%s km/h | loaded_at=%s",
                    rec["city"],
                    rec["weather_time"],
                    rec["temperature_c"],
                    rec["humidity_pct"],
                    rec["rain_mm"],
                    rec["wind_speed_kmh"],
                    rec["loaded_at"],
                )
            log.info("--- End of preview ---")

        except Exception as exc:
            conn.rollback()
            log.error("LOAD FAILED — rolling back. Error: %s", exc)
            raise
        finally:
            conn.close()
            log.info("PostgreSQL connection closed.")

    # -----------------------------------------------------------------------
    # Wire up task dependencies  (defines the DAG graph)
    # extract_weather >> validate_data >> transform_data >> load_to_postgres
    # -----------------------------------------------------------------------
    raw = extract_weather()
    validated = validate_data(raw)
    transformed = transform_data(validated)
    load_to_postgres(transformed)


# Instantiate the DAG — Airflow discovers it by importing this module
weather_etl_pipeline()
