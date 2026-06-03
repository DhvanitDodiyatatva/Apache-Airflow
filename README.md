# Weather ETL Pipeline — Apache Airflow

A beginner-friendly, end-to-end ETL pipeline built with **Apache Airflow**, **Python**, and **PostgreSQL** that extracts hourly weather data for London from the **Open-Meteo Forecast API** and stores clean records in a local PostgreSQL database.

---

## How Airflow Organises, Schedules, Runs, and Monitors ETL Workflows

### DAG (Directed Acyclic Graph)
A **DAG** is the top-level container for a workflow in Airflow. It defines *which* tasks run, *in what order*, and *when*. The word "acyclic" means there are no loops — tasks always flow in one direction.

In this project, the DAG is defined in `dags/weather_etl_pipeline.py` and is **scheduled to run every 1 hour** using the cron expression `0 * * * *`.

### Task
A **Task** is a single, atomic unit of work inside a DAG. This project has four tasks:

| Task | Role | What it does |
|------|------|-------------|
| `extract_weather` | **Extract** | Calls the Open-Meteo API and returns raw JSON |
| `validate_data` | **Validate** | Checks all required fields exist and are consistent |
| `transform_data` | **Transform** | Converts raw arrays into clean, flat row dictionaries |
| `load_to_postgres` | **Load** | Creates the table and inserts records into PostgreSQL |

### Task Dependency
**Dependencies** define the execution order between tasks. The `>>` operator is used:

```
extract_weather >> validate_data >> transform_data >> load_to_postgres
```

This means Airflow will never run `validate_data` until `extract_weather` succeeds. If any task fails, Airflow stops the chain and marks downstream tasks as "upstream failed".

### Scheduling
Airflow uses **cron expressions** to schedule DAGs. This pipeline uses:
```
0 * * * *   →  At minute 0 of every hour
```

### Monitoring
- **Grid View** (`/dags/weather_etl_pipeline/grid`): Shows every DAG run as a column; each task is a coloured square (green = success, red = failed, yellow = running).
- **Task Logs**: Click any task square → Logs → shows the full Python log output, including our extracted and inserted record counts.

---

## Project Structure

```
Apache Airflow/
├── .env                          # Airflow UID and PostgreSQL credentials
├── docker-compose.yaml           # Official Airflow 2.9 Docker stack
├── requirements.txt              # Python packages for DAG tasks
├── README.md                     # This file
├── dags/
│   └── weather_etl_pipeline.py  # The ETL DAG (main deliverable)
├── logs/                         # Auto-generated Airflow task logs
├── plugins/                      # Custom Airflow plugins (empty)
└── config/                       # Airflow config overrides (empty)
```

---

## Setup & Running

### Prerequisites
- Docker Desktop installed and running (allocate ≥ 4GB RAM in Settings → Resources)
- pgAdmin PostgreSQL running on port 5432 with a `weather_db` database

### Step 1 — Create Required Directories
```powershell
mkdir logs, plugins, config
```

### Step 2 — Initialise Airflow (run once)
```powershell
docker compose up airflow-init
```
Wait for `airflow-init` to exit with code 0.

### Step 3 — Start All Airflow Services
```powershell
docker compose up -d
```

### Step 4 — Open the Airflow UI
Navigate to: **http://localhost:8080**

Credentials: `airflow` / `airflow`

### Step 5 — Run the DAG
1. Find `weather_etl_pipeline` in the DAG list
2. Toggle it **ON** (unpause)
3. Click the **▶ Trigger DAG** button to run immediately
4. Watch the Grid view — all 4 tasks should turn **green**

### Step 6 — Stop Airflow
```powershell
docker compose down
```

---

## Pipeline Output

### weather_data Table Schema

| Column | Type | Description |
|--------|------|-------------|
| `id` | SERIAL | Auto-increment primary key |
| `city` | VARCHAR(100) | City name ("London") |
| `weather_time` | TIMESTAMP | Hourly forecast timestamp |
| `temperature_c` | NUMERIC(5,2) | Temperature at 2m (°C) |
| `humidity_pct` | INTEGER | Relative humidity (%) |
| `rain_mm` | NUMERIC(6,2) | Rainfall (mm) |
| `wind_speed_kmh` | NUMERIC(6,2) | Wind speed at 10m (km/h) |
| `loaded_at` | TIMESTAMP | UTC timestamp of ETL run |

### Verify in pgAdmin
```sql
SELECT * FROM weather_data ORDER BY weather_time LIMIT 10;
SELECT COUNT(*) FROM weather_data;
```

---

## API Reference

| Property | Value |
|----------|-------|
| API | Open-Meteo Forecast API |
| URL | `https://api.open-meteo.com/v1/forecast` |
| City | London |
| Latitude / Longitude | 51.5072, -0.1276 |
| Fields | `temperature_2m`, `relative_humidity_2m`, `rain`, `wind_speed_10m` |
| Forecast Days | 1 (24 hourly records per run) |
| Authentication | None required (free for non-commercial use) |

---

## Debugging Task Failures

If a task turns **red** in the Grid view:
1. Click the red task square
2. Click **Log**
3. Look for lines starting with `ERROR` or `VALIDATION FAILED`
4. Fix the issue and click **Clear** → **OK** to re-run just that task
