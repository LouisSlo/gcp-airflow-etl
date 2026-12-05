# GCP BigQuery & Apache Airflow ETL Pipeline (NBP FX Rates)

A lightweight, production-structured ETL/ELT pipeline built with **Python**, **Pydantic**, **Apache Airflow**, and **Google BigQuery** (Sandbox).

## Architecture

```
[NBP Public Web API]
        │  (Python requests)
        ▼
[Pydantic Schema Validation]  ──▶ Strict types, non-positive rate rejection, ISO currency check
        │
        ▼
[Idempotent BigQuery Loader]  ──▶ Partitioned by effective_date (DAY), Clustered by currency_code
        │                         Auth via Application Default Credentials (no static JSON keys)
        ▼
[BigQuery Studio (GCP)]       ──▶ Analytical SQL (CTEs, LAG, 7-day rolling window functions)
```

Orchestrated by **Apache Airflow** (`dags/nbp_fx_bigquery_dag.py`) and verified automatically with **pytest** + **GitHub Actions** (`.github/workflows/ci.yml`).

## Key Engineering Choices

- **Security (No Static JSON Keys):** Uses **Application Default Credentials (ADC)** via `gcloud auth application-default login` rather than downloading static service account JSON keys (respecting `iam.disableServiceAccountKeyCreation`).
- **Idempotency:** Uses a delete-and-insert strategy per `effective_date` partition so re-runs or Airflow backfills never produce duplicate records.
- **Cost & Query Optimization:** BigQuery table is **DAY-partitioned** on `effective_date` and **clustered** on `currency_code`.

## Quickstart (Local)

1. **Authenticate with Google Cloud (ADC):**
   ```bash
   gcloud auth application-default login
   gcloud config set project gcp-airflow-etl-demo
   ```

2. **Install dependencies & run tests:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   PYTHONPATH=. pytest -v
   ```

3. **Run the ETL pipeline directly into BigQuery:**
   ```bash
   PYTHONPATH=. python3 -m src.load
   ```

4. **Run with Apache Airflow (Docker Compose or Standalone):**
   ```bash
   # Option A: Docker Compose (mounts local ADC credentials read-only)
   docker compose up

   # Option B: Local Python venv
   pip install -r requirements-airflow.txt
   export AIRFLOW_HOME=$(pwd)/airflow_home
   export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
   export AIRFLOW__CORE__LOAD_EXAMPLES=False
   export PYTHONPATH=$(pwd)
   airflow standalone
   ```
