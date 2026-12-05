"""Apache Airflow DAG orchestrating daily NBP FX rates ingestion into BigQuery."""

from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def _extract_validate_load(**context: dict) -> int:
    """Run ETL pipeline for the DAG execution date (idempotent per effective_date)."""
    from src.load import run_pipeline

    logical_date = context.get("logical_date")
    target_date = logical_date.date() if logical_date else None
    try:
        return run_pipeline(target_date=target_date)
    except Exception:
        # NBP API returns 404 on weekends/public holidays; fallback to latest available table
        return run_pipeline(target_date=None)


def _data_quality_check(**context: dict) -> None:
    """Verify that at least one FX rate row was loaded during the task."""
    loaded_rows = context["ti"].xcom_pull(task_ids="extract_validate_load")
    if not loaded_rows or int(loaded_rows) <= 0:
        raise ValueError(f"Data quality check failed: loaded_rows={loaded_rows}")


default_args = {
    "owner": "lubomir-slotwinski",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="nbp_fx_to_bigquery_etl",
    description="Extract daily NBP FX rates, validate with Pydantic, and load idempotently into BigQuery",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 13 * * 1-5",  # Weekdays after NBP Table A publication
    catchup=False,
    tags=["gcp", "bigquery", "etl", "nbp"],
) as dag:
    extract_validate_load = PythonOperator(
        task_id="extract_validate_load",
        python_callable=_extract_validate_load,
    )

    data_quality_check = PythonOperator(
        task_id="data_quality_check",
        python_callable=_data_quality_check,
    )

    extract_validate_load >> data_quality_check
