"""Idempotent BigQuery loader using Application Default Credentials (ADC)."""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Iterable
from google.cloud import bigquery

from src.config import PipelineConfig
from src.transform import FxRateRecord


TABLE_SCHEMA = [
    bigquery.SchemaField("effective_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("table_number", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("currency_code", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("currency_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("mid_rate_pln", "FLOAT64", mode="REQUIRED"),
    bigquery.SchemaField("ingested_at_utc", "TIMESTAMP", mode="REQUIRED"),
]


def ensure_partitioned_table(
    client: bigquery.Client,
    config: PipelineConfig,
) -> bigquery.Table:
    """Create the date-partitioned BigQuery table if it does not already exist."""
    table = bigquery.Table(config.full_table_id, schema=TABLE_SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="effective_date",
    )
    table.clustering_fields = ["currency_code"]
    return client.create_table(table, exists_ok=True)


def partition_destination_id(config: PipelineConfig, effective_date: date) -> str:
    """Return BigQuery partition decorator target (table$YYYYMMDD)."""
    return f"{config.full_table_id}${effective_date.strftime('%Y%m%d')}"


def load_records_to_bigquery(
    records: Iterable[FxRateRecord],
    config: PipelineConfig | None = None,
    client: bigquery.Client | None = None,
) -> int:
    """Idempotently load validated FxRateRecord rows into BigQuery.

    Uses BigQuery partition decorators (`table$YYYYMMDD`) with `WRITE_TRUNCATE`
    so re-runs atomically replace only the target date partition without DML
    (works in BigQuery Sandbox without billing).
    """
    cfg = config or PipelineConfig()
    record_list = list(records)
    if not record_list:
        return 0

    bq_client = client or bigquery.Client(project=cfg.gcp_project_id, location=cfg.bq_location)
    ensure_partitioned_table(bq_client, cfg)

    rows_by_date: dict[date, list[dict]] = defaultdict(list)
    for rec in record_list:
        rows_by_date[rec.effective_date].append(
            {
                "effective_date": rec.effective_date.isoformat(),
                "table_number": rec.table_number,
                "currency_code": rec.currency_code,
                "currency_name": rec.currency_name,
                "mid_rate_pln": rec.mid_rate_pln,
                "ingested_at_utc": rec.ingested_at_utc.isoformat(),
            }
        )

    job_config = bigquery.LoadJobConfig(
        schema=TABLE_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    total_loaded = 0
    for eff_date in sorted(rows_by_date):
        partition_rows = rows_by_date[eff_date]
        load_job = bq_client.load_table_from_json(
            partition_rows,
            partition_destination_id(cfg, eff_date),
            job_config=job_config,
            location=cfg.bq_location,
        )
        load_job.result()
        total_loaded += len(partition_rows)

    return total_loaded


def run_pipeline(target_date: date | None = None) -> int:
    """Execute end-to-end Extract -> Validate -> Load pipeline."""
    from src.extract import fetch_nbp_rates
    from src.transform import normalize_nbp_payload

    cfg = PipelineConfig()
    raw_tables = fetch_nbp_rates(
        table=cfg.nbp_table,
        target_date=target_date,
        timeout_sec=cfg.request_timeout_sec,
    )
    validated = normalize_nbp_payload(raw_tables)
    return load_records_to_bigquery(validated, config=cfg)


if __name__ == "__main__":
    loaded_count = run_pipeline()
    print(f"Successfully loaded {loaded_count} FX rate rows into BigQuery.")
