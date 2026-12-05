"""Configuration settings for the NBP FX -> BigQuery ETL pipeline."""

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable configuration loaded from environment variables."""

    gcp_project_id: str = os.getenv("GCP_PROJECT_ID", "gcp-airflow-etl-demo")
    bq_dataset: str = os.getenv("BQ_DATASET", "raw_market_data")
    bq_table: str = os.getenv("BQ_TABLE", "nbp_fx_rates")
    bq_location: str = os.getenv("BQ_LOCATION", "europe-central2")
    nbp_table: str = os.getenv("NBP_TABLE", "A")
    request_timeout_sec: int = int(os.getenv("REQUEST_TIMEOUT_SEC", "15"))

    @property
    def full_table_id(self) -> str:
        """Return fully-qualified BigQuery table identifier."""
        return f"{self.gcp_project_id}.{self.bq_dataset}.{self.bq_table}"
