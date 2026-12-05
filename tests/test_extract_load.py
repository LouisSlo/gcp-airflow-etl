"""Unit tests for NBP API extraction and BigQuery idempotent loading."""

from datetime import date, datetime, timezone
from unittest.mock import MagicMock, patch

from src.config import PipelineConfig
from src.extract import fetch_nbp_rates
from src.load import load_records_to_bigquery
from src.transform import FxRateRecord


def test_fetch_nbp_rates_uses_specific_date_url() -> None:
    """fetch_nbp_rates builds date-specific URL when target_date is provided."""
    mock_resp = MagicMock()
    mock_resp.json.return_value = [{"no": "001", "effectiveDate": "2026-12-04", "rates": []}]

    with patch("src.extract.requests.get", return_value=mock_resp) as mock_get:
        result = fetch_nbp_rates(table="A", target_date=date(2026, 12, 4))

    assert len(result) == 1
    called_url = mock_get.call_args.args[0]
    assert "2026-12-04" in called_url


def test_load_records_to_bigquery_is_idempotent() -> None:
    """Loader creates partitioned table and atomically overwrites the target date partition."""
    mock_client = MagicMock()
    mock_load_job = MagicMock()
    mock_client.load_table_from_json.return_value = mock_load_job

    cfg = PipelineConfig(
        gcp_project_id="gcp-airflow-etl-demo",
        bq_dataset="raw_market_data",
        bq_table="nbp_fx_rates",
        bq_location="europe-central2",
    )
    records = [
        FxRateRecord(
            effective_date=date(2026, 12, 4),
            table_number="235/A/NBP/2026",
            currency_code="EUR",
            currency_name="euro",
            mid_rate_pln=4.28,
            ingested_at_utc=datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc),
        )
    ]

    count = load_records_to_bigquery(records, config=cfg, client=mock_client)

    assert count == 1
    mock_client.create_table.assert_called_once()
    mock_client.load_table_from_json.assert_called_once()
    target_table = mock_client.load_table_from_json.call_args.args[1]
    assert target_table == "gcp-airflow-etl-demo.raw_market_data.nbp_fx_rates$20261204"
    mock_load_job.result.assert_called_once()


def test_load_records_empty_returns_zero() -> None:
    """Empty record list skips BigQuery calls and returns 0."""
    mock_client = MagicMock()
    count = load_records_to_bigquery([], client=mock_client)

    assert count == 0
    mock_client.create_table.assert_not_called()
