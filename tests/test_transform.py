"""Unit tests for Pydantic schema validation and payload normalization."""

from datetime import date, datetime, timezone
import pytest
from pydantic import ValidationError

from src.transform import FxRateRecord, normalize_nbp_payload


def test_normalize_nbp_payload_success() -> None:
    """Valid NBP API payload produces normalized FxRateRecord items."""
    raw = [
        {
            "table": "A",
            "no": "235/A/NBP/2026",
            "effectiveDate": "2026-12-04",
            "rates": [
                {"currency": "euro", "code": "eur", "mid": 4.2815},
                {"currency": "dolar amerykański", "code": "USD", "mid": 4.0512},
            ],
        }
    ]
    fixed_ts = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
    records = normalize_nbp_payload(raw, ingested_at=fixed_ts)

    assert len(records) == 2
    assert records[0].currency_code == "EUR"
    assert records[0].effective_date == date(2026, 12, 4)
    assert records[0].mid_rate_pln == pytest.approx(4.2815)
    assert records[0].ingested_at_utc == fixed_ts


def test_normalize_nbp_payload_empty_raises() -> None:
    """Empty NBP payload raises ValueError."""
    with pytest.raises(ValueError, match="empty"):
        normalize_nbp_payload([])


def test_fx_rate_rejects_non_positive_rate() -> None:
    """Exchange rate <= 0 is rejected by Pydantic validation."""
    with pytest.raises(ValidationError):
        FxRateRecord(
            effective_date=date(2026, 12, 4),
            table_number="235/A/NBP/2026",
            currency_code="EUR",
            currency_name="euro",
            mid_rate_pln=0.0,
            ingested_at_utc=datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc),
        )


def test_fx_rate_rejects_invalid_currency_code() -> None:
    """Non-3-letter currency code is rejected."""
    with pytest.raises(ValidationError):
        FxRateRecord(
            effective_date=date(2026, 12, 4),
            table_number="235/A/NBP/2026",
            currency_code="EU1",
            currency_name="euro",
            mid_rate_pln=4.28,
            ingested_at_utc=datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc),
        )
