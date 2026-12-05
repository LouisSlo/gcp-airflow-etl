"""Validate and normalize raw NBP API payloads using Pydantic."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any
from pydantic import BaseModel, Field, field_validator


class FxRateRecord(BaseModel):
    """Validated BigQuery-ready exchange rate record."""

    effective_date: date
    table_number: str = Field(min_length=1)
    currency_code: str = Field(min_length=3, max_length=3)
    currency_name: str = Field(min_length=1)
    mid_rate_pln: float = Field(gt=0.0)
    ingested_at_utc: datetime

    @field_validator("currency_code")
    @classmethod
    def uppercase_currency_code(cls, value: str) -> str:
        """Ensure ISO currency code is uppercase."""
        cleaned = value.strip().upper()
        if len(cleaned) != 3 or not cleaned.isalpha():
            raise ValueError(f"Invalid ISO currency code: {value!r}")
        return cleaned


def normalize_nbp_payload(
    raw_tables: list[dict[str, Any]],
    ingested_at: datetime | None = None,
) -> list[FxRateRecord]:
    """Transform raw NBP API response into a list of validated FxRateRecord items.

    Args:
        raw_tables: JSON list returned by NBP API.
        ingested_at: Optional UTC timestamp for deterministic testing.

    Returns:
        List of validated FxRateRecord objects.

    Raises:
        ValueError: If payload is empty or missing expected fields.
    """
    if not raw_tables:
        raise ValueError("NBP payload is empty.")

    now_utc = ingested_at or datetime.now(timezone.utc)
    records: list[FxRateRecord] = []

    for table_entry in raw_tables:
        effective_date = date.fromisoformat(table_entry["effectiveDate"])
        table_number = str(table_entry["no"])
        for rate in table_entry.get("rates", []):
            records.append(
                FxRateRecord(
                    effective_date=effective_date,
                    table_number=table_number,
                    currency_code=rate["code"],
                    currency_name=rate["currency"],
                    mid_rate_pln=float(rate["mid"]),
                    ingested_at_utc=now_utc,
                )
            )

    if not records:
        raise ValueError("No exchange rate rows found in NBP payload.")

    return records
