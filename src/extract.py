"""Extract daily foreign exchange rates from the public NBP Web API."""

from __future__ import annotations

from datetime import date
from typing import Any
import requests


NBP_BASE_URL = "https://api.nbp.pl/api/exchangerates/tables"


def fetch_nbp_rates(
    table: str = "A",
    target_date: date | None = None,
    timeout_sec: int = 15,
) -> list[dict[str, Any]]:
    """Fetch exchange rate tables from the NBP API for a given date or latest.

    Args:
        table: NBP table type ('A' for mid-rates of major currencies).
        target_date: Optional specific date (YYYY-MM-DD). Fetches latest if None.
        timeout_sec: HTTP request timeout in seconds.

    Returns:
        Parsed JSON list of NBP rate tables.

    Raises:
        requests.HTTPError: If NBP API returns an error status (e.g., 404 on weekends/holidays).
    """
    if target_date is not None:
        url = f"{NBP_BASE_URL}/{table}/{target_date.isoformat()}/?format=json"
    else:
        url = f"{NBP_BASE_URL}/{table}/?format=json"

    response = requests.get(
        url,
        headers={"Accept": "application/json"},
        timeout=timeout_sec,
    )
    response.raise_for_status()
    return response.json()
