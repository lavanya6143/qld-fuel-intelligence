"""Discover monthly CSV files on the QLD open data portal via the CKAN API.

The download URLs change name from year to year (e.g. `queensland-fuel-prices-
june-2020.csv`, `lastmonthsfpqprices_changesonly.csv`, `fuel-prices-2025-02-
changes-only.csv`), so we never hard-code them. We ask CKAN for each dataset's
resources and keep the monthly price CSVs.
"""
from __future__ import annotations

import json
import urllib.request

from fuel.config import CKAN_PACKAGE_SHOW


def fetch_package(dataset_id: str, timeout: int = 60) -> dict:
    """Return the CKAN package JSON for a dataset id."""
    url = CKAN_PACKAGE_SHOW.format(dataset_id=dataset_id)
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        payload = json.load(resp)
    if not payload.get("success"):
        raise RuntimeError(f"CKAN returned success=false for {dataset_id}")
    return payload["result"]


def monthly_price_resources(package: dict) -> list[dict]:
    """Pick the monthly price CSVs out of a CKAN package.

    Skips documentation resources (column explanation, API sign-up page).
    Returns a list of dicts that become rows in the bronze ingestion manifest.
    """
    rows = []
    for res in package.get("resources", []):
        name = (res.get("name") or "").strip()
        fmt = (res.get("format") or "").upper()
        url = res.get("url") or ""
        is_csv = fmt == "CSV" or url.lower().endswith(".csv")
        is_price_file = "fuel prices" in name.lower()
        if not (is_csv and is_price_file):
            continue
        rows.append(
            {
                "dataset_id": package.get("name"),
                "resource_id": res["id"],
                "resource_name": name,
                "url": url,
                # CKAN gives a content hash; if it changes we re-ingest the month.
                "source_hash": res.get("hash") or "",
                "last_modified": res.get("last_modified") or res.get("created") or "",
            }
        )
    return rows
