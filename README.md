# ⛽ QLD Fuel Price Intelligence: *Fill up now, or wait?*

> Fuel apps tell you where petrol is cheap **today**. This project uses 7 years of
> Queensland Government fuel price data to tell you **whether to fill up today or wait**,
> and which brands start the price hikes.

**Live insights:** `lavanya6143.github.io/fuel` *(coming in week 4)* · **Walkthrough video:** *(link)*

## Why I built it
I used to work at a fuel station in Woolloongabba and watched prices jump overnight,
then creep down for weeks. I wanted to see whether that pattern could be measured
and predicted from public data, and to build it the way a production data team would.

## Architecture
```mermaid
flowchart LR
  A[QLD Open Data<br/>CKAN API<br/>monthly CSVs] --> B[(Bronze<br/>fuel_prices_raw)]
  L[Live fuel API<br/>roadmap] -.-> B
  B --> C[(Silver<br/>fuel_prices<br/>MERGE + DQ)]
  B --> Q[(Silver<br/>quarantine)]
  C --> D[(Silver<br/>dim_station<br/>SCD Type 2)]
  C --> E[(Gold<br/>cycles · fill_or_wait<br/>weekday · suburbs)]
  E --> F[JSON export] --> G[GitHub Pages<br/>public dashboard]
```
Azure Databricks · Delta Lake · Unity Catalog · ADLS Gen2 · Databricks Workflows ·
Databricks Asset Bundles · PySpark · pytest

## Engineering highlights
| Challenge | How it's handled |
|---|---|
| File names and headers change across years | CKAN API discovery + header normalisation |
| Re-running must not duplicate data | Ingestion manifest (`resource_id + hash`), Delta MERGE |
| Incremental loads | Watermark on `_ingested_at`, only new rows processed |
| Bad source data | DQ rules → quarantine table with `dq_reason` (price range, 9999 out-of-stock, bad timestamps, location) |
| Stations change brand | SCD Type 2 `dim_station` with `valid_from` / `valid_to` |
| "Changes only" data | Forward-fill to a daily price per station, capped at 30 days |
| Testability | All logic in `src/fuel/transforms.py`, unit tested with local Spark |
| Cost | Serverless/single-node, schedules paused by default, sample runs before backfill |

## Results *(fill in after the full backfill)*
- Rows processed: **…** · Stations: **…** · Rows quarantined: **…** (top reasons: …)
- Typical Brisbane cycle: **… days**, average hike **… c/L**
- Cheapest day to fill up: **…**
- Brand that leads hikes most often: **…**

## Run it yourself
See [`docs/AZURE_SETUP.md`](docs/AZURE_SETUP.md), then:
```bash
pip install -r requirements-dev.txt && pytest -q
databricks bundle deploy -t dev && databricks bundle run fuel_pipeline -t dev
```

## Data source
Queensland Government Open Data Portal, *Fuel price reporting* datasets (CC BY 4.0).
