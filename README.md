# ⛽ QLD Fuel Price Intelligence: *Fill up now, or wait?*

> Fuel apps tell you where petrol is cheap **today**. This project uses 7 years of
> Queensland Government fuel price data to tell you **whether to fill up today or wait**,
> and which brands start the price hikes.

**Live insights:** [lavanya6143.github.io/fuel](https://lavanya6143.github.io/fuel/)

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
Databricks (serverless) · Delta Lake · Unity Catalog · Databricks Workflows ·
Databricks Asset Bundles · PySpark · pytest

Runs on **Databricks Free Edition** (serverless, $0). The same bundle deploys to Azure
Databricks with ADLS Gen2 by changing only the workspace `host` (see `docs/AZURE_SETUP.md`).

## Engineering highlights
| Challenge | How it's handled |
|---|---|
| File names and headers change across years | CKAN API discovery + header normalisation |
| Re-running must not duplicate data | Ingestion manifest (`resource_id + hash`), Delta MERGE |
| Incremental loads | Watermark on `_ingested_at`, only new rows processed |
| Bad source data | DQ rules → quarantine table with `dq_reason` (price range, 9999 out-of-stock, bad timestamps, location) |
| Stations change brand | SCD Type 2 `dim_station` with `valid_from` / `valid_to` |
| "Changes only" data | Forward-fill to a daily price per station, capped at 30 days |
| Hikes staged over several days | Jumps within 3 days of each other count as one hike, so cycle stats aren't split |
| Knowing when not to guess | Signal says "NO CLEAR CYCLE" when there are < 5 cycles or the current one is > 2× the typical length |
| Testability | All logic in `src/fuel/transforms.py`, unit tested with local Spark |
| Cost | Serverless/single-node, schedules paused by default, sample runs before backfill |

## Results (full backfill, Dec 2018 to Nov 2026)
| | |
|---|---|
| Source files | **96** monthly CSVs, discovered through the CKAN API |
| Rows processed | **6,043,531** raw → **6,029,176** in silver (7,531 duplicates merged away) |
| Quarantined | **6,824** rows (0.11%): 6,823 `price_out_of_range`, 1 `missing_site_id` |
| Stations | **1,914** stations, **3,995** SCD Type 2 versions |
| Daily price table | **17.8 million** station-fuel-day rows after forward-fill |
| Pipeline run | full backfill in ~21 min on serverless; re-runs load only new months |

**What the data says**
- **Brisbane cycle:** 72 complete cycles since 2019. Typical cycle **34.5 days**, typical hike
  **+34.6 c/L** (whole staged hike), typical fall from peak to trough **38.4 c/L**.
- **Cycles got longer, then broke:** the median cycle grew from **27 days (2019)** to
  **49 days (2023)**. Since May 2026, Brisbane prices have moved in gradual 2 to 5 c/L daily
  steps that track wholesale costs, with no classic overnight hike.
- **Sensitivity check:** redefining a hike as "+8 c/L over up to 3 days" (instead of in 1 day)
  finds the same cycles in every year from 2019 to 2025 (median lengths within 1 day). All 5 extra
  "hikes" fall in 2026 and are small (+10 to +22 c/L vs a typical +34), so the headline stats are
  robust and the 2026 breakdown is real. Even under the looser rule, the signal still says
  *NO CLEAR CYCLE* (75 days since the last hike vs a 70-day limit).
- **Signal on 30 Nov 2026 (latest published day):** *NO CLEAR CYCLE*. Median 195.9 c/L,
  down 12.0 c/L in a week.
- **Cheapest weekday:** Wednesday (−0.13 c/L vs each station's weekly average), dearest Sunday
  (+0.18). The 0.31 c/L gap is tiny next to a 35 c/L hike: **timing the cycle matters ~100× more**.
- **Brand changes (SCD2):** 953 stations changed brand 1,391 times. Biggest moves:
  Caltex → Ampol (229), Coles Express → Reddy Express (137), Puma Energy → Caltex (107).
  Some "changes" are source noise (e.g. `Caltex/Woolworths` → `Caltex Woolworths`, `BP` ↔ `Unknown`),
  so brand-name normalisation is on the roadmap.
- **Cheapest suburb (30 Nov 2026):** Virginia 4014, 179.4 c/L average across 6 stations.
- **Brand that leads hikes:** roadmap (`gold.hike_leaders`, week 3).

## Run it yourself
See [`docs/AZURE_SETUP.md`](docs/AZURE_SETUP.md), then:
```bash
pip install -r requirements-dev.txt && pytest -q
databricks bundle deploy -t dev && databricks bundle run fuel_pipeline -t dev
```

## Data source
Queensland Government Open Data Portal, *Fuel price reporting* datasets (CC BY 4.0).
