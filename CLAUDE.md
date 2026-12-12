# CLAUDE.md: project brief for Claude Code

## What this project is
**QLD Fuel Price Intelligence**: an Azure Databricks lakehouse over Queensland's
government fuel price data (2019 onwards). It answers questions fuel apps can't:
1. **Fill now or wait?** Detect Brisbane's petrol price cycles and give a daily signal.
2. **Who leads the hikes?** Which brands raise prices first and how fast others follow.
3. Cheapest day of the week, cheapest suburbs, city vs regional gaps.

It is a **portfolio project for Data Engineer job applications**, so code quality,
tests, documentation and cost-awareness matter as much as the results.
The owner (Lavanya) is learning: explain what you change and why, briefly.

## Architecture (medallion, Unity Catalog `fuel_qld`)
QLD open data (CKAN API, monthly CSVs) → `bronze.fuel_prices_raw` (strings + `_ingested_at`)
→ `silver.fuel_prices` (typed, validated, deduped, MERGE) + `silver.fuel_prices_quarantine`
→ `silver.dim_station` (SCD Type 2) → `gold.*` (daily prices, cycles, fill_or_wait, weekday, suburbs)
→ JSON exports → public page on lavanya6143.github.io.

Orchestrated as one Databricks job defined in `resources/fuel_pipeline.job.yml`,
deployed with Databricks Asset Bundles (`databricks.yml`).

## Repo layout
- `src/fuel/config.py`: all names, thresholds and source ids. Change settings here only.
- `src/fuel/transforms.py`: **all business logic**, pure PySpark functions.
- `src/fuel/sources.py`: CKAN resource discovery.
- `src/notebooks/0X_*.py`: thin I/O notebooks (read → call transforms → write).
- `tests/`: pytest with local Spark. Every transform needs a test.
- `docs/`: setup guide and build plan. `scripts/`: helper scripts.

## Source data facts (verified from the official column explanation)
- Columns: SiteId, Site_Name, Site_Brand, Sites_Address_Line_1, Site_Suburb, Site_State,
  Site_Post_Code, Site_Latitude, Site_Longitude, Fuel_Type, Price, TransactionDateutc.
  Older files use spaces instead of underscores; `normalise_columns` handles both.
- **Price is in tenths of a cent** (1699 = 169.9 c/L). **9999 = fuel unavailable.**
- Files are "changes only": a row exists only when a price changes, hence forward-fill.
- Timestamps are UTC; Brisbane is UTC+10 with no daylight saving.
- Open data is published monthly. Near-daily data needs the live API from
  fuelpricesqld.com.au (token required, keep it in a Databricks secret scope).

## Commands
```bash
pip install -r requirements-dev.txt   # needs Java 17 for local Spark
pytest -q                             # run before every commit
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run fuel_pipeline -t dev
```

## Rules
- Never commit secrets, tokens, workspace URLs with tokens, or `.env` files.
- **Ask Lavanya before creating, resizing or deleting any Azure resource**, and say
  what it costs. Prefer serverless or single-node, auto-terminate ≤ 15 min.
  Never leave clusters or schedules running unattended.
- Keep notebooks thin; put logic in `src/fuel/transforms.py` with a test.
- When you add a table, add it to the README table list and the architecture diagram.
- First runs use `max_files=3` to keep cost low; do the full backfill only once tests pass.

## Roadmap (pick up from here)
- [x] Week 1: repo scaffold, transforms + tests, bronze/silver/gold notebooks, bundle
- [x] Week 1: setup on Databricks Free Edition (Azure blocked: no subscription), first deploy with
      `max_files=3`; real timestamp formats verified (no `bad_timestamp` rows), CKAN `_id` column dropped
- [x] Week 2: full 2018–2026 backfill (96 files, 6.0M rows); row counts and DQ stats in the README
- [x] Cycle detection: staged hikes merged (HIKE_MERGE_DAYS); signal says NO CLEAR CYCLE when unsure
- [ ] Brand-name normalisation (e.g. `Caltex/Woolworths` vs `Caltex Woolworths`, `Unknown` flip-flops)
- [ ] Week 2: make `dim_station` incremental with a Delta MERGE (close old version, insert new)
- [ ] Week 2: add Databricks secret scope + live API ingestion task (`06_live_api.py`) for daily freshness
- [ ] Week 3: **hike leadership** analysis: for each hike, rank brands by time of first increase
      within the region; output `gold.hike_leaders` (+ tests)
- [ ] Week 3: liquid clustering on `silver.fuel_prices` (cluster by price_date, site_id)
- [ ] Week 3: GitHub Actions: pytest on PR, `bundle validate`, optional deploy on main
- [ ] Week 4: public page on lavanya6143.github.io/fuel (reads JSON exports), README polish,
      architecture diagram, Loom video, LinkedIn post
