# 4-week build plan

| Week | Goal | Done when |
|---|---|---|
| **1** Foundations | Azure + Databricks set up, first 3 months ingested end to end | Job runs green; bronze/silver/gold tables exist; DQ summary screenshot |
| **2** Real data at scale | Full 2019–2026 backfill, incremental SCD2 MERGE, live API ingestion | Row counts + DQ stats in README; re-running loads nothing new |
| **3** The insights that make it different | Hike leadership analysis, tuned cycle detection, CI with GitHub Actions | `gold.hike_leaders` exists; tests pass in GitHub Actions |
| **4** Showcase | Public page on lavanya6143.github.io/fuel, README results, diagram, Loom video, LinkedIn post | A recruiter can understand the project in 30 seconds from the link |

## Roadmap
- [x] Scaffold, transforms + tests, bronze/silver/gold notebooks, bundle
- [x] First deploy with `max_files=3`; real timestamp formats verified, CKAN `_id` column dropped
- [x] Full 2018–2026 backfill (96 files, 6.0M rows); row counts and DQ stats in the README
- [x] Cycle detection merges staged hikes; signal says NO CLEAR CYCLE when unsure
- [ ] Make `dim_station` incremental with a Delta MERGE (close old version, insert new)
- [ ] Brand-name normalisation (`Caltex/Woolworths` vs `Caltex Woolworths`, `Unknown` flip-flops)
- [ ] Secret scope + live API ingestion task (`06_live_api.py`) for daily freshness
- [ ] Hike leadership: rank brands by time of first increase per hike → `gold.hike_leaders` (+ tests)
- [ ] Liquid clustering on `silver.fuel_prices` (cluster by price_date, site_id)
- [ ] GitHub Actions: pytest on PR, `bundle validate`, optional deploy on main
