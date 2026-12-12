# 4-week build plan

| Week | Goal | Done when |
|---|---|---|
| **1** Foundations | Azure + Databricks set up, first 3 months ingested end to end | Job runs green; bronze/silver/gold tables exist; DQ summary screenshot |
| **2** Real data at scale | Full 2019–2026 backfill, incremental SCD2 MERGE, live API ingestion | Row counts + DQ stats in README; re-running loads nothing new |
| **3** The insights that make it different | Hike leadership analysis, tuned cycle detection, CI with GitHub Actions | `gold.hike_leaders` exists; tests pass in GitHub Actions |
| **4** Showcase | Public page on lavanya6143.github.io/fuel, README results, diagram, Loom video, LinkedIn post | A recruiter can understand the project in 30 seconds from the link |

## Prompts to give Claude Code (one at a time)
1. "Read CLAUDE.md and docs/AZURE_SETUP.md. Walk me through steps 1–3, explaining each command and its cost before you run it."
2. "Deploy the bundle to dev and run notebook 01 with max_files=3. Then show me 10 raw rows and the distinct timestamp formats."
3. "Run the full pipeline. If anything is quarantined as bad_timestamp, add the format to _TS_FORMATS with a test."
4. "Replace the full rebuild in 03_station_scd2 with an incremental Delta MERGE SCD2. Keep a test for the logic."
5. "Build the hike leadership analysis described in the CLAUDE.md roadmap, with tests."
6. "Add a GitHub Actions workflow that runs pytest and `databricks bundle validate` on every push."
7. "Build a single-page dashboard for my GitHub Pages site that reads the JSON exports. Make the 'fill now or wait' signal the hero."
