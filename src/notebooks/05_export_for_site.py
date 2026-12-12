# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Export for the public site
# MAGIC Writes small JSON files (a few KB each) to `/Volumes/fuel_qld/gold/exports`.
# MAGIC `scripts/publish_to_site.sh` copies them into your GitHub Pages portfolio, so
# MAGIC recruiters see live results without needing access to Databricks.

# COMMAND ----------

import json
import os
import sys

sys.path.append(os.path.abspath(".."))

from fuel import config

spark.sql(f"CREATE VOLUME IF NOT EXISTS {config.GOLD}.exports")
out_dir = f"/Volumes/{config.CATALOG}/gold/exports"

exports = {
    "fill_or_wait": f"SELECT * FROM {config.GOLD}.fill_or_wait",
    "price_cycles": f"SELECT * FROM {config.GOLD}.price_cycles WHERE is_complete ORDER BY start_date DESC LIMIT 60",
    "day_of_week": f"SELECT * FROM {config.GOLD}.day_of_week_effect",
    "cheapest_suburbs": f"SELECT * FROM {config.GOLD}.cheapest_suburbs ORDER BY avg_cpl LIMIT 20",
    "brisbane_series": f"""SELECT price_date, median_cpl FROM {config.GOLD}.regional_daily_median
                           WHERE region = 'Greater Brisbane'
                             -- last 365 days of *data* (open data lags ~1 month behind today)
                             AND price_date >= (SELECT date_sub(max(price_date), 365) FROM {config.GOLD}.regional_daily_median)
                           ORDER BY price_date""",
}

for name, sql in exports.items():
    rows = [r.asDict() for r in spark.sql(sql).collect()]
    with open(f"{out_dir}/{name}.json", "w") as f:
        json.dump(rows, f, default=str, indent=1)
    print(f"{name}: {len(rows)} rows")
