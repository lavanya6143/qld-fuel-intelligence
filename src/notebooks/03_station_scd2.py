# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Station dimension (SCD Type 2)
# MAGIC Rebuilds `silver.dim_station` from the full price history: one row per version of
# MAGIC a station's name/brand/address, with `valid_from`, `valid_to` and `is_current`.
# MAGIC
# MAGIC Full rebuild is simple and correct at this size. Roadmap item: switch to an
# MAGIC incremental Delta MERGE (see CLAUDE.md, week 2).

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))

from fuel import config
from fuel.transforms import scd2_station_history

dim = scd2_station_history(spark.table(f"{config.SILVER}.fuel_prices"))
dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{config.SILVER}.dim_station"
)

# COMMAND ----------

# Stations that changed brand: a great example for the README / interview
display(
    spark.sql(f"""
      SELECT site_id, collect_list(brand) AS brand_history, count(*) AS versions
      FROM (SELECT * FROM {config.SILVER}.dim_station ORDER BY valid_from)
      GROUP BY site_id HAVING count(DISTINCT brand) > 1
      ORDER BY versions DESC LIMIT 20
    """)
)
