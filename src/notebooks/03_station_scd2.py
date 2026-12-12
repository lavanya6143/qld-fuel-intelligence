# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Station dimension (SCD Type 2)
# MAGIC Rebuilds `silver.dim_station` from the full price history: one row per version of
# MAGIC a station's name/brand/address, with `valid_from`, `valid_to` and `is_current`.
# MAGIC
# MAGIC Full rebuild is simple and correct at this size. Roadmap item: switch to an
# MAGIC incremental Delta MERGE (see docs/BUILD_PLAN.md).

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
      SELECT site_id, any_value(site_name) AS site_name, any_value(suburb) AS suburb,
             -- sort by valid_from explicitly: collect_list does not keep subquery order
             transform(sort_array(collect_list(struct(valid_from, brand))), x -> x.brand) AS brand_history,
             count(*) AS versions
      FROM {config.SILVER}.dim_station
      GROUP BY site_id HAVING count(DISTINCT brand) > 1
      ORDER BY versions DESC LIMIT 20
    """)
)
