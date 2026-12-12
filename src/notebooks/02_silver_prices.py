# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver prices (incremental)
# MAGIC Takes only bronze rows ingested since the last run (watermark on `_ingested_at`),
# MAGIC types and validates them, then:
# MAGIC * **MERGE**s valid rows into `silver.fuel_prices` (key: site, fuel, timestamp)
# MAGIC * appends rejected rows to `silver.fuel_prices_quarantine` with a `dq_reason`

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from fuel import config
from fuel.transforms import clean_prices, dedupe_prices

bronze = f"{config.BRONZE}.fuel_prices_raw"
silver = f"{config.SILVER}.fuel_prices"
quarantine = f"{config.SILVER}.fuel_prices_quarantine"

# COMMAND ----------

# Incremental: only rows newer than what silver has already seen
if spark.catalog.tableExists(silver):
    watermark = spark.table(silver).agg(F.max("_ingested_at")).collect()[0][0]
else:
    watermark = None

new_rows = spark.table(bronze)
if watermark is not None:
    new_rows = new_rows.filter(F.col("_ingested_at") > F.lit(watermark))

# No .cache(): serverless compute doesn't support it, and the batch is small enough to recompute.
batch = dedupe_prices(clean_prices(new_rows))
print(f"Watermark: {watermark}  |  new rows: {batch.count():,}")

# COMMAND ----------

valid = batch.filter("dq_status = 'valid'")
bad = batch.filter("dq_status = 'quarantine'")

if not spark.catalog.tableExists(silver):
    # No date partitioning: ~2,500 tiny daily partitions would hurt. Roadmap: liquid clustering.
    valid.write.format("delta").saveAsTable(silver)
else:
    (
        DeltaTable.forName(spark, silver).alias("t")
        .merge(valid.alias("s"), "t.site_id = s.site_id AND t.fuel_type = s.fuel_type AND t.ts_utc = s.ts_utc")
        .whenMatchedUpdateAll(condition="s._ingested_at > t._ingested_at")
        .whenNotMatchedInsertAll()
        .execute()
    )

bad.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(quarantine)

# COMMAND ----------

# Data quality summary for this run (screenshot this for the README)
display(batch.groupBy("dq_status", "dq_reason").count().orderBy(F.desc("count")))
