# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze ingest
# MAGIC Discovers monthly QLD fuel price CSVs through the CKAN API, lands any **new or
# MAGIC re-published** month in the landing volume, and appends it to
# MAGIC `bronze.fuel_prices_raw` (all columns kept as strings).
# MAGIC
# MAGIC Idempotent: a manifest table (`bronze.ingestion_log`) records every
# MAGIC `resource_id + source_hash` already loaded, so re-running does nothing.

# COMMAND ----------

import os
import sys
import urllib.request
from datetime import datetime, timezone

sys.path.append(os.path.abspath(".."))  # make src/fuel importable

from pyspark.sql import functions as F

from fuel import config
from fuel.sources import fetch_package, monthly_price_resources
from fuel.transforms import normalise_columns

dbutils.widgets.text("max_files", "3", "Max files this run (0 = all)")
MAX_FILES = int(dbutils.widgets.get("max_files"))

# COMMAND ----------

# The catalog itself is created once during setup (see docs/AZURE_SETUP.md).
for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {config.BRONZE}.landing")
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {config.BRONZE}.ingestion_log (
    dataset_id STRING, resource_id STRING, resource_name STRING, url STRING,
    source_hash STRING, landed_path STRING, row_count BIGINT, ingested_at TIMESTAMP)
""")

# COMMAND ----------

# Discover what the portal has
catalogue = []
for ds in config.SOURCE_DATASET_IDS:
    try:
        catalogue += monthly_price_resources(fetch_package(ds))
    except Exception as e:  # a missing future-year dataset should not break the run
        print(f"WARN: could not read {ds}: {e}")

already = {(r.resource_id, r.source_hash) for r in spark.table(f"{config.BRONZE}.ingestion_log").collect()}
todo = [r for r in catalogue if (r["resource_id"], r["source_hash"]) not in already]
todo.sort(key=lambda r: r["last_modified"])
if MAX_FILES > 0:
    todo = todo[:MAX_FILES]
print(f"{len(catalogue)} monthly files on the portal, {len(todo)} to ingest this run")

# COMMAND ----------

target = f"{config.BRONZE}.fuel_prices_raw"

for res in todo:
    landed = f"{config.LANDING_VOLUME}/{res['dataset_id']}/{res['resource_id']}.csv"
    os.makedirs(os.path.dirname(landed), exist_ok=True)
    urllib.request.urlretrieve(res["url"], landed)

    now = datetime.now(timezone.utc)
    df = (
        spark.read.option("header", True).option("inferSchema", False).csv(landed)
        .withColumn("_source_file", F.lit(res["resource_name"]))
        .withColumn("_resource_id", F.lit(res["resource_id"]))
        .withColumn("_ingested_at", F.lit(now).cast("timestamp"))
    )
    # Headers differ between years, so we harmonise names here (values stay raw strings).
    df = normalise_columns(df)

    # If this month was re-published, replace the old copy rather than duplicating it.
    if spark.catalog.tableExists(target):
        spark.sql(f"DELETE FROM {target} WHERE _resource_id = '{res['resource_id']}'")
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)

    rows = spark.table(target).filter(F.col("_resource_id") == res["resource_id"]).count()
    spark.createDataFrame(
        [(res["dataset_id"], res["resource_id"], res["resource_name"], res["url"],
          res["source_hash"], landed, rows, now)],
        spark.table(f"{config.BRONZE}.ingestion_log").schema,
    ).write.mode("append").saveAsTable(f"{config.BRONZE}.ingestion_log")
    print(f"Loaded {rows:,} rows from {res['resource_name']}")
