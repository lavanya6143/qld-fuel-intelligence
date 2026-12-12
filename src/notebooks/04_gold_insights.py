# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold insights
# MAGIC Builds the tables behind the public dashboard:
# MAGIC | table | answers |
# MAGIC |---|---|
# MAGIC | `gold.daily_station_price` | price per station, fuel and day (forward-filled) |
# MAGIC | `gold.regional_daily_median` | the price series used for cycle detection |
# MAGIC | `gold.price_cycles` | every cycle: start, length, peak, trough, hike size |
# MAGIC | `gold.fill_or_wait` | **today's "fill now or wait?" signal** |
# MAGIC | `gold.day_of_week_effect` | cheapest day of the week |
# MAGIC | `gold.cheapest_suburbs` | cheapest suburbs on the latest day |

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))

from pyspark.sql import functions as F

from fuel import config
from fuel import transforms as T


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{config.GOLD}.{name}")


prices = spark.table(f"{config.SILVER}.fuel_prices")

# COMMAND ----------

daily = T.daily_station_prices(prices)
save(daily, "daily_station_price")
daily = spark.table(f"{config.GOLD}.daily_station_price")

series = T.regional_daily_median(daily)
save(series, "regional_daily_median")

labelled = T.detect_cycles(spark.table(f"{config.GOLD}.regional_daily_median"))
cycles = T.summarise_cycles(labelled)
save(cycles, "price_cycles")
save(T.fill_or_wait_signal(labelled, spark.table(f"{config.GOLD}.price_cycles")), "fill_or_wait")
save(T.day_of_week_effect(daily), "day_of_week_effect")

# COMMAND ----------

latest = daily.agg(F.max("price_date")).collect()[0][0]
cheapest = (
    daily.filter((F.col("price_date") == latest) & (F.col("fuel_type") == config.CYCLE_FUEL_TYPE))
    .groupBy("region", "suburb", "postcode")
    .agg(F.round(F.avg("price_cpl"), 1).alias("avg_cpl"), F.countDistinct("site_id").alias("stations"))
    .filter("stations >= 2")
)
save(cheapest, "cheapest_suburbs")

display(spark.table(f"{config.GOLD}.fill_or_wait"))
