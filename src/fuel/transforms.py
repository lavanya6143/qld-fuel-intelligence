"""Pure PySpark transformations for every layer of the pipeline.

Notebooks only handle I/O (read table -> call function -> write table).
All business logic lives here so it can be unit tested locally with pytest.
"""
from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from fuel import config

# ---------------------------------------------------------------------------
# Bronze -> Silver: standardise column names
# ---------------------------------------------------------------------------
# Source files use slightly different headers across years
# ("Site Name" vs "Site_Name", "TransactionDateUtc" vs "TransactionDateutc").
_CANONICAL = {
    "siteid": "site_id",
    "site_id": "site_id",
    "site_name": "site_name",
    "site_brand": "brand",
    "sites_address_line_1": "address",
    "site_address_line_1": "address",
    "site_suburb": "suburb",
    "site_state": "state",
    "site_post_code": "postcode",
    "site_postcode": "postcode",
    "site_latitude": "latitude",
    "site_longitude": "longitude",
    "fuel_type": "fuel_type",
    "price": "price_raw",
}
CANONICAL_COLUMNS = [
    "site_id", "site_name", "brand", "address", "suburb", "state", "postcode",
    "latitude", "longitude", "fuel_type", "price_raw", "transaction_ts_raw",
]
STATION_ATTRIBUTES = ["site_name", "brand", "address", "suburb", "postcode", "latitude", "longitude"]


def _snake(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")


def normalise_columns(df: DataFrame) -> DataFrame:
    """Rename source headers to canonical snake_case and add any missing columns as null.

    Metadata columns that start with an underscore (e.g. `_source_file`) are kept as-is,
    except CKAN's `_id` row number (only in some 2023 files): it carries no meaning and an
    extra column in one month would break the schema of the silver MERGE.
    """
    renamed = []
    for col in df.columns:
        if col == "_id":
            continue
        if col.startswith("_"):
            renamed.append(F.col(f"`{col}`"))
            continue
        key = _snake(col)
        if key.startswith("transactiondate") or key.startswith("transaction_date"):
            target = "transaction_ts_raw"
        else:
            target = _CANONICAL.get(key, key)
        renamed.append(F.col(f"`{col}`").alias(target))
    out = df.select(*renamed)
    for col in CANONICAL_COLUMNS:
        if col not in out.columns:
            out = out.withColumn(col, F.lit(None).cast("string"))
    return out


# ---------------------------------------------------------------------------
# Silver: typing, data quality and deduplication
# ---------------------------------------------------------------------------
_TS_FORMATS = [
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    "dd/MM/yyyy HH:mm:ss",
    "dd/MM/yyyy HH:mm",
    "d/M/yyyy H:mm",
]


def _try_cast(col: str, dtype: str) -> Column:
    # try_cast returns NULL instead of failing, which matters on ANSI-mode clusters.
    return F.expr(f"try_cast(trim(`{col}`) as {dtype})")


def _parse_ts(col: str) -> Column:
    return F.coalesce(*[F.try_to_timestamp(F.trim(F.col(col)), F.lit(fmt)) for fmt in _TS_FORMATS])


def clean_prices(df: DataFrame) -> DataFrame:
    """Type the raw string columns and attach data-quality flags.

    Adds:
      price_cpl        price in cents per litre (source is tenths of a cent)
      is_unavailable   True when the station reported 9999 (out of stock)
      ts_utc/ts_local  parsed timestamps; price_date is the Brisbane-local date
      dq_reason        NULL when the row is valid, otherwise why it was rejected
      dq_status        'valid' or 'quarantine'
    """
    lat_lo, lat_hi = config.QLD_LAT_RANGE
    lon_lo, lon_hi = config.QLD_LON_RANGE

    typed = (
        df.withColumn("site_id", _try_cast("site_id", "bigint"))
        .withColumn("price_raw", _try_cast("price_raw", "double"))
        .withColumn("latitude", _try_cast("latitude", "double"))
        .withColumn("longitude", _try_cast("longitude", "double"))
        .withColumn("postcode", F.expr("try_cast(regexp_extract(postcode, '(\\\\d{4})', 1) as int)"))
        .withColumn("fuel_type", F.nullif(F.trim("fuel_type"), F.lit("")))
        .withColumn("brand", F.trim("brand"))
        .withColumn("site_name", F.trim("site_name"))
        .withColumn("suburb", F.initcap(F.trim("suburb")))
        .withColumn("ts_utc", _parse_ts("transaction_ts_raw"))
    )

    typed = (
        typed.withColumn("is_unavailable", F.col("price_raw") == F.lit(float(config.PRICE_UNAVAILABLE_CODE)))
        .withColumn(
            "price_cpl",
            F.when(F.col("is_unavailable"), F.lit(None).cast("double")).otherwise(F.round(F.col("price_raw") / 10, 1)),
        )
        .withColumn("ts_local", F.from_utc_timestamp("ts_utc", config.LOCAL_TZ))
        .withColumn("price_date", F.to_date("ts_local"))
    )

    reason = (
        F.when(F.col("site_id").isNull(), "missing_site_id")
        .when(F.col("ts_utc").isNull(), "bad_timestamp")
        .when(F.col("fuel_type").isNull(), "missing_fuel_type")
        .when(F.col("price_raw").isNull(), "bad_price")
        .when(
            ~F.col("is_unavailable")
            & ((F.col("price_cpl") < config.MIN_VALID_CPL) | (F.col("price_cpl") > config.MAX_VALID_CPL)),
            "price_out_of_range",
        )
        .when(
            F.col("latitude").isNotNull()
            & F.col("longitude").isNotNull()
            & (
                ~F.col("latitude").between(lat_lo, lat_hi)
                | ~F.col("longitude").between(lon_lo, lon_hi)
            ),
            "location_outside_qld",
        )
    )
    return typed.withColumn("dq_reason", reason).withColumn(
        "dq_status", F.when(F.col("dq_reason").isNull(), "valid").otherwise("quarantine")
    )


def dedupe_prices(df: DataFrame) -> DataFrame:
    """Keep one row per (site, fuel, timestamp).

    Monthly files can overlap at month boundaries and a month can be re-published,
    so the most recently ingested copy wins.
    """
    order_cols = [F.col(c).desc_nulls_last() for c in ("_ingested_at", "_source_file") if c in df.columns]
    if not order_cols:
        order_cols = [F.col("price_raw").desc_nulls_last()]
    w = Window.partitionBy("site_id", "fuel_type", "ts_utc").orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# ---------------------------------------------------------------------------
# Silver: SCD Type 2 station dimension
# ---------------------------------------------------------------------------
def _attr_hash() -> Column:
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in STATION_ATTRIBUTES]), 256)


def scd2_station_history(prices: DataFrame) -> DataFrame:
    """Build a full SCD Type 2 history of station attributes from price reports.

    Every price report carries the station's name/brand/address at that moment, so
    a brand change (e.g. a Puma site becoming an Ampol) shows up as a new attribute
    hash. Consecutive identical versions are collapsed.

    Output: one row per station version with valid_from, valid_to (NULL = open),
    is_current and a surrogate key station_sk.
    """
    snap = (
        prices.filter("dq_status = 'valid'")
        .select("site_id", "ts_utc", *STATION_ATTRIBUTES)
        .withColumn("attr_hash", _attr_hash())
        .dropDuplicates(["site_id", "ts_utc", "attr_hash"])
    )
    w = Window.partitionBy("site_id").orderBy("ts_utc", "attr_hash")
    changes = (
        snap.withColumn("prev_hash", F.lag("attr_hash").over(w))
        .filter(F.col("prev_hash").isNull() | (F.col("prev_hash") != F.col("attr_hash")))
        .drop("prev_hash")
        .withColumnRenamed("ts_utc", "valid_from")
    )
    w2 = Window.partitionBy("site_id").orderBy("valid_from", "attr_hash")
    return (
        changes.withColumn("valid_to", F.lead("valid_from").over(w2))
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn("station_sk", F.sha2(F.concat_ws("|", "site_id", F.col("valid_from").cast("string")), 256))
        .select("station_sk", "site_id", *STATION_ATTRIBUTES, "attr_hash", "valid_from", "valid_to", "is_current")
    )


# ---------------------------------------------------------------------------
# Gold: daily prices, cycles, day-of-week effect
# ---------------------------------------------------------------------------
def region_for_postcode(col: str = "postcode") -> Column:
    cond = None
    for lo, hi in config.BRISBANE_POSTCODE_RANGES:
        c = F.col(col).between(lo, hi)
        cond = c if cond is None else (cond | c)
    return F.when(cond, "Greater Brisbane").otherwise("Rest of QLD")


def daily_station_prices(prices: DataFrame, max_forward_fill_days: int = 30) -> DataFrame:
    """Turn 'changes only' price reports into one price per station, fuel and day.

    The source only records a row when a price changes, so the price on a quiet
    day is the last price reported before it. We forward-fill, but stop after
    `max_forward_fill_days` so closed stations don't haunt the averages forever.
    """
    valid = prices.filter("dq_status = 'valid' AND NOT is_unavailable")
    w_last = Window.partitionBy("site_id", "fuel_type", "price_date").orderBy(F.col("ts_utc").desc())
    end_of_day = (
        valid.withColumn("_rn", F.row_number().over(w_last))
        .filter("_rn = 1")
        .select("site_id", "fuel_type", "price_date", "price_cpl", "brand", "suburb", "postcode")
    )

    max_date = end_of_day.agg(F.max("price_date").alias("d")).collect()[0]["d"]
    spine = (
        end_of_day.groupBy("site_id", "fuel_type")
        .agg(F.min("price_date").alias("first_date"))
        .withColumn("price_date", F.explode(F.sequence("first_date", F.lit(max_date))))
        .drop("first_date")
    )

    joined = spine.join(end_of_day, ["site_id", "fuel_type", "price_date"], "left").withColumn(
        "_changed_on", F.when(F.col("price_cpl").isNotNull(), F.col("price_date"))
    )
    w_ff = Window.partitionBy("site_id", "fuel_type").orderBy("price_date").rowsBetween(Window.unboundedPreceding, 0)
    filled = joined
    for c in ("price_cpl", "brand", "suburb", "postcode", "_changed_on"):
        filled = filled.withColumn(c, F.last(c, ignorenulls=True).over(w_ff))

    return (
        filled.withColumn("days_since_change", F.datediff("price_date", "_changed_on"))
        .filter(F.col("days_since_change") <= max_forward_fill_days)
        .withColumn("region", region_for_postcode())
        .drop("_changed_on")
    )


def regional_daily_median(daily: DataFrame, fuel_type: str = config.CYCLE_FUEL_TYPE) -> DataFrame:
    """Median price per region per day for one fuel type."""
    return (
        daily.filter(F.col("fuel_type") == fuel_type)
        .groupBy("region", "fuel_type", "price_date")
        .agg(
            F.percentile_approx("price_cpl", 0.5, 10000).alias("median_cpl"),
            F.countDistinct("site_id").alias("station_count"),
        )
    )


def detect_cycles(
    series: DataFrame,
    hike_threshold: float = config.HIKE_THRESHOLD_CPL,
    merge_days: int = config.HIKE_MERGE_DAYS,
) -> DataFrame:
    """Label each day of a regional (daily, gap-free) price series with its price cycle.

    A jump day is a day-on-day rise of >= hike_threshold c/L. A cycle starts on a jump
    day with no other jump day in the previous `merge_days` days, so a hike staged over
    several days counts once. It runs until the next hike. cycle_num 0 is the partial
    period before the first hike and should be ignored in statistics.
    """
    w = Window.partitionBy("region", "fuel_type").orderBy("price_date")
    w_cum = w.rowsBetween(Window.unboundedPreceding, 0)
    w_recent = w.rowsBetween(-merge_days, -1)
    return (
        series.withColumn("prev_cpl", F.lag("median_cpl").over(w))
        .withColumn("day_change_cpl", F.round(F.col("median_cpl") - F.col("prev_cpl"), 1))
        .withColumn("_jump", F.coalesce(F.col("day_change_cpl") >= hike_threshold, F.lit(False)))
        .withColumn("_recent_jump", F.coalesce(F.max(F.col("_jump").cast("int")).over(w_recent), F.lit(0)))
        .withColumn("is_hike", F.col("_jump") & (F.col("_recent_jump") == 0))
        .withColumn("cycle_num", F.sum(F.col("is_hike").cast("int")).over(w_cum))
        .drop("_jump", "_recent_jump")
    )


def summarise_cycles(labelled: DataFrame, merge_days: int = config.HIKE_MERGE_DAYS) -> DataFrame:
    """One row per cycle: start, length, peak, trough and size of the hike.

    hike_cpl is the whole rise of a staged hike: the highest price in the cycle's first
    merge_days + 1 days minus the price on the day before the hike.
    """
    last_cycle = labelled.groupBy("region", "fuel_type").agg(F.max("cycle_num").alias("_last"))
    w_c = Window.partitionBy("region", "fuel_type", "cycle_num").orderBy("price_date")
    return (
        labelled.filter("cycle_num > 0")
        .withColumn("_day", F.row_number().over(w_c) - 1)
        .groupBy("region", "fuel_type", "cycle_num")
        .agg(
            F.min("price_date").alias("start_date"),
            F.max("price_date").alias("end_date"),
            F.count("*").alias("length_days"),
            F.max("median_cpl").alias("peak_cpl"),
            F.min("median_cpl").alias("trough_cpl"),
            F.round(
                F.max(F.when(F.col("_day") <= merge_days, F.col("median_cpl")))
                - F.max(F.when(F.col("is_hike"), F.col("prev_cpl"))),
                1,
            ).alias("hike_cpl"),
        )
        .join(last_cycle, ["region", "fuel_type"])
        .withColumn("is_complete", F.col("cycle_num") < F.col("_last"))
        .withColumn("peak_to_trough_cpl", F.round(F.col("peak_cpl") - F.col("trough_cpl"), 1))
        .drop("_last")
    )


def fill_or_wait_signal(
    labelled: DataFrame,
    cycles: DataFrame,
    min_cycles: int = config.MIN_CYCLES_FOR_SIGNAL,
    stale_factor: float = config.STALE_CYCLE_FACTOR,
) -> DataFrame:
    """Today's 'fill now or wait?' recommendation per region.

    Compares where we are in the current cycle with the typical completed cycle.
    Returns 'NO CLEAR CYCLE' instead of guessing when the region has too few cycles
    or the current one has run far longer than usual. trend_7d_cpl gives context.
    """
    typical = (
        cycles.filter("is_complete")
        .groupBy("region", "fuel_type")
        .agg(
            F.percentile_approx("length_days", 0.5).alias("typical_length_days"),
            F.percentile_approx("peak_to_trough_cpl", 0.5).alias("typical_drop_cpl"),
            F.count("*").alias("cycles_observed"),
        )
    )
    w_latest = Window.partitionBy("region", "fuel_type").orderBy(F.col("price_date").desc())
    # Price 7 days earlier (by date, so gaps in the series are handled correctly).
    week_ago = labelled.select(
        "region", "fuel_type", F.date_add("price_date", 7).alias("price_date"), F.col("median_cpl").alias("_cpl_7d_ago")
    )
    today = (
        labelled.withColumn("_rn", F.row_number().over(w_latest)).filter("_rn = 1").drop("_rn")
        .join(week_ago, ["region", "fuel_type", "price_date"], "left")
        .withColumn("trend_7d_cpl", F.round(F.col("median_cpl") - F.col("_cpl_7d_ago"), 1))
    )
    current = cycles.select(
        "region", "fuel_type", "cycle_num", "start_date", F.col("peak_cpl").alias("cycle_peak_cpl")
    )

    out = (
        today.join(current, ["region", "fuel_type", "cycle_num"], "left")
        .join(typical, ["region", "fuel_type"], "left")
        .withColumn("days_since_hike", F.datediff("price_date", "start_date"))
        .withColumn("drop_so_far_cpl", F.round(F.col("cycle_peak_cpl") - F.col("median_cpl"), 1))
    )
    signal = (
        F.when(
            F.col("typical_length_days").isNull() | (F.col("cycle_num") == 0) | (F.col("cycles_observed") < min_cycles),
            "NO CLEAR CYCLE - prices here don't follow a regular hike cycle",
        )
        .when(
            F.col("days_since_hike") > stale_factor * F.col("typical_length_days"),
            "NO CLEAR CYCLE - prices are following wholesale costs, not the usual cycle",
        )
        .when(F.col("days_since_hike") <= 2, "WAIT - prices just spiked")
        .when(
            (F.col("drop_so_far_cpl") >= 0.75 * F.col("typical_drop_cpl"))
            | (F.col("days_since_hike") >= F.col("typical_length_days") - 2),
            "FILL NOW - near the bottom, next hike is due",
        )
        .otherwise("WAIT - prices are still falling")
    )
    return out.withColumn("signal", signal).select(
        "region", "fuel_type", F.col("price_date").alias("as_of_date"), "median_cpl", "trend_7d_cpl",
        "days_since_hike", "typical_length_days", "drop_so_far_cpl", "typical_drop_cpl",
        "cycles_observed", "signal",
    )


def day_of_week_effect(daily: DataFrame, fuel_type: str = config.CYCLE_FUEL_TYPE) -> DataFrame:
    """Average difference (c/L) between each weekday and that station's weekly mean.

    Comparing each day with its own station-week removes the effect of the
    overall price level, so the result reflects the weekday alone.
    """
    d = daily.filter(F.col("fuel_type") == fuel_type).withColumn("_week", F.date_trunc("week", "price_date"))
    w = Window.partitionBy("site_id", "_week")
    return (
        d.withColumn("_diff", F.col("price_cpl") - F.avg("price_cpl").over(w))
        .withColumn("weekday_num", F.dayofweek("price_date"))
        .withColumn("weekday", F.date_format("price_date", "EEEE"))
        .groupBy("region", "weekday_num", "weekday")
        .agg(F.round(F.avg("_diff"), 2).alias("avg_diff_vs_week_cpl"), F.count("*").alias("observations"))
        .orderBy("region", "weekday_num")
    )
