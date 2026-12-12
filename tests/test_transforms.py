import datetime as dt

from fuel import transforms as T
from fuel.sources import monthly_price_resources

RAW_COLS = [
    "SiteId", "Site_Name", "Site_Brand", "Sites_Address_Line_1", "Site_Suburb", "Site_State",
    "Site_Post_Code", "Site_Latitude", "Site_Longitude", "Fuel_Type", "Price", "TransactionDateutc",
    "_source_file", "_ingested_at",
]


def raw_row(site="1", name="Shell Fairfield", brand="Shell", pc="4103", fuel="Unleaded",
            price="1859", ts="2025-02-01T00:03:00", lat="-27.50", lon="153.02",
            src="f1.csv", ing="2025-03-01 00:00:00"):
    return (site, name, brand, "1 Fairfield Rd", "FAIRFIELD", "QLD", pc, lat, lon, fuel, price, ts, src, ing)


def silver(spark, rows):
    df = spark.createDataFrame(rows, RAW_COLS)
    return T.dedupe_prices(T.clean_prices(T.normalise_columns(df)))


def test_normalise_handles_header_variants(spark):
    df = spark.createDataFrame([("1", "x", "1699", "2020-01-01 10:00")],
                               ["SiteId", "Site Name", "Price", "TransactionDateUtc"])
    out = T.normalise_columns(df)
    for c in ["site_id", "site_name", "price_raw", "transaction_ts_raw", "brand", "postcode"]:
        assert c in out.columns


def test_normalise_strips_bom_and_drops_ckan_row_id(spark):
    # Real headers: files start with a UTF-8 BOM, and some 2023 files add CKAN's `_id`.
    df = spark.createDataFrame([("1", "61290151", "1699", "x.csv")],
                               ["_id", "﻿SiteId", "Price", "_source_file"])
    out = T.normalise_columns(df)
    assert "_id" not in out.columns
    assert "site_id" in out.columns and "_source_file" in out.columns


def test_price_units_and_quality_flags(spark):
    rows = [
        raw_row(price="1699"),                                   # valid 169.9
        raw_row(site="2", price="9999"),                         # unavailable but valid
        raw_row(site="3", price="150"),                          # 15 c/L -> out of range
        raw_row(site="4", ts="not a date"),                      # bad timestamp
        raw_row(site="5", lat="40.7", lon="-74.0"),              # New York
        raw_row(site="", price="1700"),                          # missing site id
    ]
    out = {r["site_id"]: r for r in silver(spark, rows).collect()}
    assert out[1]["price_cpl"] == 169.9 and out[1]["dq_status"] == "valid"
    assert out[2]["is_unavailable"] and out[2]["price_cpl"] is None and out[2]["dq_status"] == "valid"
    assert out[3]["dq_reason"] == "price_out_of_range"
    assert out[4]["dq_reason"] == "bad_timestamp"
    assert out[5]["dq_reason"] == "location_outside_qld"
    assert out[None]["dq_reason"] == "missing_site_id"


def test_local_date_uses_brisbane_time(spark):
    # 15:00 UTC on 1 Feb is 01:00 on 2 Feb in Brisbane (UTC+10, no DST)
    r = silver(spark, [raw_row(ts="2025-02-01 15:00:00")]).collect()[0]
    assert r["price_date"] == dt.date(2025, 2, 2)


def test_real_source_timestamp_is_day_first(spark):
    # Real values from the Nov 2022 file: day-first, no seconds. 07/11 must be 7 Nov, not 11 Jul.
    rows = [raw_row(ts="07/11/2022 23:15"), raw_row(site="2", ts="21/11/2022 17:27")]
    # Format inside Spark (session tz = UTC); collect() would shift to the laptop's timezone.
    df = silver(spark, rows).selectExpr("*", "date_format(ts_utc, 'yyyy-MM-dd HH:mm') AS ts_str")
    out = {r["site_id"]: r for r in df.collect()}
    assert out[1]["ts_str"] == "2022-11-07 23:15"
    assert out[1]["price_date"] == dt.date(2022, 11, 8)  # 09:15 next morning in Brisbane
    assert out[2]["ts_str"] == "2022-11-21 17:27"
    assert all(r["dq_status"] == "valid" for r in out.values())


def test_dedupe_keeps_latest_ingestion(spark):
    rows = [
        raw_row(price="1800", src="old.csv", ing="2025-03-01 00:00:00"),
        raw_row(price="1810", src="new.csv", ing="2025-04-01 00:00:00"),
    ]
    out = silver(spark, rows).collect()
    assert len(out) == 1 and out[0]["price_cpl"] == 181.0


def test_scd2_tracks_brand_change(spark):
    rows = [
        raw_row(brand="Puma", name="Puma Fairfield", ts="2024-01-01T00:00:00"),
        raw_row(brand="Puma", name="Puma Fairfield", ts="2024-02-01T00:00:00"),
        raw_row(brand="Ampol", name="Ampol Fairfield", ts="2024-06-01T00:00:00"),
        raw_row(brand="Ampol", name="Ampol Fairfield", ts="2024-07-01T00:00:00"),
    ]
    hist = T.scd2_station_history(silver(spark, rows)).orderBy("valid_from").collect()
    assert [h["brand"] for h in hist] == ["Puma", "Ampol"]
    assert hist[0]["valid_to"] == hist[1]["valid_from"]
    assert not hist[0]["is_current"] and hist[1]["is_current"]


def test_daily_forward_fill_and_cutoff(spark):
    rows = [
        raw_row(price="1800", ts="2025-01-01T00:00:00"),
        raw_row(price="1700", ts="2025-01-05T00:00:00"),
        raw_row(site="9", price="1750", ts="2025-02-20T00:00:00"),  # extends the calendar
    ]
    daily = T.daily_station_prices(silver(spark, rows), max_forward_fill_days=30)
    s1 = {r["price_date"]: r["price_cpl"] for r in daily.filter("site_id = 1").collect()}
    assert s1[dt.date(2025, 1, 3)] == 180.0        # filled from 1 Jan
    assert s1[dt.date(2025, 1, 6)] == 170.0        # filled from 5 Jan
    assert dt.date(2025, 2, 10) not in s1          # >30 days since last change -> dropped
    assert daily.filter("site_id = 1").first()["region"] == "Greater Brisbane"


def _series(spark, prices):
    start = dt.date(2025, 1, 1)
    rows = [("Greater Brisbane", "Unleaded", start + dt.timedelta(days=i), float(p), 50)
            for i, p in enumerate(prices)]
    return spark.createDataFrame(rows, ["region", "fuel_type", "price_date", "median_cpl", "station_count"])


# Sawtooth: hike of 20 c/L every 7 days, then a 3 c/L/day fall
SAW = [190, 187, 184, 181, 178, 175, 172,
       192, 189, 186, 183, 180, 177, 174,
       194, 191, 188, 185, 182, 179, 176,
       196, 193, 190]


def test_cycle_detection(spark):
    lab = T.detect_cycles(_series(spark, SAW))
    hikes = [r["price_date"] for r in lab.filter("is_hike").orderBy("price_date").collect()]
    assert len(hikes) == 3
    cyc = T.summarise_cycles(lab).orderBy("cycle_num").collect()
    complete = [c for c in cyc if c["is_complete"]]
    assert len(complete) == 2 and all(c["length_days"] == 7 for c in complete)
    assert complete[0]["peak_to_trough_cpl"] == 18.0


def test_staged_hike_counts_as_one_cycle(spark):
    # Real 2026 pattern: a hike staged over 3 days (+10, +10, +10) is one cycle, hike 30 c/L.
    staged = [180, 178, 176, 186, 196, 206, 203, 200, 197, 194, 191, 188, 198, 195]
    lab = T.detect_cycles(_series(spark, staged))
    assert lab.filter("is_hike").count() == 2          # day 3 and day 12, not days 3-5
    cyc = T.summarise_cycles(lab).orderBy("cycle_num").collect()
    assert cyc[0]["hike_cpl"] == 30.0 and cyc[0]["length_days"] == 9 and cyc[0]["is_complete"]


def test_signal_wait_after_spike_then_fill_near_bottom(spark):
    lab = T.detect_cycles(_series(spark, SAW))          # last hike 2 days before the end
    sig = T.fill_or_wait_signal(lab, T.summarise_cycles(lab), min_cycles=2).collect()[0]
    assert sig["signal"].startswith("WAIT - prices just spiked")
    assert sig["trend_7d_cpl"] == 2.0                   # 190 today vs 188 a week earlier

    lab2 = T.detect_cycles(_series(spark, SAW[:21]))   # day 6 of the third cycle
    sig2 = T.fill_or_wait_signal(lab2, T.summarise_cycles(lab2), min_cycles=1).collect()[0]
    assert sig2["signal"].startswith("FILL NOW")


def test_signal_admits_when_there_is_no_clear_cycle(spark):
    # Too few completed cycles (2 < default 5): don't guess.
    lab = T.detect_cycles(_series(spark, SAW))
    sig = T.fill_or_wait_signal(lab, T.summarise_cycles(lab)).collect()[0]
    assert sig["signal"].startswith("NO CLEAR CYCLE")

    # Enough cycles, but the current one has run > 2x the typical 7 days (gradual moves only).
    stale = SAW[:21] + [175.0 - 0.5 * i for i in range(20)]
    lab2 = T.detect_cycles(_series(spark, stale))
    sig2 = T.fill_or_wait_signal(lab2, T.summarise_cycles(lab2), min_cycles=1).collect()[0]
    assert sig2["days_since_hike"] > 14
    assert sig2["signal"] == "NO CLEAR CYCLE - prices are following wholesale costs, not the usual cycle"


def test_day_of_week_effect_runs(spark):
    rows = [raw_row(price=str(1800 + (i % 7) * 10), ts=f"2025-01-{i + 1:02d}T01:00:00") for i in range(14)]
    out = T.day_of_week_effect(T.daily_station_prices(silver(spark, rows))).collect()
    assert len(out) == 7


def test_ckan_resource_filter():
    pkg = {"name": "fuel-price-reporting-2025", "resources": [
        {"id": "a", "name": "Queensland Fuel Prices January 2025", "format": "CSV", "url": "x.csv", "hash": "h"},
        {"id": "b", "name": "Dataset column explanation for Fuel Price Reporting", "format": "TXT", "url": "y.txt"},
        {"id": "c", "name": "Fuel price publisher and data consumer API sign up website", "format": "HTML", "url": "z"},
    ]}
    out = monthly_price_resources(pkg)
    assert [r["resource_id"] for r in out] == ["a"]
