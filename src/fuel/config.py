"""Central configuration for the QLD Fuel Price Intelligence pipeline.

Everything that might change between environments (catalog names, thresholds,
source dataset ids) lives here so notebooks and tests share one source of truth.
"""

# ---------------------------------------------------------------------------
# Unity Catalog layout (medallion architecture)
# ---------------------------------------------------------------------------
CATALOG = "fuel_qld"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

# Raw CSVs are landed here (a Unity Catalog volume backed by ADLS Gen2).
LANDING_VOLUME = f"/Volumes/{CATALOG}/bronze/landing"

# ---------------------------------------------------------------------------
# Source: Queensland Government open data portal (CKAN)
# ---------------------------------------------------------------------------
CKAN_PACKAGE_SHOW = "https://www.data.qld.gov.au/api/3/action/package_show?id={dataset_id}"

# One CKAN "package" per period; each holds one CSV resource per month.
SOURCE_DATASET_IDS = [
    "fuel-price-reporting-2019-2022",
    "fuel-price-reporting",          # 2023
    "fuel-price-reporting-2024",
    "fuel-price-reporting-2025",
    "fuel-price-reporting-2026",
]

# ---------------------------------------------------------------------------
# Data rules (from the official column explanation file)
#   * Price is in tenths of a cent: 1699 -> 169.9 c/L
#   * 9999 means the fuel is temporarily unavailable (tank empty)
# ---------------------------------------------------------------------------
PRICE_UNAVAILABLE_CODE = 9999
MIN_VALID_CPL = 80.0     # cents per litre; anything below is treated as a bad record
MAX_VALID_CPL = 350.0    # QLD has never sustained prices above this

# Rough bounding box for Queensland (Mungindi sits on the NSW border, still inside).
QLD_LAT_RANGE = (-29.5, -9.0)
QLD_LON_RANGE = (137.5, 154.0)

LOCAL_TZ = "Australia/Brisbane"

# ---------------------------------------------------------------------------
# Analytics settings
# ---------------------------------------------------------------------------
# Approximate Greater Brisbane postcode ranges (inclusive). Refine later with
# ABS boundaries if you want exact LGA matching.
BRISBANE_POSTCODE_RANGES = [(4000, 4207), (4300, 4306), (4500, 4521)]

# A day-on-day jump in the regional median of at least this many c/L is a "hike".
HIKE_THRESHOLD_CPL = 8.0
# Hikes are often staged over 2-3 days (e.g. +10, +10, +10). Jump days within this many
# days of the previous jump belong to the same hike, not to a new cycle.
HIKE_MERGE_DAYS = 3

# The signal only trusts the cycle model when it has seen enough cycles, and only while
# the current cycle is not far longer than usual (e.g. mid-2026, when Brisbane prices
# tracked wholesale costs with gradual 2-5 c/L daily moves and no overnight hikes).
MIN_CYCLES_FOR_SIGNAL = 5
STALE_CYCLE_FACTOR = 2.0

# Fuel type used for the headline price cycle analysis.
CYCLE_FUEL_TYPE = "Unleaded"
