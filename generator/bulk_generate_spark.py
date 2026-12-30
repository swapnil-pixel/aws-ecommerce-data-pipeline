"""
E-commerce source simulator, v2 (PySpark). It plays the part of the shop's systems:
for every day it writes the 10 files the shop "delivers", then a manifest.

    <root>/landing/orders/ingest_date=D/part-*.json.gz        orders with their items[] (nested JSON)
    <root>/landing/payments/ingest_date=D/part-*.json.gz      payment attempts and refunds
    <root>/landing/shipments/ingest_date=D/part-*.csv.gz      packed / shipped / delivered events
    <root>/landing/returns/ingest_date=D/part-*.json.gz       returned order lines
    <root>/landing/clickstream/ingest_date=D/part-*.json.gz   website and app clicks
    <root>/landing/customers/ingest_date=D/part-*.csv.gz      ALL customers today (full snapshot)
    <root>/landing/products/ingest_date=D/part-*.csv.gz       ALL products today (full snapshot)
    <root>/landing/coupons/ingest_date=D/part-*.csv.gz        all coupons
    <root>/landing/fx_rates/ingest_date=D/part-*.csv.gz       today's currency rates to INR
    <root>/landing/inventory/ingest_date=D/part-*.csv.gz      stock per product and warehouse
    <root>/control/manifests/ingest_date=D/manifest.json      written LAST: "the delivery is complete"

Problems built in on purpose, so the pipeline has something to handle:
  orders      exact duplicates, late orders from yesterday, status updates of older orders
              (SHIPPED, CANCELLED, DELIVERED), invalid rows (6 kinds), 5 foreign currencies,
              one "mega seller" product (skew), a new field gift_wrap from 2026-12-15 (schema
              change), orders for customers who only appear in tomorrow's file (late customer)
  payments    failed attempts before success, refunds, rare amount mismatches
  shipments   events of one shipment arrive on different days; some deliveries are late
  returns     part of an order line comes back
  clickstream duplicate events, bots, anonymous visitors, no session id (the pipeline builds sessions)
  customers   city and tier changes (SCD Type 2), phone changes (Type 1), closed accounts
              disappear from the file (deletes), messy emails, a few duplicate rows
  products    price changes (SCD Type 1), discontinued products disappear, new launches
  inventory   stock-outs and a few negative counts

Same input, same output: every "random" choice is a hash of (date, id, field name), so
the same date and settings always give exactly the same rows.

Two modes:
  normal  --orders-per-day N (default 100,000). Customers and products have fixed minimums
          (5,000 customers, about 2,000 products). Rare problems happen at real-life rates (0.1-1%).
  demo    --demo: about 100 customers, 50-60 products, and the rare cases made common, so that
          100 orders a day still show every CDC and SCD case. Made for dates from 2026-12-10.

Run locally (Java 17 + pyspark 3.5):
    python3 bulk_generate_spark.py --start-date 2026-12-10 --end-date 2026-12-13 \
        --orders-per-day 100 --demo --output-root ./landing_out
Run on Databricks (Python script task): same arguments, --output-root s3://<bucket>.
"""

import argparse
import json
import math
import os
import random
from datetime import date, datetime, timedelta

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

# --------------------------------------------------------------------------
# Fixed facts about the shop
# --------------------------------------------------------------------------
EPOCH = date(2026, 11, 1)                 # the shop opens (day 0); 2026-12-10 is day 39
GIFT_WRAP_FROM = date(2026, 12, 15)       # schema change: new field in orders
ROWS_PER_FILE = 1_000_000                 # gzip files cannot be split: keep them modest
MEGA_SELLER = "P00042"                    # gets 8% of all order lines (skew)

# Lists below: a value repeated N times is N times as likely to be picked.
# e.g. 85 x INR out of 100 = 85% of orders are in INR
CURRENCIES = ["INR"] * 85 + ["USD"] * 5 + ["EUR"] * 3 + ["GBP"] * 2 + ["AED"] * 3 + ["SGD"] * 2
# INR per 1 unit of each currency (the daily rate moves +/- 1% around this)
FX_BASE = {"INR": 1.0, "USD": 84.2, "EUR": 89.6, "GBP": 106.3, "AED": 22.9, "SGD": 62.4}
CHANNELS = ["app"] * 55 + ["web"] * 40 + ["marketplace"] * 5
DEVICES = ["android"] * 50 + ["ios"] * 25 + ["desktop"] * 15 + ["mobile_web"] * 10
PAYMENT_METHODS = ["UPI"] * 45 + ["CARD"] * 25 + ["NET_BANKING"] * 8 + ["WALLET"] * 10 + ["COD"] * 12
CARRIERS = ["Delhivery", "BlueDart", "Ekart", "XpressBees", "DTDC"]
RETURN_REASONS = ["DAMAGED", "WRONG_ITEM", "NOT_AS_DESCRIBED", "CHANGED_MIND", "SIZE_ISSUE"]
HOUR_WEIGHTS = [1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 6, 6, 6, 6, 6, 7, 8, 9, 10, 9, 7, 4, 2]
# days from order to delivery
DELIVERY_DAYS = [2, 2, 3, 3, 3, 4, 4, 5, 6]   # promised: 4 days -> about 78% on time
PROMISED_DAYS = 4

WAREHOUSES = [("W01", "Mumbai", "West"), ("W02", "Delhi", "North"), ("W03", "Bengaluru", "South"),
              ("W04", "Kolkata", "East"), ("W05", "Hyderabad", "South")]
CITIES = [("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"), ("Bengaluru", "Karnataka"),
          ("Hyderabad", "Telangana"), ("Chennai", "Tamil Nadu"), ("Delhi", "Delhi"),
          ("Kolkata", "West Bengal"), ("Ahmedabad", "Gujarat"), ("Jaipur", "Rajasthan"),
          ("Kochi", "Kerala"), ("Lucknow", "Uttar Pradesh"), ("Indore", "Madhya Pradesh")]
TIERS = ["Bronze"] * 50 + ["Silver"] * 30 + ["Gold"] * 15 + ["Platinum"] * 5
FIRST_NAMES = ["Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh", "Ananya", "Diya",
               "Isha", "Kavya", "Meera", "Priya", "Riya", "Rohan", "Sneha", "Tanvi", "Neha", "Karan",
               "Pooja", "Nishanth", "Swapnil", "Farhan", "Zoya", "Harpreet", "Lakshmi"]
LAST_NAMES = ["Sharma", "Patil", "Iyer", "Reddy", "Gupta", "Kulkarni", "Nair", "Mehta", "Joshi",
              "Desai", "Rao", "Singh", "Das", "Shah", "Khan", "Muvva", "Bose", "Menon"]

# category -> sub-category -> (product nouns, price range in INR); brands per category
# Every product is made from: category -> sub-category -> (nouns, price range)
CATALOGUE = {
    "Electronics": {"Audio": (["Earbuds", "Headphones", "Speaker"], (999, 24990)),
                    "Computers": (["Keyboard", "Mouse", "Monitor", "USB Hub"], (599, 32990)),
                    "Mobiles": (["Power Bank", "Charger", "Phone Case"], (299, 4999)),
                    "Wearables": (["Smart Watch", "Fitness Band"], (1499, 19990))},
    "Fashion": {"Men": (["Shirt", "Jeans", "Jacket"], (599, 5999)),
                "Women": (["Kurta", "Dress", "Saree"], (699, 8999)),
                "Footwear": (["Running Shoes", "Sandals", "Sneakers"], (799, 9999)),
                "Accessories": (["Wallet", "Sunglasses", "Backpack"], (399, 7999))},
    "Home & Kitchen": {"Cookware": (["Pan", "Pressure Cooker", "Kadai"], (499, 4999)),
                       "Appliances": (["Mixer Grinder", "Air Fryer", "Kettle"], (999, 12999)),
                       "Furnishing": (["Bedsheet", "Curtains", "Cushion"], (299, 3999)),
                       "Storage": (["Container Set", "Water Bottle", "Lunch Box"], (199, 1999))},
    "Sports": {"Fitness": (["Yoga Mat", "Dumbbell Set", "Resistance Band"], (299, 6999)),
               "Cricket": (["Cricket Bat", "Cricket Ball", "Batting Gloves"], (199, 9999)),
               "Cycling": (["Cycling Helmet", "Bike Light", "Water Cage"], (299, 4999)),
               "Racquet": (["Badminton Racket", "Shuttlecock", "Tennis Racket"], (199, 7999))},
    "Books": {"Tech": (["Python Guide", "SQL Handbook", "Data Engineering Book"], (399, 2999)),
              "Fiction": (["Novel", "Thriller", "Short Stories"], (199, 799)),
              "Self-help": (["Habits Book", "Productivity Guide"], (199, 699)),
              "Kids": (["Picture Book", "Story Collection"], (149, 599))},
    "Beauty": {"Skincare": (["Face Wash", "Sunscreen", "Moisturiser"], (199, 1999)),
               "Haircare": (["Shampoo", "Hair Oil", "Hair Dryer"], (149, 3999)),
               "Fragrance": (["Perfume", "Deodorant"], (199, 5999)),
               "Makeup": (["Lipstick", "Kajal", "Foundation"], (149, 2499))},
    "Toys": {"Games": (["Board Game", "Puzzle", "Card Game"], (299, 2999)),
             "Building": (["Building Blocks", "Construction Set"], (499, 7999)),
             "Vehicles": (["RC Car", "Toy Train"], (399, 4999)),
             "Plush": (["Teddy Bear", "Plush Toy"], (199, 1999))},
    "Grocery": {"Beverages": (["Green Tea", "Coffee Beans", "Masala Chai"], (149, 1299)),
                "Dry Fruits": (["Almonds", "Cashews", "Walnuts"], (299, 1999)),
                "Staples": (["Basmati Rice", "Atta", "Cold-pressed Oil"], (99, 1499)),
                "Snacks": (["Trail Mix", "Protein Bar", "Namkeen"], (49, 599))},
}
BRANDS = {
    "Electronics": ["boAt", "Sony", "Logitech", "Noise", "Anker", "Dell"],
    "Fashion": ["Levis", "Biba", "Nike", "Puma", "Fabindia", "Wildcraft"],
    "Home & Kitchen": ["Prestige", "Philips", "Milton", "Bombay Dyeing", "Pigeon"],
    "Sports": ["Decathlon", "SG", "Yonex", "Nivia", "Cosco"],
    "Books": ["OReilly", "Penguin", "HarperCollins", "Rupa"],
    "Beauty": ["Cetaphil", "Lakme", "Mamaearth", "Nivea", "Biotique"],
    "Toys": ["Funskool", "Lego", "Hot Wheels", "Mattel"],
    "Grocery": ["Tata", "Happilo", "Organic India", "Fortune"],
}
ADJECTIVES = ["Classic", "Pro", "Lite", "Max", "Plus", "Neo", "Prime", "Eco", "Ultra", "Smart"]
COUPONS = [  # code, discount %, minimum order value INR, valid from, valid to
    ("WELCOME10", 10, 0, "2026-11-01", "2027-03-31"), ("DIWALI25", 25, 2999, "2026-11-01", "2026-11-15"),
    ("BLACKFRIDAY30", 30, 4999, "2026-11-27", "2026-11-30"), ("WINTER15", 15, 1499, "2026-12-01", "2027-01-31"),
    ("XMAS20", 20, 1999, "2026-12-20", "2026-12-26"), ("NEWYEAR25", 25, 2499, "2026-12-30", "2027-01-02"),
    ("APP5", 5, 0, "2026-11-01", "2027-06-30"), ("FREESHIP", 5, 499, "2026-11-01", "2027-06-30"),
]
# the FLASH01..FLASH42 coupons: short campaigns spread over the first 90 days
for _i in range(1, 43):  # 42 more short campaigns: 50 coupons in all
    _start = EPOCH + timedelta(days=(_i * 5) % 90)
    COUPONS.append((f"FLASH{_i:02d}", 5 + (_i * 7) % 26, (_i * 250) % 3000,
                    _start.isoformat(), (_start + timedelta(days=2 + _i % 6)).isoformat()))



# --------------------------------------------------------------------------
# Settings: how big, and how often the rare problems happen
# --------------------------------------------------------------------------
def make_settings(orders_per_day: int, demo: bool = False) -> dict:
    """All the numbers that control the size of the data and the rare problems, in one place."""
    orders_per_day = int(orders_per_day)
    if demo:
        return {
            "demo": True,
            "orders_per_day": orders_per_day,
            "base_customers": 60,                 # customers on opening day ...
            "new_customers_per_day": 1,           # ... + 1 sign-up a day: about 100 on 2026-12-10
            "products_at_start": 50,
            "products_max": 60,
            "first_launch_day": 40,               # one new product a day from 2026-12-11
            "launches_per_day": 1,
            "phone_change_days": (20, 21),        # a new phone every 20-40 days (Type 1)
            "late_customer_share": 0.02,          # orders by a customer who only arrives tomorrow
            "invalid_order_share": 0.02,          # broken copies of new orders (go to quarantine)
            "customer_duplicate_share": 0.02,     # the same customer twice in the file
            "messy_email_share": 0.03,            # "  ANANYA.RAO7@EXAMPLE.COM "
            "payment_mismatch_share": 0.02,       # captured amount 1 more than the order total
        }
    base_customers = max(5_000, int(orders_per_day * 0.15))
    return {
        "demo": False,
        "orders_per_day": orders_per_day,
        "base_customers": base_customers,
        "new_customers_per_day": max(10, base_customers // 200),
        "products_at_start": 1_800,
        "products_max": 2_000,
        "first_launch_day": 1,                    # two new products a day from day 1
        "launches_per_day": 2,
        "phone_change_days": (60, 141),           # a new phone every 60-200 days
        "late_customer_share": 0.001,
        "invalid_order_share": 0.0015,
        "customer_duplicate_share": 0.0001,
        "messy_email_share": 0.002,
        "payment_mismatch_share": 0.0005,
    }


def day_index(d: date) -> int:
    """Days since the shop opened (2026-11-01 = 0)."""
    return (d - EPOCH).days


def orders_on(d: date, cfg: dict) -> int:
    """How many new orders on day d: the setting, plus or minus 5%."""
    # same date + same setting -> same seed -> same number every time
    n = cfg["orders_per_day"]
    return rnd("orders", d, n).randint(int(n * 0.95), int(n * 1.05))


def customers_on(d: date, cfg: dict) -> int:
    """How many customers have signed up by day d."""
    days_open = max(day_index(d), 0)
    return cfg["base_customers"] + days_open * cfg["new_customers_per_day"]


def sessions_on(d: date, cfg: dict) -> int:
    """How many website/app visits on day d: 3.5 per order."""
    return int(orders_on(d, cfg) * 3.5)


# --------------------------------------------------------------------------
# Repeatable "randomness"
# --------------------------------------------------------------------------
def u(*parts) -> Column:
    """A number between 0 and 1 made from a hash of the given values or columns.
    Same parts in, same number out, on any machine."""
    # turn plain Python values into Spark literal columns, so they can be hashed together
    cols = []
    for p in parts:
        if isinstance(p, Column):
            cols.append(p)
        else:
            cols.append(F.lit(p))
    # hash -> a whole number -> keep the last 6 digits (pmod) -> divide: 0.000000 .. 0.999999
    return F.pmod(F.xxhash64(*cols), F.lit(1_000_000)) / F.lit(1_000_000.0)


def lit_array(values: list) -> Column:
    """A Spark array column holding the given Python values."""
    items = []
    for v in values:
        items.append(F.lit(v))
    return F.array(*items)


def pick(values: list, *parts) -> Column:
    """Pick one of `values` using a hash of `parts`. A value listed 3 times is 3 times as likely."""
    # 0..1 -> a position 1..len(values) (Spark arrays start at 1)
    position = F.floor(u(*parts) * len(values)).cast("int") + 1
    return F.element_at(lit_array(values), position)


def rnd(*parts) -> random.Random:
    """Python's random generator, seeded from the parts (for the small tables built in Python)."""
    seed = "|".join(str(p) for p in parts)
    return random.Random(seed)


def iso(col: Column) -> Column:
    """Timestamp -> text like 2026-12-10T03:46:55Z."""
    return F.date_format(col, "yyyy-MM-dd'T'HH:mm:ss'Z'")


def day_start(d: date) -> Column:
    """Midnight (00:00:00 UTC) of day d, as a timestamp column."""
    return F.to_timestamp(F.lit(f"{d.isoformat()} 00:00:00"))


def secs(col: Column) -> Column:
    """A number of seconds as an interval, to add to a timestamp."""
    return F.make_interval(secs=col.cast("decimal(18,6)"))


def lpad_num(prefix: str, col: Column, width: int) -> Column:
    """prefix + number padded with zeros, e.g. C + 42 -> C0000042."""
    return F.concat(F.lit(prefix), F.lpad(col.cast("string"), width, "0"))


# Hours of the day, each repeated by its weight: evenings are busier
HOURS = []
for hour in range(24):
    for _ in range(HOUR_WEIGHTS[hour]):
        HOURS.append(hour)


def time_of_day(*parts) -> Column:
    """Seconds after midnight."""
    hour = pick(HOURS, *parts, "hour")
    second_in_hour = F.floor(u(*parts, "sec") * 3600)
    return hour * 3600 + second_in_hour


# --------------------------------------------------------------------------
# Small reference data, built in plain Python
# --------------------------------------------------------------------------
def product_rows(d: date, cfg: dict) -> list:
    """The catalogue on day d: launched and not yet discontinued. One tuple per product."""
    # flatten the catalogue into a list of (category, sub-category, nouns, price range)
    subcats = []
    for cat, subs in CATALOGUE.items():
        for sub, (nouns, prices) in subs.items():
            subcats.append((cat, sub, nouns, prices))

    # days since opening, e.g. 39 for 2026-12-10
    today = day_index(d)
    rows = []
    for n in range(1, cfg["products_max"] + 1):
        pid = f"P{n:05d}"
        # this product's own repeatable random generator: same product -> same name, price...
        r = rnd("product", n)

        # launch day: the first products exist from day 0, the rest arrive a few a day
        if n <= cfg["products_at_start"]:
            launch_day = 0
        else:
            launch_day = cfg["first_launch_day"] + (n - cfg["products_at_start"] - 1) // cfg["launches_per_day"]

        # discontinued day: demo = every 10th product, one a day from 2026-12-11; normal = 2% at random
        discontinued_day = None
        roll = r.random()
        if cfg["demo"]:
            if n % 10 == 0:
                discontinued_day = 39 + n // 10
        elif roll < 0.02 and pid != MEGA_SELLER:
            discontinued_day = r.randint(10, 120)

        # skip products not launched yet, or already discontinued
        if today < launch_day:
            continue
        if discontinued_day is not None and today >= discontinued_day:
            continue

        # pick the product's category, brand and base price
        cat, sub, nouns, (lo, hi) = subcats[r.randrange(len(subcats))]
        brand = r.choice(BRANDS[cat])
        base = round(r.uniform(lo, hi), -1) - 1
        interval, phase = r.randint(20, 60), r.randint(0, 59)
        version = (max(today, 0) + phase) // interval          # the price changes every `interval` days (SCD1)
        if version == 0:
            price = base
        else:
            price = round(base * rnd("price", n, version).uniform(0.8, 1.2), -1) - 1
        changed = EPOCH + timedelta(days=max(0, version * interval - phase))
        name = f"{brand} {r.choice(ADJECTIVES)} {r.choice(nouns)}"
        cost = price * r.uniform(0.55, 0.8)
        rows.append((pid, name, cat, sub, brand, f"{price:.2f}", f"{cost:.2f}", "true",
                     (EPOCH + timedelta(days=launch_day)).isoformat(), f"{changed.isoformat()}T00:00:00Z"))
    return rows


def price_map(d: date, cfg: dict) -> dict:
    """product_id -> price in INR on day d."""
    prices = {}
    for row in product_rows(d, cfg):
        prices[row[0]] = float(row[5])
    return prices


def fx_rows(d: date) -> list:
    """Today's rate of each foreign currency: the base rate +/- 1%."""
    rows = []
    for cur, base in FX_BASE.items():
        if cur == "INR":
            continue
        rate = round(base * (1 + (rnd("fx", cur, d).random() - 0.5) * 0.02), 4)
        rows.append((d.isoformat(), cur, rate))
    return rows


def fx_map(d: date) -> dict:
    """currency -> INR per unit on day d (INR itself = 1)."""
    rates = {}
    for _, cur, rate in fx_rows(d):
        rates[cur] = rate
    rates["INR"] = 1.0
    return rates


def lit_map(m: dict) -> Column:
    """A Spark map column holding a Python dict."""
    pairs = []
    for key, value in m.items():
        pairs.append(F.lit(key))
        pairs.append(F.lit(value))
    return F.create_map(*pairs)


# --------------------------------------------------------------------------
# Customers (full snapshot: every customer, every day)
# --------------------------------------------------------------------------
def version_number(n: Column, salt: str, every_min: int, every_span: int) -> Column:
    """Which version of an attribute a customer is on today. Each customer changes it every
    `every_min` to `every_min + every_span - 1` days; the number goes up by 1 at each change."""
    interval = F.floor(u(n, salt, "interval") * every_span) + every_min
    phase = F.floor(u(n, salt, "phase") * interval)
    return F.floor((F.col("days") + phase) / interval).cast("int")


def customers_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """The customers file of day d: every customer who has signed up and not closed the account,
    with today's city, tier and phone. Plus a few duplicate rows."""
    n = F.col("id")
    base = cfg["base_customers"]
    per_day = cfg["new_customers_per_day"]

    # sign-up date: the first `base` customers joined before opening, the rest a few a day after
    signup_before_open = F.date_sub(F.lit(EPOCH), (F.floor(u(n, "signup") * 671) + 30).cast("int"))
    signup_after_open = F.date_add(F.lit(EPOCH), (F.floor((n - base - 1) / per_day) + 1).cast("int"))
    signup = F.when(n <= base, signup_before_open).otherwise(signup_after_open)

    # closed accounts: demo = every 7th customer, one a day from 2026-12-11; normal = 1% at random
    if cfg["demo"]:
        closes = (n % 7) == 0
        close_day = F.floor(n / 7).cast("int") + 39
    else:
        closes = u(n, "closes") < 0.01
        close_day = F.floor(u(n, "close-day") * 80).cast("int") + 5
    closed_today = closes & (F.lit(day_index(d)) >= close_day)

    # the 12 cities as (city, state) pairs, chosen by the customer's current "move" version
    city_list = []
    for city, state in CITIES:
        city_list.append(F.struct(F.lit(city).alias("c"), F.lit(state).alias("s")))
    city_position = F.floor(u(n, F.col("city_v"), "city") * len(CITIES)).cast("int") + 1

    phone_min, phone_span = cfg["phone_change_days"]
    # one row per customer number 1..N (column `id`), then add the columns one by one
    df = spark.range(1, customers_on(d, cfg) + 1)
    df = df.withColumn("signup_date", signup)
    df = df.withColumn("days", F.datediff(F.lit(d), F.greatest(F.col("signup_date"), F.lit(EPOCH))))
    df = df.withColumn("city_v", version_number(n, "move", 20, 41))        # moves every 20-60 days (SCD2)
    df = df.withColumn("tier_v", version_number(n, "tier", 30, 61))        # tier changes every 30-90 days (SCD2)
    df = df.withColumn("phone_v", version_number(n, "phone", phone_min, phone_span))   # new phone (Type 1)
    df = df.where(~closed_today)                                           # closed accounts vanish
    df = df.withColumn("cs", F.element_at(F.array(*city_list), city_position))
    df = df.withColumn("first_name", pick(FIRST_NAMES, n, "first"))
    df = df.withColumn("last_name", pick(LAST_NAMES, n, "last"))
    df = df.withColumn("email", F.concat(F.lower("first_name"), F.lit("."), F.lower("last_name"),
                                         n.cast("string"), F.lit("@example.com")))
    # a few emails arrive with spaces and capitals (silver cleans them)
    messy = u(n, d.isoformat(), "messy") < cfg["messy_email_share"]
    df = df.withColumn("email", F.when(messy, F.concat(F.lit("  "), F.upper("email"), F.lit(" ")))
                                 .otherwise(F.col("email")))
    phone_number = F.floor(u(n, F.col("phone_v"), "phone") * 900_000_000) + 100_000_000
    updated_day = F.date_sub(F.lit(d), F.pmod(F.col("days"), F.lit(7)).cast("int"))
    df = df.select(
        # the columns of the CSV file, in order (all as the shop sends them)
        lpad_num("C", n, 7).alias("customer_id"),
        "first_name",
        "last_name",
        "email",
        F.concat(F.lit("+91-9"), phone_number.cast("string")).alias("phone"),
        F.col("cs.c").alias("city"),
        F.col("cs.s").alias("state"),
        F.lit("India").alias("country"),
        pick(TIERS, n, F.col("tier_v"), "tier-pick").alias("loyalty_tier"),
        F.col("signup_date").cast("string").alias("signup_date"),
        F.when(u(n, "optin") < 0.6, "true").otherwise("false").alias("marketing_opt_in"),
        F.concat(updated_day.cast("string"), F.lit("T08:00:00Z")).alias("updated_at"))
    # a few customers appear twice in the file (silver removes the copy)
    duplicates = df.where(u(F.col("customer_id"), d.isoformat(), "dup") < cfg["customer_duplicate_share"])
    return df.unionByName(duplicates)


# --------------------------------------------------------------------------
# Orders
# --------------------------------------------------------------------------
def order_core(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """The orders placed on day d, one row each, with everything the other datasets need
    (status path, payment pattern, shipping). Not written as it is."""
    ds = d.isoformat()
    seq = F.col("id")
    c_today = customers_on(d, cfg)
    c_tomorrow = customers_on(d + timedelta(days=1), cfg)

    # a few orders come from a customer who signs up today but is only in tomorrow's file
    late_customer = u(ds, seq, "late-cust") < cfg["late_customer_share"]
    tomorrow_customer = F.floor(u(ds, seq, "lc") * (c_tomorrow - c_today)) + c_today + 1
    known_customer = F.floor(u(ds, seq, "cust") * c_today) + 1
    customer_num = F.when(late_customer, tomorrow_customer).otherwise(known_customer)

    coupon_codes = []
    for c in COUPONS:
        coupon_codes.append(c[0])
    warehouse_ids = []
    for w in WAREHOUSES:
        warehouse_ids.append(w[0])
    lines_per_order = [1] * 30 + [2] * 25 + [3] * 20 + [4] * 15 + [5] * 10    # 2.5 lines on average
    pay = u(ds, seq, "pay-pattern")

    # one row per order number 1..N; every column below is picked with a hash of (date, order number, field)
    df = spark.range(1, orders_on(d, cfg) + 1).select(
        seq.alias("seq"),
        F.lit(ds).alias("order_day"),
        lpad_num(f"ORD-{d:%Y%m%d}-", seq, 8).alias("order_id"),
        lpad_num("C", customer_num, 7).alias("customer_id"),
        (day_start(d) + secs(time_of_day(ds, seq))).alias("order_ts"),
        pick(CURRENCIES, ds, seq, "cur").alias("currency"),
        pick(CHANNELS, ds, seq, "chan").alias("channel"),
        pick(DEVICES, ds, seq, "dev").alias("device"),
        F.when(u(ds, seq, "coupon?") < 0.15, pick(coupon_codes, ds, seq, "coupon")).alias("coupon_code"),
        pick(lines_per_order, ds, seq, "lines").cast("int").alias("n_lines"),
        F.when(pay < 0.88, 1).when(pay < 0.97, 2).otherwise(3).alias("attempts"),
        (pay >= 0.97).alias("payment_failed"),
        (u(ds, seq, "cancel-now") < 0.03).alias("cancelled_now"),
        (u(ds, seq, "cancel-later") < 0.05).alias("cancelled_later"),
        pick(DELIVERY_DAYS, ds, seq, "delivery").cast("int").alias("delivery_days"),
        pick(warehouse_ids, ds, seq, "wh").alias("warehouse_id"),
        pick(CARRIERS, ds, seq, "carrier").alias("carrier"),
        pick(PAYMENT_METHODS, ds, seq, "method").alias("payment_method"),
        (u(ds, seq, "gift") < 0.05).alias("gift_wrap"))
    # an order ships unless it was cancelled at once, its payment failed, or it is cancelled later
    df = df.withColumn("cancelled_at_placement", F.col("cancelled_now") | F.col("payment_failed"))
    df = df.withColumn("ships", ~F.col("cancelled_at_placement") & ~F.col("cancelled_later"))
    return df


def with_items(df: DataFrame, d: date, cfg: dict) -> DataFrame:
    """Add the items[] array to each order: 1-5 lines, prices of the order day, in the order's currency."""
    ds = d.isoformat()
    prices = price_map(d, cfg)
    product_ids = sorted(prices)
    price_col = lit_map(prices)
    fx_col = lit_map(fx_map(d))
    quantities = [1] * 60 + [2] * 20 + [3] * 10 + [4] * 6 + [5] * 4
    discounts = [0.0, 0.0, 0.0, 0.05, 0.10]

    def make_item(line_no: Column) -> Column:
        """Build one order line (a struct) for line number `line_no` of the current order."""
        seq = F.col("seq")
        random_product = F.element_at(lit_array(product_ids),
                                      F.floor(u(ds, seq, line_no, "prod") * len(product_ids)).cast("int") + 1)
        product = F.when(u(ds, seq, line_no, "mega") < 0.08, F.lit(MEGA_SELLER)).otherwise(random_product)
        quantity = F.element_at(lit_array(quantities), F.floor(u(ds, seq, line_no, "qty") * 100).cast("int") + 1)
        unit_price = F.round(F.element_at(price_col, product) / F.element_at(fx_col, F.col("currency")), 2)
        discount_pct = F.element_at(lit_array(discounts), F.floor(u(ds, seq, line_no, "disc") * 5).cast("int") + 1)
        discount = F.round(unit_price * quantity * discount_pct, 2)
        return F.struct(line_no.alias("line_no"), product.alias("product_id"), quantity.cast("int").alias("quantity"),
                        unit_price.alias("unit_price"), discount.alias("discount"))

    def add_line_amount(total: Column, item: Column) -> Column:
        """Used by F.aggregate to add up an order: total so far + this line's money."""
        return total + item["quantity"] * item["unit_price"] - item["discount"]

    # for each number 1..n_lines, make_item builds that line
    # sequence(1, n_lines) = [1, 2, 3]; transform calls make_item for each -> an array of order lines
    df = df.withColumn("items", F.transform(F.sequence(F.lit(1), F.col("n_lines")), make_item))
    df = df.withColumn("order_total", F.round(F.aggregate("items", F.lit(0.0).cast("double"), add_line_amount), 2))
    return df


def order_record(df: DataFrame, status: Column, updated_at: Column, file_day: date) -> DataFrame:
    """The order columns as the shop sends them (gift_wrap only from 2026-12-15)."""
    cols = [F.col("order_id"), F.col("customer_id"), iso(F.col("order_ts")).alias("order_ts"),
            F.col("currency"), F.col("channel"), F.col("device"), F.col("coupon_code"),
            status.alias("status"), iso(updated_at).alias("updated_at"), F.col("items")]
    if file_day >= GIFT_WRAP_FROM:
        cols.append(F.col("gift_wrap"))
    return df.select(*cols)


def set_quantity_negative(item: Column) -> Column:
    """Used to break an order line on purpose: quantity -2 (silver must quarantine it)."""
    return item.withField("quantity", F.lit(-2))


def orders_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """Today's orders file: new orders, status updates of older orders, late orders,
    duplicates and a few broken rows."""
    ds = d.isoformat()
    y = d - timedelta(days=1)
    today = with_items(order_core(spark, d, cfg), d, cfg)
    yesterday = with_items(order_core(spark, y, cfg), y, cfg)

    # 1. new orders of today
    first_update = F.col("order_ts") + secs(F.floor(u(ds, F.col("seq"), "upd") * 1800) + 60)
    new = order_record(today, F.when(F.col("cancelled_at_placement"), "CANCELLED").otherwise("PLACED"),
                       first_update, d)

    # 2. yesterday's orders: shipped today, or cancelled by the customer
    moved = yesterday.where(~F.col("cancelled_at_placement"))
    shipped_at = day_start(d) + secs(F.lit(6 * 3600) + F.floor(u(y.isoformat(), F.col("seq"), "ship-time") * 14 * 3600))
    updates = order_record(moved, F.when(F.col("ships"), "SHIPPED").otherwise("CANCELLED"), shipped_at, d)

    # 3. deliveries today of orders placed 2-6 days ago
    all_rows = new.unionByName(updates)
    for k in sorted(set(DELIVERY_DAYS)):
        o = d - timedelta(days=k)
        past = with_items(order_core(spark, o, cfg), o, cfg)
        past = past.where(F.col("ships") & (F.col("delivery_days") == k))
        at = day_start(d) + secs(F.lit(9 * 3600) + F.floor(u(o.isoformat(), F.col("seq"), "deliver-time") * 11 * 3600))
        all_rows = all_rows.unionByName(order_record(past, F.lit("DELIVERED"), at, d))

    # 4. late orders: placed yesterday, sent for the first time today (new id with -L)
    late = yesterday.where(u(ds, F.col("seq"), "late") < 0.01)
    late = late.withColumn("order_id", lpad_num(f"ORD-{y:%Y%m%d}-L", F.col("seq"), 7))
    all_rows = all_rows.unionByName(order_record(late, F.lit("PLACED"), F.col("order_ts") + secs(F.lit(600)), d))

    # 5. exact duplicates (about 1%)
    duplicates = all_rows.where(u(ds, F.col("order_id"), F.col("updated_at"), "dup") < 0.01)

    # 6. broken copies of some new orders, six kinds (kind 0..5)
    kind = F.floor(u(ds, F.col("order_id"), "bad-kind") * 6).cast("int")
    bad = new.where(u(ds, F.col("order_id"), "bad") < cfg["invalid_order_share"])
    bad = bad.withColumn("order_id", F.when(kind == 3, F.lit(None).cast("string"))
                                      .otherwise(F.regexp_replace("order_id", "^ORD-", "ORD-BAD-")))
    bad = bad.withColumn("customer_id", F.when(kind == 0, F.lit(None).cast("string")).otherwise(F.col("customer_id")))
    bad = bad.withColumn("items", F.when(kind == 1, F.transform("items", set_quantity_negative)).otherwise(F.col("items")))
    bad = bad.withColumn("status", F.when(kind == 2, F.lit("UNKNOWN")).otherwise(F.col("status")))
    bad = bad.withColumn("currency", F.when(kind == 4, F.lit("XXX")).otherwise(F.col("currency")))
    bad = bad.withColumn("order_ts", F.when(kind == 5, F.lit("2030-01-01T00:00:00Z")).otherwise(F.col("order_ts")))
    return all_rows.unionByName(duplicates).unionByName(bad)


# --------------------------------------------------------------------------
# Payments
# --------------------------------------------------------------------------
def payments_df(spark: SparkSession, d: date, cfg: dict, returns: DataFrame) -> DataFrame:
    """One row per payment attempt of today's orders, plus one refund per return."""
    ds = d.isoformat()
    orders = with_items(order_core(spark, d, cfg), d, cfg).where(~F.col("cancelled_now"))
    # one row per payment attempt (1, 2 or 3); only the last attempt can succeed
    attempts = orders.withColumn("attempt_no", F.explode(F.sequence(F.lit(1), F.col("attempts"))))
    attempts = attempts.withColumn("ok", (F.col("attempt_no") == F.col("attempts")) & ~F.col("payment_failed"))
    mismatch = u(ds, F.col("order_id"), "mismatch") < cfg["payment_mismatch_share"]
    failure_reasons = ["INSUFFICIENT_FUNDS", "BANK_TIMEOUT", "OTP_FAILED", "CARD_DECLINED"]
    tries = attempts.select(
        F.concat(F.lit("PAY-"), F.col("order_id").substr(5, 20), F.lit("-"), F.col("attempt_no").cast("string"))
         .alias("payment_id"),
        "order_id",
        "attempt_no",
        F.col("payment_method").alias("method"),
        F.when(F.col("ok") & mismatch, F.col("order_total") + 1).otherwise(F.col("order_total")).alias("amount"),
        "currency",
        F.when(F.col("ok"), "CAPTURED").otherwise("FAILED").alias("status"),
        F.when(F.col("ok"), F.lit(None).cast("string"))
         .otherwise(pick(failure_reasons, ds, F.col("order_id"), F.col("attempt_no"), "why")).alias("failure_reason"),
        iso(F.col("order_ts") + secs(F.col("attempt_no") * 40)).alias("event_ts"))
    # every return also creates a refund payment
    refunds = returns.select(
        F.concat(F.lit("RFD-"), F.col("return_id")).alias("payment_id"),
        "order_id",
        F.lit(1).alias("attempt_no"),
        F.lit("ORIGINAL_METHOD").alias("method"),
        F.col("refund_amount").alias("amount"),
        "currency",
        F.lit("REFUNDED").alias("status"),
        F.lit(None).cast("string").alias("failure_reason"),
        F.col("return_ts").alias("event_ts"))
    return tries.unionByName(refunds)


# --------------------------------------------------------------------------
# Shipments and returns
# --------------------------------------------------------------------------
def shipment_event(df: DataFrame, order_day: date, status: str, at: Column) -> DataFrame:
    """One shipment status event per order."""
    return df.select(
        F.concat(F.lit("SHP-"), F.col("order_id").substr(5, 20)).alias("shipment_id"),
        "order_id",
        "warehouse_id",
        "carrier",
        F.lit(status).alias("status"),
        iso(at).alias("status_ts"),
        F.date_add(F.lit(order_day), PROMISED_DAYS).cast("string").alias("promised_delivery_date"))


def shipments_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """Today's events: yesterday's orders are packed and shipped, older orders are delivered."""
    y = d - timedelta(days=1)
    ys = y.isoformat()
    # yesterday's orders are packed and shipped today
    shipped = order_core(spark, y, cfg).where(F.col("ships"))
    packed_at = day_start(d) + secs(F.lit(2 * 3600) + F.floor(u(ys, F.col("seq"), "pack") * 4 * 3600))
    shipped_at = day_start(d) + secs(F.lit(6 * 3600) + F.floor(u(ys, F.col("seq"), "ship-time") * 14 * 3600))
    frames = shipment_event(shipped, y, "PACKED", packed_at)
    frames = frames.unionByName(shipment_event(shipped, y, "SHIPPED", shipped_at))
    for k in sorted(set(DELIVERY_DAYS)):
        o = d - timedelta(days=k)
        past = order_core(spark, o, cfg).where(F.col("ships") & (F.col("delivery_days") == k))
        at = day_start(d) + secs(F.lit(9 * 3600) + F.floor(u(o.isoformat(), F.col("seq"), "deliver-time") * 11 * 3600))
        frames = frames.unionByName(shipment_event(past, o, "DELIVERED", at))
    return frames


def returns_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """About 2.5% of the lines of orders placed 8 days ago (all delivered by now) come back."""
    ds = d.isoformat()
    o = d - timedelta(days=8)
    # the lines of orders placed 8 days ago; about 2.5% of them come back
    lines = with_items(order_core(spark, o, cfg), o, cfg).where(F.col("ships"))
    lines = lines.select("order_id", "currency", "order_ts", F.explode("items").alias("it"))
    lines = lines.where(u(ds, F.col("order_id"), F.col("it.line_no"), "return") < 0.025)
    qty_back = F.least(F.col("it.quantity"), F.floor(u(ds, F.col("order_id"), F.col("it.line_no"), "rq") * 2) + 1)
    refund = qty_back * F.col("it.unit_price") - F.col("it.discount") * qty_back / F.col("it.quantity")
    return lines.select(
        F.concat(F.lit("RET-"), F.col("order_id").substr(5, 20), F.lit("-"), F.col("it.line_no").cast("string"))
         .alias("return_id"),
        "order_id",
        F.col("it.line_no").alias("line_no"),
        F.col("it.product_id").alias("product_id"),
        qty_back.cast("int").alias("quantity_returned"),
        pick(RETURN_REASONS, ds, F.col("order_id"), F.col("it.line_no"), "reason").alias("reason"),
        F.round(refund, 2).alias("refund_amount"),
        "currency",
        F.lit("REFUNDED").alias("status"),
        iso(day_start(d) + secs(time_of_day(ds, F.col("order_id"), F.col("it.line_no")))).alias("return_ts"))


# --------------------------------------------------------------------------
# Clickstream (no session id: the pipeline builds sessions from 30 minutes of inactivity)
# --------------------------------------------------------------------------
def clickstream_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """The clicks file of day d: page views, add to cart, checkout, purchase. No session id."""
    ds = d.isoformat()
    s = F.col("id")
    visitors = orders_on(d, cfg) * 2
    product_ids = sorted(price_map(d, cfg))

    # one row per visit: how many pages, and how far down the funnel it goes
    sessions = spark.range(1, sessions_on(d, cfg) + 1)
    sessions = sessions.withColumn("v", F.floor(u(ds, s, "visitor") * visitors) + 1)
    sessions = sessions.withColumn("bot", u(F.col("v"), "bot") < 0.02)
    sessions = sessions.withColumn("views", F.when(F.col("bot"), 25).otherwise(F.floor(u(ds, s, "views") * 4) + 1).cast("int"))
    sessions = sessions.withColumn("cart", ~F.col("bot") & (u(ds, s, "cart") < 0.4))
    sessions = sessions.withColumn("checkout", F.col("cart") & (u(ds, s, "checkout") < 0.6))
    sessions = sessions.withColumn("purchase", F.col("checkout") & (u(ds, s, "purchase") < 0.8))
    sessions = sessions.withColumn("n_events", F.col("views") + F.col("cart").cast("int")
                                   + F.col("checkout").cast("int") + F.col("purchase").cast("int"))
    sessions = sessions.withColumn("start", day_start(d) + secs(time_of_day(ds, s)))
    sessions = sessions.withColumn("gap", F.floor(u(ds, s, "gap") * 170) + 10)          # seconds between clicks

    # one row per click: page views first, then cart, checkout, purchase
    ev = sessions.withColumn("pos", F.explode(F.sequence(F.lit(1), F.col("n_events"))))
    etype = (F.when(F.col("pos") <= F.col("views"), "page_view")
              .when(F.col("pos") == F.col("views") + 1, "add_to_cart")
              .when(F.col("pos") == F.col("views") + 2, "checkout_start")
              .otherwise("purchase"))
    product = F.element_at(lit_array(product_ids), F.floor(u(ds, s, F.col("pos"), "prod") * len(product_ids)).cast("int") + 1)
    logged_in = u(F.col("v"), "logged-in") < 0.6
    device = pick(["android"] * 50 + ["ios"] * 25 + ["desktop"] * 15 + ["mobile_web"] * 10, F.col("v"), "device")
    page = (F.when(etype == "page_view", F.concat(F.lit("/product/"), product))
             .when(etype == "add_to_cart", F.lit("/cart"))
             .when(etype == "checkout_start", F.lit("/checkout"))
             .otherwise(F.lit("/order-confirmation")))
    customer = lpad_num("C", F.floor(u(F.col("v"), "who") * customers_on(d, cfg)) + 1, 7)
    order = lpad_num(f"ORD-{d:%Y%m%d}-", F.floor(u(ds, s, "order") * orders_on(d, cfg)) + 1, 8)
    # the columns of the clicks file
    events = ev.select(
        F.concat(F.lit(f"E{d:%Y%m%d}-"), F.lpad(s.cast("string"), 9, "0"), F.lit("-"),
                 F.lpad(F.col("pos").cast("string"), 2, "0")).alias("event_id"),
        lpad_num("V", F.col("v"), 9).alias("visitor_id"),
        F.when(logged_in, customer).alias("customer_id"),
        etype.alias("event_type"),
        page.alias("page_url"),
        F.when(etype.isin("page_view", "add_to_cart"), product).alias("product_id"),
        F.when(etype == "purchase", order).alias("order_id"),
        iso(F.col("start") + secs(F.col("pos") * F.col("gap"))).alias("event_ts"),
        F.when(F.col("bot"), F.lit("Mozilla/5.0 (compatible; Googlebot/2.1)")).otherwise(device).alias("user_agent"),
        device.alias("device"))
    duplicates = events.where(u(ds, F.col("event_id"), "dup") < 0.01)
    return events.unionByName(duplicates)


# --------------------------------------------------------------------------
# Small snapshots
# --------------------------------------------------------------------------
def products_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """The products file of day d (built in Python by product_rows)."""
    return spark.createDataFrame(product_rows(d, cfg), "product_id string, product_name string, category string, "
                                 "sub_category string, brand string, unit_price string, cost_price string, "
                                 "is_active string, launched_date string, updated_at string")


def coupons_df(spark: SparkSession, d: date) -> DataFrame:
    """The coupons file: the same 50 coupons every day."""
    return spark.createDataFrame(COUPONS, "coupon_code string, discount_pct int, min_order_value_inr int, "
                                          "valid_from string, valid_to string")


def fx_rates_df(spark: SparkSession, d: date) -> DataFrame:
    """The currency rates file of day d."""
    return spark.createDataFrame(fx_rows(d), "rate_date string, currency string, inr_per_unit double")


def inventory_df(spark: SparkSession, d: date, cfg: dict) -> DataFrame:
    """Stock of every product in every warehouse: 3% out of stock, 0.2% negative (a counting error)."""
    ds = d.isoformat()
    rows = []
    for product in product_rows(d, cfg):
        pid = product[0]
        for wid, city, region in WAREHOUSES:
            r = rnd("stock", pid, wid, d)
            x = r.random()
            if x < 0.03:
                stock = 0
            elif x < 0.032:
                stock = -r.randint(1, 5)
            else:
                stock = r.randint(1, 500)
            rows.append((ds, pid, wid, city, region, stock, 20))
    return spark.createDataFrame(rows, "snapshot_date string, product_id string, warehouse_id string, "
                                       "warehouse_city string, region string, stock_on_hand int, reorder_level int")


# --------------------------------------------------------------------------
# Writing the files and the manifest
# --------------------------------------------------------------------------
def control_totals(name: str, df: DataFrame) -> dict:
    """Totals the pipeline's reconciliation checks compare against (R1 rows, R2 money)."""
    totals = {}
    if name == "orders":
        lines = df.select("currency", F.explode("items").alias("it"))
        line_amount = F.col("it.quantity") * F.col("it.unit_price") - F.col("it.discount")
        by_currency = {}
        for r in lines.groupBy("currency").agg(F.round(F.sum(line_amount), 2).alias("s")).collect():
            by_currency[r["currency"] or "NULL"] = r["s"]
        totals["line_amount_by_currency"] = by_currency
    if name == "payments":
        by_status = {}
        for r in df.groupBy("status").agg(F.round(F.sum("amount"), 2).alias("s")).collect():
            by_status[r["status"]] = r["s"]
        totals["amount_by_status"] = by_status
    return totals


def write_text(root: str, key: str, body: str) -> None:
    """Write a small text file (the manifest) to a local folder, S3, or a Databricks path."""
    if ON_DATABRICKS:
        from databricks.sdk.runtime import dbutils      # available in Databricks jobs, also serverless
        dbutils.fs.put(f"{root}/{key}", body, overwrite=True)
    elif root.startswith("s3://"):
        import boto3
        bucket, _, prefix = root[5:].partition("/")
        boto3.client("s3").put_object(Bucket=bucket, Key=f"{prefix}/{key}".lstrip("/"), Body=body.encode("utf-8"))
    else:
        path = os.path.join(root, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(body)


def write_day(spark: SparkSession, d: date, cfg: dict, root: str) -> dict:
    """Write the 10 datasets of day d, then the manifest. Returns the manifest."""
    part = f"ingest_date={d.isoformat()}"
    returns = returns_df(spark, d, cfg)
    if not ON_DATABRICKS:
        returns = returns.persist()     # used twice (returns file + refunds); serverless has no cache
    # the 10 datasets of the day: (name, data, file format)
    datasets = [
        ("orders", orders_df(spark, d, cfg), "json"),
        ("payments", payments_df(spark, d, cfg, returns), "json"),
        ("shipments", shipments_df(spark, d, cfg), "csv"),
        ("returns", returns, "json"),
        ("clickstream", clickstream_df(spark, d, cfg), "json"),
        ("customers", customers_df(spark, d, cfg), "csv"),
        ("products", products_df(spark, d, cfg), "csv"),
        ("coupons", coupons_df(spark, d), "csv"),
        ("fx_rates", fx_rates_df(spark, d), "csv"),
        ("inventory", inventory_df(spark, d, cfg), "csv"),
    ]
    entries = []
    for name, df, fmt in datasets:
        if not ON_DATABRICKS:
            df = df.persist()           # counted, written and totalled: compute it once
        rows = df.count()
        # how many files: at most ROWS_PER_FILE rows in each
        files = max(1, math.ceil(rows / ROWS_PER_FILE))
        writer = df.repartition(files).write.mode("overwrite").option("compression", "gzip")
        path = f"{root}/landing/{name}/{part}"
        if fmt == "json":
            writer.option("ignoreNullFields", "false").json(path)
        else:   # keep the messy spaces: do not trim
            writer.option("header", "true").option("ignoreLeadingWhiteSpace", "false") \
                  .option("ignoreTrailingWhiteSpace", "false").csv(path)
        # this dataset's line in the manifest: where, how many rows, money totals
        entry = {"dataset": name, "prefix": f"landing/{name}/{part}/", "format": f"{fmt}.gz",
                 "files": files, "rows": rows}
        entry.update(control_totals(name, df))
        entries.append(entry)
        if not ON_DATABRICKS:
            df.unpersist()
        print(f"{d} {name:<12} {rows:>12,} rows  {files} file(s)")
    if not ON_DATABRICKS:
        returns.unpersist()
    # the manifest is written LAST: when it exists, the day's delivery is complete
    manifest = {"ingest_date": d.isoformat(), "generator": "bulk_generate_spark v2",
                "mode": "demo" if cfg["demo"] else "normal", "orders_per_day": cfg["orders_per_day"],
                "created_at": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"), "datasets": entries}
    write_text(root, f"control/manifests/{part}/manifest.json", json.dumps(manifest, indent=2))
    return manifest


def parse_date(value: str) -> date:
    """Text 2026-12-10 -> a date (for the command-line arguments)."""
    return datetime.strptime(value, "%Y-%m-%d").date()


def main(argv=None) -> None:
    """Read the arguments, start Spark, and write every day from --start-date to --end-date."""
    p = argparse.ArgumentParser(description="E-commerce source simulator v2 (PySpark)")
    p.add_argument("--start-date", required=True, type=parse_date)
    p.add_argument("--end-date", type=parse_date, help="defaults to --start-date")
    p.add_argument("--orders-per-day", type=int, default=100_000)
    p.add_argument("--demo", default="false", help="true = small data where every CDC case shows up")
    p.add_argument("--output-root", required=True,
                   help="local folder, s3://bucket[/prefix] or /Volumes/catalog/schema/volume")
    a = p.parse_args(argv)
    root = a.output_root
    if "://" not in root and not root.startswith("/Volumes"):
        root = os.path.abspath(root)

    if ON_DATABRICKS:
        spark = SparkSession.builder.getOrCreate()
    else:   # local runs: more memory for the JVM, no _SUCCESS marker files
        spark = (SparkSession.builder.appName("ecom_generate_source_data")
                 .config("spark.driver.memory", os.environ.get("GEN_DRIVER_MEMORY", "6g"))
                 .config("spark.sql.shuffle.partitions", os.environ.get("GEN_SHUFFLE_PARTITIONS", "64"))
                 .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
                 .getOrCreate())
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # normal or demo settings, then one day at a time
    cfg = make_settings(a.orders_per_day, demo=str(a.demo).lower() in ("true", "1", "yes"))
    d = a.start_date
    end = a.end_date or a.start_date
    while d <= end:
        write_day(spark, d, cfg, root)
        d += timedelta(days=1)


if __name__ == "__main__":
    main()
