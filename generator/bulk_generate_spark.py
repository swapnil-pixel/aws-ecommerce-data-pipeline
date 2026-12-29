"""
E-commerce source simulator, v2 (PySpark): ten daily datasets at "big data" volume.

For each ingest date D it writes the shop's daily delivery, then a manifest:

    <root>/landing/orders/ingest_date=D/part-*.json.gz        nested JSON: header + items[]
    <root>/landing/payments/ingest_date=D/part-*.json.gz      payment attempts and refunds
    <root>/landing/shipments/ingest_date=D/part-*.csv.gz      packed / shipped / delivered events
    <root>/landing/returns/ingest_date=D/part-*.json.gz       returned order lines
    <root>/landing/clickstream/ingest_date=D/part-*.json.gz   web and app events
    <root>/landing/customers/ingest_date=D/part-*.csv.gz      full snapshot
    <root>/landing/products/ingest_date=D/part-*.csv.gz       full snapshot
    <root>/landing/coupons/ingest_date=D/part-*.csv.gz        full snapshot
    <root>/landing/fx_rates/ingest_date=D/part-*.csv.gz       today's rates to INR
    <root>/landing/inventory/ingest_date=D/part-*.csv.gz      stock per product and warehouse
    <root>/control/manifests/ingest_date=D/manifest.json      written LAST

Problems built in on purpose (the pipeline must handle them):
  orders      duplicates (1%), late orders from yesterday, status updates of earlier
              orders (SHIPPED, CANCELLED, DELIVERED), invalid rows (0.15%, 6 kinds),
              5 foreign currencies, a "mega seller" product (skew), a gift_wrap field
              that appears from 2026-12-15 (schema change), orders for customers who
              only appear in tomorrow's snapshot (late-arriving dimension)
  payments    failed attempts before success, refunds, rare amount mismatches
  shipments   events on different days; some deliveries late
  returns     partial returns of single lines
  clickstream duplicate events, bots, anonymous visitors; no session id (sessionize it)
  customers   city and tier changes (SCD2), phone changes (Type 1), closed accounts
              disappear (deletes), messy emails, a few duplicate rows
  products    price changes (SCD1), discontinued products disappear, new launches
  inventory   stock-outs and a few negative counts

Deterministic: every random choice is a hash of (date, id, field), so the same date
and volume always give the same data, however Spark splits the work.

Volume: --orders-per-day (default 100,000). At 1,000,000 expect roughly 2.9M order
records (new + updates), 1.2M payment events, 1.8M shipment events, 60k returns,
10M click events, 150k+ customers.

Run locally (Java 17 + pyspark 3.5):
    python3 bulk_generate_spark.py --start-date 2026-12-10 --end-date 2026-12-11 \
        --orders-per-day 20000 --output-root ./landing_out
Run on Databricks (Python script task): same arguments, --output-root s3://<bucket>
or /Volumes/<catalog>/<schema>/<volume>.
"""

import argparse
import json
import math
import os
import random
from datetime import date, datetime, timedelta
from functools import lru_cache

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# --------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------
EPOCH = date(2026, 11, 1)                 # the shop opens
GIFT_WRAP_FROM = date(2026, 12, 15)       # schema change: new field in orders
ROWS_PER_FILE = 1_000_000                 # gzip files cannot be split: keep them modest
N_PRODUCTS_AT_START = 1_800               # catalogue on opening day
N_PRODUCTS_MAX = 2_000                    # 2 launches a day until this
MEGA_SELLER = "P00042"                    # gets 8% of all order lines (skew)

CURRENCIES = ["INR"] * 85 + ["USD"] * 5 + ["EUR"] * 3 + ["GBP"] * 2 + ["AED"] * 3 + ["SGD"] * 2
FX_BASE = {"INR": 1.0, "USD": 84.2, "EUR": 89.6, "GBP": 106.3, "AED": 22.9, "SGD": 62.4}
CHANNELS = ["app"] * 55 + ["web"] * 40 + ["marketplace"] * 5
DEVICES = ["android"] * 50 + ["ios"] * 25 + ["desktop"] * 15 + ["mobile_web"] * 10
PAYMENT_METHODS = ["UPI"] * 45 + ["CARD"] * 25 + ["NET_BANKING"] * 8 + ["WALLET"] * 10 + ["COD"] * 12
CARRIERS = ["Delhivery", "BlueDart", "Ekart", "XpressBees", "DTDC"]
RETURN_REASONS = ["DAMAGED", "WRONG_ITEM", "NOT_AS_DESCRIBED", "CHANGED_MIND", "SIZE_ISSUE"]
HOUR_WEIGHTS = [1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 6, 6, 6, 6, 6, 7, 8, 9, 10, 9, 7, 4, 2]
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
for _i in range(1, 43):  # 42 more short campaigns: 50 coupons in all
    _start = EPOCH + timedelta(days=(_i * 5) % 90)
    COUPONS.append((f"FLASH{_i:02d}", 5 + (_i * 7) % 26, (_i * 250) % 3000,
                    _start.isoformat(), (_start + timedelta(days=2 + _i % 6)).isoformat()))


# --------------------------------------------------------------------------
# Deterministic "randomness"
# --------------------------------------------------------------------------
def u(*parts) -> Column:
    """A uniform number in [0, 1) from a hash of the given columns/values."""
    cols = [p if isinstance(p, Column) else F.lit(p) for p in parts]
    return F.pmod(F.xxhash64(*cols), F.lit(1_000_000)) / F.lit(1_000_000.0)


def pick(values, *parts) -> Column:
    """Pick one of `values` (repeats act as weights) with a hash of `parts`."""
    idx = F.floor(u(*parts) * len(values)).cast("int") + 1
    return F.element_at(F.array(*[F.lit(v) for v in values]), idx)


def rnd(*parts) -> random.Random:
    return random.Random("|".join(str(p) for p in parts))


def iso(col: Column) -> Column:
    return F.date_format(col, "yyyy-MM-dd'T'HH:mm:ss'Z'")


def day_start(d: date) -> Column:
    return F.to_timestamp(F.lit(f"{d.isoformat()} 00:00:00"))


def secs(col: Column) -> Column:
    return F.make_interval(secs=col.cast("decimal(18,6)"))


def lpad_num(prefix: str, col: Column, width: int) -> Column:
    return F.concat(F.lit(prefix), F.lpad(col.cast("string"), width, "0"))


HOURS = [h for h, w in enumerate(HOUR_WEIGHTS) for _ in range(w)]


def time_of_day(*parts) -> Column:
    """Seconds after midnight, busier in the evening."""
    return pick(HOURS, *parts, "hour") * 3600 + F.floor(u(*parts, "sec") * 3600)


# --------------------------------------------------------------------------
# Volume
# --------------------------------------------------------------------------
class Volume:
    def __init__(self, orders_per_day: int):
        self.n = int(orders_per_day)
        self.base_customers = max(5_000, int(self.n * 0.15))
        self.new_customers_per_day = max(10, self.base_customers // 200)

    def orders_on(self, d: date) -> int:
        return rnd("orders", d, self.n).randint(int(self.n * 0.95), int(self.n * 1.05))

    def customers_on(self, d: date) -> int:
        return self.base_customers + max((d - EPOCH).days, 0) * self.new_customers_per_day

    def sessions_on(self, d: date) -> int:
        return int(self.orders_on(d) * 3.5)


def day_index(d: date) -> int:
    return (d - EPOCH).days


# --------------------------------------------------------------------------
# Small reference data, built on the driver
# --------------------------------------------------------------------------
@lru_cache(maxsize=64)
def product_rows(d: date) -> tuple:
    """The catalogue as it stands on day d (launched, not discontinued)."""
    subcats = [(cat, sub, nouns, prices) for cat, subs in CATALOGUE.items()
               for sub, (nouns, prices) in subs.items()]
    rows = []
    for n in range(1, N_PRODUCTS_MAX + 1):
        pid = f"P{n:05d}"
        r = rnd("product", n)
        launch_day = 0 if n <= N_PRODUCTS_AT_START else (n - N_PRODUCTS_AT_START + 1) // 2
        discontinued_day = r.randint(10, 120) if r.random() < 0.02 and pid != MEGA_SELLER else None
        if day_index(d) < launch_day or (discontinued_day is not None and day_index(d) >= discontinued_day):
            continue
        cat, sub, nouns, (lo, hi) = subcats[r.randrange(len(subcats))]
        brand = r.choice(BRANDS[cat])
        base = round(r.uniform(lo, hi), -1) - 1
        interval, phase = r.randint(20, 60), r.randint(0, 59)
        version = (max(day_index(d), 0) + phase) // interval          # price changes (SCD1)
        price = base if version == 0 else round(base * rnd("price", n, version).uniform(0.8, 1.2), -1) - 1
        changed = EPOCH + timedelta(days=max(0, version * interval - phase))
        rows.append((pid, f"{brand} {r.choice(ADJECTIVES)} {r.choice(nouns)}", cat, sub, brand,
                     f"{price:.2f}", f"{price * r.uniform(0.55, 0.8):.2f}", "true",
                     (EPOCH + timedelta(days=launch_day)).isoformat(), f"{changed.isoformat()}T00:00:00Z"))
    return tuple(rows)


def price_map(d: date) -> dict:
    return {r[0]: float(r[5]) for r in product_rows(d)}


def fx_rows(d: date) -> list:
    return [(d.isoformat(), cur, round(base * (1 + (rnd("fx", cur, d).random() - 0.5) * 0.02), 4))
            for cur, base in FX_BASE.items() if cur != "INR"]


def fx_map(d: date) -> dict:
    m = {cur: rate for _, cur, rate in fx_rows(d)}
    m["INR"] = 1.0
    return m


def lit_map(m: dict) -> Column:
    return F.create_map(*[x for k, v in m.items() for x in (F.lit(k), F.lit(v))])


# --------------------------------------------------------------------------
# Customers (full snapshot)
# --------------------------------------------------------------------------
def customers_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    n = F.col("id")
    base, per_day = vol.base_customers, vol.new_customers_per_day
    signup = F.when(n <= base, F.date_sub(F.lit(EPOCH), (F.floor(u(n, "signup") * 671) + 30).cast("int"))) \
              .otherwise(F.date_add(F.lit(EPOCH), (F.floor((n - base - 1) / per_day) + 1).cast("int")))
    start = F.greatest(F.col("signup_date"), F.lit(EPOCH))

    def version(interval_lo, interval_span, salt):
        interval = F.floor(u(n, salt, "interval") * interval_span) + interval_lo
        phase = F.floor(u(n, salt, "phase") * interval)
        return F.floor((F.col("days") + phase) / interval).cast("int")

    city_idx = F.floor(u(n, F.col("city_v"), "city") * len(CITIES)).cast("int") + 1
    close_day = F.floor(u(n, "close-day") * 80).cast("int") + 5
    df = (spark.range(1, vol.customers_on(d) + 1)
          .withColumn("signup_date", signup)
          .withColumn("days", F.datediff(F.lit(d), start))
          .withColumn("city_v", version(20, 41, "move"))          # moves every 20-60 days (SCD2)
          .withColumn("tier_v", version(30, 61, "tier"))          # tier changes every 30-90 days (SCD2)
          .withColumn("phone_v", version(60, 141, "phone"))       # new phone every 60-200 days (Type 1)
          .where(~((u(n, "closes") < 0.01) & (F.lit(day_index(d)) >= close_day)))   # closed accounts vanish
          .withColumn("cs", F.element_at(F.array(*[F.struct(F.lit(c).alias("c"), F.lit(s).alias("s"))
                                                    for c, s in CITIES]), city_idx))
          .withColumn("first_name", pick(FIRST_NAMES, n, "first"))
          .withColumn("last_name", pick(LAST_NAMES, n, "last"))
          .withColumn("email", F.concat(F.lower("first_name"), F.lit("."), F.lower("last_name"),
                                        n.cast("string"), F.lit("@example.com")))
          .withColumn("email", F.when(u(n, d.isoformat(), "messy") < 0.002,
                                      F.concat(F.lit("  "), F.upper("email"), F.lit(" "))).otherwise(F.col("email")))
          .withColumn("last_change", F.greatest(F.col("city_v"), F.col("tier_v"), F.col("phone_v"))))
    df = df.select(
        lpad_num("C", n, 7).alias("customer_id"), "first_name", "last_name", "email",
        F.concat(F.lit("+91-9"), (F.floor(u(n, F.col("phone_v"), "phone") * 900_000_000) + 100_000_000)
                 .cast("string")).alias("phone"),
        F.col("cs.c").alias("city"), F.col("cs.s").alias("state"), F.lit("India").alias("country"),
        pick(TIERS, n, F.col("tier_v"), "tier-pick").alias("loyalty_tier"),
        F.col("signup_date").cast("string").alias("signup_date"),
        F.when(u(n, "optin") < 0.6, "true").otherwise("false").alias("marketing_opt_in"),
        F.concat(F.date_sub(F.lit(d), F.pmod(F.col("days"), F.lit(7)).cast("int")).cast("string"),
                 F.lit("T08:00:00Z")).alias("updated_at"))
    dupes = df.where(u(F.col("customer_id"), d.isoformat(), "dup") < 0.0001)
    return df.unionByName(dupes)


# --------------------------------------------------------------------------
# Orders
# --------------------------------------------------------------------------
def order_core(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    """The orders placed on day d, one row each, with every attribute the other
    datasets need (status path, payment pattern, shipping). Not written as is."""
    ds, seq = d.isoformat(), F.col("id")
    c_today, c_tomorrow = vol.customers_on(d), vol.customers_on(d + timedelta(days=1))
    late_customer = u(ds, seq, "late-cust") < 0.001          # signs up today, in tomorrow's snapshot
    customer_num = F.when(late_customer, F.floor(u(ds, seq, "lc") * (c_tomorrow - c_today)) + c_today + 1) \
                    .otherwise(F.floor(u(ds, seq, "cust") * c_today) + 1)
    pay = u(ds, seq, "pay-pattern")
    return (spark.range(1, vol.orders_on(d) + 1)
            .select(seq.alias("seq"),
                    F.lit(ds).alias("order_day"),
                    lpad_num(f"ORD-{d:%Y%m%d}-", seq, 8).alias("order_id"),
                    lpad_num("C", customer_num, 7).alias("customer_id"),
                    (day_start(d) + secs(time_of_day(ds, seq))).alias("order_ts"),
                    pick(CURRENCIES, ds, seq, "cur").alias("currency"),
                    pick(CHANNELS, ds, seq, "chan").alias("channel"),
                    pick(DEVICES, ds, seq, "dev").alias("device"),
                    F.when(u(ds, seq, "coupon?") < 0.15, pick([c[0] for c in COUPONS], ds, seq, "coupon"))
                     .alias("coupon_code"),
                    pick([1] * 30 + [2] * 25 + [3] * 20 + [4] * 15 + [5] * 10, ds, seq, "lines").cast("int")
                     .alias("n_lines"),                                    # 2.5 lines on average
                    F.when(pay < 0.88, 1).when(pay < 0.97, 2).otherwise(3).alias("attempts"),
                    (pay >= 0.97).alias("payment_failed"),
                    (u(ds, seq, "cancel-now") < 0.03).alias("cancelled_now"),
                    (u(ds, seq, "cancel-later") < 0.05).alias("cancelled_later"),
                    pick(DELIVERY_DAYS, ds, seq, "delivery").cast("int").alias("delivery_days"),
                    pick([w[0] for w in WAREHOUSES], ds, seq, "wh").alias("warehouse_id"),
                    pick(CARRIERS, ds, seq, "carrier").alias("carrier"),
                    pick(PAYMENT_METHODS, ds, seq, "method").alias("payment_method"),
                    (u(ds, seq, "gift") < 0.05).alias("gift_wrap"))
            .withColumn("cancelled_at_placement", F.col("cancelled_now") | F.col("payment_failed"))
            .withColumn("ships", ~F.col("cancelled_at_placement") & ~F.col("cancelled_later")))


def with_items(df: DataFrame, d: date) -> DataFrame:
    """Add the items[] array: 1-5 lines, prices as of the order day, in the order currency."""
    ds = d.isoformat()
    prices, fx = lit_map(price_map(d)), lit_map(fx_map(d))
    n_products = len(price_map(d))
    product_ids = sorted(price_map(d))

    def line(ln):
        h = lambda salt: u(ds, F.col("seq"), ln, salt)
        pid = F.when(h("mega") < 0.08, F.lit(MEGA_SELLER)).otherwise(
            F.element_at(F.array(*[F.lit(p) for p in product_ids]), F.floor(h("prod") * n_products).cast("int") + 1))
        qty = F.element_at(F.array(*[F.lit(q) for q in [1] * 60 + [2] * 20 + [3] * 10 + [4] * 6 + [5] * 4]),
                           F.floor(h("qty") * 100).cast("int") + 1)
        price = F.round(F.element_at(prices, pid) / F.element_at(fx, F.col("currency")), 2)
        disc = F.round(price * qty * F.element_at(F.array(*[F.lit(x) for x in [0.0, 0.0, 0.0, 0.05, 0.10]]),
                                                  F.floor(h("disc") * 5).cast("int") + 1), 2)
        return F.struct(ln.alias("line_no"), pid.alias("product_id"), qty.cast("int").alias("quantity"),
                        price.alias("unit_price"), disc.alias("discount"))

    return (df.withColumn("items", F.transform(F.sequence(F.lit(1), F.col("n_lines")), line))
              .withColumn("order_total", F.round(F.aggregate(
                  "items", F.lit(0.0).cast("double"),
                  lambda acc, x: acc + x["quantity"] * x["unit_price"] - x["discount"]), 2)))


def order_record(df: DataFrame, status: Column, updated_at: Column, file_day: date) -> DataFrame:
    cols = [F.col("order_id"), F.col("customer_id"), iso(F.col("order_ts")).alias("order_ts"),
            F.col("currency"), F.col("channel"), F.col("device"), F.col("coupon_code"),
            status.alias("status"), iso(updated_at).alias("updated_at"), F.col("items")]
    if file_day >= GIFT_WRAP_FROM:
        cols.append(F.col("gift_wrap"))
    return df.select(*cols)


def orders_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    ds = d.isoformat()
    today = with_items(order_core(spark, d, vol), d)
    y = d - timedelta(days=1)
    yesterday = with_items(order_core(spark, y, vol), y)

    new = order_record(today, F.when(F.col("cancelled_at_placement"), "CANCELLED").otherwise("PLACED"),
                       F.col("order_ts") + secs(F.floor(u(ds, F.col("seq"), "upd") * 1800) + 60), d)
    # status updates of yesterday's orders: shipped today, or cancelled by the customer
    moved = yesterday.where(~F.col("cancelled_at_placement"))
    shipped_at = day_start(d) + secs(F.lit(6 * 3600) + F.floor(u(y.isoformat(), F.col("seq"), "ship-time") * 14 * 3600))
    updates = order_record(moved, F.when(F.col("ships"), "SHIPPED").otherwise("CANCELLED"), shipped_at, d)
    # deliveries today of orders placed 2-6 days ago
    delivered = []
    for k in sorted(set(DELIVERY_DAYS)):
        o = d - timedelta(days=k)
        past = with_items(order_core(spark, o, vol), o).where(F.col("ships") & (F.col("delivery_days") == k))
        at = day_start(d) + secs(F.lit(9 * 3600) + F.floor(u(o.isoformat(), F.col("seq"), "deliver-time") * 11 * 3600))
        delivered.append(order_record(past, F.lit("DELIVERED"), at, d))
    # late orders: placed yesterday, first sent today (new id)
    late = (yesterday.where(u(ds, F.col("seq"), "late") < 0.01)
            .withColumn("order_id", lpad_num(f"ORD-{y:%Y%m%d}-L", F.col("seq"), 7)))
    late = order_record(late, F.lit("PLACED"), F.col("order_ts") + secs(F.lit(600)), d)

    all_rows = new.unionByName(updates)
    for frame in delivered + [late]:
        all_rows = all_rows.unionByName(frame)
    dupes = all_rows.where(u(ds, F.col("order_id"), F.col("updated_at"), "dup") < 0.01)

    # invalid copies of today's new orders, six kinds
    kind = F.floor(u(ds, F.col("order_id"), "bad-kind") * 6).cast("int")
    bad = new.where(u(ds, F.col("order_id"), "bad") < 0.0015)
    bad = (bad.withColumn("order_id", F.when(kind == 3, F.lit(None).cast("string"))
                                      .otherwise(F.regexp_replace("order_id", "^ORD-", "ORD-BAD-")))
              .withColumn("customer_id", F.when(kind == 0, F.lit(None).cast("string")).otherwise(F.col("customer_id")))
              .withColumn("items", F.when(kind == 1, F.transform("items", lambda x: x.withField("quantity", F.lit(-2))))
                                    .otherwise(F.col("items")))
              .withColumn("status", F.when(kind == 2, F.lit("UNKNOWN")).otherwise(F.col("status")))
              .withColumn("currency", F.when(kind == 4, F.lit("XXX")).otherwise(F.col("currency")))
              .withColumn("order_ts", F.when(kind == 5, F.lit("2030-01-01T00:00:00Z")).otherwise(F.col("order_ts"))))
    return all_rows.unionByName(dupes).unionByName(bad)


# --------------------------------------------------------------------------
# Payments
# --------------------------------------------------------------------------
def payments_df(spark: SparkSession, d: date, vol: Volume, returns: DataFrame) -> DataFrame:
    ds = d.isoformat()
    orders = with_items(order_core(spark, d, vol), d).where(~F.col("cancelled_now"))
    attempts = (orders.withColumn("attempt_no", F.explode(F.sequence(F.lit(1), F.col("attempts"))))
                .withColumn("ok", (F.col("attempt_no") == F.col("attempts")) & ~F.col("payment_failed")))
    mismatch = u(ds, F.col("order_id"), "mismatch") < 0.0005
    tries = attempts.select(
        F.concat(F.lit("PAY-"), F.col("order_id").substr(5, 20), F.lit("-"), F.col("attempt_no").cast("string"))
         .alias("payment_id"),
        "order_id", "attempt_no", F.col("payment_method").alias("method"),
        F.when(F.col("ok") & mismatch, F.col("order_total") + 1).otherwise(F.col("order_total")).alias("amount"),
        "currency",
        F.when(F.col("ok"), "CAPTURED").otherwise("FAILED").alias("status"),
        F.when(F.col("ok"), F.lit(None).cast("string"))
         .otherwise(pick(["INSUFFICIENT_FUNDS", "BANK_TIMEOUT", "OTP_FAILED", "CARD_DECLINED"],
                         ds, F.col("order_id"), F.col("attempt_no"), "why")).alias("failure_reason"),
        iso(F.col("order_ts") + secs(F.col("attempt_no") * 40)).alias("event_ts"))
    refunds = returns.select(
        F.concat(F.lit("RFD-"), F.col("return_id")).alias("payment_id"), "order_id",
        F.lit(1).alias("attempt_no"), F.lit("ORIGINAL_METHOD").alias("method"),
        F.col("refund_amount").alias("amount"), "currency", F.lit("REFUNDED").alias("status"),
        F.lit(None).cast("string").alias("failure_reason"), F.col("return_ts").alias("event_ts"))
    return tries.unionByName(refunds)


# --------------------------------------------------------------------------
# Shipments and returns
# --------------------------------------------------------------------------
def shipments_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    y = d - timedelta(days=1)
    shipped = order_core(spark, y, vol).where(F.col("ships"))

    def event(df, o: date, status: str, at: Column) -> DataFrame:
        return df.select(
            F.concat(F.lit("SHP-"), F.col("order_id").substr(5, 20)).alias("shipment_id"), "order_id",
            "warehouse_id", "carrier", F.lit(status).alias("status"), iso(at).alias("status_ts"),
            F.date_add(F.lit(o), PROMISED_DAYS).cast("string").alias("promised_delivery_date"))

    ys = y.isoformat()
    packed = event(shipped, y, "PACKED", day_start(d) + secs(F.lit(2 * 3600) + F.floor(u(ys, F.col("seq"), "pack") * 4 * 3600)))
    out = event(shipped, y, "SHIPPED", day_start(d) + secs(F.lit(6 * 3600) + F.floor(u(ys, F.col("seq"), "ship-time") * 14 * 3600)))
    frames = packed.unionByName(out)
    for k in sorted(set(DELIVERY_DAYS)):
        o = d - timedelta(days=k)
        past = order_core(spark, o, vol).where(F.col("ships") & (F.col("delivery_days") == k))
        at = day_start(d) + secs(F.lit(9 * 3600) + F.floor(u(o.isoformat(), F.col("seq"), "deliver-time") * 11 * 3600))
        frames = frames.unionByName(event(past, o, "DELIVERED", at))
    return frames


def returns_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    """About 2.5% of the lines of orders placed 8 days ago (all delivered by now)."""
    ds, o = d.isoformat(), d - timedelta(days=8)
    lines = (with_items(order_core(spark, o, vol), o).where(F.col("ships"))
             .select("order_id", "currency", "order_ts", F.explode("items").alias("it"))
             .where(u(ds, F.col("order_id"), F.col("it.line_no"), "return") < 0.025))
    qty_back = F.least(F.col("it.quantity"), F.floor(u(ds, F.col("order_id"), F.col("it.line_no"), "rq") * 2) + 1)
    return lines.select(
        F.concat(F.lit("RET-"), F.col("order_id").substr(5, 20), F.lit("-"), F.col("it.line_no").cast("string"))
         .alias("return_id"),
        "order_id", F.col("it.line_no").alias("line_no"), F.col("it.product_id").alias("product_id"),
        qty_back.cast("int").alias("quantity_returned"),
        pick(RETURN_REASONS, ds, F.col("order_id"), F.col("it.line_no"), "reason").alias("reason"),
        F.round(qty_back * F.col("it.unit_price") - F.col("it.discount") * qty_back / F.col("it.quantity"), 2)
         .alias("refund_amount"),
        "currency", F.lit("REFUNDED").alias("status"),
        iso(day_start(d) + secs(time_of_day(ds, F.col("order_id"), F.col("it.line_no")))).alias("return_ts"))


# --------------------------------------------------------------------------
# Clickstream (no session id: the pipeline sessionizes by 30 minutes of inactivity)
# --------------------------------------------------------------------------
def clickstream_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    ds = d.isoformat()
    s = F.col("id")
    visitors = vol.orders_on(d) * 2
    visitor = F.floor(u(ds, s, "visitor") * visitors) + 1
    n_products = len(price_map(d))
    product_ids = sorted(price_map(d))
    sessions = (spark.range(1, vol.sessions_on(d) + 1)
                .withColumn("v", visitor)
                .withColumn("bot", u(F.col("v"), "bot") < 0.02)
                .withColumn("views", F.when(F.col("bot"), 25).otherwise(F.floor(u(ds, s, "views") * 4) + 1).cast("int"))
                .withColumn("cart", ~F.col("bot") & (u(ds, s, "cart") < 0.4))
                .withColumn("checkout", F.col("cart") & (u(ds, s, "checkout") < 0.6))
                .withColumn("purchase", F.col("checkout") & (u(ds, s, "purchase") < 0.8))
                .withColumn("n_events", F.col("views") + F.col("cart").cast("int") + F.col("checkout").cast("int")
                            + F.col("purchase").cast("int"))
                .withColumn("start", day_start(d) + secs(time_of_day(ds, s)))
                .withColumn("gap", F.floor(u(ds, s, "gap") * 170) + 10))           # seconds between clicks
    ev = sessions.withColumn("pos", F.explode(F.sequence(F.lit(1), F.col("n_events"))))
    etype = (F.when(F.col("pos") <= F.col("views"), "page_view")
              .when(F.col("pos") == F.col("views") + 1, "add_to_cart")
              .when(F.col("pos") == F.col("views") + 2, "checkout_start")
              .otherwise("purchase"))
    product = F.element_at(F.array(*[F.lit(p) for p in product_ids]),
                           F.floor(u(ds, s, F.col("pos"), "prod") * n_products).cast("int") + 1)
    logged_in = u(F.col("v"), "logged-in") < 0.6
    device = pick(["android"] * 50 + ["ios"] * 25 + ["desktop"] * 15 + ["mobile_web"] * 10, F.col("v"), "device")
    events = ev.select(
        F.concat(F.lit(f"E{d:%Y%m%d}-"), F.lpad(s.cast("string"), 9, "0"), F.lit("-"),
                 F.lpad(F.col("pos").cast("string"), 2, "0")).alias("event_id"),
        lpad_num("V", F.col("v"), 9).alias("visitor_id"),
        F.when(logged_in, lpad_num("C", F.floor(u(F.col("v"), "who") * vol.customers_on(d)) + 1, 7)).alias("customer_id"),
        etype.alias("event_type"),
        F.when(etype == "page_view", F.concat(F.lit("/product/"), product))
         .when(etype == "add_to_cart", F.lit("/cart"))
         .when(etype == "checkout_start", F.lit("/checkout"))
         .otherwise(F.lit("/order-confirmation")).alias("page_url"),
        F.when(etype.isin("page_view", "add_to_cart"), product).alias("product_id"),
        F.when(etype == "purchase", lpad_num(f"ORD-{d:%Y%m%d}-",
                                             F.floor(u(ds, s, "order") * vol.orders_on(d)) + 1, 8)).alias("order_id"),
        iso(F.col("start") + secs(F.col("pos") * F.col("gap"))).alias("event_ts"),
        F.when(F.col("bot"), F.lit("Mozilla/5.0 (compatible; Googlebot/2.1)")).otherwise(device).alias("user_agent"),
        device.alias("device"))
    dupes = events.where(u(ds, F.col("event_id"), "dup") < 0.01)
    return events.unionByName(dupes)


# --------------------------------------------------------------------------
# Small snapshots
# --------------------------------------------------------------------------
def products_df(spark, d):
    return spark.createDataFrame(list(product_rows(d)), "product_id string, product_name string, category string, "
                                 "sub_category string, brand string, unit_price string, cost_price string, "
                                 "is_active string, launched_date string, updated_at string")


def coupons_df(spark, d):
    rows = [(c, pct, mn, vf, vt) for c, pct, mn, vf, vt in COUPONS]
    return spark.createDataFrame(rows, "coupon_code string, discount_pct int, min_order_value_inr int, "
                                       "valid_from string, valid_to string")


def fx_rates_df(spark, d):
    return spark.createDataFrame(fx_rows(d), "rate_date string, currency string, inr_per_unit double")


def inventory_df(spark, d):
    ds, rows = d.isoformat(), []
    for pid, *_ in product_rows(d):
        for wid, city, region in WAREHOUSES:
            r = rnd("stock", pid, wid, d)
            x = r.random()
            stock = 0 if x < 0.03 else (-r.randint(1, 5) if x < 0.032 else r.randint(1, 500))
            rows.append((ds, pid, wid, city, region, stock, 20))
    return spark.createDataFrame(rows, "snapshot_date string, product_id string, warehouse_id string, "
                                       "warehouse_city string, region string, stock_on_hand int, reorder_level int")


# --------------------------------------------------------------------------
# Writing
# --------------------------------------------------------------------------
def control_totals(name: str, df: DataFrame) -> dict:
    """Numbers the reconciliation checks will compare against (R1, R2)."""
    if name == "orders":
        lines = df.select("currency", F.explode("items").alias("it"))
        sums = (lines.groupBy("currency").agg(F.round(F.sum(F.col("it.quantity") * F.col("it.unit_price")
                                                           - F.col("it.discount")), 2).alias("s")).collect())
        return {"line_amount_by_currency": {r["currency"] or "NULL": r["s"] for r in sums}}
    if name == "payments":
        sums = df.groupBy("status").agg(F.round(F.sum("amount"), 2).alias("s")).collect()
        return {"amount_by_status": {r["status"]: r["s"] for r in sums}}
    return {}


ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ


def keep(df: DataFrame) -> DataFrame:
    """Cache locally to avoid computing twice; serverless Databricks (Spark Connect) has no cache."""
    if ON_DATABRICKS:
        return df
    return df.persist()


def release(df: DataFrame) -> None:
    if not ON_DATABRICKS:
        df.unpersist()


def write_day(spark: SparkSession, d: date, vol: Volume, root: str, put_text) -> dict:
    part = f"ingest_date={d.isoformat()}"
    returns = keep(returns_df(spark, d, vol))
    datasets = [
        ("orders", orders_df(spark, d, vol), "json"),
        ("payments", payments_df(spark, d, vol, returns), "json"),
        ("shipments", shipments_df(spark, d, vol), "csv"),
        ("returns", returns, "json"),
        ("clickstream", clickstream_df(spark, d, vol), "json"),
        ("customers", customers_df(spark, d, vol), "csv"),
        ("products", products_df(spark, d), "csv"),
        ("coupons", coupons_df(spark, d), "csv"),
        ("fx_rates", fx_rates_df(spark, d), "csv"),
        ("inventory", inventory_df(spark, d), "csv"),
    ]
    entries = []
    for name, df, fmt in datasets:
        df = keep(df)
        rows = df.count()
        files = max(1, math.ceil(rows / ROWS_PER_FILE))
        writer = df.repartition(files).write.mode("overwrite").option("compression", "gzip")
        path = f"{root}/landing/{name}/{part}"
        if fmt == "json":
            writer.option("ignoreNullFields", "false").json(path)
        else:
            writer.option("header", "true").option("ignoreLeadingWhiteSpace", "false") \
                  .option("ignoreTrailingWhiteSpace", "false").csv(path)   # keep the messy spaces
        entry = {"dataset": name, "prefix": f"landing/{name}/{part}/", "format": f"{fmt}.gz",
                 "files": files, "rows": rows, **control_totals(name, df)}
        release(df)
        entries.append(entry)
        print(f"{d} {name:<12} {rows:>12,} rows  {files} file(s)")
    release(returns)
    manifest = {"ingest_date": d.isoformat(), "generator": "bulk_generate_spark v2",
                "orders_per_day": vol.n, "created_at": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
                "datasets": entries}
    put_text(f"control/manifests/{part}/manifest.json", json.dumps(manifest, indent=2))
    return manifest


def text_writer(spark: SparkSession, root: str):
    """How to write the manifest: local folder, a Databricks path, or S3 from outside Databricks."""
    if ON_DATABRICKS:
        from databricks.sdk.runtime import dbutils  # available in Databricks jobs, also serverless
        return lambda key, body: dbutils.fs.put(f"{root}/{key}", body, overwrite=True)
    if root.startswith("s3://"):
        import boto3
        bucket, _, prefix = root[5:].partition("/")
        s3 = boto3.client("s3")
        return lambda key, body: s3.put_object(Bucket=bucket, Key=f"{prefix}/{key}".lstrip("/"),
                                               Body=body.encode("utf-8"))

    def local(key, body):
        import os
        path = os.path.join(root, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(body)
    return local


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description="E-commerce source simulator v2 (PySpark)")
    p.add_argument("--start-date", required=True, type=parse_date)
    p.add_argument("--end-date", type=parse_date, help="defaults to --start-date")
    p.add_argument("--orders-per-day", type=int, default=100_000)
    p.add_argument("--output-root", required=True,
                   help="local folder, s3://bucket[/prefix] or /Volumes/catalog/schema/volume")
    a = p.parse_args(argv)
    root = a.output_root if "://" in a.output_root or a.output_root.startswith("/Volumes") \
        else os.path.abspath(a.output_root)

    if ON_DATABRICKS:
        spark = SparkSession.builder.getOrCreate()
    else:   # local runs: more memory for the JVM, no _SUCCESS marker files
        spark = (SparkSession.builder.appName("ecom_generate_source_data")
                 .config("spark.driver.memory", os.environ.get("GEN_DRIVER_MEMORY", "6g"))
                 .config("spark.sql.shuffle.partitions", os.environ.get("GEN_SHUFFLE_PARTITIONS", "64"))
                 .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
                 .getOrCreate())
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    put_text = text_writer(spark, root)
    vol = Volume(a.orders_per_day)
    d, end = a.start_date, a.end_date or a.start_date
    while d <= end:
        write_day(spark, d, vol, root, put_text)
        d += timedelta(days=1)


if __name__ == "__main__":
    main()
