"""
E-commerce source data generator.

Simulates the daily export of an online shop's order system. For every
ingest date it produces three files:

    raw/orders/ingest_date=YYYY-MM-DD/orders_YYYYMMDD.json      (JSON lines)
    raw/customers/ingest_date=YYYY-MM-DD/customers_YYYYMMDD.csv  (full snapshot)
    raw/products/ingest_date=YYYY-MM-DD/products_YYYYMMDD.csv    (full snapshot)

The data is deliberately messy, like a real source system:
  * exact duplicate order records
  * late-arriving orders (placed yesterday, delivered in today's file)
  * status updates for yesterday's orders (PENDING -> SHIPPED / COMPLETED)
  * invalid records (missing customer_id, negative quantity, unknown status)
  * customers who move city (drives the SCD Type 2 dimension)
  * products whose price changes (drives the SCD Type 1 dimension)

After the three data files, a manifest is written last:

    control/manifests/ingest_date=YYYY-MM-DD/manifest.json

It lists each file and its row count. Its arrival tells downstream systems
(the Airflow S3 sensor) that the day's export is complete.

Output is deterministic: the same date always produces the same data, so
re-running a day is safe (idempotent).

In AWS this runs as the Lambda function ecom-source-data-generator
(see lambda_function.py), started by hand as a test data simulator.

Local usage:
    # write files to a local folder
    python3 generate_data.py --start-date 2026-12-10 --end-date 2026-12-11 --output-dir ./sample_data

    # upload straight to S3 (needs boto3 and AWS credentials)
    python3 generate_data.py --start-date 2026-12-10 --end-date 2026-12-11 --bucket YOUR_BUCKET_NAME

    # 10,000 orders a day instead of ~400
    python3 generate_data.py --start-date 2026-12-10 --output-dir ./sample_data --orders-per-day 10000
"""

import argparse
import csv
import io
import json
import os
import random
from datetime import date, datetime, timedelta
from typing import Dict, List, Optional

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
EPOCH = date(2026, 11, 1)      # the shop "opens" on this date
# Volume settings. configure() below can scale them up (e.g. 10,000 orders a day).
BASE_CUSTOMERS = 150           # customers on opening day
NEW_CUSTOMERS_PER_DAY = 3      # sign-ups per day after that
CUSTOMER_MOVE_RATE = 0.03      # daily chance a customer changes city
PRICE_CHANGE_RATE = 0.02       # daily chance a product changes price

CITIES = [
    ("Mumbai", "Maharashtra", "India"), ("Pune", "Maharashtra", "India"),
    ("Bengaluru", "Karnataka", "India"), ("Hyderabad", "Telangana", "India"),
    ("Chennai", "Tamil Nadu", "India"), ("Delhi", "Delhi", "India"),
    ("Kolkata", "West Bengal", "India"), ("Ahmedabad", "Gujarat", "India"),
    ("Jaipur", "Rajasthan", "India"), ("Kochi", "Kerala", "India"),
]
FIRST_NAMES = ["Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh",
               "Ananya", "Diya", "Isha", "Kavya", "Meera", "Priya", "Riya",
               "Rohan", "Sneha", "Tanvi", "Neha", "Karan", "Pooja"]
LAST_NAMES = ["Sharma", "Patil", "Iyer", "Reddy", "Gupta", "Kulkarni", "Nair",
              "Mehta", "Joshi", "Desai", "Rao", "Singh", "Das", "Shah"]

PRODUCTS = [
    # product_id, name, category, brand, base_price
    ("P001", "Wireless Mouse", "Electronics", "Logitech", 799.00),
    ("P002", "Mechanical Keyboard", "Electronics", "Keychron", 6499.00),
    ("P003", "USB-C Hub", "Electronics", "Anker", 2499.00),
    ("P004", "Noise Cancelling Headphones", "Electronics", "Sony", 24990.00),
    ("P005", "27-inch Monitor", "Electronics", "Dell", 18999.00),
    ("P006", "Webcam HD", "Electronics", "Logitech", 3499.00),
    ("P007", "Power Bank 20000mAh", "Electronics", "Mi", 1999.00),
    ("P008", "Smart Watch", "Electronics", "Noise", 3999.00),
    ("P009", "Running Shoes", "Fashion", "Nike", 5999.00),
    ("P010", "Denim Jacket", "Fashion", "Levis", 3499.00),
    ("P011", "Cotton T-Shirt", "Fashion", "H&M", 799.00),
    ("P012", "Leather Wallet", "Fashion", "Fossil", 2999.00),
    ("P013", "Sunglasses", "Fashion", "Ray-Ban", 7999.00),
    ("P014", "Backpack", "Fashion", "Wildcraft", 2199.00),
    ("P015", "Yoga Mat", "Sports", "Decathlon", 999.00),
    ("P016", "Dumbbell Set", "Sports", "Cockatoo", 2499.00),
    ("P017", "Cricket Bat", "Sports", "SG", 3999.00),
    ("P018", "Football", "Sports", "Nivia", 899.00),
    ("P019", "Cycling Helmet", "Sports", "Btwin", 1499.00),
    ("P020", "Badminton Racket", "Sports", "Yonex", 2799.00),
    ("P021", "Coffee Maker", "Home & Kitchen", "Philips", 4599.00),
    ("P022", "Non-stick Pan", "Home & Kitchen", "Prestige", 1299.00),
    ("P023", "Air Fryer", "Home & Kitchen", "Philips", 8999.00),
    ("P024", "Water Bottle", "Home & Kitchen", "Milton", 599.00),
    ("P025", "Bedsheet Set", "Home & Kitchen", "Bombay Dyeing", 1599.00),
    ("P026", "Desk Lamp", "Home & Kitchen", "Wipro", 1199.00),
    ("P027", "Data Engineering Book", "Books", "OReilly", 2499.00),
    ("P028", "Python Crash Course", "Books", "No Starch", 1899.00),
    ("P029", "Atomic Habits", "Books", "Penguin", 499.00),
    ("P030", "SQL Cookbook", "Books", "OReilly", 2199.00),
    ("P031", "Face Wash", "Beauty", "Cetaphil", 699.00),
    ("P032", "Sunscreen SPF 50", "Beauty", "Neutrogena", 799.00),
    ("P033", "Hair Dryer", "Beauty", "Philips", 1799.00),
    ("P034", "Perfume", "Beauty", "Davidoff", 3999.00),
    ("P035", "Board Game", "Toys", "Funskool", 1299.00),
    ("P036", "Building Blocks", "Toys", "Lego", 4999.00),
    ("P037", "Remote Control Car", "Toys", "Hot Wheels", 2499.00),
    ("P038", "Puzzle 1000 pcs", "Toys", "Ravensburger", 1499.00),
    ("P039", "Green Tea 100 bags", "Grocery", "Lipton", 449.00),
    ("P040", "Almonds 1kg", "Grocery", "Happilo", 1099.00),
]

STATUSES = ["COMPLETED"] * 6 + ["SHIPPED"] * 2 + ["PENDING"] * 2 + ["CANCELLED"]
PAYMENT_METHODS = ["CARD", "UPI", "UPI", "NET_BANKING", "WALLET", "COD"]
ORDERS_PER_DAY = (300, 450)
LATE_ORDERS_PER_DAY = (5, 12)  # orders placed yesterday that arrive in today's file
BAD_ORDER_SETS = 1             # each set = 4 invalid orders (one per rule)
MESSY_EMAILS = 3               # customer emails sent in upper case with spaces


def configure(orders_per_day: Optional[int] = None) -> None:
    """Set the data volume. None or 0 keeps the small default (300-450 orders a day).

    A number scales everything with it, e.g. 10000 gives about 9,500-10,500
    orders a day, 5,000 opening customers plus 100 sign-ups a day, and
    proportionally more late orders, invalid rows and messy emails.
    The same date and the same volume always produce the same data.
    """
    global BASE_CUSTOMERS, NEW_CUSTOMERS_PER_DAY, ORDERS_PER_DAY
    global LATE_ORDERS_PER_DAY, BAD_ORDER_SETS, MESSY_EMAILS
    if not orders_per_day:
        BASE_CUSTOMERS, NEW_CUSTOMERS_PER_DAY = 150, 3
        ORDERS_PER_DAY, LATE_ORDERS_PER_DAY = (300, 450), (5, 12)
        BAD_ORDER_SETS, MESSY_EMAILS = 1, 3
        return
    n = int(orders_per_day)
    if not 100 <= n <= 90_000:
        raise ValueError("orders_per_day must be between 100 and 90000")
    BASE_CUSTOMERS = max(150, n // 2)
    NEW_CUSTOMERS_PER_DAY = max(3, n // 100)
    ORDERS_PER_DAY = (int(n * 0.95), int(n * 1.05))
    LATE_ORDERS_PER_DAY = (max(5, n // 200), max(12, n // 80))
    BAD_ORDER_SETS = max(1, n // 2500)
    MESSY_EMAILS = max(3, n // 500)


configure(int(os.environ["ORDERS_PER_DAY"]) if os.environ.get("ORDERS_PER_DAY") else None)


def rng(*parts) -> random.Random:
    """A random generator seeded by the given parts, so output is repeatable."""
    return random.Random("|".join(str(p) for p in parts))


def day_index(d: date) -> int:
    return (d - EPOCH).days


def fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


# --------------------------------------------------------------------------
# Customers
# --------------------------------------------------------------------------
def customer_count(d: date) -> int:
    return BASE_CUSTOMERS + max(day_index(d), 0) * NEW_CUSTOMERS_PER_DAY


def customer_signup_date(n: int) -> date:
    if n <= BASE_CUSTOMERS:
        return EPOCH - timedelta(days=rng("signup", n).randint(30, 700))
    return EPOCH + timedelta(days=(n - BASE_CUSTOMERS - 1) // NEW_CUSTOMERS_PER_DAY + 1)


def customer_version(n: int, d: date) -> int:
    """How many times customer n has moved city up to date d."""
    start = max(customer_signup_date(n), EPOCH)
    moves = 0
    for i in range(1, (d - start).days + 1):
        if rng("move", n, start + timedelta(days=i)).random() < CUSTOMER_MOVE_RATE:
            moves += 1
    return moves


def customer_record(n: int, d: date) -> Dict:
    base = rng("customer", n)
    first, last = base.choice(FIRST_NAMES), base.choice(LAST_NAMES)
    version = customer_version(n, d)
    city, state, country = rng("city", n, version).choice(CITIES)
    signup = customer_signup_date(n)
    # updated_at = the day of the most recent move (or signup)
    updated = datetime.combine(signup, datetime.min.time()) + timedelta(hours=9)
    if version:
        start = max(signup, EPOCH)
        for i in range((d - start).days, 0, -1):
            day = start + timedelta(days=i)
            if rng("move", n, day).random() < CUSTOMER_MOVE_RATE:
                updated = datetime.combine(day, datetime.min.time()) + timedelta(hours=8)
                break
    return {
        "customer_id": f"C{n:05d}",
        "first_name": first,
        "last_name": last,
        "email": f"{first.lower()}.{last.lower()}{n}@example.com",
        "phone": f"+91-9{base.randint(100000000, 999999999)}",
        "city": city,
        "state": state,
        "country": country,
        "signup_date": signup.isoformat(),
        "updated_at": fmt_ts(updated),
    }


def generate_customers(d: date) -> List[Dict]:
    rows = [customer_record(n, d) for n in range(1, customer_count(d) + 1)]
    # messy source: a few emails in upper case with spaces, one duplicate row
    r = rng("customers-mess", d)
    for row in r.sample(rows, MESSY_EMAILS):
        row["email"] = "  " + row["email"].upper() + " "
    rows.append(dict(r.choice(rows)))
    return rows


# --------------------------------------------------------------------------
# Products
# --------------------------------------------------------------------------
def product_price(pid: str, base_price: float, d: date) -> float:
    price = base_price
    for i in range(0, max(day_index(d), 0) + 1):
        r = rng("price", pid, EPOCH + timedelta(days=i))
        if r.random() < PRICE_CHANGE_RATE:
            price = round(base_price * r.uniform(0.85, 1.15), 0) - 1  # e.g. 2499
    return float(price)


def generate_products(d: date) -> List[Dict]:
    rows = []
    for pid, name, category, brand, base_price in PRODUCTS:
        rows.append({
            "product_id": pid,
            "product_name": name,
            "category": category,
            "brand": brand,
            "unit_price": f"{product_price(pid, base_price, d):.2f}",
            "is_active": "true",
            "updated_at": fmt_ts(datetime.combine(d, datetime.min.time())),
        })
    return rows


# --------------------------------------------------------------------------
# Orders
# --------------------------------------------------------------------------
def base_orders(d: date) -> List[Dict]:
    """The clean orders placed on day d (no duplicates, no late data)."""
    r = rng("orders", d)
    prices = {p[0]: product_price(p[0], p[4], d) for p in PRODUCTS}
    n_customers = customer_count(d)
    orders = []
    for i in range(1, r.randint(*ORDERS_PER_DAY) + 1):
        pid = r.choice(PRODUCTS)[0]
        qty = r.choices([1, 2, 3, 4, 5], weights=[60, 20, 10, 6, 4])[0]
        price = prices[pid]
        discount = round(price * qty * r.choice([0, 0, 0, 0.05, 0.10, 0.15]), 2)
        placed = datetime.combine(d, datetime.min.time()) + timedelta(seconds=r.randint(0, 86399))
        orders.append({
            "order_id": f"ORD-{d:%Y%m%d}-{i:05d}",
            "customer_id": f"C{r.randint(1, n_customers):05d}",
            "product_id": pid,
            "order_timestamp": fmt_ts(placed),
            "quantity": qty,
            "unit_price": price,
            "discount_amount": discount,
            "order_status": r.choice(STATUSES),
            "payment_method": r.choice(PAYMENT_METHODS),
            "updated_at": fmt_ts(placed + timedelta(minutes=r.randint(1, 30))),
        })
    return orders


def generate_orders(d: date) -> List[Dict]:
    r = rng("orders-file", d)
    orders = base_orders(d)
    yesterday = d - timedelta(days=1)

    # 1. Late-arriving orders: placed yesterday, only arriving in today's file
    late_r = rng("late", d)
    yesterday_orders = base_orders(yesterday)  # built once, reused below
    for i in range(1, late_r.randint(*LATE_ORDERS_PER_DAY) + 1):
        late = dict(late_r.choice(yesterday_orders))
        late["order_id"] = f"ORD-{yesterday:%Y%m%d}-9{i:04d}"
        orders.append(late)

    # 2. Status updates for yesterday's PENDING / SHIPPED orders
    for o in base_orders(yesterday):
        if o["order_status"] in ("PENDING", "SHIPPED") and r.random() < 0.5:
            upd = dict(o)
            upd["order_status"] = "COMPLETED" if o["order_status"] == "SHIPPED" else r.choice(["SHIPPED", "CANCELLED"])
            upd["updated_at"] = fmt_ts(datetime.combine(d, datetime.min.time()) + timedelta(hours=r.randint(6, 20)))
            orders.append(upd)

    # 3. Exact duplicates (the source system sends some records twice)
    orders.extend(dict(o) for o in r.sample(orders, max(1, len(orders) // 50)))

    # 4. Invalid records that must be rejected
    bad = r.sample(base_orders(d), 4 * BAD_ORDER_SETS)
    for k in range(0, len(bad), 4):
        bad[k]["customer_id"] = None
        bad[k + 1]["quantity"] = -2
        bad[k + 2]["order_status"] = "UNKNOWN"
        bad[k + 3]["order_id"] = None
    for b in bad:
        if b["order_id"]:
            b["order_id"] = b["order_id"].replace("ORD-", "ORD-BAD-")
    orders.extend(bad)

    r.shuffle(orders)
    return orders


# --------------------------------------------------------------------------
# Serialisation and output
# --------------------------------------------------------------------------
def to_json_lines(rows: List[Dict]) -> str:
    return "\n".join(json.dumps(row) for row in rows) + "\n"


def to_csv(rows: List[Dict]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def build_files(d: date) -> Dict[str, str]:
    """Return {s3_key: file_content} for one ingest date."""
    part = f"ingest_date={d.isoformat()}"
    stamp = d.strftime("%Y%m%d")
    return {
        f"raw/orders/{part}/orders_{stamp}.json": to_json_lines(generate_orders(d)),
        f"raw/customers/{part}/customers_{stamp}.csv": to_csv(generate_customers(d)),
        f"raw/products/{part}/products_{stamp}.csv": to_csv(generate_products(d)),
    }


def manifest_key(d: date) -> str:
    return f"control/manifests/ingest_date={d.isoformat()}/manifest.json"


def build_manifest(d: date, files: Dict[str, str]) -> str:
    """Control file listing the day's files and row counts (CSV rows exclude the header)."""
    entries = []
    for key, body in files.items():
        lines = body.count("\n")
        entries.append({"key": key, "rows": lines - 1 if key.endswith(".csv") else lines})
    return json.dumps({"ingest_date": d.isoformat(), "files": entries}, indent=2)


def write_local(files: Dict[str, str], output_dir: str) -> None:
    for key, body in files.items():
        path = os.path.join(output_dir, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(body)
        print(f"wrote {path}")


def upload_s3(files: Dict[str, str], bucket: str, region: Optional[str] = None) -> None:
    import boto3  # imported here so local mode works without boto3

    s3 = boto3.client("s3", region_name=region)
    for key, body in files.items():
        s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))
        print(f"uploaded s3://{bucket}/{key}")


def generate_for_date(d: date, bucket: Optional[str] = None,
                      output_dir: Optional[str] = None, region: Optional[str] = None) -> Dict[str, str]:
    """Build one day's files plus the manifest, and deliver them (manifest last)."""
    files = build_files(d)
    files[manifest_key(d)] = build_manifest(d, files)  # dict order: manifest is delivered last
    if bucket:
        upload_s3(files, bucket, region)
    if output_dir:
        write_local(files, output_dir)
    return files


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate e-commerce source data")
    parser.add_argument("--start-date", required=True, type=parse_date)
    parser.add_argument("--end-date", type=parse_date, help="defaults to --start-date")
    parser.add_argument("--bucket", help="S3 bucket to upload to")
    parser.add_argument("--output-dir", help="local folder to write to")
    parser.add_argument("--region", default=os.environ.get("AWS_REGION", "ap-southeast-2"))
    parser.add_argument("--orders-per-day", type=int,
                        help="data volume, e.g. 10000 (default: the small 300-450)")
    args = parser.parse_args()
    if args.orders_per_day is not None:
        configure(args.orders_per_day)

    if not args.bucket and not args.output_dir:
        parser.error("give --bucket, --output-dir, or both")

    end = args.end_date or args.start_date
    d = args.start_date
    while d <= end:
        print(f"--- {d} ---")
        generate_for_date(d, args.bucket, args.output_dir, args.region)
        d += timedelta(days=1)


if __name__ == "__main__":
    main()
