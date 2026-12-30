"""Tests for generator/bulk_generate_spark.py at a tiny volume (runs in seconds)."""
import json
from datetime import date

from pyspark.sql import functions as F

import bulk_generate_spark as g

D = date(2026, 12, 15)
CFG = g.make_settings(2_000)


def fingerprint(df):
    """Order-independent fingerprint of a DataFrame's rows."""
    cols = sorted(df.columns)
    return df.select(F.sum(F.xxhash64(*[F.to_json(F.struct(c)) for c in cols]).cast("decimal(38,0)"))).first()[0], df.count()


def test_same_day_same_data(spark):
    """Generating the same day twice gives exactly the same rows (repeatable data)."""
    assert fingerprint(g.orders_df(spark, D, CFG)) == fingerprint(g.orders_df(spark, D, CFG))
    assert fingerprint(g.customers_df(spark, D, CFG)) == fingerprint(g.customers_df(spark, D, CFG))


def test_gift_wrap_appears_from_2026_12_15(spark):
    """The schema change: gift_wrap is missing before 12-15 and present from 12-15."""
    assert "gift_wrap" not in g.orders_df(spark, date(2026, 12, 14), CFG).columns
    assert "gift_wrap" in g.orders_df(spark, D, CFG).columns


def test_orders_contain_the_planted_problems(spark):
    """The orders file contains the problems the pipeline must handle."""
    o = g.orders_df(spark, D, g.make_settings(20_000))
    assert o.count() > o.dropDuplicates().count()                       # duplicates
    assert o.where(F.col("order_id").contains("-L")).count() > 0         # late orders
    assert o.where(F.col("order_id").isNull()).count() > 0               # missing id
    assert o.where("status = 'UNKNOWN'").count() > 0                     # invalid status
    assert o.where("currency = 'XXX'").count() > 0                       # unknown currency
    assert set(r[0] for r in o.select("status").distinct().collect()) >= {"PLACED", "SHIPPED", "DELIVERED", "CANCELLED"}


def test_items_are_nested_and_priced(spark):
    """Every order line has a product and a price; the mega seller is there (skew)."""
    items = g.orders_df(spark, D, CFG).where("status = 'PLACED'").select(F.explode("items").alias("i"))
    assert items.where("i.unit_price IS NULL OR i.product_id IS NULL").count() == 0
    assert items.where(F.col("i.product_id") == g.MEGA_SELLER).count() > 0


def test_payment_refunds_match_returns(spark):
    """One refund payment per return."""
    returns = g.returns_df(spark, D, CFG)
    refunds = g.payments_df(spark, D, CFG, returns).where("status = 'REFUNDED'")
    assert refunds.count() == returns.count()


def test_customers_change_between_days(spark):
    """Customers move city between days (SCD2), and the customer count stays stable."""
    a = g.customers_df(spark, date(2026, 12, 14), CFG).dropDuplicates(["customer_id"])
    b = g.customers_df(spark, D, CFG).dropDuplicates(["customer_id"])
    j = a.alias("a").join(b.alias("b"), "customer_id")
    assert j.where("a.city <> b.city").count() > 0                       # SCD2 changes
    assert b.count() > a.count() - 50                                     # new sign-ups, few closures


def test_write_day_writes_ten_datasets_and_manifest_last(spark, tmp_path):
    """write_day writes all 10 datasets in order, and the manifest's row count is right."""
    root = str(tmp_path)
    m = g.write_day(spark, D, g.make_settings(500), root)
    names = [e["dataset"] for e in m["datasets"]]
    assert names == ["orders", "payments", "shipments", "returns", "clickstream", "customers",
                     "products", "coupons", "fx_rates", "inventory"]
    saved = json.loads((tmp_path / "control/manifests/ingest_date=2026-12-15/manifest.json").read_text())
    assert saved["datasets"][0]["rows"] == spark.read.json(f"{root}/landing/orders/ingest_date=2026-12-15").count()


def test_demo_mode_is_small_and_shows_every_cdc_case(spark):
    """Demo mode: about 100 customers, duplicates, one closed account, one new customer and
    one product discontinued and launched each day."""
    cfg = g.make_settings(100, demo=True)
    day1 = g.customers_df(spark, date(2026, 12, 10), cfg)
    day2 = g.customers_df(spark, date(2026, 12, 11), cfg)
    assert 90 <= day1.dropDuplicates(["customer_id"]).count() <= 110        # about 100 customers
    assert day2.count() > day2.dropDuplicates(["customer_id"]).count()      # duplicate rows (2 on 12-11)
    ids1 = set(r[0] for r in day1.select("customer_id").collect())
    ids2 = set(r[0] for r in day2.select("customer_id").collect())
    assert ids1 - ids2 == {"C0000007"}                                       # one closed account a day
    assert len(ids2 - ids1) == 1                                             # one new customer a day
    p1 = set(r[0] for r in g.product_rows(date(2026, 12, 10), cfg))
    p2 = set(r[0] for r in g.product_rows(date(2026, 12, 11), cfg))
    assert p1 - p2 == {"P00010"} and p2 - p1 == {"P00051"}                   # discontinued + launched
