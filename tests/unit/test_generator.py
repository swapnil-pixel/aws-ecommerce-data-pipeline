"""Tests for generator/bulk_generate_spark.py at a tiny volume (runs in seconds)."""
import json
from datetime import date

from pyspark.sql import functions as F

import bulk_generate_spark as g

D = date(2026, 12, 15)
VOL = g.Volume(2_000)


def fingerprint(df):
    """Order-independent fingerprint of a DataFrame's rows."""
    cols = sorted(df.columns)
    return df.select(F.sum(F.xxhash64(*[F.to_json(F.struct(c)) for c in cols]).cast("decimal(38,0)"))).first()[0], df.count()


def test_same_day_same_data(spark):
    assert fingerprint(g.orders_df(spark, D, VOL)) == fingerprint(g.orders_df(spark, D, VOL))
    assert fingerprint(g.customers_df(spark, D, VOL)) == fingerprint(g.customers_df(spark, D, VOL))


def test_gift_wrap_appears_from_2026_12_15(spark):
    assert "gift_wrap" not in g.orders_df(spark, date(2026, 12, 14), VOL).columns
    assert "gift_wrap" in g.orders_df(spark, D, VOL).columns


def test_orders_contain_the_planted_problems(spark):
    o = g.orders_df(spark, D, g.Volume(20_000))
    assert o.count() > o.dropDuplicates().count()                       # duplicates
    assert o.where(F.col("order_id").contains("-L")).count() > 0         # late orders
    assert o.where(F.col("order_id").isNull()).count() > 0               # missing id
    assert o.where("status = 'UNKNOWN'").count() > 0                     # invalid status
    assert o.where("currency = 'XXX'").count() > 0                       # unknown currency
    assert set(r[0] for r in o.select("status").distinct().collect()) >= {"PLACED", "SHIPPED", "DELIVERED", "CANCELLED"}


def test_items_are_nested_and_priced(spark):
    items = g.orders_df(spark, D, VOL).where("status = 'PLACED'").select(F.explode("items").alias("i"))
    assert items.where("i.unit_price IS NULL OR i.product_id IS NULL").count() == 0
    assert items.where(F.col("i.product_id") == g.MEGA_SELLER).count() > 0


def test_payment_refunds_match_returns(spark):
    returns = g.returns_df(spark, D, VOL)
    refunds = g.payments_df(spark, D, VOL, returns).where("status = 'REFUNDED'")
    assert refunds.count() == returns.count()


def test_customers_change_between_days(spark):
    a = g.customers_df(spark, date(2026, 12, 14), VOL).dropDuplicates(["customer_id"])
    b = g.customers_df(spark, D, VOL).dropDuplicates(["customer_id"])
    j = a.alias("a").join(b.alias("b"), "customer_id")
    assert j.where("a.city <> b.city").count() > 0                       # SCD2 changes
    assert b.count() > a.count() - 50                                     # new sign-ups, few closures


def test_write_day_writes_ten_datasets_and_manifest_last(spark, tmp_path):
    root = str(tmp_path)
    m = g.write_day(spark, D, g.Volume(500), root, g.text_writer(spark, root))
    names = [e["dataset"] for e in m["datasets"]]
    assert names == ["orders", "payments", "shipments", "returns", "clickstream", "customers",
                     "products", "coupons", "fx_rates", "inventory"]
    saved = json.loads((tmp_path / "control/manifests/ingest_date=2026-12-15/manifest.json").read_text())
    assert saved["datasets"][0]["rows"] == spark.read.json(f"{root}/landing/orders/ingest_date=2026-12-15").count()
