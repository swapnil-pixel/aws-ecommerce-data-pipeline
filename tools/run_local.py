"""Run pipeline tasks on your laptop against locally generated files (Delta tables in a local folder).

    python tools/run_local.py --landing-root ./local_landing --ingest-date 2026-12-10 --tasks ingest,silver
Environment: ECOM_WAREHOUSE (table folder), ECOM_STATE (checkpoints). Needs Java 17 + pyspark + delta-spark.
"""
import argparse
import importlib
import os
import sys
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src", "ecom"))

from common import Ctx, get_spark  # noqa: E402

TASKS = ["ingest", "silver", "cdc", "gold", "marts", "dq"]

p = argparse.ArgumentParser()
p.add_argument("--landing-root", required=True)
p.add_argument("--ingest-date", required=True, help="one date, or several separated by commas")
p.add_argument("--tasks", default=",".join(TASKS))
p.add_argument("--allow-mass-delete", default="false")
a = p.parse_args()

spark = get_spark()
spark.sparkContext.setLogLevel("ERROR")
landing = "file:" + os.path.abspath(a.landing_root)
for ds in a.ingest_date.split(","):
    run_id = f"local-{ds}-{uuid.uuid4().hex[:6]}"
    for task in a.tasks.split(","):
        print(f"\n===== {ds} {task} =====")
        ctx = Ctx(spark, "spark_catalog", landing, ds, run_id,
                  {"local_state": os.environ.get("ECOM_STATE", "/tmp/ecom_state"), "allow_mass_delete": a.allow_mass_delete})
        importlib.import_module(task).run(ctx)
