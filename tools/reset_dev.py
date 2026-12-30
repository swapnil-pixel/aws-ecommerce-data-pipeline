"""Start the dev environment again from zero: delete ALL pipeline data, keep the set-up.

    python3 tools/reset_dev.py --catalog ecom_dev --bucket ecom-landing-dev-4821

DELETES
    1. every table in <catalog>.bronze, .silver, .gold, .ops   (DROP TABLE; UNDROP works for 7 days)
    2. everything inside the volume <catalog>.ops.checkpoints   (Auto Loader's memory of loaded files)
    3. s3://<bucket>/landing/ and s3://<bucket>/control/        (raw files and manifests; cannot be undone)
KEEPS
    the bucket, IAM role, catalog, schemas, the checkpoints volume itself, the Databricks jobs

Why all three together: if only the tables are dropped, Auto Loader's checkpoint still says
"already loaded" and bronze stays empty. If only the checkpoint is deleted, every file is
loaded a second time and bronze has duplicates.

Needs the Databricks CLI (logged in, profile DEFAULT) and the AWS CLI (aws login).
Refuses any catalog that does not end in _dev.
"""
import argparse
import json
import subprocess
import sys

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from dbsql import query  # noqa: E402

SCHEMAS = ["bronze", "silver", "gold", "ops"]


def run(cmd: list) -> str:
    """Run a command line tool (databricks / aws), print it, stop if it fails, return its output."""
    print("  $ " + " ".join(cmd))
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode:
        sys.exit(out.stderr.strip())
    return out.stdout


def main() -> None:
    """List what will be deleted, ask for confirmation, then delete it in 3 steps."""
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--bucket", required=True)
    p.add_argument("--yes", action="store_true", help="do not ask for confirmation")
    a = p.parse_args()
    if not a.catalog.endswith("_dev"):
        sys.exit(f"Refusing: {a.catalog} is not a _dev catalog.")

    # what will be deleted
    tables = []
    for schema in SCHEMAS:
        for row in query(f"SHOW TABLES IN {a.catalog}.{schema}"):
            tables.append(f"{a.catalog}.{schema}.{row[1]}")
    volume = f"dbfs:/Volumes/{a.catalog}/ops/checkpoints"
    text = run(["databricks", "fs", "ls", volume, "-o", "json"])
    listing = json.loads(text[text.find("["):] or "[]")       # skip any tip line the CLI prints first
    folders = []
    for item in listing:
        folders.append(item["name"] if isinstance(item, dict) else str(item))
    print(f"\nWill DROP {len(tables)} tables, empty {len(folders)} checkpoint folders, and delete "
          f"s3://{a.bucket}/landing/ and s3://{a.bucket}/control/.")
    if not a.yes:
        typed = input(f"Type the catalog name ({a.catalog}) to continue: ")
        if typed.strip() != a.catalog:
            sys.exit("Stopped: nothing was deleted.")

    # 1. tables
    for table in tables:
        query(f"DROP TABLE IF EXISTS {table}")
        print(f"  dropped {table}")
    # 2. checkpoints
    for name in folders:
        run(["databricks", "fs", "rm", "-r", f"{volume}/{name.strip('/')}"])
    # 3. raw files and manifests
    run(["aws", "s3", "rm", f"s3://{a.bucket}/landing/", "--recursive", "--only-show-errors"])
    run(["aws", "s3", "rm", f"s3://{a.bucket}/control/", "--recursive", "--only-show-errors"])
    print("\nReset done. Next: run the generator job, then the pipeline for each day, oldest first.")


if __name__ == "__main__":
    main()
