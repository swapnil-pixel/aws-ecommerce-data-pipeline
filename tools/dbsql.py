"""Run SQL on the Databricks SQL warehouse and print the result as a table.

    python3 tools/dbsql.py "SELECT * FROM ecom_dev.ops.pipeline_runs"
    python3 tools/dbsql.py "SQL 1" "SQL 2"          (several statements, one after another)
Uses the Databricks CLI login (profile DEFAULT) and the first SQL warehouse found.
Other scripts can `from dbsql import query` to get the rows back instead.
"""
import json
import subprocess
import sys


def cli(*args, body=None):
    """Call the Databricks CLI and return its JSON answer."""
    cmd = ["databricks"] + list(args) + ["-p", "DEFAULT", "-o", "json"]
    if body is not None:
        cmd += ["--json", json.dumps(body)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode:
        sys.exit(out.stderr.strip())
    return json.loads(out.stdout)


def execute(sql: str) -> dict:
    """Send one statement to the first SQL warehouse and wait for the answer."""
    warehouses = cli("warehouses", "list")
    if isinstance(warehouses, dict):
        warehouses = warehouses.get("warehouses", [])
    warehouse_id = warehouses[0]["id"]
    r = cli("api", "post", "/api/2.0/sql/statements",
            body={"warehouse_id": warehouse_id, "statement": sql, "wait_timeout": "50s",
                  "on_wait_timeout": "CONTINUE"})
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        r = cli("api", "get", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        sys.exit(json.dumps(r["status"], indent=1))
    return r


def query(sql: str) -> list:
    """The result rows (lists of text values)."""
    return execute(sql).get("result", {}).get("data_array") or []


def show(sql: str) -> None:
    """Print the result as a simple table."""
    r = execute(sql)
    columns = []
    for c in r["manifest"]["schema"]["columns"]:
        columns.append(c["name"])
    rows = r.get("result", {}).get("data_array") or []
    widths = []
    for i, name in enumerate(columns):
        width = len(name)
        for row in rows:
            width = max(width, len(str(row[i])))
        widths.append(width)
    print("  ".join(name.ljust(w) for name, w in zip(columns, widths)))
    for row in rows:
        print("  ".join(str(v).ljust(w) for v, w in zip(row, widths)))


if __name__ == "__main__":
    for statement in sys.argv[1:]:
        show(statement)
        print()
