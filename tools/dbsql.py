"""Run SQL on the Databricks SQL warehouse and print the result as a table.

    python3 tools/dbsql.py "SELECT * FROM ecom_dev.ops.pipeline_runs"
Uses the Databricks CLI login (profile DEFAULT) and the first SQL warehouse found.
"""
import json
import subprocess
import sys

CLI = ["databricks", "-p", "DEFAULT"]


def cli(*args, body=None):
    cmd = CLI[:1] + list(args) + CLI[1:] + ["-o", "json"]
    if body is not None:
        cmd += ["--json", json.dumps(body)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode:
        sys.exit(out.stderr.strip())
    return json.loads(out.stdout)


def run(sql: str):
    whs = cli("warehouses", "list")
    wh = (whs if isinstance(whs, list) else whs.get("warehouses", []))[0]["id"]
    r = cli("api", "post", "/api/2.0/sql/statements",
            body={"warehouse_id": wh, "statement": sql, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"})
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        r = cli("api", "get", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        sys.exit(json.dumps(r["status"], indent=1))
    cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
    rows = r.get("result", {}).get("data_array") or []
    widths = [max(len(c), *(len(str(x[i])) for x in rows)) if rows else len(c) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w) for c, w in zip(cols, widths)))
    for x in rows:
        print("  ".join(str(v).ljust(w) for v, w in zip(x, widths)))


if __name__ == "__main__":
    for statement in sys.argv[1:]:
        run(statement)
        print()
