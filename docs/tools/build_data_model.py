"""Builds the v2 data model outputs from data_model.py:
    docs/data_model/ecom_v2.dbml   open at https://dbdiagram.io (paste) for an interactive ER diagram
    docs/data-model-v2.html        relationship diagram + key, CDC and column reference
Run: python3 build_data_model.py
"""
import html
import json
import re
from pathlib import Path

import data_model as dm

HERE = Path(__file__).resolve().parent
DOCS = HERE.parent
E = html.escape
ALL = {**dm.GOLD, **dm.MARTS}


# ----------------------------------------------------------------------------- DBML
def silver_columns() -> dict:
    out = {}
    for line in (DOCS / "data_model" / "catalog_columns_2026-12-30.txt").read_text().splitlines()[1:]:
        m = re.match(r"(\w+)\s+(\w+)\s+(.*)$", line.strip())
        if m and m[1] == "silver":
            out[m[2]] = [tuple(x.strip().split(":")) for x in m[3].split(",")]
    return out


def q(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def dbml() -> str:
    lines = ["// E-commerce data platform v2 - data model (Databricks Unity Catalog, catalog ecom_dev)",
             "// Open https://dbdiagram.io/d , paste this file into the left panel, and the diagram appears.",
             "// Unity Catalog does not enforce PK/FK: the pipeline guarantees them and the DQ task checks them.", "",
             "Project ecom_v2 {", "  database_type: 'Databricks'",
             "  Note: 'Gold layer = star schema (dims + facts + marts). Silver = one partition per delivery day (ingest_date).'",
             "}", ""]
    # a link column must be filled unless it is optional: say so, or dbdiagram warns that ">" needs NOT NULL
    # (the parent side of a link is always filled too, e.g. dim_customer.customer_id)
    required = {(src, c) for src, sc, dst, dc, kind, note in dm.REFS for c in sc
                if (src, c) not in dm.OPTIONAL_LINKS}
    required |= {(dst, c) for src, sc, dst, dc, kind, note in dm.REFS for c in dc}
    colors = {"dim": "#2F6F5E", "fact": "#1F4E79", "mart": "#8A5A1F", "silver": "#5B6672"}
    for name, t in ALL.items():
        kind = "dim" if name.startswith("dim_") else "fact" if name.startswith("fact_") else "mart"
        lines.append(f"Table gold.{name} [headercolor: {colors[kind]}] {{")
        single = len(t["pk"]) == 1
        for col in t["cols"]:
            attrs = []
            if single and col["name"] in t["pk"]:
                attrs.append("pk")
            elif col["name"] in t["pk"] or (name, col["name"]) in required:
                attrs.append("not null")
            roles = [r for r in col["roles"] if r != "PK"]
            note = " ".join(f"[{r}]" for r in roles) + (" " if roles and col["note"] else "") + col["note"]
            if note:
                attrs.append("note: " + q(note))
            lines.append(f"  {col['name']} {col['type']}" + (f" [{', '.join(attrs)}]" if attrs else ""))
        idx = []
        if not single:
            idx.append(f"    ({', '.join(t['pk'])}) [pk]")
        for u in t.get("unique", []):
            idx.append(f"    ({', '.join(u)}) [unique]" if len(u) > 1 else f"    {u[0]} [unique]")
        if idx:
            lines += ["", "  indexes {", *idx, "  }"]
        note = f"{t['kind']}. Grain: {t['grain']}. Write: {t['write']}."
        if t.get("cdc"):
            note += f" CDC: {t['cdc']}."
        if t.get("cluster"):
            note += f" Clustered by {t['cluster']}."
        lines += [f"  Note: {q(note)}", "}", ""]

    scols = silver_columns()
    for name, key, dedupe, feeds in dm.SILVER:
        lines.append(f"Table silver.{name} [headercolor: {colors['silver']}] {{")
        cols = sorted(scols.get(name, []), key=lambda x: (x[0] not in key, key.index(x[0]) if x[0] in key else 0))
        for cname, ctype in cols:
            attrs = ["not null"] if cname in key else []
            lines.append(f"  {cname} {ctype}" + (f" [{', '.join(attrs)}]" if attrs else ""))
        if key:
            lines += ["", "  indexes {", f"    ({', '.join(key)}) [pk]", "  }"]
        lines += [f"  Note: {q(f'Key per delivery day: {dedupe}. Feeds {feeds}. Written with replaceWhere ingest_date.')}", "}", ""]

    lines += ["// ---------------- relationships",
              "//  >   many-to-one, every row has a parent        >?  many-to-one, the link may be empty",
              "//  <   one-to-many                                <>  many-to-many (shared id, no unique parent row)",
              "//  a trailing ? on any of them = the link may be empty"]
    for src, scols_, dst, dcols, kind, note in dm.REFS:
        a = f"gold.{src}.{scols_[0]}" if len(scols_) == 1 else f"gold.{src}.({', '.join(scols_)})"
        b = f"gold.{dst}.{dcols[0]}" if len(dcols) == 1 else f"gold.{dst}.({', '.join(dcols)})"
        unique_src = ALL[src]["pk"] == scols_ or scols_ in [list(u) for u in ALL[src].get("unique", [])]
        if kind == "fk":
            op = ">"
            comment = ""
        elif kind == "dd":   # order_id repeats on the line table: an order has many lines
            op = "<>"
            comment = "  // degenerate dimension: the same order_id, many lines per order"
        else:                # customer_id repeats in dim_customer: one row per SCD2 version
            op = "<" if unique_src else "<>"
            comment = "  // business key: one customer_id has many versions; join on is_current = true"
        if (src, scols_[0]) in dm.OPTIONAL_LINKS:
            op += "?"      # the child's link column may be empty
        lines.append(f"Ref: {a} {op} {b}{comment}")
    lines.append("Ref: silver.order_items.(ingest_date, order_id) > silver.orders.(ingest_date, order_id)")
    lines.append("")
    groups = {"gold_dimensions": [n for n in dm.GOLD if n.startswith("dim_")],
              "gold_facts": [n for n in dm.GOLD if n.startswith("fact_")],
              "gold_marts": list(dm.MARTS), "silver": [s[0] for s in dm.SILVER]}
    for g, members in groups.items():
        schema = "silver" if g == "silver" else "gold"
        lines += [f"TableGroup {g} {{", *[f"  {schema}.{m}" for m in members], "}", ""]
    return "\n".join(lines)


# ----------------------------------------------------------------------------- diagram (SVG)
ROW, HEAD = 22, 44
BOXES = {  # name: (x, y, width, [(column, badges)])
    "dim_customer": (24, 80, 260, [("customer_sk", "PK SK"), ("customer_id", "BK"), ("record_hash", "CDC"),
                                   ("type1_hash", "CDC"), ("effective_from", "SCD"), ("effective_to", "SCD"),
                                   ("is_current", "SCD"), ("is_deleted", "SCD")]),
    "dim_date": (24, 360, 260, [("date_key", "PK"), ("date", "")]),
    "dim_warehouse": (24, 1030, 260, [("warehouse_id", "PK BK"), ("warehouse_city", "")]),
    "fact_order_item": (424, 80, 330, [("customer_sk", "FK"), ("coupon_code", "FK"), ("product_id", "FK"),
                                       ("date_key", "FK"), ("order_id", "PK DD"), ("line_no", "PK"),
                                       ("updated_at", "CDC"), ("net_amount_inr", "")]),
    "fact_return": (424, 336, 330, [("return_id", "PK"), ("order_id", "FK"), ("line_no", "FK"),
                                    ("product_id", "FK"), ("date_key", "FK")]),
    "fact_payment": (424, 526, 330, [("payment_id", "PK"), ("order_id", "DD"), ("date_key", "FK"), ("event_ts", "CDC")]),
    "fact_web_session": (424, 694, 330, [("session_id", "PK"), ("order_id", "DD"), ("customer_id", "BK"),
                                         ("date_key", "FK")]),
    "fact_shipment": (424, 862, 330, [("shipment_id", "PK"), ("order_id", "DD"), ("warehouse_id", "FK")]),
    "fact_inventory_daily": (424, 1008, 330, [("snapshot_date", "PK"), ("warehouse_id", "PK FK"),
                                              ("product_id", "PK FK"), ("date_key", "FK")]),
    "dim_coupon": (894, 102, 282, [("coupon_code", "PK BK"), ("valid_from", ""), ("valid_to", "")]),
    "dim_product": (894, 244, 282, [("product_id", "PK BK"), ("category", ""), ("record_hash", "CDC"),
                                    ("is_deleted", "SCD")]),
}
SUBTITLE = {"dim_customer": "SCD Type 2 dimension", "dim_product": "SCD Type 1 dimension", "dim_date": "Static dimension",
            "dim_coupon": "Type 1 dimension", "dim_warehouse": "Type 1 dimension", "fact_order_item": "Transaction fact · one order line",
            "fact_return": "Event fact · one returned line", "fact_payment": "Event fact · one payment attempt",
            "fact_shipment": "Accumulating snapshot fact", "fact_web_session": "Derived fact · one web visit",
            "fact_inventory_daily": "Periodic snapshot fact"}
BADGE = {"PK": "pk", "SK": "sk", "BK": "bk", "FK": "fk", "DD": "dd", "CDC": "cdc", "SCD": "scd"}


def row_y(box: str, col: str) -> int:
    x, y, w, rows = BOXES[box]
    i = [r[0] for r in rows].index(col)
    return y + HEAD + ROW * i + ROW // 2


def col_type(box: str, col: str) -> str:
    return next(c["type"] for c in ALL[box]["cols"] if c["name"] == col)


def svg() -> str:
    o = []
    t = lambda x, y, s, size=12.5, weight=400, anchor="start", fill="var(--ink)", extra="": o.append(
        f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}" fill="{fill}"{extra}>{E(s)}</text>')
    for name, (x, y, w, rows) in BOXES.items():
        kind = "dim" if name.startswith("dim_") else "fact"
        h = HEAD + ROW * len(rows) + 8
        o.append(f'<g data-table="{name}"><rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="var(--card)" '
                 f'stroke="var(--{kind}ln)" stroke-width="1.6"/>')
        o.append(f'<path d="M{x} {y + 10} a10 10 0 0 1 10 -10 h{w - 20} a10 10 0 0 1 10 10 v{HEAD - 14} h{-w} z" fill="var(--{kind}bg)"/>')
        t(x + 12, y + 20, name, 14, 700)
        t(x + 12, y + 36, SUBTITLE[name], 10.8, 400, fill="var(--mute)")
        for i, (col, badges) in enumerate(rows):
            cy = y + HEAD + ROW * i + ROW // 2
            if i % 2:
                o.append(f'<rect x="{x + 1}" y="{cy - ROW // 2}" width="{w - 2}" height="{ROW}" fill="var(--zebra)"/>')
            bx = x + 10
            for b in badges.split():
                o.append(f'<rect x="{bx}" y="{cy - 8}" width="28" height="16" rx="4" fill="var(--{BADGE[b]})"/>')
                t(bx + 14, cy + 4, b, 9.5, 700, "middle", "#fff")
                bx += 31
            t(x + 74, cy + 4.5, col, 12.5, 600 if "PK" in badges else 400)
            t(x + w - 10, cy + 4.5, col_type(name, col), 11, 400, "end", "var(--mute)")
        o.append("</g>")

    def foot(px, py, d):        # crow's foot (many) at a box edge; d = direction the line leaves the box
        o.append(f'<path d="M{px + d * 11} {py} L{px} {py - 6} M{px + d * 11} {py} L{px} {py} M{px + d * 11} {py} L{px} {py + 6}" '
                 f'stroke="var(--edge)" stroke-width="1.4" fill="none"/>')

    def bar(px, py, d):         # one (|) near the target edge; d = direction from the box outward
        o.append(f'<path d="M{px + d * 9} {py - 6} V{py + 6}" stroke="var(--edge)" stroke-width="1.6"/>')

    def path(points, dashed=False, accent=False):
        stroke = "var(--accent)" if accent else "var(--edge)"
        dash = ' stroke-dasharray="5 4"' if dashed else ""
        o.append(f'<polyline points="{" ".join(f"{a},{b}" for a, b in points)}" fill="none" stroke="{stroke}" '
                 f'stroke-width="{1.8 if accent else 1.4}"{dash}/>')

    L, CL, CR, R = 284, 424, 754, 894     # left box edge, centre left/right edges, right box edge
    # customer_sk: point in time (straight, accent)
    y1 = row_y("fact_order_item", "customer_sk")
    path([(CL, y1), (L, y1)], accent=True); foot(CL, y1, -1); bar(L, y1, 1)
    t(354, y1 - 7, "as of order time", 11, 600, "middle", "var(--accent)")
    # fact -> fact on order_id (left inner lanes, nested)
    top = row_y("fact_order_item", "order_id")
    pair = (row_y("fact_order_item", "order_id") + row_y("fact_order_item", "line_no")) // 2
    o.append(f'<path d="M{CL - 6} {top} V{row_y("fact_order_item", "line_no")}" stroke="var(--edge)" stroke-width="2"/>')
    rr = (row_y("fact_return", "order_id") + row_y("fact_return", "line_no")) // 2
    o.append(f'<path d="M{CL - 6} {row_y("fact_return", "order_id")} V{row_y("fact_return", "line_no")}" stroke="var(--edge)" stroke-width="2"/>')
    path([(CL - 6, rr), (404, rr), (404, pair), (CL - 6, pair)]); foot(CL - 6, rr, -1); bar(CL - 6, pair, -1)
    for box, lane in (("fact_payment", 392), ("fact_web_session", 380), ("fact_shipment", 368)):
        yy = row_y(box, "order_id")
        path([(CL, yy), (lane, yy), (lane, top), (CL - 6, top)], dashed=True)
    t(418, top - 9, "same order_id", 10.5, 600, "end", "var(--mute)")
    # right side: coupon straight, product lanes outer, warehouse lanes inner (no crossings)
    yk = row_y("fact_order_item", "coupon_code")
    path([(CR, yk), (R, yk)]); foot(CR, yk, 1); bar(R, yk, -1)
    yp = row_y("dim_product", "product_id")
    for box, col, lane in (("fact_order_item", "product_id", 830), ("fact_return", "product_id", 850),
                           ("fact_inventory_daily", "product_id", 870)):
        yy = row_y(box, col)
        path([(CR, yy), (lane, yy), (lane, yp), (R, yp)]); foot(CR, yy, 1)
    bar(R, yp, -1)
    # warehouse on the left: inventory straight across, shipment via its own lane
    yw = row_y("dim_warehouse", "warehouse_id")
    yi = row_y("fact_inventory_daily", "warehouse_id")
    path([(CL, yi), (L, yi)]); foot(CL, yi, -1)
    ysh = row_y("fact_shipment", "warehouse_id")
    path([(CL, ysh), (340, ysh), (340, yw), (L, yw)]); foot(CL, ysh, -1)
    bar(L, yw, 1)
    t(24, 1150, "fact_web_session.customer_id and mart_customer_360.customer_id are", 11, 400, fill="var(--mute)")
    t(24, 1166, "business keys of dim_customer (current version): lines left out.", 11, 400, fill="var(--mute)")
    # date note
    t(24, 478, "date_key in every fact (and mart_daily_sales)", 11, 600, fill="var(--fk)")
    t(24, 494, "points to dim_date.date_key: lines left out", 11, 400, fill="var(--mute)")
    t(24, 510, "to keep the picture readable.", 11, 400, fill="var(--mute)")

    body = "\n".join(o)
    return (f'<svg class="erd" viewBox="0 0 1200 1190" role="img" aria-label="Gold star schema: fact_order_item at the centre '
            f'links to dim_customer by customer_sk (the version valid at order time), to dim_product, dim_coupon and dim_date; '
            f'returns, payments, shipments and web sessions link back to the order; inventory and shipments link to warehouses.">'
            f'<g font-family="Inter, system-ui, sans-serif">'
            f'<text x="24" y="36" font-size="17" font-weight="700" fill="var(--ink)">Every order line points to the customer version valid at order time</text>'
            f'<text x="24" y="58" font-size="12.5" fill="var(--mute)">Crow\'s foot = many side, bar = one side · dashed = linked by the shared order_id (degenerate dimension)</text>'
            f'{body}</g></svg>')


# ----------------------------------------------------------------------------- page
def badges_html(roles) -> str:
    return "".join(f'<span class="b {BADGE.get(r, "t" + r.lower())}">{E(r)}</span>' for r in roles)


def page() -> str:
    key_rows = []
    for name, tb in ALL.items():
        fks = [f"{'(' + ', '.join(s) + ')' if len(s) > 1 else s[0]} → {d}" for src, s, d, dc, k, n in dm.REFS if src == name]
        pk = ", ".join(tb["pk"])
        key_rows.append(
            f"<tr><td><b>{E(name)}</b><div class=small>{E(tb['kind'])}</div></td><td>{E(tb['grain'])}</td>"
            f"<td><code>{E(pk)}</code>{'<div class=small>composite</div>' if len(tb['pk']) > 1 else ''}</td>"
            f"<td>{'<br>'.join(E(f) for f in fks) or '—'}</td>"
            f"<td>{E(tb.get('cdc', '—'))}</td><td>{E(tb['write'])}</td></tr>")
    cards = []
    for name, tb in ALL.items():
        rows = "".join(f"<tr><td>{badges_html(cl['roles'])}</td><td><code>{E(cl['name'])}</code></td><td class=ty>{E(cl['type'])}</td>"
                       f"<td>{E(cl['note'])}</td></tr>" for cl in tb["cols"])
        cards.append(f"<details><summary><b>{E(name)}</b> <span class=small>{E(tb['kind'])} · {len(tb['cols'])} columns · "
                     f"grain: {E(tb['grain'])}</span></summary><table class=cols><tr><th>Role</th><th>Column</th><th>Type</th>"
                     f"<th>Meaning</th></tr>{rows}</table></details>")
    silver_rows = "".join(f"<tr><td><b>silver.{E(n)}</b></td><td><code>{E(', '.join(k)) or '—'}</code></td><td>{E(d)}</td><td>{E(f)}</td></tr>"
                          for n, k, d, f in dm.SILVER)
    ops_rows = "".join(f"<tr><td><b>ops.{E(n)}</b></td><td><code>{E(k)}</code></td><td>{E(d)}</td></tr>" for n, k, d in dm.OPS)
    dbml_text = (DOCS / "data_model" / "ecom_v2.dbml").read_text()
    legend = [("PK", "pk", "Primary key: unique per row (several columns = composite key)"),
              ("SK", "sk", "Surrogate key: made by the warehouse (hash), not by the source"),
              ("BK", "bk", "Business key: the source system's id"),
              ("FK", "fk", "Foreign key: points to another table's key"),
              ("DD", "dd", "Degenerate dimension: an id kept on a fact, with no table of its own (order_id)"),
              ("CDC", "cdc", "Change detection: hash or timestamp used to find what changed"),
              ("SCD", "scd", "History management (versions, validity dates, soft delete)")]
    legend_html = "".join(f'<div class=lg><span class="b {c}">{k}</span>{E(t)}</div>' for k, c, t in legend)
    tpl = (HERE / "data_model_template.html").read_text()
    return (tpl.replace("__SVG__", svg()).replace("__LEGEND__", legend_html).replace("__KEYROWS__", "".join(key_rows))
               .replace("__CARDS__", "".join(cards)).replace("__SILVER__", silver_rows).replace("__OPS__", ops_rows)
               .replace("__DBML__", E(dbml_text)))


if __name__ == "__main__":
    (DOCS / "data_model" / "ecom_v2.dbml").write_text(dbml())
    (DOCS / "data-model-v2.html").write_text(page())
    print("wrote docs/data_model/ecom_v2.dbml and docs/data-model-v2.html")
