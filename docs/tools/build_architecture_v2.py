"""Builds docs/architecture-v2.html: the modular v2 design with real tool icons.

Icons are inlined as <symbol>s, so the page has no external images:
  AWS services : official AWS Architecture Icons (icon package 07/31/2026)
  Other tools  : Simple Icons (simple-icons@16.42.0), brand colours from its data
  Delta Lake   : delta.io logo;  Unity Catalog: unitycatalog.io logo
Usage: python3 build_architecture_v2.py ICON_DIR   (ICON_DIR holds the downloads)
"""
import html, re, sys
from pathlib import Path

ICONS = Path(sys.argv[1])
OUT = Path(__file__).resolve().parent.parent / "architecture-v2.html"
AWS = ICONS / "aws/Architecture-Service-Icons_07312026"

def aws_symbol(sid, rel):
    s = (AWS / rel).read_text()
    inner = re.search(r"<svg[^>]*>(.*)</svg>", s, re.S).group(1)
    inner = re.sub(r"<title>.*?</title>", "", inner, flags=re.S)
    inner = re.sub(r'\sid="[^"]*"', "", inner)
    vb = re.search(r'viewBox="([^"]+)"', s).group(1)
    return f'<symbol id="{sid}" viewBox="{vb}">{inner}</symbol>'

def si_symbol(sid, slug, colour):
    s = (ICONS / "si" / f"{slug}.svg").read_text()
    d = re.search(r'<path d="([^"]+)"', s).group(1)
    return f'<symbol id="{sid}" viewBox="-2 -2 28 28"><path fill="{colour}" d="{d}"/></symbol>'

def file_symbol(sid, name):
    s = (ICONS / name).read_text()
    vb = re.search(r'viewBox="([^"]+)"', s).group(1)
    inner = re.search(r"<svg[^>]*>(.*)</svg>", s, re.S).group(1)
    for old in set(re.findall(r'id="([^"]+)"', inner)):
        inner = inner.replace(f'id="{old}"', f'id="{sid}-{old}"').replace(f"url(#{old})", f"url(#{sid}-{old})")
    return f'<symbol id="{sid}" viewBox="{vb}">{inner}</symbol>'


def iceberg_symbol(sid):
    s = (ICONS / "ib.svg").read_text()
    inner = re.search(r"<svg[^>]*>(.*)</svg>", s, re.S).group(1)
    return f'<symbol id="{sid}" viewBox="598 8 196 196">{inner}</symbol>'

SYMBOLS = [
    aws_symbol("s3", "Arch_Storage/48/Arch_Amazon-Simple-Storage-Service_48.svg"),
    aws_symbol("ec2", "Arch_Compute/48/Arch_Amazon-EC2_48.svg"),
    aws_symbol("cw", "Arch_Management-Tools/48/Arch_Amazon-CloudWatch_48.svg"),
    aws_symbol("sns", "Arch_Application-Integration/48/Arch_Amazon-Simple-Notification-Service_48.svg"),
    aws_symbol("iam", "Arch_Security-Identity/48/Arch_AWS-Identity-and-Access-Management_48.svg"),
    si_symbol("databricks", "databricks", "#FF3621"),
    si_symbol("airflow", "apacheairflow", "#017CEE"),
    si_symbol("spark", "apachespark", "#E25A1C"),
    si_symbol("docker", "docker", "#2496ED"),
    si_symbol("python", "python", "#3776AB"),
    si_symbol("terraform", "terraform", "#844FBA"),
    si_symbol("github", "github", "currentColor"),
    si_symbol("gha", "githubactions", "#2088FF"),
    si_symbol("pytest", "pytest", "#0A9EDC"),
    file_symbol("delta", "delta_fav.svg"),
    file_symbol("uc", "uc_fav.svg"),
]

E = html.escape
out = []

def text(x, y, s, size=12, weight=400, anchor="start", opacity=1, fill="currentColor"):
    out.append(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}" '
               f'fill="{fill}"{"" if opacity == 1 else f" opacity={chr(34)}{opacity}{chr(34)}"}>{E(s)}</text>')

def chip_w(s):
    return int(len(s) * 6.4 + 18)

def panel(x, y, w, h, num, title, icons, skills, icon_gap=84):
    out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="14" fill="var(--card)" stroke="currentColor" stroke-opacity=".28" stroke-width="1.5"/>')
    out.append(f'<rect x="{x}" y="{y}" width="{w}" height="34" rx="14" fill="var(--head)"/>')
    out.append(f'<rect x="{x}" y="{y + 20}" width="{w}" height="14" fill="var(--head)"/>')
    text(x + 16, y + 23, f"{num}  {title}", 13.5, 700)
    ix = x + 30
    for sid, label in icons:
        out.append(f'<use href="#{sid}" x="{ix}" y="{y + 46}" width="42" height="42"/>')
        text(ix + 21, y + 104, label, 11, 600, "middle")
        ix += icon_gap
    cx, cy = x + 16, y + 122
    for s in skills:
        w_ = chip_w(s)
        if cx + w_ > x + w - 12:
            cx, cy = x + 16, cy + 28
        out.append(f'<rect x="{cx}" y="{cy}" width="{w_}" height="21" rx="10.5" fill="var(--chip)" stroke="var(--chipln)"/>')
        text(cx + w_ / 2, cy + 14.5, s, 11.2, 500, "middle")
        cx += w_ + 7

def arrow(x1, y1, x2, y2, label=None, lx=None, ly=None, dashed=False, anchor="middle"):
    dash = ' stroke-dasharray="6 5"' if dashed else ""
    out.append(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="currentColor" stroke-width="1.6"{dash} marker-end="url(#ar)"/>')
    if label:
        text(lx if lx is not None else (x1 + x2) / 2, ly if ly is not None else (y1 + y2) / 2 - 6, label, 11, 500, anchor)

def poly(points, label, lx, ly):
    out.append(f'<polyline points="{" ".join(f"{a},{b}" for a, b in points)}" fill="none" stroke="currentColor" stroke-width="1.6" marker-end="url(#ar)"/>')
    text(lx, ly, label, 11, 500, "middle")

# ---- top band: platform
out.append('<rect x="20" y="16" width="1160" height="112" rx="14" fill="var(--card)" stroke="currentColor" stroke-opacity=".28" stroke-width="1.5"/>')
text(36, 40, "M0  Platform & CI/CD", 13.5, 700)
ix = 36
for sid, label in [("github", "GitHub"), ("gha", "Actions"), ("pytest", "pytest"), ("terraform", "Terraform"), ("databricks", "Asset Bundles")]:
    out.append(f'<use href="#{sid}" x="{ix}" y="50" width="40" height="40"/>')
    text(ix + 20, 106, label, 11, 600, "middle")
    ix += 78
cx, cy = 450, 52
for s_ in ["unit tests (local PySpark)", "DAG integrity tests", "Terraform: AWS side", "Asset Bundles: Databricks jobs",
           "dev + prod targets", "OIDC for AWS", "Databricks token in secrets", "deploy only if tests pass"]:
    w_ = chip_w(s_)
    if cx + w_ > 1166:
        cx, cy = 450, cy + 28
    out.append(f'<rect x="{cx}" y="{cy}" width="{w_}" height="21" rx="10.5" fill="var(--chip)" stroke="var(--chipln)"/>')
    text(cx + w_ / 2, cy + 14.5, s_, 11.2, 500, "middle")
    cx += w_ + 7
arrow(600, 128, 600, 182, "deploys every module", 610, 160, dashed=True, anchor="start")

# ---- row 1
panel(20, 186, 290, 262, "M1", "Data source: Spark bulk generator",
      [("databricks", "Databricks job"), ("spark", "PySpark"), ("python", "Python")],
      ["1M+ orders/day", "10 datasets", "nested JSON", "clickstream", "skew", "schema change", "messy data",
       "deterministic", "run by Airflow"], icon_gap=84)
panel(380, 186, 400, 262, "M2", "Storage: S3 landing + Unity Catalog",
      [("s3", "S3 landing"), ("uc", "Unity Catalog"), ("delta", "Delta Lake")],
      ["raw files in your S3", "bronze → silver → gold", "managed Delta tables", "time travel", "OPTIMIZE · VACUUM", "liquid clustering"],
      icon_gap=96)
panel(850, 186, 330, 262, "M3", "Processing (Databricks serverless)",
      [("databricks", "Jobs"), ("spark", "PySpark"), ("python", "Python")],
      ["Auto Loader", "explode nested JSON", "validate · dedupe", "multi-table joins", "point-in-time joins",
       "window functions", "sessionization", "md5 CDC → I/U/D", "MERGE · SCD1 · SCD2", "skew handling"])

# ---- row 2
panel(20, 512, 290, 214, "M6", "Quality & observability",
      [("databricks", "DQ checks"), ("cw", "CloudWatch"), ("sns", "SNS")],
      ["rules + quarantine", "reconciliation", "referential checks", "audit table", "email / Slack alerts"])
panel(380, 512, 400, 214, "M5", "Serving & analytics",
      [("databricks", "SQL warehouse"), ("databricks", "AI/BI dashboard")],
      ["gold marts in Spark SQL", "customer 360 · RFM · cohorts", "funnel conversion", "delivery SLA", "net revenue in INR"],
      icon_gap=120)
panel(850, 512, 330, 214, "M4", "Orchestration",
      [("airflow", "Airflow"), ("docker", "Docker"), ("ec2", "EC2")],
      ["S3 sensor", "DatabricksRunNowOperator", "pipeline DAG", "backfill", "retries"])

# ---- bottom band: governance
out.append('<rect x="20" y="786" width="1160" height="92" rx="14" fill="var(--card)" stroke="currentColor" stroke-opacity=".28" stroke-width="1.5"/>')
text(36, 810, "M7  Governance & security  (applies to every module)", 13.5, 700)
out.append('<use href="#uc" x="36" y="822" width="40" height="40"/>')
text(84, 846, "Unity Catalog", 11, 600)
out.append('<use href="#iam" x="190" y="822" width="40" height="40"/>')
text(238, 846, "IAM", 11, 600)
cx = 300
for s_ in ["grants per catalog / schema", "column masks: email, phone", "lineage", "IAM role for S3 access", "no keys in code"]:
    w_ = chip_w(s_)
    out.append(f'<rect x="{cx}" y="832" width="{w_}" height="21" rx="10.5" fill="var(--chip)" stroke="var(--chipln)"/>')
    text(cx + w_ / 2, 846.5, s_, 11.2, 500, "middle")
    cx += w_ + 8

# ---- data-flow arrows
arrow(310, 300, 376, 300, "writes raw/", 343, 292)
arrow(780, 282, 846, 282, "Auto Loader", 813, 274)
arrow(850, 334, 784, 334, "writes Delta", 817, 326)
arrow(580, 448, 580, 508, "queries gold", 590, 482, anchor="start")
arrow(1015, 512, 1015, 452, "triggers jobs (REST API)", 1025, 486, anchor="start")
poly([(1015, 726), (1015, 758), (165, 758), (165, 730)], "run status · DQ results · failures → alerts", 590, 752)

svg = (f'<svg class="arch" viewBox="0 0 1200 894" role="img" aria-label="Modular v2 architecture with eight modules: '
       'M0 platform and CI/CD deploys everything; M1 a Spark bulk generator (a Databricks job started by Airflow) writes raw files to M2 storage; '
       'M3 processing on Databricks serverless reads the S3 landing files with Auto Loader and writes Unity Catalog Delta tables; M5 serving queries the gold layer; M4 Airflow triggers the Databricks jobs; '
       'M6 quality and observability receives run status and raises alarms; M7 governance applies to every module.">'
       '<defs><marker id="ar" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
       '<path d="M0,0 L10,5 L0,10 z" fill="currentColor"/></marker>' + "".join(SYMBOLS) + '</defs>'
       '<g font-family="Inter, system-ui, sans-serif" fill="currentColor">' + "\n".join(out) + '</g></svg>')

page = (Path(__file__).resolve().parent / "architecture_v2_template.html").read_text().replace("__SVG__", svg)
OUT.write_text(page)
print("wrote", OUT, len(page) // 1024, "KB")
