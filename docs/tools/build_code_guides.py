"""Build one HTML guide page per Python file of the v2 project: docs/code-guides/<name>.html

    python3 docs/tools/build_code_guides.py [links.json]

Page content (purpose, steps, worked examples) lives in code_guides_content.py.
The function cards are read from the code itself (name, docstring, source), so they
always match the code. Example rows come from docs/code-guides/sample_data.json
(real rows of the 100-order demo run, made by extract_guide_samples.py).
links.json (optional) maps page id -> published URL, for the links between pages.
"""
import ast
import html
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
OUT = ROOT / "docs" / "code-guides"
sys.path.insert(0, str(HERE))
import code_guides_content as content  # noqa: E402

E = html.escape
SAMPLES = json.loads((OUT / "sample_data.json").read_text())
LINKS = json.loads(Path(sys.argv[1]).read_text()) if len(sys.argv) > 1 else {}

STRIP = [("generator", "Generator"), ("s3", "S3 landing"), ("ingest", "1 ingest"), ("silver", "2 silver"),
         ("cdc", "3 cdc"), ("gold", "4 gold"), ("marts", "5 marts"), ("dq", "6 dq")]


def cell(v):
    """Format one value for a table. Marks: '§n ' new (teal), '§c ' changed (yellow),
    '§d ' removed (red), '§k ' key (bold)."""
    cls = ""
    if isinstance(v, str) and v.startswith("§") and v[2:3] == " ":
        cls, v = {"n": "n", "c": "c", "d": "d", "k": "k"}[v[1]], v[3:]
    if v is None:
        text = "NULL"
        cls = cls or "null"
    else:
        text = str(v)
        m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(\.000)?Z", text)
        if m:
            text = m[1] + " " + m[2]
        if re.fullmatch(r"[0-9a-f]{32}", text):
            text = text[:8] + "…"
    return f'<td class="{cls}">{E(text)}</td>' if cls else f"<td>{E(text)}</td>"


def table(spec):
    """spec: {"sample": key} or {"cols": [...], "rows": [[...]]}; optional "pick" (columns to show),
    "mark" (function(row_dict) -> {col: mark}), "caption"."""
    if "sample" in spec:
        s = SAMPLES[spec["sample"]]
        cols, rows = s["cols"], s["rows"]
    else:
        cols, rows = spec["cols"], spec["rows"]
    if spec.get("where"):
        rows = [r for r in rows if spec["where"](dict(zip(cols, r)))]
    if spec.get("limit"):
        rows = rows[:spec["limit"]]
    pick = spec.get("pick", cols)
    body = []
    for r in rows:
        d = dict(zip(cols, r))
        marks = spec["mark"](d) if spec.get("mark") else {}
        tds = []
        for c in pick:
            v = d.get(c)
            if c in marks and v is not None:
                v = "§" + marks[c] + " " + str(v)
            elif c in marks:
                v = "§" + marks[c] + " NULL"
            tds.append(cell(v))
        body.append("<tr>" + "".join(tds) + "</tr>")
    head = "".join(f"<th>{E(c)}</th>" for c in pick)
    cap = f'<p class="cap">{E(spec["caption"])}</p>' if spec.get("caption") else ""
    return f'{cap}<div class="scroll"><table><thead><tr>{head}</tr></thead><tbody>{"".join(body)}</tbody></table></div>'


def code(text, lang="python", copy=False):
    btn = '<button class="copy" type="button">Copy</button>' if copy else ""
    return f'<div class="code">{btn}<pre><code class="language-{lang}">{E(text.strip(chr(10)))}</code></pre></div>'


def rich(text):
    """Small markup for prose: `code`, **bold**."""
    t = E(text)
    t = re.sub(r"`([^`]+)`", r"<code>\1</code>", t)
    t = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", t)
    return t


def functions(path):
    """Every function in the file: name, signature, docstring and source."""
    src = (ROOT / path).read_text()
    tree = ast.parse(src)
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            seg = ast.get_source_segment(src, node)
            first = seg.split(":\n")[0].replace("\n", " ")
            sig = re.sub(r"\s+", " ", first[4:]) if first.startswith("def ") else node.name
            out.append({"name": node.name, "sig": sig, "doc": ast.get_docstring(node) or "",
                        "src": seg, "line": node.lineno})
    out.sort(key=lambda f: f["line"])
    return out


def strip_html(page):
    cur = page.get("stage")
    chips = []
    for i, (key, label) in enumerate(STRIP):
        cls = "chip on" if key == cur or (cur == "all") else "chip"
        if cur == "all":
            cls = "chip uses"
        chips.append(f'<span class="{cls}">{E(label)}</span>')
        if i < len(STRIP) - 1:
            chips.append('<span class="arr">→</span>')
    note = f'<p class="stripnote">{rich(page["where"])}</p>'
    return f'<div class="strip">{"".join(chips)}</div>{note}'


def doc_title(page):
    """Browser-tab and artifact title: the file name, e.g. "cdc.py code guide"."""
    return Path(page["file"]).name + " code guide"


def render(page_id, page, order):
    fns = functions(page["file"])
    fx = page.get("fn_examples", {})
    sections = [("io", "In and out"), ("steps", "Step by step"), ("examples", "Worked examples"),
                ("functions", "Every function")]
    if page.get("checks"):
        sections.insert(3, ("checks", "Checks"))
    if page.get("try"):
        sections.append(("try", "Try it"))
    nav = "".join(f'<a href="#{k}">{E(v)}</a>' for k, v in sections)

    facts = "".join(f'<div class="fact"><span>{E(k)}</span><b>{rich(v)}</b></div>' for k, v in page["facts"])
    io_in = "".join(f"<li>{rich(x)}</li>" for x in page["inputs"])
    io_out = "".join(f"<li>{rich(x)}</li>" for x in page["outputs"])
    steps = "".join(f'<li><div class="num">{i}</div><div><h3>{rich(t)}</h3><p>{rich(d)}</p></div></li>'
                    for i, (t, d) in enumerate(page["steps"], 1))

    ex_html = []
    for ex in page["examples"]:
        parts = [f'<h3>{rich(ex["title"])}</h3>']
        if ex.get("text"):
            parts.append(f'<p>{rich(ex["text"])}</p>')
        for block in ex.get("blocks", []):
            if "code" in block:
                parts.append(code(block["code"], block.get("lang", "python")))
            elif "flow" in block:
                parts.append('<div class="flow">' + '<span class="arr">→</span>'.join(
                    f'<div class="box"><b>{rich(a)}</b><span>{rich(b)}</span></div>' for a, b in block["flow"]) + "</div>")
            elif "note" in block:
                parts.append(f'<p class="note">{rich(block["note"])}</p>')
            else:
                parts.append(table(block))
        if ex.get("after"):
            parts.append(f'<p>{rich(ex["after"])}</p>')
        ex_html.append(f'<article class="ex">{"".join(parts)}</article>')

    fn_cards = []
    for f in fns:
        example = f'<p class="eg"><span>Example</span> {rich(fx[f["name"]])}</p>' if f["name"] in fx else ""
        doc = "".join(f"<p>{rich(p)}</p>" for p in f["doc"].split("\n\n")) if f["doc"] else ""
        fn_cards.append(f'<article class="fn"><h3><code>{E(f["sig"])}</code></h3>{doc}{example}'
                        f'<details><summary>Show the code ({f["src"].count(chr(10)) + 1} lines)</summary>'
                        f'{code(f["src"])}</details></article>')

    checks = ""
    if page.get("checks"):
        rows = "".join(f'<tr><td><span class="badge {s.lower()}">{s}</span></td><td>{rich(n)}</td><td>{rich(r)}</td></tr>'
                       for s, n, r in page["checks"])
        checks = (f'<section class="band alt" id="checks"><div class="wrap"><h2>{rich(page["checks_title"])}</h2>'
                  f'<div class="scroll"><table class="checks"><thead><tr><th>Severity</th><th>Check</th>'
                  f'<th>Rule</th></tr></thead><tbody>{rows}</tbody></table></div>'
                  f'<p class="legend"><span class="badge block">BLOCK</span> stops the job, nothing is published '
                  f'<span class="badge warn">WARN</span> is recorded, the job carries on</p></div></section>')

    tryit = ""
    if page.get("try"):
        tryit = (f'<section class="band" id="try"><div class="wrap"><h2>{rich(page["try"]["title"])}</h2>'
                 f'<p>{rich(page["try"]["text"])}</p>{code(page["try"]["code"], page["try"].get("lang", "sql"), True)}</div></section>')

    links = []
    for pid in order:
        p = content.PAGES[pid]
        href = LINKS.get(pid)
        label = E(p["short"])
        if pid == page_id:
            links.append(f'<span class="here">{label}</span>')
        elif href:
            links.append(f'<a href="{E(href)}">{label}</a>')
    series = f'<nav class="series">{"".join(links)}</nav>' if len(links) > 1 else ""

    return TEMPLATE.format(
        title=E(page["title"]), doc_title=E(doc_title(page)), search=E(page["search"]), file=E(page["file"]), lead=rich(page["lead"]),
        strip=strip_html(page), facts=facts, nav=nav, io_in=io_in, io_out=io_out, io_note=rich(page.get("io_note", "")),
        steps=steps, examples="".join(ex_html), checks=checks, n_fn=len(fns), functions="".join(fn_cards),
        tryit=tryit, series=series, samples_note=rich(content.SAMPLES_NOTE))


TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{doc_title}</title>
<meta name="claude:search" content="{search}">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Red+Hat+Display:wght@700;800&family=Red+Hat+Text:wght@400;500;700&family=Red+Hat+Mono:wght@400;500&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/atom-one-dark.min.css">
<style>
:root{{color-scheme:dark;--bg:#0b1433;--card:#121d48;--card2:#19275c;--ink:#eef1fb;--mute:#aab4d8;--line:#2b3b7a;--blue:#3b4fd8;--teal:#4fc1c6;--yel:#f7e463;--red:#e8452c;--code:#070d24}}
*{{box-sizing:border-box;min-width:0}}
html,body{{margin:0;background:var(--bg);color:var(--ink)}}
body{{font:16px/1.6 "Red Hat Text",system-ui,sans-serif;overflow-x:clip}}
h1,h2,h3{{font-family:"Red Hat Display",system-ui,sans-serif;line-height:1.1;margin:0}}
h1{{font-size:clamp(32px,5vw,50px);font-weight:800}}
h2{{font-size:clamp(24px,3vw,32px);font-weight:800;margin-bottom:18px}}
h3{{font-size:19px;font-weight:700;margin-bottom:8px}}
p{{margin:0 0 12px;max-width:72ch}}
a{{color:var(--teal)}}
code{{font-family:"Red Hat Mono",ui-monospace,monospace;font-size:.92em;background:var(--card2);padding:1px 6px;border-radius:5px;overflow-wrap:anywhere}}
.band{{padding-block:clamp(28px,4vw,60px);padding-inline:max(5vw,16px)}}
.alt{{background:var(--card)}}
.wrap{{max-width:1240px;margin:0 auto}}
.kicker{{color:var(--mute);font-size:15px;margin-bottom:10px}}
.hero h1 code{{background:none;padding:0;font-size:.62em;color:var(--yel);display:block;margin-bottom:8px;font-family:"Red Hat Mono",monospace}}
.lead{{font-size:clamp(18px,2vw,21px);max-width:62ch;margin:16px 0 26px}}
.strip{{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin:6px 0 8px}}
.chip{{padding:9px 14px;border-radius:999px;background:var(--card2);color:var(--mute);font-weight:700;font-size:15px}}
.chip.on{{background:var(--yel);color:#0b1433}}
.chip.uses{{background:var(--card2);color:var(--ink);box-shadow:inset 0 0 0 2px var(--teal)}}
.arr{{color:var(--mute);font-weight:700}}
.stripnote{{color:var(--mute);font-size:15px}}
.facts{{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px;margin-top:26px}}
.fact{{background:var(--blue);border-radius:14px;padding:14px 16px}}
.fact span{{display:block;font-size:14px;color:#dfe4ff}}
.fact b{{font-family:"Red Hat Display",sans-serif;font-size:19px}}
.fact code{{background:rgba(0,0,0,.25)}}
nav.toc{{display:flex;gap:8px;overflow-x:auto;padding:12px max(5vw,16px);background:#0e1840;border-block:1px solid var(--line)}}
nav.toc a{{flex:none;color:var(--ink);text-decoration:none;padding:8px 14px;border-radius:999px;background:var(--card2);font-weight:500;font-size:15px}}
nav.toc a:hover,nav.toc a:focus-visible{{background:var(--teal);color:#0b1433}}
.io{{display:grid;grid-template-columns:minmax(0,1fr) auto minmax(0,1fr);gap:18px;align-items:stretch}}
.io .side{{background:var(--card2);border-radius:16px;padding:18px 20px}}
.io .side h3{{color:var(--teal)}}
.io .side.out h3{{color:var(--yel)}}
.io ul{{margin:0;padding-left:20px}}.io li{{margin:6px 0}}
.io .big{{align-self:center;font-size:40px;color:var(--yel);font-weight:800}}
@media(max-width:720px){{.io{{grid-template-columns:1fr}}.io .big{{transform:rotate(90deg);justify-self:center}}}}
ol.steps{{list-style:none;margin:0;padding:0;display:grid;gap:14px}}
ol.steps li{{display:grid;grid-template-columns:44px minmax(0,1fr);gap:14px;align-items:start;background:var(--card2);border-radius:14px;padding:14px 16px}}
.num{{width:44px;height:44px;border-radius:50%;background:var(--teal);color:#0b1433;display:grid;place-items:center;font:800 20px "Red Hat Display",sans-serif}}
ol.steps p{{margin:0;color:#d7ddf3}}
.ex{{background:var(--card2);border-radius:16px;padding:20px;margin-bottom:18px}}
.ex h3{{font-size:21px;margin-bottom:10px}}
.cap{{color:var(--mute);font-size:14px;margin:14px 0 6px}}
.scroll{{overflow-x:auto;border-radius:10px}}
table{{border-collapse:collapse;width:100%;font-size:14px;background:var(--bg)}}
th{{text-align:left;background:#22306a;color:#cfd6f5;font-weight:700;padding:8px 10px;white-space:nowrap}}
td{{padding:7px 10px;border-top:1px solid var(--line);font-family:"Red Hat Mono",monospace;font-size:13.5px;white-space:nowrap}}
td.n{{background:rgba(79,193,198,.22);color:#c9f6f7;font-weight:500}}
td.c{{background:rgba(247,228,99,.2);color:#fff6b8;font-weight:500}}
td.d{{background:rgba(232,69,44,.25);color:#ffd2c9;font-weight:500}}
td.k{{font-weight:700;color:#fff}}
td.null{{color:#6d78a6}}
.checks td{{white-space:normal;font-family:"Red Hat Text",sans-serif;font-size:14.5px}}
.badge{{display:inline-block;padding:3px 9px;border-radius:6px;font:700 12.5px "Red Hat Text",sans-serif}}
.badge.block{{background:var(--red);color:#fff}}.badge.warn{{background:var(--yel);color:#0b1433}}
.legend{{margin-top:12px;color:var(--mute);font-size:14px;display:flex;gap:10px;flex-wrap:wrap;align-items:center}}
.flow{{display:flex;flex-wrap:wrap;align-items:center;gap:8px;margin:12px 0}}
.flow .box{{background:var(--bg);border:2px solid var(--teal);border-radius:12px;padding:10px 12px;display:grid}}
.flow .box span{{color:var(--mute);font-size:14px}}
.note{{border-left:4px solid var(--yel);padding:8px 14px;background:rgba(247,228,99,.08);border-radius:0 10px 10px 0;margin-top:12px}}
.marks{{display:flex;gap:8px;flex-wrap:wrap;font-size:14px;margin-bottom:18px}}
.marks span{{padding:3px 10px;border-radius:6px}}
.mn{{background:rgba(79,193,198,.22)}}.mc{{background:rgba(247,228,99,.2)}}.md{{background:rgba(232,69,44,.25)}}
.fns{{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,520px),1fr));gap:14px}}
.fn{{background:var(--card2);border-radius:14px;padding:16px 18px;border-top:4px solid var(--teal)}}
.fn h3 code{{background:none;padding:0;color:var(--yel);font-size:15px;font-weight:500}}
.fn p{{font-size:15px;color:#d7ddf3}}
.eg{{background:var(--bg);border-radius:8px;padding:8px 10px}}
.eg span{{color:var(--teal);font-weight:700;margin-right:4px}}
details summary{{cursor:pointer;color:var(--teal);font-weight:500;padding:6px 0;min-height:32px}}
.code{{position:relative;margin:10px 0}}
.code pre{{margin:0;background:var(--code);border-radius:10px;padding:14px;overflow-x:auto;font-size:13.5px;line-height:1.5}}
.code pre code{{background:none;padding:0;font-size:13.5px;white-space:pre}}
.hljs{{background:transparent}}
button.copy{{position:absolute;right:8px;top:8px;background:var(--teal);color:#0b1433;border:0;border-radius:8px;padding:8px 14px;font:700 14px "Red Hat Text",sans-serif;cursor:pointer;min-height:36px}}
button.copy:focus-visible,nav a:focus-visible,summary:focus-visible{{outline:3px solid var(--yel);outline-offset:2px}}
nav.series{{display:flex;flex-wrap:wrap;gap:8px}}
nav.series a,nav.series span{{padding:8px 12px;border-radius:10px;background:var(--card2);color:var(--ink);text-decoration:none;font-size:15px}}
nav.series .here{{background:var(--yel);color:#0b1433;font-weight:700}}
footer{{color:var(--mute);font-size:14px}}
</style>
</head>
<body>
<header class="band hero"><div class="wrap">
<p class="kicker">E-commerce data platform v2 · code guide</p>
<h1><code>{file}</code>{title}</h1>
<p class="lead">{lead}</p>
{strip}
<div class="facts">{facts}</div>
</div></header>
<nav class="toc" aria-label="Sections">{nav}</nav>
<section class="band" id="io"><div class="wrap">
<h2>What goes in, what comes out</h2>
<div class="io"><div class="side"><h3>Reads</h3><ul>{io_in}</ul></div><div class="big" aria-hidden="true">→</div><div class="side out"><h3>Writes</h3><ul>{io_out}</ul></div></div>
<p class="note">{io_note}</p>
</div></section>
<section class="band alt" id="steps"><div class="wrap"><h2>Step by step</h2><ol class="steps">{steps}</ol></div></section>
<section class="band" id="examples"><div class="wrap"><h2>Worked examples with real data</h2>
<div class="marks"><span class="mn">new</span><span class="mc">changed</span><span class="md">removed / bad</span><span>long hashes are shortened to 8 characters</span></div>
{examples}<p class="cap">{samples_note}</p></div></section>
{checks}
<section class="band alt" id="functions"><div class="wrap"><h2>Every function ({n_fn})</h2><p>Read straight from the code: the name, its description, and the code itself behind "Show the code".</p><div class="fns">{functions}</div></div></section>
{tryit}
<footer class="band"><div class="wrap"><h2>Guides for the other files</h2>{series}</div></footer>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
<script>
{{
  if (window.hljs) document.querySelectorAll('pre code').forEach(b => hljs.highlightElement(b));
  document.querySelectorAll('button.copy').forEach(btn => btn.addEventListener('click', async () => {{
    const text = btn.parentElement.querySelector('code').textContent;
    try {{ await navigator.clipboard.writeText(text); btn.textContent = 'Copied'; }}
    catch (e) {{ btn.textContent = 'Select and copy'; }}
    setTimeout(() => {{ btn.textContent = 'Copy'; }}, 1600);
  }}));
}}
</script>
</body>
</html>
"""


def main():
    order = list(content.PAGES)
    for pid in order:
        page = content.PAGES[pid]
        (OUT / f"{pid}.html").write_text(render(pid, page, order))
        print("wrote", f"docs/code-guides/{pid}.html")


if __name__ == "__main__":
    main()
