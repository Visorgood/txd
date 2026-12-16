# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0

"""Renders what txd covers – catalogs, table formats, file formats, storage – into a PNG for the
README: each axis a row, what is built in green, what is planned dashed. Kept in step with
docs/architecture.md, "The axes": change AXES below when that table changes, and render again.

    python3 coverage.py coverage.png

A dark card, as the demo above it is, so it reads the same on GitHub's light and dark themes.
Rendered at 2x, then reduced to 64 colours with Pillow, which keeps it sharp and small. Needs
Playwright with a Chrome or Chromium ($CHROME, if Playwright has none of its own), Pillow, and
the Inter font.
"""
import html
import os
import sys

from PIL import Image
from playwright.sync_api import sync_playwright

# (axis, built, planned): the first two columns of docs/architecture.md's table, then the rest.
AXES = [
    ("Catalog", ["Iceberg REST", "Hive Metastore", "Hadoop", "Path"], ["Glue", "Unity", "Nessie"]),
    ("Table format", ["Iceberg"], ["Delta", "Hudi", "Paimon"]),
    ("File format", ["Parquet", "ORC", "Puffin"], ["Avro", "Lance", "Vortex"]),
    ("Storage", ["Local", "S3"], ["HDFS", "GCS", "ADLS"]),
]
NOTE = "Glue, Unity and Nessie speak Iceberg REST too, which works today; their own APIs are planned."

PAGE = """<!doctype html><html><head><meta charset="utf-8"><style>
* {{ box-sizing:border-box; }}
body {{ margin:0; background:transparent; font-family:Inter, "DejaVu Sans", sans-serif; }}
#card {{ display:inline-block; width:960px; padding:26px 30px 22px; background:#0d1117;
  border:1px solid #30363d; border-radius:14px; color:#c9d1d9; }}
.row {{ display:flex; align-items:center; padding:9px 0; }}
.axis {{ width:130px; flex:none; font-size:16px; font-weight:600; color:#f0f6fc; }}
.chips {{ display:flex; flex-wrap:wrap; gap:8px; }}
.chip {{ font-size:15px; line-height:1; padding:9px 13px; border-radius:8px; }}
.built {{ color:#3fb950; background:rgba(63,185,80,0.12); border:1px solid rgba(63,185,80,0.45); }}
.planned {{ color:#8b949e; border:1px dashed #484f58; }}
.note {{ margin:2px 0 4px 130px; font-size:13px; color:#8b949e; }}
hr {{ border:none; border-top:1px solid #30363d; margin:18px 0 14px; }}
.legend {{ display:flex; gap:22px; font-size:14px; color:#8b949e; }}
.legend span {{ display:inline-flex; align-items:center; gap:8px; }}
.dot {{ width:12px; height:12px; border-radius:50%; }}
.dot.built {{ background:#3fb950; }}
</style></head><body><div id="card">{rows}<hr><div class="legend">
<span><i class="dot built"></i>Built</span><span><i class="dot planned"></i>Planned</span>
</div></div></body></html>"""


def chips(names, kind):
    return "".join(f'<span class="chip {kind}">{html.escape(n)}</span>' for n in names)


def page():
    rows = []
    for axis, built, planned in AXES:
        rows.append(
            f'<div class="row"><div class="axis">{html.escape(axis)}</div>'
            f'<div class="chips">{chips(built, "built")}{chips(planned, "planned")}</div></div>'
        )
        if axis == "Catalog":
            rows.append(f'<div class="note">{html.escape(NOTE)}</div>')
    return PAGE.format(rows="".join(rows))


def main(out):
    with sync_playwright() as p:
        chrome = os.environ.get("CHROME")
        browser = p.chromium.launch(executable_path=chrome) if chrome else p.chromium.launch()
        tab = browser.new_page(device_scale_factor=2)
        tab.set_content(page())
        tab.locator("#card").screenshot(path=out, omit_background=True)
        browser.close()
    image = Image.open(out).convert("RGBA")
    image.quantize(colors=64, method=Image.Quantize.FASTOCTREE).save(out)


if __name__ == "__main__":
    main(sys.argv[1])
