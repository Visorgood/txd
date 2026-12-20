# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0

"""Records the README's animation: `explore` walked from the catalog to a table and its health,
then down to a column chunk, one frame per key, each drawn as render.py draws a screenshot, the key
pressed in the title bar.

    python3 demo.py /tmp/wh demo.gif

over the warehouse the tests build, with `Lake` at 20 000 files in it (AGENTS.md, "Tables to try
things on"). Runs `txd` from the PATH, or $TXD, in a tmux window of its own. Needs tmux, Pillow, Playwright with a Chrome or
Chromium ($CHROME, if Playwright has none of its own) and the DejaVu Sans Mono font.
"""
import html
import io
import os
import subprocess
import sys
import time

from PIL import Image
from playwright.sync_api import sync_playwright

from render import BG, FG, to_html

COLUMNS, ROWS = 144, 32  # wide enough that the Summary's findings are not cut
SCALE = 1.5  # sharp at the README's width on a 2x screen, at a GIF's size

# The walk: keys to send, the caption the frame shows, how long it stays (ms). A key may be
# repeated; only the last press is a frame of its own.
WALK = [
    ([], "", 1800),
    (["Down"], "↓  move", 700),
    (["Right"], "→  open", 900),
    (["Down"], "↓  move", 700),
    (["Right"], "→  open the table", 2000),
    (["Down"], "↓  its health", 4200),
    (["["], "[  previous tab: History", 3600),
    (["Down"] * 4, "↓  move", 1400),
    (["Right"], "→  open the partitions", 2400),
    (["Down"] * 2, "↓  the current spec", 900),
    (["Right"], "→  open: a day at a time", 2600),
    (["Down"] * 3, "↓  move", 900),
    (["Right"], "→  open the day: its countries", 1200),
    (["Right", "Down", "Down", "Down", "Down"], "↓  a partition", 2600),
    (["Right"], "→  open it: its files", 2600),
    (["Down"], "↓  a data file", 2200),
    (["]"] * 5, "]  next tab: Check", 2800),
    (["Right"], "→  open the file", 700),
    (["Down"], "↓  a row group", 2400),
    (["Right"], "→  open", 700),
    (["Down", "Down"], "↓  a column chunk", 3600),
]

PAGE = """<!doctype html><html><head><meta charset="utf-8"><style>
body {{ margin:0; background:{bg}; }}
.window {{ display:inline-block; background:{bg}; border:1px solid #30363d; }}
.bar {{ height:34px; display:flex; align-items:center; padding:0 14px; background:#161b22;
  border-bottom:1px solid #30363d; font:13px "DejaVu Sans", sans-serif; color:#8b949e; }}
.dot {{ width:12px; height:12px; border-radius:50%; margin-right:8px; }}
.title {{ flex:1; text-align:center; }}
.key {{ width:220px; text-align:right; color:#39c5cf; font-weight:bold; }}
pre {{ margin:0; padding:14px 16px 16px; font:14px/1.15 "DejaVu Sans Mono", monospace;
  color:{fg}; white-space:pre; }}
</style></head><body><div class="window" id="w"><div class="bar">
<span class="dot" style="background:#ff5f57"></span><span class="dot" style="background:#febc2e"></span>
<span class="dot" style="background:#28c840"></span><span class="title">{title}</span>
<span class="key">{key}</span></div><pre>{body}</pre></div></body></html>"""


def tmux(*args):
    return subprocess.run(["tmux", *args], check=True, capture_output=True, text=True).stdout


def settled():
    """The screen, once it has stopped changing for a second and nothing on it is loading."""
    last, since, deadline = None, time.time(), time.time() + 30
    while time.time() < deadline:
        screen = tmux("capture-pane", "-t", "txd-demo", "-p", "-e")
        if screen != last:
            last, since = screen, time.time()
        elif time.time() - since >= 1.0 and "catalog" in screen and "loading" not in screen:
            return screen
        time.sleep(0.25)
    raise SystemExit("the screen did not settle: " + (last or "")[:400])


def record(warehouse):
    """The walk's captures, with captions and durations, from a txd run in tmux."""
    txd = os.environ.get("TXD", "txd")
    subprocess.run(["tmux", "kill-session", "-t", "txd-demo"], capture_output=True)
    tmux("-u", "new-session", "-d", "-s", "txd-demo", "-x", str(COLUMNS), "-y", str(ROWS),
         f"LANG=C.UTF-8 {txd} explore {warehouse}")
    frames = []
    for keys, caption, millis in WALK:
        for key in keys:
            settled()
            tmux("send-keys", "-t", "txd-demo", key)
        frames.append((settled(), caption, millis))
    tmux("send-keys", "-t", "txd-demo", "q")
    return frames


def draw(frames, title):
    images = []
    with sync_playwright() as p:
        chrome = os.environ.get("CHROME")
        browser = p.chromium.launch(executable_path=chrome) if chrome else p.chromium.launch()
        tab = browser.new_page(device_scale_factor=SCALE, viewport={"width": 1400, "height": 900})
        for text, caption, millis in frames:
            tab.set_content(PAGE.format(bg=BG, fg=FG, title=html.escape(title),
                                        key=html.escape(caption), body=to_html(text)))
            png = tab.locator("#w").screenshot()
            images.append((Image.open(io.BytesIO(png)).convert("RGB"), millis))
        browser.close()
    return images


def save(images, out):
    """One palette for every frame, so nothing flickers between them."""
    sheet = Image.new("RGB", (images[0][0].width, images[0][0].height * len(images)))
    for i, (image, _) in enumerate(images):
        sheet.paste(image, (0, i * image.height))
    palette = sheet.quantize(colors=128, method=Image.Quantize.MEDIANCUT)
    frames = [image.quantize(palette=palette, dither=Image.Dither.NONE) for image, _ in images]
    frames[0].save(out, save_all=True, append_images=frames[1:], loop=0,
                   duration=[millis for _, millis in images])


if __name__ == "__main__":
    warehouse, out = sys.argv[1], sys.argv[2]
    save(draw(record(warehouse), f"txd explore {warehouse}"), out)
