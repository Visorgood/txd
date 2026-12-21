# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0

"""Renders a capture of `explore` into a screenshot for the docs: a terminal window, PNG, 2x.

The screenshots in this directory were made this way, over the warehouse the tests build, with
`Lake` at 20 000 files in it (AGENTS.md, "Tables to try things on"):

    LANG=C.UTF-8 tmux -u new-session -d -s s -x 150 -y 32 "txd explore /tmp/wh"
    tmux send-keys -t s Down Right …            # walk to the node, as a user would
    tmux capture-pane -t s -p -e > shot.ans     # -e keeps the colours
    python3 render.py shot.ans shot.png "txd explore /tmp/wh"

then reduced to 96 colours with Pillow (`Image.quantize`), which keeps them sharp at a fifth of
the size. Needs Playwright with a Chrome or Chromium ($CHROME, if Playwright has none of its own),
and the DejaVu Sans Mono font.
"""
import html
import os
import re
import sys

from playwright.sync_api import sync_playwright

BG = "#0d1117"
FG = "#c9d1d9"
PALETTE = [
    "#484f58", "#ff7b72", "#3fb950", "#d29922", "#58a6ff", "#bc8cff", "#39c5cf", "#b1bac4",
    "#6e7681", "#ffa198", "#56d364", "#e3b341", "#79c0ff", "#d2a8ff", "#56d4dd", "#f0f6fc",
]


def xterm256(n):
    if n < 16:
        return PALETTE[n]
    if n < 232:
        n -= 16
        steps = [0, 95, 135, 175, 215, 255]
        return "#%02x%02x%02x" % (steps[n // 36], steps[(n // 6) % 6], steps[n % 6])
    v = 8 + (n - 232) * 10
    return "#%02x%02x%02x" % (v, v, v)


class State:
    def __init__(self):
        self.reset()

    def reset(self):
        self.fg = None
        self.bg = None
        self.bold = self.dim = self.underline = self.reverse = False

    def apply(self, params):
        codes = [int(p) if p else 0 for p in params.split(";")] if params else [0]
        i = 0
        while i < len(codes):
            c = codes[i]
            if c == 0:
                self.reset()
            elif c == 1:
                self.bold = True
            elif c == 2:
                self.dim = True
            elif c == 4:
                self.underline = True
            elif c == 7:
                self.reverse = True
            elif c == 22:
                self.bold = self.dim = False
            elif c == 24:
                self.underline = False
            elif c == 27:
                self.reverse = False
            elif 30 <= c <= 37:
                self.fg = PALETTE[c - 30]
            elif c == 39:
                self.fg = None
            elif 40 <= c <= 47:
                self.bg = PALETTE[c - 40]
            elif c == 49:
                self.bg = None
            elif 90 <= c <= 97:
                self.fg = PALETTE[c - 90 + 8]
            elif 100 <= c <= 107:
                self.bg = PALETTE[c - 100 + 8]
            elif c in (38, 48) and i + 1 < len(codes):
                if codes[i + 1] == 5 and i + 2 < len(codes):
                    color = xterm256(codes[i + 2])
                    i += 2
                elif codes[i + 1] == 2 and i + 4 < len(codes):
                    color = "#%02x%02x%02x" % tuple(codes[i + 2 : i + 5])
                    i += 4
                else:
                    color = None
                if c == 38:
                    self.fg = color
                else:
                    self.bg = color
            i += 1

    def css(self):
        fg, bg = self.fg or FG, self.bg
        if self.reverse:
            fg, bg = (bg or BG), (self.fg or FG)
        style = [f"color:{fg}"]
        if bg:
            style.append(f"background:{bg}")
        if self.bold:
            style.append("font-weight:bold")
        if self.dim:
            style.append("opacity:0.5")
        if self.underline:
            style.append("text-decoration:underline")
        return ";".join(style)


SGR = re.compile(r"\x1b\[([0-9;]*)m")


def to_html(text):
    state = State()
    lines = []
    for raw in text.rstrip("\n").split("\n"):
        out = []
        pos = 0
        for m in SGR.finditer(raw):
            chunk = raw[pos : m.start()]
            if chunk:
                out.append(f'<span style="{state.css()}">{html.escape(chunk)}</span>')
            state.apply(m.group(1))
            pos = m.end()
        chunk = raw[pos:]
        if chunk:
            out.append(f'<span style="{state.css()}">{html.escape(chunk)}</span>')
        lines.append("".join(out))
    return "\n".join(lines)


PAGE = """<!doctype html><html><head><meta charset="utf-8"><style>
body {{ margin:0; padding:28px; background:transparent; }}
.window {{ display:inline-block; background:{bg}; border-radius:10px; border:1px solid #30363d;
  box-shadow:0 12px 32px rgba(0,0,0,.45); overflow:hidden; }}
.bar {{ height:34px; display:flex; align-items:center; padding:0 14px; background:#161b22;
  border-bottom:1px solid #30363d; font:13px "DejaVu Sans", sans-serif; color:#8b949e; }}
.dot {{ width:12px; height:12px; border-radius:50%; margin-right:8px; }}
.title {{ flex:1; text-align:center; margin-right:60px; }}
pre {{ margin:0; padding:14px 16px 16px; font:14px/1.15 "DejaVu Sans Mono", monospace;
  color:{fg}; white-space:pre; }}
</style></head><body><div class="window" id="w"><div class="bar">
<span class="dot" style="background:#ff5f57"></span><span class="dot" style="background:#febc2e"></span>
<span class="dot" style="background:#28c840"></span><span class="title">{title}</span></div>
<pre>{body}</pre></div></body></html>"""


def main(capture, out, title):
    text = open(capture, encoding="utf-8").read()
    page = PAGE.format(bg=BG, fg=FG, title=html.escape(title), body=to_html(text))
    with sync_playwright() as p:
        chrome = os.environ.get("CHROME")
        browser = p.chromium.launch(executable_path=chrome) if chrome else p.chromium.launch()
        tab = browser.new_page(device_scale_factor=2, viewport={"width": 1600, "height": 1200})
        tab.set_content(page)
        tab.locator("#w").screenshot(path=out, omit_background=True)
        browser.close()


if __name__ == "__main__":
    main(*sys.argv[1:4])
