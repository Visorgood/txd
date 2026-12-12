# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0

"""The README's title, "txd" and what it stands for, on a transparent ground: one image per
GitHub theme, which README.md picks between with <picture>. Drawn at 2x, with Pillow and the
DejaVu fonts at their Linux paths; run from this directory.
"""
from PIL import Image, ImageDraw, ImageFont
S=2
mono_b=ImageFont.truetype('/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf',96*S)
sans_b=ImageFont.truetype('/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf',29*S)
probe=ImageDraw.Draw(Image.new('RGBA',(1,1)))
tb=probe.textbbox((0,0),"txd",font=mono_b)
sub="Table Exploration & Diagnostics"
sb=probe.textbbox((0,0),sub,font=sans_b)
gap=20*S
pad=2*S
W=max(tb[2]-tb[0], sb[2]-sb[0])+2*pad
W+=W%2
H=(tb[3]-tb[1])+gap+(sb[3]-sb[1])+2*pad
H+=H%2
for name, teal, ink in [("dark",(57,197,207),(240,246,252)), ("light",(16,128,138),(31,35,40))]:
    img=Image.new('RGBA',(W,H),(0,0,0,0))
    d=ImageDraw.Draw(img)
    d.text((pad-tb[0], pad-tb[1]),"txd",font=mono_b,fill=teal)
    d.text((pad-sb[0], pad+(tb[3]-tb[1])+gap-sb[1]),sub,font=sans_b,fill=ink)
    img.save(f'title-{name}.png')
