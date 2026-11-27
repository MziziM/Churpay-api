#!/usr/bin/env python3
"""Builds the small Codec Pro files the portals download.

Each Codec Pro weight is about 132 KB and holds 978 characters; the pages use the everyday ones (letters, figures,
punctuation, the rand and a few signs). This writes CodecPro-<Weight>-latin.woff2 beside each full file and lists them
in public/brand/tokens.css after the full ones, with the exact characters they cover, so the browser takes the small
file for those and asks for the full file only when a page shows a character outside them. Nothing looks different.

    python3 scripts/build-codec-subset.py          (needs: pip install fonttools brotli)
"""
import os
import re

from fontTools import subset
from fontTools.ttLib import TTFont

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FONTS = os.path.join(ROOT, "public", "assets", "fonts")
TOKENS = os.path.join(ROOT, "public", "brand", "tokens.css")
MARK_START = "/*codec-latin:start*/"
MARK_END = "/*codec-latin:end*/"
WEIGHTS = [("Regular", 400), ("News", 500), ("Bold", 700), ("ExtraBold", 800), ("Heavy", 900)]
WANTED = (
    list(range(0x20, 0x7F)) + list(range(0xA0, 0x100))
    + [0x2013, 0x2014, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2026, 0x2039, 0x203A, 0x20AC, 0x2122,
       0x2190, 0x2191, 0x2192, 0x2193, 0x2212, 0x2248, 0x2264, 0x2265]
)


def ranges(points):
    points = sorted(points)
    out, start, prev = [], points[0], points[0]
    for p in points[1:]:
        if p == prev + 1:
            prev = p
            continue
        out.append((start, prev))
        start = prev = p
    out.append((start, prev))
    return ",".join(f"U+{a:X}" if a == b else f"U+{a:X}-{b:X}" for a, b in out)


def main():
    css = open(TOKENS, encoding="utf-8").read()
    if MARK_START in css:
        css = css[: css.index(MARK_START)] + css[css.index(MARK_END) + len(MARK_END):].lstrip("\n")
    faces = []
    for name, weight in WEIGHTS:
        full = os.path.join(FONTS, f"CodecPro-{name}.woff2")
        out = os.path.join(FONTS, f"CodecPro-{name}-latin.woff2")
        font = TTFont(full)
        have = sorted(set(WANTED) & set(font.getBestCmap()))
        options = subset.Options()
        options.flavor = "woff2"
        options.layout_features = ["*"]
        sub = subset.Subsetter(options)
        sub.populate(unicodes=have)
        sub.subset(font)
        font.flavor = "woff2"
        font.save(out)
        faces.append(
            f'@font-face {{ font-family: "Codec Pro"; src: url("/assets/fonts/CodecPro-{name}-latin.woff2") format("woff2"); '
            f"font-weight: {weight}; font-style: normal; font-display: swap; unicode-range: {ranges(have)}; }}"
        )
        print(f"{name}: {len(have)} characters · {os.path.getsize(out) / 1024:.0f} KB (full {os.path.getsize(full) / 1024:.0f} KB)")
    block = MARK_START + "\n" + "\n".join(faces) + "\n" + MARK_END + "\n"
    # straight after the last full Codec Pro face: the later rule is the one the browser tries first
    last = list(re.finditer(r'@font-face \{ font-family: "Codec Pro";[^}]*\}\n', css))[-1]
    css = css[: last.end()] + block + css[last.end():]
    open(TOKENS, "w", encoding="utf-8").write(css)


if __name__ == "__main__":
    main()
