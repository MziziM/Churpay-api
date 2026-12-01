#!/usr/bin/env python3
"""Builds the small icon font the portals download.

The full Tabler icon font is 848 KB and every portal downloaded all of it to draw about 400 icons (2026-11-27
break test: on a slow connection it took 26 seconds and held everything else back). This writes
public/admin/vendor/tabler-icons/fonts/tabler-icons-used.woff2 with only the icons named anywhere in our code, and
adds it to tabler-icons.min.css with the exact characters it covers. The full font stays as the fallback: an icon that
is not in the small font still draws, it just downloads the big file. Run again after adding a new icon:

    python3 scripts/build-icon-subset.py          (needs: pip install fonttools brotli)
"""
import os
import re
import sys

from fontTools import subset
from fontTools.ttLib import TTFont

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VENDOR = os.path.join(ROOT, "public", "admin", "vendor", "tabler-icons")
CSS = os.path.join(VENDOR, "tabler-icons.min.css")
FULL = os.path.join(VENDOR, "fonts", "tabler-icons.ttf")
OUT = os.path.join(VENDOR, "fonts", "tabler-icons-used.woff2")
MARK_START = "/*used-icons:start*/"
MARK_END = "/*used-icons:end*/"
SCAN = [os.path.join(ROOT, "public"), os.path.join(ROOT, "src")]
# mockups carry the whole vendor stylesheet inline; they are not pages people use, and the full font still serves them
SKIP_DIRS = {"vendor", "node_modules", "mockups"}
TEXT = (".js", ".mjs", ".html", ".css", ".json", ".svg")


def icon_map(css):
    """name -> codepoint, from .ti-name:before{content:"\\eabc"}"""
    return {m.group(1): int(m.group(2), 16) for m in re.finditer(r'\.ti-([a-z0-9-]+):before\{content:"\\([0-9a-f]+)"\}', css)}


def used_names(known):
    found = set()
    token = re.compile(r"ti-([a-z0-9]+(?:-[a-z0-9]+)*)")
    raw = re.compile(r'''content:\s*["']\\([0-9a-f]{4,5})["']''')
    by_point = {v: k for k, v in known.items()}
    points_known = set(by_point)
    bare = re.compile(r"""['"`]([a-z0-9]+(?:-[a-z0-9]+)*)['"`]""")
    for base in SCAN:
        for folder, dirs, files in os.walk(base):
            dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
            for name in files:
                if not name.endswith(TEXT):
                    continue
                try:
                    text = open(os.path.join(folder, name), encoding="utf-8", errors="ignore").read()
                except OSError:
                    continue
                for m in token.finditer(text):
                    word = m.group(1)
                    # "ti-" + name is also built in code from a bare name; a longer match may hide a shorter icon
                    while word:
                        if word in known:
                            found.add(word)
                            break
                        word = word.rpartition("-")[0]
                # an icon drawn straight from its character in our own stylesheets: content:"\\ea6e"
                for m in raw.finditer(text):
                    if int(m.group(1), 16) in points_known:
                        found.add(by_point[int(m.group(1), 16)])
                # icon names are also passed around bare ('ti ti-' + icon): any quoted word that is an icon's name counts
                for m in bare.finditer(text):
                    if m.group(1) in known:
                        found.add(m.group(1))
    return found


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
    css = open(CSS, encoding="utf-8").read()
    if MARK_START in css:
        css = css[: css.index(MARK_START)] + css[css.index(MARK_END) + len(MARK_END):]
    known = icon_map(css)
    used = used_names(known)
    if len(used) < 50:
        sys.exit(f"only {len(used)} icons found in the code: refusing to build")
    points = sorted({known[n] for n in used})

    options = subset.Options()
    options.flavor = "woff2"
    # the icons are drawn by character (the stylesheet's content:"\\eabc"), never by ligature, and the vendor font's
    # ligature table cannot be read by the tool
    options.drop_tables += ["GSUB", "GPOS", "GDEF"]
    options.notdef_outline = True
    font = TTFont(FULL)
    sub = subset.Subsetter(options)
    sub.populate(unicodes=points)
    sub.subset(font)
    # Each icon stays where the full font draws it. The full font's glyphs carry a left edge of 0 in their headers
    # although the drawing starts further in; saving recalculates the headers, and a browser then pulls every icon
    # left by that distance (found 2026-12-01: the close cross sat 3.6 px left of centre, the worst icon 5.8 px).
    # Setting each glyph's side bearing to its real left edge keeps the drawing where it was.
    glyf, hmtx = font["glyf"], font["hmtx"]
    for name in font.getGlyphOrder():
        glyph = glyf[name]
        if glyph.numberOfContours:
            glyph.recalcBounds(glyf)
            hmtx[name] = (hmtx[name][0], glyph.xMin)
    font.flavor = "woff2"
    font.save(OUT)
    check = TTFont(OUT)
    moved = [n for n in check.getGlyphOrder() if check["glyf"][n].numberOfContours and check["hmtx"][n][1] != check["glyf"][n].xMin]
    if moved:
        sys.exit(f"{len(moved)} icons would be drawn out of place (first: {moved[0]}): nothing should ship")

    lo, hi = min(known.values()), max(known.values())
    # The vendor's own rule for the full font is held to the icon characters, so a space or a letter inside an icon
    # element never asks for the 848 KB file; the small font comes after it, so for the characters it covers it is the
    # one the browser takes. An icon outside the small font still draws: it downloads the full file.
    first = re.search(r"@font-face\{[^}]*\}", css)
    rule = re.sub(r";?unicode-range:[^;}]*", "", first.group(0))
    rule = rule[:-1] + f";unicode-range:U+{lo:X}-{hi:X}" + "}"
    block = (
        MARK_START
        + '@font-face{font-family:"tabler-icons";font-style:normal;font-weight:400;'
        + f'src:url("./fonts/tabler-icons-used.woff2?n={len(points)}-{os.path.getsize(OUT)}") format("woff2");'
        + f"unicode-range:{ranges(points)}}}"
        + MARK_END
    )
    css = css[: first.start()] + rule + block + css[first.end():]
    open(CSS, "w", encoding="utf-8").write(css)
    print(f"{len(used)} icons of {len(known)} kept · small font {os.path.getsize(OUT) / 1024:.0f} KB · full font {os.path.getsize(FULL.replace('.ttf', '.woff2')) / 1024:.0f} KB")


if __name__ == "__main__":
    main()
