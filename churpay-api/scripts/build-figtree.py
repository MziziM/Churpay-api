#!/usr/bin/env python3
"""Builds the real Figtree the portals and public pages load.

The file that shipped as Figtree-Variable.woff2 held only accented letters and the capital A, so every page was drawn
in each device's own font (found 2026-11-27; founder: "put real figtree"). This joins Figtree's seven weights
(SIL Open Font Licence, from @expo-google-fonts/figtree) into one variable file with the weight curve the old file
carried, checks each weight against Figtree's own file for it, and writes it to the same address,
so the 26 pages that name it need no change.

    python3 scripts/build-figtree.py <folder of @expo-google-fonts/figtree>      (needs: pip install fonttools brotli)
"""
import os
import sys
import tempfile

from fontTools import subset, varLib
from fontTools.designspaceLib import AxisDescriptor, DesignSpaceDocument, SourceDescriptor
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "public", "assets", "fonts", "Figtree-Variable.woff2")
NAMES = {300: "300Light/Figtree_300Light", 400: "400Regular/Figtree_400Regular", 500: "500Medium/Figtree_500Medium",
         600: "600SemiBold/Figtree_600SemiBold", 700: "700Bold/Figtree_700Bold", 800: "800ExtraBold/Figtree_800ExtraBold",
         900: "900Black/Figtree_900Black"}
# Figtree's own weight curve, read from the variable file this replaces (its avar table)
CURVE = {300: 300, 400: 400, 500: 472.0, 600: 558.0, 700: 660.0, 800: 780.0, 900: 900}
MAX_DRIFT = 4  # font units of 1000 a point or a width may sit from Figtree's own weights


def trimmed(path, names, out):
    """The font cut to exactly these glyphs, in this order, with its kerning and ligatures kept."""
    font = TTFont(path)
    options = subset.Options()
    options.layout_features = ["*"]
    options.layout_closure = False
    options.glyph_names = True
    options.notdef_outline = True
    options.name_IDs = ["*"]
    options.hinting = False
    sub = subset.Subsetter(options)
    sub.populate(glyphs=names)
    sub.subset(font)
    font.save(out)
    font = TTFont(out)
    if font.getGlyphOrder() != names:
        font.reorderGlyphs(names)
        font.save(out)
    return out


def main():
    src = sys.argv[1]
    path = lambda w: os.path.join(src, NAMES[w] + ".ttf")
    tmp = tempfile.mkdtemp()
    # All seven weights are sources. A straight blend of Light and Black is right for every letter but four
    # (a, e, s, ae: Figtree draws those with an extra middle shape), so each weight's own file pins it exactly.
    orders = {w: TTFont(path(w)).getGlyphOrder() for w in NAMES}
    common = [g for g in orders[300] if all(g in set(o) for o in orders.values())]
    print(f"glyphs in every weight: {len(common)}")
    masters = {w: trimmed(path(w), common, os.path.join(tmp, f"m{w}.ttf")) for w in NAMES}

    doc = DesignSpaceDocument()
    axis = AxisDescriptor()
    axis.name, axis.tag, axis.minimum, axis.default, axis.maximum = "Weight", "wght", 300, 300, 900
    axis.map = sorted(CURVE.items())
    doc.addAxis(axis)
    for w in NAMES:
        s = SourceDescriptor()
        s.path, s.location, s.familyName = masters[w], {"Weight": CURVE[w]}, "Figtree"
        doc.addSource(s)
    vf, _, _ = varLib.build(doc)
    vf_path = os.path.join(tmp, "vf.ttf")
    vf.save(vf_path)

    worst = 0
    for w in (400, 500, 600, 700, 800):
        inst = instancer.instantiateVariableFont(TTFont(vf_path), {"wght": w})
        ref = TTFont(path(w))
        for g in common:
            if g not in ref.getGlyphOrder():
                continue
            a, b = inst["glyf"][g], ref["glyf"][g]
            worst = max(worst, abs(inst["hmtx"][g][0] - ref["hmtx"][g][0]))
            if a.numberOfContours <= 0 or b.numberOfContours <= 0 or len(a.coordinates) != len(b.coordinates):
                continue
            for (x1, y1), (x2, y2) in zip(a.coordinates, b.coordinates):
                worst = max(worst, abs(x1 - x2), abs(y1 - y2))
    print(f"furthest any point or width sits from Figtree's own weights: {worst} units of 1000")
    if worst > MAX_DRIFT:
        sys.exit("the built font does not match Figtree's own weights closely enough: nothing written")
    has = {t: t in vf for t in ("GPOS", "GSUB")}
    out = TTFont(vf_path)
    out.flavor = "woff2"
    out.save(OUT)
    print(f"written: {len(out.getBestCmap())} characters · kerning {has['GPOS']} · ligatures {has['GSUB']} · {os.path.getsize(OUT) / 1024:.0f} KB")


if __name__ == "__main__":
    main()
