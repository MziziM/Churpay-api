#!/usr/bin/env python3
"""Redraw every app logo file from logo A (approved 2026-09-26).

Logo A = the stacked-bars mark with the illustrations' small corners (rounded rectangles, not pills) and
small gaps between the three pieces, plus the "churpay" wordmark in Figtree SemiBold.

Writes, keeping each file's existing canvas size so no layout moves:
  assets/brand/churpay-wordmark(-light).png     login + boot screen + kiosk
  assets/churpay-logo(-light).png               BrandLogo (light/dark)
  assets/generated/churpay-mark-transparent.png BrandMark
  assets/generated/churpay-notification-mark-white.png
  assets/generated/adaptive-icon-foreground-1024.png  (source for scripts/generate-app-icons.py)
  assets/generated/icon-ios-1024.png, icon-android-1024.png, icon-1024.png, churpay-mark-1024.png
  ios/.../AppIcon.appiconset/App-Icon-1024x1024@1x.png
  brand/churpay-logo-a.svg, brand/churpay-mark-a.svg and brand/logo-svg.js (vector masters, text as outlines)
Then run: python3 scripts/generate-app-icons.py  (Android launcher + splash from the new foreground)
"""
import json, os
from PIL import Image, ImageDraw, ImageFont
from fontTools.ttLib import TTFont
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FONT = os.path.join(ROOT, "node_modules/@expo-google-fonts/figtree/600SemiBold/Figtree_600SemiBold.ttf")
TEAL, INK, WHITE = "#09A895", "#000000", "#FFFFFF"

# Mark geometry in mark units: two 85x26 bars, a 26x26 square between them, 3-unit gaps, corner radius 6.
BAR_W, BAR_H, GAP, RADIUS = 85, 26, 3, 6
MARK_W, MARK_H = BAR_W, 3 * BAR_H + 2 * GAP
PIECES = [(0, 0, BAR_W), (0, BAR_H + GAP, BAR_H), (0, 2 * (BAR_H + GAP), BAR_W)]  # (x, y, width)
# Wordmark: font size and space after the mark in mark units, tracking as a share of the font size.
TEXT_SIZE, TEXT_GAP, TRACKING = 100, 16, -0.03
WORD = "churpay"
SS = 4  # supersampling for smooth edges


def hex_rgba(h):
    return tuple(int(h[i:i + 2], 16) for i in (1, 3, 5)) + (255,)


def draw_mark(d, ox, oy, k, colour):
    for x, y, w in PIECES:
        d.rounded_rectangle([ox + x * k, oy + y * k, ox + (x + w) * k, oy + (y + BAR_H) * k], RADIUS * k, fill=hex_rgba(colour))


def text_metrics(k):
    f = ImageFont.truetype(FONT, max(1, round(TEXT_SIZE * k)))
    advances = [f.getlength(c) + TRACKING * TEXT_SIZE * k for c in WORD]
    width = sum(advances) - TRACKING * TEXT_SIZE * k
    top = f.getbbox("h")[1]
    baseline = f.getbbox("x")[3]
    descent = f.getbbox("p")[3]
    # the ascender-to-baseline span sits centred on the mark's height
    ty = (MARK_H * k - (baseline - top)) / 2 - top
    return f, advances, width, ty, descent


def lockup_size(k):
    _, _, width, ty, descent = text_metrics(k)
    return MARK_W * k + TEXT_GAP * k + width, max(MARK_H * k, ty + descent)


def render_lockup(size, pad, mark_colour, text_colour):
    """Lockup centred in a transparent canvas of `size`, fitted inside `pad` on every side."""
    W, H = size[0] * SS, size[1] * SS
    uw, uh = lockup_size(1)
    k = min((W - 2 * pad * SS) / uw, (H - 2 * pad * SS) / uh)
    lw, lh = lockup_size(k)
    ox, oy = (W - lw) / 2, (H - lh) / 2
    im = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    d = ImageDraw.Draw(im)
    draw_mark(d, ox, oy, k, mark_colour)
    f, advances, _, ty, _ = text_metrics(k)
    x = ox + (MARK_W + TEXT_GAP) * k
    for c, adv in zip(WORD, advances):
        d.text((x, oy + ty), c, font=f, fill=hex_rgba(text_colour))
        x += adv
    return im.resize(size, Image.LANCZOS)


def render_mark(size, share, colour, background=None):
    """The mark centred, its longer side = share * canvas."""
    W, H = size[0] * SS, size[1] * SS
    k = share * min(W, H) / max(MARK_W, MARK_H)
    im = Image.new("RGBA", (W, H), hex_rgba(background) if background else (0, 0, 0, 0))
    draw_mark(ImageDraw.Draw(im), (W - MARK_W * k) / 2, (H - MARK_H * k) / 2, k, colour)
    out = im.resize(size, Image.LANCZOS)
    return out.convert("RGB") if background else out


def mark_svg_elements(colour, ox=0, oy=0):
    return "".join(
        f'<rect x="{ox + x}" y="{oy + y}" width="{w}" height="{BAR_H}" rx="{RADIUS}" fill="{colour}"/>' for x, y, w in PIECES
    )


def wordmark_svg_path(ox):
    """The word as outline paths in mark units, baseline placed like the raster lockup."""
    font = TTFont(FONT)
    upm = font["head"].unitsPerEm
    glyphs = font.getGlyphSet()
    cmap = font.getBestCmap()
    s = TEXT_SIZE / upm
    _, _, _, ty, _ = text_metrics(1)
    f = ImageFont.truetype(FONT, TEXT_SIZE)
    baseline_y = ty + f.getmetrics()[0]  # PIL draws text from the ascender line
    x = ox
    paths = []
    for c in WORD:
        name = cmap[ord(c)]
        pen = SVGPathPen(glyphs)
        glyphs[name].draw(TransformPen(pen, (s, 0, 0, -s, x, baseline_y)))
        paths.append(pen.getCommands())
        x += glyphs[name].width * s + TRACKING * TEXT_SIZE
    return " ".join(paths)


def main():
    out = lambda *p: os.path.join(ROOT, *p)

    # lockups (dark text for light backgrounds, white text for dark backgrounds)
    for name, size, pad in [("assets/brand/churpay-wordmark", (471, 104), 8), ("assets/churpay-logo", (1694, 352), 16)]:
        render_lockup(size, pad, TEAL, INK).save(out(name + ".png"))
        render_lockup(size, pad, TEAL, WHITE).save(out(name + "-light.png"))

    # mark-only files
    render_mark((346, 339), 0.88, TEAL).save(out("assets/generated/churpay-mark-transparent.png"))
    render_mark((512, 512), 0.63, WHITE).save(out("assets/generated/churpay-notification-mark-white.png"))
    render_mark((1024, 1024), 0.44, TEAL).save(out("assets/generated/adaptive-icon-foreground-1024.png"))
    for name in ("icon-ios-1024", "icon-android-1024", "icon-1024", "churpay-mark-1024"):
        render_mark((1024, 1024), 0.60, TEAL, background=WHITE).save(out("assets/generated", name + ".png"))
    render_mark((1024, 1024), 0.60, TEAL, background=WHITE).save(
        out("ios/churpaydemo/Images.xcassets/AppIcon.appiconset/App-Icon-1024x1024@1x.png")
    )

    # vector masters
    uw, uh = lockup_size(1)
    word = wordmark_svg_path(MARK_W + TEXT_GAP)
    lockup = (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {uw:.2f} {uh:.2f}">'
        f'{mark_svg_elements(TEAL)}<path d="{word}" fill="{INK}"/></svg>'
    )
    mark = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {MARK_W} {MARK_H}">{mark_svg_elements(TEAL)}</svg>'
    open(out("brand/churpay-logo-a.svg"), "w").write(lockup + "\n")
    open(out("brand/churpay-mark-a.svg"), "w").write(mark + "\n")
    with open(out("brand/logo-svg.js"), "w") as js:
        js.write("// generated by scripts/generate-logo-a.py (logo A, Figtree SemiBold; text as outlines)\n")
        js.write(f"export const lockupSvgXml = {json.dumps(lockup)};\n")
        js.write(f"export const markSvgXml = {json.dumps(mark)};\n")
    print("logo A written; lockup aspect", round(uw / uh, 4))


if __name__ == "__main__":
    main()
