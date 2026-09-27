#!/usr/bin/env python3
"""Put the founder's own Canva logo ("CHURPAY FINAL LoGO", DAHJE_ZTOHo) into every app, portal and site file.

Founder 2026-09-27: the logo redrawn by scripts/generate-logo-a.py looked machine-made. This script does not draw a
logo. It takes the two pages exported from Canva (page 1 = mark + word, page 2 = mark alone, transparent PNG, 2000px)
and only crops, recolours (white word or white mark where a file needs it) and resizes them into the same canvases
the earlier scripts wrote, so no layout moves. The SVG files embed the same picture.

  python3 scripts/generate-logo-canva.py <page1.png> <page2-white-word.png> <page3-mark.png>
  (page 1 = teal mark + black word, page 2 = teal mark + white word for dark backgrounds, page 3 = the mark)
  python3 scripts/generate-app-icons.py          (Android launcher + splash from the new foreground)
  python3 scripts/logo-svgs-from-canva-pdf.py <canva.pdf>   (true vector SVGs from the Canva PDF export)
"""
import importlib.util, json, os, sys
from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


A = load("logo_a", "scripts/generate-logo-a.py")
TEAL_RGB = (9, 168, 149)


def crop(im):
    im = im.convert("RGBA")
    return im.crop(im.split()[-1].getbbox())


def is_teal(p):
    return abs(p[0] - TEAL_RGB[0]) + abs(p[1] - TEAL_RGB[1]) + abs(p[2] - TEAL_RGB[2]) < 150 and p[1] > p[0] + 40


def recolour(im, mark_colour, text_colour):
    """Canva art is a teal mark and a black word; paint each in the colour this file needs, keeping every edge."""
    mark_rgb = A.hex_rgba(mark_colour)[:3]
    text_rgb = A.hex_rgba(text_colour)[:3] if text_colour else None
    out = im.copy()
    px = out.load()
    W, H = out.size
    for y in range(H):
        for x in range(W):
            p = px[x, y]
            if p[3] == 0:
                continue
            if is_teal(p):
                px[x, y] = mark_rgb + (p[3],)
            elif text_rgb is not None:
                px[x, y] = text_rgb + (p[3],)
            else:
                px[x, y] = mark_rgb + (p[3],)
    return out


def fit(art, size, pad, background=None, share=None):
    W, H = size
    if share is not None:
        k = share * min(W, H) / max(art.size)
    else:
        k = min((W - 2 * pad) / art.size[0], (H - 2 * pad) / art.size[1])
    w, h = max(1, round(art.size[0] * k)), max(1, round(art.size[1] * k))
    canvas = Image.new("RGBA", (W, H), A.hex_rgba(background) if background else (0, 0, 0, 0))
    canvas.alpha_composite(art.resize((w, h), Image.LANCZOS), ((W - w) // 2, (H - h) // 2))
    return canvas.convert("RGB") if background else canvas


def main(page1, page_light, page_mark):
    lockup = crop(Image.open(page1))
    lockup_light = crop(Image.open(page_light))  # the founder's own white-word version, used untouched
    mark = crop(Image.open(page_mark))
    cache = {}

    def art(kind, mark_colour, text_colour=None):
        key = (kind, mark_colour, text_colour)
        if kind == "lockup" and mark_colour.upper() == A.TEAL and text_colour and text_colour.upper() == "#FFFFFF":
            return lockup_light
        if key not in cache:
            cache[key] = recolour(lockup if kind == "lockup" else mark, mark_colour, text_colour)
        return cache[key]

    # the earlier scripts call these two; from here on they place the Canva artwork instead of drawing
    A.render_lockup = lambda size, pad, mc, tc: fit(art("lockup", mc, tc), size, pad)
    A.render_mark = lambda size, share, colour, background=None: fit(art("mark", colour), size, 0, background, share)
    A.lockup_size = lambda k: (lockup.size[0] * k, lockup.size[1] * k)

    out = lambda *p: os.path.join(ROOT, *p)
    for name, size, pad in [("assets/brand/churpay-wordmark", (471, 104), 8), ("assets/churpay-logo", (1694, 352), 16)]:
        A.render_lockup(size, pad, A.TEAL, A.INK).save(out(name + ".png"))
        A.render_lockup(size, pad, A.TEAL, A.WHITE).save(out(name + "-light.png"))
    A.render_mark((346, 339), 0.88, A.TEAL).save(out("assets/generated/churpay-mark-transparent.png"))
    A.render_mark((512, 512), 0.63, A.WHITE).save(out("assets/generated/churpay-notification-mark-white.png"))
    A.render_mark((1024, 1024), 0.44, A.TEAL).save(out("assets/generated/adaptive-icon-foreground-1024.png"))
    for name in ("icon-ios-1024", "icon-android-1024", "icon-1024", "churpay-mark-1024"):
        A.render_mark((1024, 1024), 0.60, A.TEAL, background=A.WHITE).save(out("assets/generated", name + ".png"))
    A.render_mark((1024, 1024), 0.60, A.TEAL, background=A.WHITE).save(
        out("ios/churpaydemo/Images.xcassets/AppIcon.appiconset/App-Icon-1024x1024@1x.png")
    )

    # vector files carry the Canva picture itself (tracing it would redraw it); 900px wide keeps them small
    def svg_of(im):
        import base64, io
        k = min(1.0, 900 / im.size[0])
        small = im.resize((max(1, round(im.size[0] * k)), max(1, round(im.size[1] * k))), Image.LANCZOS)
        buf = io.BytesIO(); small.save(buf, "PNG", optimize=True)
        data = base64.b64encode(buf.getvalue()).decode()
        w, h = small.size
        return (f'<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 {w} {h}">'
                f'<image width="{w}" height="{h}" href="data:image/png;base64,{data}" xlink:href="data:image/png;base64,{data}"/></svg>')

    lockup_xml = svg_of(lockup)
    mark_xml = svg_of(mark)
    open(out("brand/churpay-logo-a.svg"), "w").write(lockup_xml + "\n")
    open(out("brand/churpay-mark-a.svg"), "w").write(mark_xml + "\n")
    with open(out("brand/logo-svg.js"), "w") as js:
        js.write("// generated by scripts/generate-logo-canva.py from the founder's Canva logo (CHURPAY FINAL LoGO)\n")
        js.write(f"export const lockupSvgXml = {json.dumps(lockup_xml)};\n")
        js.write(f"export const markSvgXml = {json.dumps(mark_xml)};\n")

    # portal + website files: same boxes, the Canva art inside them
    W = load("logo_web", "scripts/generate-logo-a-web.py")
    W.A = A
    for p in W.RASTERS:
        W.redraw(p)
    folders = (f"{W.PORTAL}/assets/brand", f"{W.PORTAL}/assets")
    for folder in folders:
        for name, xml in (("churpay-logo.svg", lockup_xml), ("churpay-logo-bold.svg", lockup_xml),
                          ("churpay-logo-light.svg", svg_of(lockup_light)), ("churpay-mark.svg", mark_xml),
                          ("churpay-mark-white.svg", svg_of(art("mark", "#FFFFFF")))):
            p = os.path.join(ROOT, folder, name)
            if os.path.exists(p):
                open(p, "w").write(xml + "\n")
    W.favicon_ico()
    print("Canva logo placed; lockup aspect", round(lockup.size[0] / lockup.size[1], 4))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
