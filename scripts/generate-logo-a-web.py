#!/usr/bin/env python3
"""Redraw the portal (churpay-api/public) and website (churpay-site/public) logo files as logo A.

Each existing file is measured, not assumed: its canvas, background (transparent or a solid colour), where the logo
sits, whether it is a lockup (mark + word) or the mark alone, and its mark and text colours. Logo A is drawn into
exactly the same box, so no page layout moves. Vector files are rewritten from the masters in brand/.
Run after scripts/generate-logo-a.py:  python3 scripts/generate-logo-a-web.py
"""
import importlib.util, os
from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location("logo_a", os.path.join(ROOT, "scripts/generate-logo-a.py"))
A = importlib.util.module_from_spec(spec)
spec.loader.exec_module(A)

PORTAL = "churpay-api/public"
SITE = "churpay-site/public"
RASTERS = [
    f"{PORTAL}/assets/brand/{n}" for n in (
        "churpay-auth-icon.png", "churpay-brandheader.png", "churpay-brandheader-light.png", "churpay-favicon-dark.png",
        "churpay-logo.png", "churpay-logo-light.png", "churpay-mark.png", "churpay-portal-icon-512.jpg",
        "churpay-portal-mark-1024.png", "churpay-portal-mark-1024x500.png", "churpay-portal-splash-1024x500.png",
        "churpay-portal-splash-mark.png", "churpay-portal-wordmark-1024.png", "churpay-sidebar-wordmark-1024x500.png",
        "churpay-whatsapp-profile-640.jpg", "churpay-wordmark.png", "churpay-wordmark-light.png",
    )
] + [f"{PORTAL}/favicon.png", f"{PORTAL}/apple-touch-icon.png"] + [
    f"{SITE}/{n}" for n in (
        "favicon.png", "favicon-32.png", "apple-touch-icon.png", "assets/brand/churpay-auth-icon.png",
        "assets/brand/churpay-brandheader.png", "assets/brand/churpay-wordmark.png", "assets/brand/churpay-wordmark-light.png",
    )
]
TEAL_RGB = (9, 168, 149)


def near(a, b, tol):
    return all(abs(x - y) <= tol for x, y in zip(a, b))


def to_hex(rgb):
    return "#%02X%02X%02X" % tuple(rgb[:3])


def analyse(im):
    """Background, content box, kind and colours of an existing logo file."""
    im = im.convert("RGBA")
    W, H = im.size
    px = im.load()
    corner = px[0, 0]
    transparent = corner[3] < 10
    bg = None if transparent else corner[:3]

    def is_ink(p):
        if p[3] < 60:
            return False
        return transparent or not near(p[:3], bg, 40)

    xs, ys, teal, other = [], [], [], []
    step = max(1, min(W, H) // 256)
    for y in range(0, H, step):
        for x in range(0, W, step):
            p = px[x, y]
            if is_ink(p):
                xs.append(x); ys.append(y)
                (teal if near(p[:3], TEAL_RGB, 60) else other).append(p[:3])
    box = (min(xs), min(ys), max(xs) + step, max(ys) + step)
    bw, bh = box[2] - box[0], box[3] - box[1]
    kind = "lockup" if bw / bh > 2.2 else "mark"
    mark_colour = "#09A895" if teal else to_hex(max(set(other), key=other.count))
    text_colour = None
    if kind == "lockup":
        solid = [c for c in other if max(c) < 60 or min(c) > 200]  # the word is black-ish or white-ish
        lum = sum(sum(c) for c in solid) / max(1, len(solid)) / 3
        text_colour = "#FFFFFF" if lum > 128 else "#000000"
    return {"bg": bg, "box": box, "kind": kind, "mark": mark_colour, "text": text_colour}


def redraw(path):
    full = os.path.join(ROOT, path)
    old = Image.open(full)
    info = analyse(old)
    W, H = old.size
    x0, y0, x1, y1 = info["box"]
    bw, bh = x1 - x0, y1 - y0
    if info["kind"] == "lockup":
        art = A.render_lockup((bw, bh), 0, info["mark"], info["text"])
    else:
        art = A.render_mark((bw, bh), 1.0, info["mark"])
    canvas = Image.new("RGBA", (W, H), (0, 0, 0, 0) if info["bg"] is None else info["bg"] + (255,))
    canvas.alpha_composite(art, (x0, y0))
    if path.endswith(".jpg"):
        canvas.convert("RGB").save(full, "JPEG", quality=95)
    elif info["bg"] is not None:
        canvas.convert("RGB").save(full)
    else:
        canvas.save(full)
    print(f"{path}: {info['kind']} {W}x{H} box {info['box']} mark {info['mark']} text {info['text']} bg {info['bg']}")


def vectors():
    uw, uh = A.lockup_size(1)
    word = A.wordmark_svg_path(A.MARK_W + A.TEXT_GAP)

    def lockup(text):
        return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {uw:.2f} {uh:.2f}">'
                f'{A.mark_svg_elements(A.TEAL)}<path d="{word}" fill="{text}"/></svg>\n')

    def mark(colour):
        return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {A.MARK_W} {A.MARK_H}">{A.mark_svg_elements(colour)}</svg>\n'

    for folder in (f"{PORTAL}/assets/brand", f"{PORTAL}/assets"):
        for name, svg in (("churpay-logo.svg", lockup("#000000")), ("churpay-logo-bold.svg", lockup("#000000")),
                          ("churpay-logo-light.svg", lockup("#FFFFFF")), ("churpay-mark.svg", mark(A.TEAL)),
                          ("churpay-mark-white.svg", mark("#FFFFFF"))):
            p = os.path.join(ROOT, folder, name)
            if os.path.exists(p):
                open(p, "w").write(svg)
                print(f"{folder}/{name}: vector")


def favicon_ico():
    src = Image.open(os.path.join(ROOT, PORTAL, "favicon.png")).convert("RGBA")
    src.save(os.path.join(ROOT, PORTAL, "favicon.ico"), sizes=[(16, 16), (32, 32), (48, 48)])
    print(f"{PORTAL}/favicon.ico: 16/32/48")


if __name__ == "__main__":
    for p in RASTERS:
        redraw(p)
    vectors()
    favicon_ico()
