"""Estia logo + icon generator. One (bold) geometry, every output.
Usage: python3 gen.py <repo_root> <font_ttf>"""
import math, os, sys
from PIL import Image, ImageDraw, ImageFont
from fontTools.ttLib import TTFont
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen

ROOT, FONT = sys.argv[1], sys.argv[2]
TEAL, INK, WHITE = "#09A895", "#14161A", "#FFFFFF"
LOGO = os.path.join(ROOT, "brand/documents/estia-logo")
SS = 4  # supersample

# ---- mark geometry (1000-space). Thin = full logo; bold = icon. ----
def mark_paths(bold=True):
    # founder 2026-10-28: "only the bold one" - every use is the bold drawing
    if True:
        return 56, [[(115, 315), (500, 145), (885, 315)], "T",
                    [(432, 323), (568, 323)],
                    [(333, 318), (333, 328)], [(333, 418), (333, 615)],
                    [(667, 318), (667, 328)], [(667, 418), (667, 615)]]
    return 38, [[(115, 315), (500, 145), (885, 315)], "T",
                [(432, 323), (568, 323)],
                [(333, 314), (333, 341)], [(333, 395), (333, 615)],
                [(667, 314), (667, 341)], [(667, 395), (667, 615)]]

def t_points():
    pts = [(500, 245), (500, 560)]
    pts += [(500 + 55 * (1 - math.cos(a)), 560 + 55 * math.sin(a))
            for a in [i * math.pi / 2 / 16 for i in range(1, 17)]]
    return pts

def mark_svg(color, bold):
    w, paths = mark_paths(bold)
    d = []
    for p in paths:
        if p == "T":
            d.append("M500 245 V560 Q500 615 555 615")
        else:
            d.append("M%g %g " % p[0] + " ".join("L%g %g" % q for q in p[1:]))
    return ('<g fill="none" stroke="%s" stroke-width="%d" stroke-linecap="round" '
            'stroke-linejoin="round"><path d="%s"/></g>' % (color, w, " ".join(d)))

def draw_mark(img, color, bold, scale, ox, oy):
    """Draw the mark into a (supersampled) PIL image. 1000-space -> px."""
    w, paths = mark_paths(bold)
    dr = ImageDraw.Draw(img)
    lw = max(1, round(w * scale)); r = (lw - 1) / 2  # PIL lines draw lw-1 wide
    for p in paths:
        pts = t_points() if p == "T" else p
        pts = [(x * scale + ox, y * scale + oy) for x, y in pts]
        dr.line(pts, fill=color, width=lw, joint="curve")
        for x, y in pts:  # round caps + smooth joins
            dr.ellipse([x - r, y - r, x + r, y + r], fill=color)

# Mark ink bounds (incl. stroke) in 1000-space
def mark_bounds(bold):
    w, _ = mark_paths(bold); h = w / 2
    return 115 - h, 145 - h * 1.1, 885 + h, 615 + h

# ---- wordmark text: outlined glyphs ----
font = TTFont(FONT); gs = font.getGlyphSet(); cmap = font.getBestCmap()
UPM = font["head"].unitsPerEm; XH = font["OS/2"].sxHeight
TRACK = 0.06  # em
def text_layout(size):
    """Return list of (glyphName, x) and total width, for 'estia' at font size (px)."""
    k = size / UPM; x = 0; out = []
    for ch in "estia":
        g = cmap[ord(ch)]; out.append((g, x)); x += gs[g].width * k + TRACK * size
    return out, x - TRACK * size

def text_svg(color, size, x0, baseline):
    k = size / UPM; parts = []
    for g, x in text_layout(size)[0]:
        pen = SVGPathPen(gs)
        gs[g].draw(TransformPen(pen, (k, 0, 0, -k, x0 + x, baseline)))
        parts.append(pen.getCommands())
    return '<path fill="%s" d="%s"/>' % (color, " ".join(parts))

PILFONT = {}
def draw_text(img, color, size, x0, baseline):
    f = PILFONT.setdefault(round(size), ImageFont.truetype(FONT, round(size)))
    dr = ImageDraw.Draw(img)
    for (g, x), ch in zip(text_layout(size)[0], "estia"):
        dr.text((x0 + x, baseline), ch, font=f, fill=color, anchor="ls")

# ---- lockups, in 1000-space units ----
# x-height of 'estia' = height of the i stems (395..615 = 220) -> font size
FS = 200 / (XH / UPM)
def lockup(kind):
    """Return (width, height, [(op, args)]) in lockup units."""
    x0, y0, x1, y1 = mark_bounds(False)
    tw = text_layout(FS)[1]
    if kind == "horizontal":
        gap = 70
        W = (x1 - x0) + gap + tw; H = y1 - y0
        return W, H, dict(mark=(-x0, -y0), text=(x1 - x0 + gap, 615 - y0))
    gap = 120  # stacked
    W = max(x1 - x0, tw); H = (y1 - y0) + gap + FS * 0.95
    return W, H, dict(mark=((W - (x1 - x0)) / 2 - x0, -y0),
                      text=((W - tw) / 2, (y1 - y0) + gap + XH / UPM * FS))

def write_lockup(kind, mcol, tcol, name, pad=40):
    W, H, at = lockup(kind)
    mx, my = at["mark"]; tx, ty = at["text"]
    svg = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="%g %g %g %g">'
           '<g transform="translate(%g %g)">%s</g>%s</svg>\n') % (
        -pad, -pad, W + 2 * pad, H + 2 * pad, mx, my, mark_svg(mcol, False),
        text_svg(tcol, FS, tx, ty))
    open(os.path.join(LOGO, name + ".svg"), "w").write(svg)
    return render_lockup(kind, mcol, tcol, 2000 if kind == "horizontal" else 1600, pad,
                         os.path.join(LOGO, name + ".png"))

def render_lockup(kind, mcol, tcol, width_px, pad, out, height_px=None):
    W, H, at = lockup(kind)
    s = width_px / (W + 2 * pad)
    if height_px:
        s = min(s, height_px / (H + 2 * pad))
    cw, ch = width_px, height_px or round((H + 2 * pad) * s)
    img = Image.new("RGBA", (cw * SS, ch * SS), (0, 0, 0, 0))
    S = s * SS
    offx = (cw * SS - (W + 2 * pad) * S) / 2 + pad * S
    offy = (ch * SS - (H + 2 * pad) * S) / 2 + pad * S
    mx, my = at["mark"]; tx, ty = at["text"]
    draw_mark(img, mcol, False, S, offx + mx * S, offy + my * S)
    draw_text(img, tcol, FS * S, offx + tx * S, offy + ty * S)
    img = img.resize((cw, ch), Image.LANCZOS)
    img.save(out); return img

# ---- icons ----
def icon(size, bg, fg, mark_frac=0.95 * 0.862, bold=True, transparent=False):
    """Square icon; mark scaled so its ink width is mark_frac of the square."""
    img = Image.new("RGBA", (size * SS,) * 2, (0, 0, 0, 0) if transparent else bg)
    x0, y0, x1, y1 = mark_bounds(bold)
    s = mark_frac * size * SS / (x1 - x0)
    ox = size * SS / 2 - (x0 + x1) / 2 * s; oy = size * SS / 2 - (y0 + y1) / 2 * s
    draw_mark(img, fg, bold, s, ox, oy)
    return img.resize((size, size), Image.LANCZOS)

def save(img, path, rgb=False):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    (img.convert("RGB") if rgb else img).save(path)

if __name__ == "__main__":
    os.makedirs(LOGO, exist_ok=True)
    # 0. The mark alone
    for n, c in (("teal", TEAL), ("black", INK), ("white", WHITE)):
        open(os.path.join(LOGO, "estia-mark-%s.svg" % n), "w").write(
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="60 -40 880 880" width="1024" height="1024">%s</svg>\n' % mark_svg(c, True))
        icon(1024, None, c, mark_frac=0.86, transparent=True).save(os.path.join(LOGO, "estia-mark-%s.png" % n))
    for n, bg, fg in (("teal", TEAL, WHITE), ("white", WHITE, TEAL)):
        open(os.path.join(LOGO, "estia-icon-%s.svg" % n), "w").write(
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 1000" width="1024" height="1024"><rect width="1000" height="1000" fill="%s"/><g transform="translate(500 500) scale(0.95) translate(-500 -380)">%s</g></svg>\n' % (bg, mark_svg(fg, True)))
        save(icon(1024, bg, fg), os.path.join(LOGO, "estia-icon-%s.png" % n), rgb=True)
    # 1. Lockups
    for kind in ("horizontal", "stacked"):
        write_lockup(kind, TEAL, INK, "estia-lockup-%s" % kind)
        write_lockup(kind, TEAL, WHITE, "estia-lockup-%s-on-dark" % kind)
        write_lockup(kind, INK, INK, "estia-lockup-%s-black" % kind)
        write_lockup(kind, WHITE, WHITE, "estia-lockup-%s-white" % kind)
    # 2. App wordmarks (same box as the old 471x104, at 3x)
    A = os.path.join(ROOT, "assets/brand")
    render_lockup("horizontal", TEAL, INK, 1413, 6, os.path.join(A, "estia-wordmark.png"), 312)
    render_lockup("horizontal", TEAL, WHITE, 1413, 6, os.path.join(A, "estia-wordmark-light.png"), 312)
    # 3. Icons
    G = os.path.join(ROOT, "assets/generated")
    ios = icon(1024, TEAL, WHITE)
    save(ios, os.path.join(G, "icon-ios-1024.png"), rgb=True)
    save(ios, os.path.join(G, "icon-android-1024.png"), rgb=True)
    save(ios, os.path.join(G, "icon-1024.png"), rgb=True)
    # Adaptive foreground: 108dp canvas, 66dp safe circle -> mark ink ~ 58% of canvas
    fg = icon(1024, None, WHITE, mark_frac=0.58, transparent=True)
    save(fg, os.path.join(G, "adaptive-icon-foreground-1024.png"))
    AI = os.path.join(ROOT, "ios/churpaydemo/Images.xcassets/AppIcon.appiconset")
    save(ios, os.path.join(AI, "App-Icon-1024x1024@1x.png"), rgb=True)
    save(icon(1024, None, TEAL, transparent=True), os.path.join(AI, "App-Icon-Dark-1024x1024@1x.png"))
    save(icon(1024, None, "#FFFFFF", transparent=True), os.path.join(AI, "App-Icon-Tinted-1024x1024@1x.png"))
    R = os.path.join(ROOT, "android/app/src/main/res")
    for d, n in (("mdpi", 1), ("hdpi", 1.5), ("xhdpi", 2), ("xxhdpi", 3), ("xxxhdpi", 4)):
        legacy = icon(1024, TEAL, WHITE, mark_frac=0.72).resize((round(48 * n),) * 2, Image.LANCZOS)
        legacy.save(os.path.join(R, "mipmap-%s/ic_launcher.webp" % d), lossless=True)
        rnd = Image.new("L", (1024,) * 2, 0); ImageDraw.Draw(rnd).ellipse([0, 0, 1023, 1023], fill=255)
        r_img = icon(1024, TEAL, WHITE, mark_frac=0.62); r_img.putalpha(rnd)
        r_img.resize((round(48 * n),) * 2, Image.LANCZOS).save(
            os.path.join(R, "mipmap-%s/ic_launcher_round.webp" % d), lossless=True)
        fg.resize((round(108 * n),) * 2, Image.LANCZOS).save(
            os.path.join(R, "mipmap-%s/ic_launcher_foreground.webp" % d), lossless=True)
        icon(1024, None, WHITE, mark_frac=0.9, transparent=True).resize(
            (round(24 * n),) * 2, Image.LANCZOS).save(os.path.join(R, "drawable-%s/notification_icon.png" % d))
        icon(1024, None, TEAL, mark_frac=0.66, bold=False, transparent=True).resize(
            (round(96 * n),) * 2, Image.LANCZOS).save(os.path.join(R, "drawable-%s/splashscreen_logo.png" % d))
    notif = icon(1024, None, WHITE, mark_frac=0.9, transparent=True)
    save(notif, os.path.join(G, "churpay-notification-mark-white.png"))
    SL = os.path.join(ROOT, "ios/churpaydemo/Images.xcassets/SplashScreenLegacy.imageset")
    for nm, px in (("image.png", 320), ("image@2x.png", 640), ("image@3x.png", 960)):
        icon(px * 2, None, TEAL, mark_frac=0.5, bold=False, transparent=True).resize(
            (px, px), Image.LANCZOS).save(os.path.join(SL, nm))
    print("ok")
