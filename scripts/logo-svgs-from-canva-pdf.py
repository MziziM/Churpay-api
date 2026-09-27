#!/usr/bin/env python3
"""True vector logo files from the founder's Canva master (CHURPAY FINAL LoGO, DAHJE_ZTOHo), exported as PDF.

Canva's PDF keeps the mark as shapes and "churpay" as text; PyMuPDF writes each page as SVG with the text turned into
outlines. This script only removes the page backgrounds Canva adds and trims the view box to the artwork, so nothing
is redrawn. Page 1 = black word, page 2 = white word (dark backgrounds), page 3 = the mark.

  python3 scripts/logo-svgs-from-canva-pdf.py <canva-export.pdf>      (pip install pymupdf)
Run after scripts/generate-logo-canva.py, which writes the PNG files.
"""
import json, os, re, sys
import pymupdf

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEAL = "#09a895"


def page_svg(page):
    svg = page.get_svg_image(text_as_path=True)
    # Canva's PDF paints two full-page background rectangles first (white, or black behind the white word)
    for n in (1, 2):
        svg, count = re.subn(r'<g clip-path="url\(#clip_%d\)">\s*<path [^>]*/>\s*</g>\s*' % n, "", svg, count=1)
        if count != 1:
            raise SystemExit(f"page {page.number + 1}: background group {n} not found; Canva's export changed")
    svg = re.sub(r' xmlns:inkscape="[^"]*"', "", svg)
    return trim(svg)


def trim(svg):
    """Set the view box to the drawn artwork, measured by rendering the SVG itself."""
    w, h = (float(v) for v in re.search(r'width="([\d.]+)" height="([\d.]+)"', svg).groups())
    doc = pymupdf.open(stream=svg.encode(), filetype="svg")
    scale = 4
    pix = doc[0].get_pixmap(matrix=pymupdf.Matrix(scale, scale), alpha=True)
    alpha = pix.samples[pix.n - 1::pix.n]
    x0, y0, x1, y1 = pix.width, pix.height, 0, 0
    for y in range(pix.height):
        row = alpha[y * pix.width:(y + 1) * pix.width]
        xs = [x for x, a in enumerate(row) if a > 8]
        if xs:
            y0, y1 = min(y0, y), max(y1, y)
            x0, x1 = min(x0, xs[0]), max(x1, xs[-1])
    box = (x0 / scale, y0 / scale, (x1 + 1 - x0) / scale, (y1 + 1 - y0) / scale)
    return re.sub(rf'width="{w:g}" height="{h:g}" viewBox="[^"]*"', 'viewBox="%.2f %.2f %.2f %.2f"' % box, svg, count=1)


def main(pdf):
    pages = [page_svg(p) for p in pymupdf.open(pdf)]
    black_word, white_word, mark = pages[0], pages[1], pages[2]
    white_mark = mark.replace(f'fill="{TEAL}"', 'fill="#ffffff"')
    out = lambda *p: os.path.join(ROOT, *p)
    open(out("brand/churpay-logo-a.svg"), "w").write(black_word + "\n")
    open(out("brand/churpay-mark-a.svg"), "w").write(mark + "\n")
    with open(out("brand/logo-svg.js"), "w") as js:
        js.write("// from the founder's Canva logo (CHURPAY FINAL LoGO) PDF export by scripts/logo-svgs-from-canva-pdf.py\n")
        js.write(f"export const lockupSvgXml = {json.dumps(black_word)};\n")
        js.write(f"export const markSvgXml = {json.dumps(mark)};\n")
    for folder in ("churpay-api/public/assets/brand", "churpay-api/public/assets"):
        for name, svg in (("churpay-logo.svg", black_word), ("churpay-logo-bold.svg", black_word),
                          ("churpay-logo-light.svg", white_word), ("churpay-mark.svg", mark),
                          ("churpay-mark-white.svg", white_mark)):
            p = out(folder, name)
            if os.path.exists(p):
                open(p, "w").write(svg + "\n")
    print("vector logo files written from", os.path.basename(pdf))


if __name__ == "__main__":
    main(sys.argv[1])
