"""Build Churpay documents: inlines churpay-doc.css and sprite.svg (logo A + portal illustrations) (and, for decks, churpay-deck.css + churpay-deck.js) into *.src.html.
Usage: python3 brand/documents/build.py [outdir]"""
import sys, pathlib
here = pathlib.Path(__file__).parent
out = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else here / "dist"
out.mkdir(parents=True, exist_ok=True)
css = (here / "churpay-doc.css").read_text(); sprite = (here / "sprite.svg").read_text()
deck_css = (here / "churpay-deck.css").read_text(); deck_js = (here / "churpay-deck.js").read_text()
import re, base64
def img(m):  # {{IMG:name}} -> the screenshot shots/name.jpg (or .png) as a data URI, so the page stays one file
    for ext, mime in (("jpg", "image/jpeg"), ("png", "image/png")):
        f = here / "shots" / f"{m.group(1)}.{ext}"
        if f.exists(): return f"data:{mime};base64," + base64.b64encode(f.read_bytes()).decode()
    raise SystemExit(f"missing screenshot shots/{m.group(1)}")
for src in here.glob("*.src.html"):
    html = src.read_text().replace("{{CSS}}", css).replace("{{SPRITE}}", sprite).replace("{{DECK_CSS}}", deck_css).replace("{{DECK_JS}}", deck_js)
    html = re.sub(r"\{\{SVGIMG:([a-z0-9-]+)\}\}", lambda m: "data:image/svg+xml;base64," + base64.b64encode((here.parent.parent / "churpay-api/public/assets/brand" / f"{m.group(1)}.svg").read_bytes()).decode(), html)  # live logo files, isolated as images
    html = re.sub(r"\{\{IMG:([a-z0-9-]+)\}\}", img, html)
    (out / src.name.replace(".src", "")).write_text(html); print(out / src.name.replace(".src", ""))
