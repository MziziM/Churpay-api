"""Build Churpay documents: inlines churpay-doc.css and sprite.svg (logo A + portal illustrations) (and, for decks, churpay-deck.css + churpay-deck.js) into *.src.html.
Usage: python3 brand/documents/build.py [outdir]"""
import sys, pathlib
here = pathlib.Path(__file__).parent
out = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else here / "dist"
out.mkdir(parents=True, exist_ok=True)
css = (here / "churpay-doc.css").read_text(); sprite = (here / "sprite.svg").read_text()
deck_css = (here / "churpay-deck.css").read_text(); deck_js = (here / "churpay-deck.js").read_text()
for src in here.glob("*.src.html"):
    html = src.read_text().replace("{{CSS}}", css).replace("{{SPRITE}}", sprite).replace("{{DECK_CSS}}", deck_css).replace("{{DECK_JS}}", deck_js)
    (out / src.name.replace(".src", "")).write_text(html); print(out / src.name.replace(".src", ""))
