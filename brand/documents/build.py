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
public = here.parent.parent / "churpay-api/public"
def data_uri(path):
    mime = {"woff2": "font/woff2", "png": "image/png", "svg": "image/svg+xml", "jpg": "image/jpeg"}[path.suffix[1:]]
    return f"data:{mime};base64," + base64.b64encode(path.read_bytes()).decode()
def portal_css(html):  # {{PORTAL_CSS}}: the church admin portal's own stylesheets (beta), fonts and only the icons the page uses
    tabler = (public / "admin/vendor/tabler-icons/tabler-icons.min.css").read_text()
    used = set(re.findall(r"\bti-([a-z0-9-]+)", html))
    icons = "".join(m[0] for m in re.finditer(r"\.ti-([a-z0-9-]+):before\{[^}]*\}", tabler) if m[1] in used)
    out = ['@font-face{font-family:"tabler-icons";font-style:normal;font-weight:400;src:url("' + data_uri(public / "admin/vendor/tabler-icons/fonts/tabler-icons.woff2") + '") format("woff2")}',
           re.search(r"\.ti\{[^}]*\}", tabler)[0], icons]
    for f in ("brand/tokens.css", "admin/beta-tables.css", "admin/dashboard.css", "admin/beta-sunset.css", "brand/experience.css"):
        out.append(re.sub(r'url\("?/((?:assets|admin)/[^")?]+)[^")]*"?\)', lambda m: f'url("{data_uri(public / m[1])}")', (public / f).read_text()))
    return "\n".join(out)
# The drawings every document gets: today's Sunday objects (the live portal's picture sheet) and, from the old sheet,
# only what the new one has no drawing for (the logo). Founder 2026-11-16: "do decks and documents" in the new look.
newlook_sprite = (public / "admin/illustrations-sunset.svg.html").read_text()
new_ids = set(re.findall(r'<symbol id="([^"]+)"', newlook_sprite))
sprite = newlook_sprite + re.sub(r'<symbol id="([^"]+)".*?</symbol>', lambda m: "" if m[1] in new_ids else m[0], sprite, flags=re.S)
for src in here.glob("*.src.html"):
    html = src.read_text()
    if "{{PORTAL_CSS}}" in html:
        html = html.replace("{{PORTAL_CSS}}", portal_css(html)).replace("{{PORTAL_SPRITE}}", newlook_sprite)
        html = re.sub(r"\{\{PUBLIC:([a-z0-9/._-]+)\}\}", lambda m: data_uri(public / m[1]), html)
    html = html.replace("{{CSS}}", css).replace("{{SPRITE}}", sprite).replace("{{DECK_CSS}}", deck_css).replace("{{DECK_JS}}", deck_js)
    # {{NEWLOOK_CSS}} / {{NEWLOOK_SPRITE}}: today's new look (scoped .nl) and its Sunday objects drawings, straight from the live portal files
    if "{{NEWLOOK_CSS}}" in html or "{{NEWLOOK_SPRITE}}" in html:
        html = html.replace("{{NEWLOOK_CSS}}", re.sub(r"@import[^;]+;", "", (here.parent.parent / "churpay-api/public" / "assets/newlook/newlook.css").read_text())).replace("{{NEWLOOK_SPRITE}}", (here.parent.parent / "churpay-api/public" / "admin/illustrations-sunset.svg.html").read_text())
    # {{LOGO:x,y,width[,colour]}} / {{MARK:x,y,height}}: the real logo symbol placed inside a drawing (word takes the colour; the mark stays teal)
    html = re.sub(r"\{\{LOGO:([0-9.]+),([0-9.]+),([0-9.]+)(?:,([^}]+))?\}\}", lambda m: f'<svg x="{m[1]}" y="{m[2]}" width="{m[3]}" height="{float(m[3])*234/1238.75:.2f}" viewBox="0 0 1238.75 234" style="color:{m[4] or "#141B22"}"><use href="#cp-logo" width="1238.75" height="234"/></svg>', html)
    html = re.sub(r"\{\{MARK:([0-9.]+),([0-9.]+),([0-9.]+)\}\}", lambda m: f'<svg x="{m[1]}" y="{m[2]}" width="{float(m[3])*216/234:.2f}" height="{m[3]}" viewBox="0 0 216 234"><use href="#cp-logo" width="1238.75" height="234"/></svg>', html)
    html = re.sub(r"\{\{SVGIMG:([a-z0-9-]+)\}\}", lambda m: "data:image/svg+xml;base64," + base64.b64encode((here.parent.parent / "churpay-api/public/assets/brand" / f"{m.group(1)}.svg").read_bytes()).decode(), html)  # live logo files, isolated as images
    html = re.sub(r"\{\{IMG:([a-z0-9-]+)\}\}", img, html)
    (out / src.name.replace(".src", "")).write_text(html); print(out / src.name.replace(".src", ""))
