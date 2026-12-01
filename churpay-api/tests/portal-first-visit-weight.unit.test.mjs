// Founder 2026-11-27: "fix the slow portal". A first visit downloaded 2.9 MB: an 848 KB icon font for about 370 icons,
// two 131 KB text fonts, and then the whole page a second time. These guard what was cut.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const root = new URL("../", import.meta.url).pathname;
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const size = (p) => fs.statSync(path.join(root, p)).size;

function parseRanges(text) {
  return text.split(",").map((r) => r.trim().replace(/^U\+/i, "").split("-").map((x) => parseInt(x, 16)));
}
const inRanges = (ranges, c) => ranges.some(([a, z]) => c >= a && c <= (z ?? a));

function walk(dir, out = []) {
  for (const name of fs.readdirSync(dir, { withFileTypes: true })) {
    if (name.isDirectory()) { if (!["vendor", "node_modules", "mockups"].includes(name.name)) walk(path.join(dir, name.name), out); }
    else if (/\.(js|mjs|html|css)$/.test(name.name)) out.push(path.join(dir, name.name));
  }
  return out;
}

test("the portals download a small icon font; the full one only for an icon outside it", () => {
  const css = read("public/admin/vendor/tabler-icons/tabler-icons.min.css");
  const faces = css.match(/@font-face\{[^}]*\}/g);
  assert.equal(faces.length, 2);
  assert.match(faces[0], /tabler-icons\.woff2[^}]*unicode-range:U\+[0-9A-F]+-[0-9A-F]+\}$/, "the full font is held to icon characters, so a space never asks for it");
  assert.match(faces[1], /tabler-icons-used\.woff2/);
  assert.ok(size("public/admin/vendor/tabler-icons/fonts/tabler-icons-used.woff2") < 150 * 1024, "the small icon font stays small");

  const known = new Map(Array.from(css.matchAll(/\.ti-([a-z0-9-]+):before\{content:"\\([0-9a-f]+)"\}/g), (m) => [m[1], parseInt(m[2], 16)]));
  const small = parseRanges(faces[1].match(/unicode-range:([^}]+)\}/)[1]);
  const missing = new Set();
  for (const file of [...walk(path.join(root, "public")), ...walk(path.join(root, "src"))]) {
    const text = fs.readFileSync(file, "utf8");
    for (const m of text.matchAll(/ti-([a-z0-9]+(?:-[a-z0-9]+)*)/g)) {
      let word = m[1];
      while (word && !known.has(word)) word = word.includes("-") ? word.slice(0, word.lastIndexOf("-")) : "";
      if (word && !inRanges(small, known.get(word))) missing.add(word);
    }
    for (const m of text.matchAll(/content:\s*["']\\([0-9a-f]{4,5})["']/g)) {
      const c = parseInt(m[1], 16);
      if ([...known.values()].includes(c) && !inRanges(small, c)) missing.add("\\" + m[1]);
    }
  }
  assert.deepEqual([...missing], [], "an icon was added: run python3 scripts/build-icon-subset.py");
});

test("the text font's everyday characters come from small files, at one address each", () => {
  const tokens = read("public/brand/tokens.css");
  const signIn = read("public/admin/index.html");
  for (const name of ["Regular", "News", "Bold", "ExtraBold", "Heavy"]) {
    const file = `public/assets/fonts/CodecPro-${name}-latin.woff2`;
    assert.ok(size(file) < 70 * 1024, file);
    const face = new RegExp(`url\\("/assets/fonts/CodecPro-${name}-latin\\.woff2"\\) format\\("woff2"\\);[^}]*unicode-range: U\\+20-7E`);
    assert.match(tokens, face, "tokens.css " + name);
    assert.match(signIn, face, "sign-in page " + name);
    assert.ok(tokens.indexOf(`CodecPro-${name}-latin.woff2`) > tokens.indexOf(`CodecPro-${name}.woff2`), "the small file is listed after the full one, so the browser tries it first");
  }
  assert.doesNotMatch(signIn, /rel="preload" href="\/admin\/fonts\/CodecPro/, "the sign-in page no longer fetches two full files up front");
});

test("a first visit loads the page once: the worker taking over is not a reason to load it all again", () => {
  const app = read("public/admin/beta-app.js");
  assert.match(app, /var betaSwHadController = !!navigator\.serviceWorker\.controller;\s+navigator\.serviceWorker\.addEventListener\('controllerchange', function\(\)\{\s+if\(!betaSwHadController\)\{ betaSwHadController = true; return; \}/);
  assert.match(read("public/admin/index.html"), /var adminSwHadController = !!navigator\.serviceWorker\.controller;[\s\S]{0,200}if \(!adminSwHadController\) \{ adminSwHadController = true; return; \}/);
});

// Founder 2026-11-27: "put real figtree". The file that shipped held only accented letters and the capital A (10 KB),
// so every page was drawn in each device's own font. The real one is built by scripts/build-figtree.py.
test("the Figtree file is the real font, not the accented-letters piece", () => {
  const bytes = size("public/assets/fonts/Figtree-Variable.woff2");
  assert.ok(bytes > 40 * 1024 && bytes < 90 * 1024, "Figtree-Variable.woff2 is " + bytes + " bytes");
  assert.match(read("scripts/build-figtree.py"), /MAX_DRIFT = 4/);
});

// Found 2026-11-27 at 320 wide: the People table pushed the whole page sideways, and the calendar sat 4 px over.
test("on a phone a wide table scrolls in its own box and the calendar keeps to the screen", () => {
  const css = read("public/admin/beta-sunset.css");
  assert.match(css, /@media \(max-width:640px\)\{:is\(\.panel\.has-sunset,\.beta-full-panel\) \.page-table-wrap\.beta-app-list\{overflow-x:auto!important/);
  assert.match(css, /@media \(max-width:900px\)\{\.cal-m\{grid-template-columns:minmax\(0,1fr\)\}/);
  assert.match(css, /\.cal-days\{display:grid;grid-template-columns:repeat\(7,minmax\(0,1fr\)\)/);
  assert.equal(size("public/assets/fonts/Figtree-Variable.woff2"), size("../churpay-site/public/assets/fonts/Figtree-Variable.woff2"), "the website carries the same real Figtree");
});

// Found 2026-12-01 (founder: "the x is still not in centre for closing"): the small icon font drew every icon too far
// left, the close cross by 3.6 px and the worst icon by 5.8 px, because saving it recalculated each glyph's left edge
// without moving its side bearing to match. The build now sets the two equal and refuses to finish if any differ.
test("the small icon font keeps every icon where the full font draws it", () => {
  const build = read("scripts/build-icon-subset.py");
  assert.match(build, /glyph\.recalcBounds\(glyf\)\s+hmtx\[name\] = \(hmtx\[name\]\[0\], glyph\.xMin\)/);
  assert.match(build, /icons would be drawn out of place/);
});
