// Sunday objects → the portal picture sheet (founder 2026-11-11: build the new look exactly as the artifacts showed).
// Source: brand/illustrations/sunday-objects.json (one black line, one offset colour plate, paper; 87 drawings,
// the demo set plus ob-call, ob-chat, ob-mail, il-usher). Output: churpay-api/public/admin/illustrations-sunset.svg.html.
// Pages keep placing drawings by id (<use href="#ob-church">), so nothing else changes. Ids the new set does not
// draw (il-sunday, the street scene that the church card replaces surface by surface) keep their old symbol.
//
// Colours are CSS custom properties with the new look's defaults, so a page can set them:
//   --so-plate (#9ED9CF Churpay teal)  --so-ink (#121514)  --so-paper (#FFFFFF)  --so-w (1.5px)
//
// Run: node brand/illustrations/build-sunday-objects.mjs
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const SRC = path.join(here, "sunday-objects.json");
const OUT = path.resolve(here, "../../churpay-api/public/admin/illustrations-sunset.svg.html");

const STYLE = {
  paper: "fill:var(--so-paper,#FFFFFF)",
  plate: "fill:var(--so-plate,#9ED9CF);transform:translate(3.5px,3.5px)",
  ink: "stroke:var(--so-ink,#121514);stroke-width:var(--so-w,1.5px);vector-effect:non-scaling-stroke;stroke-linecap:round;stroke-linejoin:round",
  solid: "fill:var(--so-ink,#121514)",
};

// class="paper ink" etc. → one inline style (a <use> copy can't be reached by page CSS selectors, but it does
// inherit custom properties, so the colours still follow the page)
export function inlineClasses(markup) {
  return String(markup).replace(/class="([^"]*)"/g, (_m, cls) => {
    const set = new Set(cls.split(/\s+/).filter(Boolean));
    const parts = [];
    if (set.has("paper")) parts.push(STYLE.paper);
    else if (set.has("solid")) parts.push(STYLE.solid);
    else if (set.has("plate")) parts.push(STYLE.plate);
    else if (set.has("ink")) parts.push("fill:none");
    if (set.has("ink")) parts.push(STYLE.ink);
    return `style="${parts.join(";")}"`;
  });
}

export function symbolFor(id, d) {
  // paper hides what is behind, then the plate, then the line (the demo's order)
  return `<symbol id="${id}" viewBox="${d.viewBox || "0 0 96 96"}"><title>${d.label}</title>${inlineClasses(d.paper)}${inlineClasses(d.plate)}${inlineClasses(d.ink)}</symbol>`;
}

function main() {
  const drawings = JSON.parse(fs.readFileSync(SRC, "utf8"));
  const old = fs.existsSync(OUT) ? fs.readFileSync(OUT, "utf8") : "";
  const kept = [];
  for (const m of old.matchAll(/<symbol id="([^"]+)"[\s\S]*?<\/symbol>/g)) {
    if (!drawings[m[1]]) kept.push(m[0]);
  }
  const symbols = Object.entries(drawings).map(([id, d]) => symbolFor(id, d));
  const html =
    '<svg width="0" height="0" style="position:absolute" aria-hidden="true"><defs>' +
    "<!-- Sunday objects (brand/illustrations/sunday-objects.json, built by build-sunday-objects.mjs). Do not hand-edit. -->" +
    symbols.join("") +
    kept.join("") +
    "</defs></svg>\n";
  fs.writeFileSync(OUT, html);
  console.log(`${symbols.length} Sunday objects drawings, ${kept.length} kept from the old sheet (${kept.map((k) => k.match(/id="([^"]+)"/)[1]).join(", ") || "none"}) → ${path.relative(process.cwd(), OUT)}`);
}

if (process.argv[1] && fileURLToPath(import.meta.url) === path.resolve(process.argv[1])) main();
