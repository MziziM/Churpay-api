import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

// The portals share one table module, but each portal's layer may override it. When a restyle pass
// adds a fresh block instead of editing the old one, the same cell ends up declared at three sizes
// and whichever rule happens to win decides how that table reads. That is invisible in the source
// and obvious on screen, so it is worth a test rather than a comment.
const FILES = ["admin/beta-sunset.css", "admin/beta-tables.css", "admin/dashboard.css", "admin/portal-tools.css", "super/sales-crm.css"];

const read = (name) => fs.readFileSync(new URL(`../public/${name}`, import.meta.url), "utf8");

// Strip @media blocks: a size that only applies on phones is a deliberate different answer, not drift.
function topLevel(css) {
  let out = "";
  for (let i = 0; i < css.length; i += 1) {
    if (css.startsWith("@media", i)) {
      const open = css.indexOf("{", i);
      if (open === -1) break;
      let depth = 0;
      let j = open;
      for (; j < css.length; j += 1) {
        if (css[j] === "{") depth += 1;
        else if (css[j] === "}" && (depth -= 1) === 0) break;
      }
      i = j;
      continue;
    }
    out += css[i];
  }
  return out;
}

// Every top-level `selector{...font-size:Npx...}` whose selector ends in the role we care about.
function sizesFor(css, roleRe) {
  const found = [];
  const rules = topLevel(css).matchAll(/([^{}]+)\{([^{}]*)\}/g);
  for (const [, selector, body] of rules) {
    const size = body.match(/font-size:\s*([0-9.]+)px/);
    if (!size) continue;
    for (const one of selector.split(",")) {
      if (roleRe.test(one.trim())) found.push({ selector: one.trim(), size: size[1] });
    }
  }
  return found;
}

const ROLES = [
  ["table column head", /\.beta-app-list\s+thead\s+th$/],
  ["table cell", /\.beta-app-list\s+tbody\s+td$/],
];

for (const [role, roleRe] of ROLES) {
  test(`every portal sizes the ${role} the same, so one table does not change size between panels`, () => {
    const all = FILES.flatMap((name) => sizesFor(read(name), roleRe).map((hit) => ({ ...hit, name })));
    assert.ok(all.length > 1, `expected the ${role} to be sized in more than one place, found ${all.length}`);
    const distinct = [...new Set(all.map((hit) => hit.size))];
    assert.equal(
      distinct.length,
      1,
      `the ${role} is declared at ${distinct.join("px, ")}px:\n` +
        all.map((hit) => `  ${hit.size}px  ${hit.name}  ${hit.selector}`).join("\n"),
    );
  });

  test(`no portal layer declares the ${role} twice, which leaves dead rules that read as the live ones`, () => {
    for (const name of FILES) {
      const hits = sizesFor(read(name), roleRe);
      const bySelector = new Map();
      for (const hit of hits) bySelector.set(hit.selector, (bySelector.get(hit.selector) || 0) + 1);
      for (const [selector, count] of bySelector) {
        assert.equal(count, 1, `${name} sizes \`${selector}\` ${count} times; only the last one renders`);
      }
    }
  });
}

test("the portal keeps its own body size, so text that inherits is not resized by a sweep", () => {
  const body = topLevel(read("admin/beta-sunset.css")).match(/(^|\})\s*body\{([^}]*)\}/);
  assert.ok(body, "beta-sunset.css no longer sets a base body size");
  assert.match(body[2], /font-size:13px/);
});

// LOCKED 2026-10-21 (founder: "the font size can we check if our tables are consistent and then lock it"). Every table
// in every live portal (church admin, owner, sales, support, team, the CRM's pop-ups, Reports) reads the same: column
// heads 11.5px, cells 13px. Checked page by page in the running portals the same day. A phone-only size inside @media
// is allowed; anything else that sizes a table head or cell differently fails here.
const LIVE = ["admin/beta-sunset.css", "admin/beta-tables.css", "admin/dashboard.css", "admin/portal-tools.css", "super/sales-crm.css", "admin/planning.css", "admin/beta-reports.css", "brand/experience.css", "assets/newlook/forms.css"];
test("every table in every portal: column heads 11.5px, cells 14.5px (the demos' tables, founder 2026-11-11; was 13px since 2026-10-21)", () => {
  const wrong = [];
  for (const name of LIVE) {
    const css = read(name);
    for (const [, selector, body] of topLevel(css).matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
      const size = body.match(/font-size:\s*([0-9.]+)px/);
      if (!size) continue;
      for (const raw of selector.split(",")) {
        const one = raw.trim(); const last = one.split(/\s+/).pop() || "";
        const isHead = /^th(\b|:|\.|\[)/.test(last) || /(^|\s|>)th$/.test(one);
        const isCell = /^td(\b|:|\.|\[)/.test(last) || /(^|\s|>)td$/.test(one) || one === "table" || one === ".tbl";
        if (isHead && size[1] !== "11.5") wrong.push(`${size[1]}px  ${name}  ${one} (heads are 11.5px)`);
        if (isCell && !isHead && size[1] !== "14.5") wrong.push(`${size[1]}px  ${name}  ${one} (cells are 14.5px)`);
      }
    }
  }
  assert.deepEqual(wrong, [], `table text is locked at 11.5px heads and 14.5px cells:\n${wrong.join("\n")}`);
});

test("the live portals load only these stylesheets for tables, so the lock covers every table", () => {
  const pages = ["admin/beta.html", "super/beta.html", "super/sales-beta.html", "super/support-beta.html", "super/team-beta.html"];
  const known = new Set(LIVE.slice().concat(["brand/tokens.css", "admin/vendor/tabler-icons/tabler-icons.min.css"]));
  for (const page of pages) {
    for (const [, href] of read(page).matchAll(/href="\/([^"?]+\.css)/g)) assert.ok(known.has(href), `${page} loads ${href}: add it to LIVE so its tables are locked too`);
  }
});
