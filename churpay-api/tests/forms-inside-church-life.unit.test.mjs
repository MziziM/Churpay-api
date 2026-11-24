// Founder 2026-11-24: "form transition is not like other tabs in church life". Forms is its own panel underneath, so
// opening it swapped the Church Life pill row for Forms' own pills. The Church Life row now shows there too.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const js = read("public/admin/beta-sunset.js");
const css = read("public/admin/beta-sunset.css");

test("the Forms page carries the Church Life pill row, with Forms lit, above Forms' own pills", () => {
  const fn = js.slice(js.indexOf("function syncFormsNav() {"), js.indexOf("function syncLifeNav() {"));
  // built from the pills this viewer really has in Church Life, counts included
  assert.match(fn, /return !b\.hidden && LIFE_GROUPS\.some\(function \(g\) \{ return g\[0\] === k; \}\);/);
  assert.match(fn, /\(k === 'forms' \? ' class="active" aria-current="page"' : ''\)/);
  // it sits right under the title, and Forms' own pills right under it
  assert.match(fn, /if \(hero\.nextElementSibling !== mirror\) panel\.insertBefore\(mirror, hero\.nextSibling\);/);
  assert.match(fn, /if \(tabs && mirror\.nextElementSibling !== tabs\) panel\.insertBefore\(tabs, mirror\.nextSibling\);/);
  // it is not a second .section-tabs: the portal finds a panel's pills by that class
  assert.match(fn, /el\('<div class="life-mirror" aria-label="Church Life pages"><\/div>'\)/);
});

test("a pill in that row opens the Church Life page, and the row is kept in step with Church Life", () => {
  const fn = js.slice(js.indexOf("function syncFormsNav() {"), js.indexOf("function syncLifeNav() {"));
  assert.match(fn, /goTab\('life'\);\n\s+var real = \$\$\('\.section-tabs button', life\)\.filter\(function \(x\) \{ return sectionKey\(x\) === k; \}\)\[0\]; if \(real\) real\.click\(\);/);
  assert.match(js, /function renderAll\(\) \{[^\n]*syncLifeNav\(\); syncFormsNav\(\);/);
  assert.match(js, /placeOverviews\(\); placeSubviews\(\); syncLifeNav\(\); syncFormsNav\(\); \}, ms\); \}\);/);
  // the title keeps its place: Forms' pills are put after the row, not straight after the title
  assert.match(js, /var anchor = mirror && hero\.nextElementSibling === mirror \? mirror : hero;/);
});

test("the row always shows and looks like a Church Life group with its pages under it", () => {
  assert.match(css, /\.panel > \.life-mirror,\.panel > \.life-mirror\[hidden\]\{display:flex!important\}/);
  assert.match(css, /\.panel \.life-mirror button\.active\{background:var\(--line-2\);color:var\(--ink\);border-color:var\(--ink\)/);
  assert.match(css, /\.panel \.life-mirror \+ \.section-tabs\{[^}]*border-radius:0 0 22px 22px!important/);
  assert.doesNotMatch(css, /\.life-mirror button:hover/);
});
