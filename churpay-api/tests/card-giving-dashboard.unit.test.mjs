// Money › Card giving as a dashboard (founder 2026-11-12: "can we make to pro dashboard instead, this page is hard to read";
// demo 7ZMuwE5yxjEiQz26BNdUKH approved "Yes, build it"). Every action stays.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const js = readFileSync(new URL("../public/super/card-giving.js", import.meta.url), "utf8");
const css = readFileSync(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");

test("layout: months beside the churches, payments and churches as tables, the check beside what to look at", () => {
  assert.match(js, /U\.grid\('two cg-top'\)/);
  assert.match(js, /U\.card\('By church this month'/);
  assert.match(js, /BetaTables\.renderInto\(listHost,\[/);
  assert.match(js, /BetaTables\.renderInto\(t,\[/);
  assert.match(js, /U\.grid\('two cg-bottom'\)/);
  assert.match(css, /\.lock \.nv-grid\.cg-top\{grid-template-columns:minmax\(0,1\.6fr\) minmax\(0,1fr\)!important\}/);
});

test("every action is still there", () => {
  for (const s of ["switchOn(null)", "switchOff(ch)", "switchOn(ch)", "changeNumber(ch)", "downloadCsv", "loadMore", "checkNow", "recordIt(it)", "setAside(it)", "pay.churchId=String(ch.churchId)", "pay.churchId=String(ch.id)", "pay.filter=f.key", "pay.range=x[0]", "pay.q=q.value"]) {
    assert.ok(js.includes(s), s);
  }
});

test("no word twice in Status; an empty month chart says so", () => {
  assert.match(js, /String\(p\.detail\)\.trim\(\)\.toLowerCase\(\)!==String\(p\.word\|\|''\)\.trim\(\)\.toLowerCase\(\)/);
  assert.match(js, /tc\.appendChild\(U\.fine\('No card gifts yet\.'\)\)/);
});
