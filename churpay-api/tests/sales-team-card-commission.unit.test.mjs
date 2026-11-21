// Founder 2026-11-21: "on my side i cant see sales rep machine commission" and "the ui/ux is off" (Sales team table).
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const src = (p) => readFile(new URL(`../${p}`, import.meta.url), "utf8");

test("the commission page is sent the card giving commission and shows it beside the plan amounts", async () => {
  const api = await src("src/routes.super-sales.js");
  assert.match(api, /cardTerms: \{ afterRand: CARD_COMMISSION_AFTER_RAND, cardMachineCents: CARD_COMMISSION\.CARD_MACHINE\.cents, tapOnPhoneCents: CARD_COMMISSION\.TAP_ON_PHONE\.cents \}/);
  const js = await src("public/super/sales-crm.js");
  assert.match(js, /\['Card machine',rands\(ct\.cardMachineCents\)\],\['Tap on Phone',rands\(ct\.tapOnPhoneCents\)\]/);
});

test("the Sales team table keeps its row buttons inside the window", async () => {
  const js = await src("public/super/sales-crm.js");
  assert.match(js, /make\('div','beta-table-host sales-team-table'\)/);
  const css = await src("public/super/sales-crm.css");
  assert.match(css, /\.sales-team-table \.page-table-actions\.beta-row-actions\{flex-wrap:wrap!important/);
  assert.match(css, /\.sales-team-table table th\{white-space:nowrap\}/);
});
