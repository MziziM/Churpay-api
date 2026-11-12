import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-11-09: 'on crm for reps and me add demo done tab'. Churches after their demo, not signed up yet; a rep
// sees only their own (the same scope() as the pipeline), the owner sees all.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("Demo done: sales sign-in, the pipeline's own rep scope, open churches only", async () => {
  const src = await read("../src/routes.super-sales.js");
  const route = src.slice(src.indexOf('"/sales/demo-done"'), src.indexOf('"/sales/leads"'));
  assert.match(route, /requireSales/);
  assert.match(route, /\$\{scope\(req, params\)\}/, "a rep sees only their own churches");
  assert.match(route, /a\.kind = 'DEMO'/);
  assert.match(route, /l\.stage not in \('TRIAL','WON','LOST'\)/);
});

test("Demo done tab sits after Pipeline in the owner CRM and the sales app, with the card giving prices", async () => {
  const owner = await read("../public/super/beta.html");
  const crm = owner.slice(owner.indexOf('data-sub="crm"'), owner.indexOf("</section>", owner.indexOf('data-sub="crm"')));
  const pills = [...crm.matchAll(/qa-label">([^<]+)</g)].map((m) => m[1]);
  const pages = [...crm.matchAll(/class="section-page[^"]*" data-page="([a-z-]+)"/g)].map((m) => m[1]);
  assert.equal(pills.length, pages.length, "pills switch pages by position");
  // Activity sits between them since 2026-11-12 (founder: Team activity as its own pill after Pipeline)
  assert.equal(pills[pills.indexOf("Pipeline") + 1], "Activity");
  assert.equal(pages[pages.indexOf("pipeline") + 1], "crmactivity");
  assert.equal(pills[pills.indexOf("Pipeline") + 2], "Demo done");
  assert.equal(pages[pages.indexOf("pipeline") + 2], "crmdemodone");
  const sales = await read("../public/super/sales-beta.html");
  assert.match(sales, /data-tab="demodone"/);
  assert.match(sales, /SalesCrm\.renderDemoDone\(\$\('slDemoDone'\),\{role:'SALES'\}\)/);
  const js = await read("../public/super/sales-crm.js");
  assert.match(js, /request\('\/demo-done'\)/);
  assert.match(js, /openCardGivingTab/);
  assert.doesNotMatch(js, /\/super\/docs\/card-giving-prices\.html/, "the prices are a CRM tab, not another page");
});

test("Card giving prices: a CRM tab in both apps, served only to signed-in sales staff", async () => {
  const src = await read("../src/routes.super-sales.js");
  const route = src.slice(src.indexOf('"/sales/card-giving-prices"'), src.indexOf('"/sales/demo-done"'));
  assert.match(route, /requireSales/);
  assert.match(route, /planResponse\(html, req\)/);
  const owner = await read("../public/super/beta.html");
  const crm = owner.slice(owner.indexOf('data-sub="crm"'), owner.indexOf("</section>", owner.indexOf('data-sub="crm"')));
  const pills = [...crm.matchAll(/qa-label">([^<]+)</g)].map((m) => m[1]);
  const pages = [...crm.matchAll(/class="section-page[^"]*" data-page="([a-z-]+)"/g)].map((m) => m[1]);
  assert.equal(pills[pills.indexOf("Demo done") + 1], "Card giving prices");
  assert.equal(pages[pages.indexOf("crmdemodone") + 1], "crmcardgiving");
  const sales = await read("../public/super/sales-beta.html");
  assert.match(sales, /data-tab="cardgiving"/);
  const { planParts } = await import("../src/plan-fragment.js");
  const p = planParts(await read("../src/data/card-giving-prices.html"));
  assert.equal(p.title, "Card giving prices");
  assert.ok(p.content.startsWith('<section class="card beta-guide"'));
  assert.doesNotMatch(p.content, /<script/);
});

test("Demo done is the demo's table panel: a table with Open buttons, no drawing rows or explanation line (founder 2026-11-12)", async () => {
  const js = await read("../public/super/sales-crm.js");
  const fn = js.slice(js.indexOf("function renderDemoDone("), js.indexOf("function renderCardGiving("));
  assert.match(fn, /BetaTables\.renderInto\(t,cols,leads,'No demos waiting',\{ariaLabel:'Demo done'\}\)/);
  assert.match(fn, /make\('a','rowbtn'\+\(daysOf\(l\)>7\?' solid':''\),'Open'\)/);
  assert.doesNotMatch(fn, /rowbtn primary/);
  assert.doesNotMatch(fn, /illoRow\(/);
  assert.doesNotMatch(fn, /Follow up while it is fresh/);
});
