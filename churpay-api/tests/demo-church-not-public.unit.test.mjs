import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// 2026-09-23: seeding the sales demo church pushed churpay.com's headline figures to "R 2.8M+" and 369 members and put
// its four events on churpay.com/events. Demo data is showroom data: it never counts in public or platform totals.
const pub = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
const pay = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const sup = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
const handler = (src, head) => src.slice(src.indexOf(head), src.indexOf("\nrouter.", src.indexOf(head) + 10));

test("churpay.com's platform figures leave out the demo church", () => {
  const stats = handler(pub, 'router.get("/platform-stats"');
  assert.match(stats, /with demo as \(select id from churches where coalesce\(is_demo, false\) = true\)/);
  for (const filter of ["t.church_id not in (select id from demo)", "m.church_id not in (select id from demo)", "ar.church_id not in (select id from demo)", "ci.church_id not in (select id from demo)"]) {
    assert.ok(stats.includes(filter), `platform stats miss ${filter}`);
  }
});

test("the public events and projects lists leave out the demo church", () => {
  assert.match(handler(pay, 'router.get("/public/church-life/events"'), /and coalesce\(c\.is_demo, false\) = false/);
  assert.match(handler(pub, 'router.get("/projects"'), /and coalesce\(c\.is_demo, false\) = false/);
});

test("the owner dashboard's platform totals leave out the demo church unless it is picked", () => {
  const dash = handler(sup, 'router.get(["/dashboard/summary", "/dashboard/overview"]');
  assert.match(dash, /const churchFilterSql = churchId \? " and t\.church_id = \$1" : ` and t\.church_id not in \$\{NOT_DEMO_CHURCH\}`;/);
  assert.match(dash, /\$\{churchId \? "where c\.id = \$1" : "where coalesce\(c\.is_demo, false\) = false"\}/);
  assert.match(dash, /whereData\.push\(`t\.church_id not in \$\{NOT_DEMO_CHURCH\}`\);/);
  assert.match(dash, /and f\.church_id not in \$\{NOT_DEMO_CHURCH\}/);
});
