import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const APP = new URL("../public/admin/beta-app.js", import.meta.url);
const SUNSET = new URL("../public/admin/beta-sunset.js", import.meta.url);
const ROUTES = new URL("../src/routes.payments.js", import.meta.url);

test("the People tab fetches the feeds its Congregation card reads", async () => {
  const app = await readFile(APP, "utf8");
  const gate = app.slice(app.indexOf("if(area==='people')"), app.indexOf("if(area==='life')"));
  // the card reads live.childrenHousehold and live.volunteerTerms; the tab must actually request them
  for (const feed of ["children-household", "volunteer-terms"]) {
    assert.ok(gate.includes(feed), `People tab does not fetch ${feed}, so the card will read an empty feed and show 0`);
  }
});

test("counts.households has a source — the card read a field nobody ever set", async () => {
  const routes = await readFile(ROUTES, "utf8");
  const sunset = await readFile(SUNSET, "utf8");
  assert.match(sunset, /counts\.households/);
  assert.match(routes, /households: Number\(householdCount \|\| 0\)/);
  assert.match(routes, /select count\(\*\)::int as count from church_households where church_id = \$1/);
});
