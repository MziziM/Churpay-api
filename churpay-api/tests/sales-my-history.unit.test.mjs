// My history (founder 2026-10-26: 'add history so that sales rep can go back and see what they were working on'): a
// rep opens their own activity, any day or period back, and can find a church by name; the server keeps a rep to their own.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("a rep's history: own entries only, any day, a church search", async () => {
  const routes = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(routes, /const repFilter = isRep\(req\) \? me\.email : email\(req\.query\.rep\) \|\| "";/);
  assert.match(routes, /loadTeamActivity\(\{ from, to, rep: repFilter, q: String\(req\.query\.q \|\| ""\) \}\)/);
  const act = await readFile(new URL("../src/sales-team-activity.js", import.meta.url), "utf8");
  assert.match(act, /const itemParams = search \? \[\.\.\.params, /); // its own parameters, never an unused one
  assert.match(act, /\$\{shown\}\$\{itemSearch\}/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /openPanel\(mine\?'My history':'Team activity'/);
  assert.match(ui, /\['90','Last 90 days'\],\['day','A day…'\]/);
  assert.match(ui, /' Day before'/);
  assert.match(ui, /activityBtn\.appendChild\(document\.createTextNode\(' My history'\)\)/);
  assert.match(ui, /if\(mine\) showEl\(rf,false\);/);
});
