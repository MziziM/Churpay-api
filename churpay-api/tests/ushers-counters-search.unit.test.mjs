// founder 2026-11-20: "how can we show all the church members just add people by searching". Ushers and counters
// listed every member of the church (157 rows at Great Commission, and only the first 120 were reachable).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const app = fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");

test("the table lists only people who have a PIN", () => {
  assert.match(app, /appendGeneratedTable\(card, counterColumns, counters\.filter\(function\(row\)\{ return row\.hasCounterPin; \}\), 'Nobody has a PIN yet\. Search for a member above\.'\)/);
  assert.ok(app.indexOf("counterInput.placeholder='Search for a member to add'") < app.indexOf("'Nobody has a PIN yet. Search for a member above.'"), "the search comes before the list");
  assert.doesNotMatch(app, /counters\.slice\(0,120\)/);
});

test("anyone else is added by searching, eight at a time", () => {
  assert.match(app, /counterLabel\.appendChild\(make\('span','','Add an usher or counter'\)\)/);
  assert.match(app, /if\(row\.hasCounterPin\) return false;/, "people who already have one are not offered again");
  assert.match(app, /found\.slice\(0,8\)/);
  assert.match(app, /counterInput\.addEventListener\('input', findCounters\)/);
});
