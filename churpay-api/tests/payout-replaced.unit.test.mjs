// A payout Paystack failed and paid again is a NEW settlement, so the failed row never changed and the owner's and the
// church's payout lists kept saying the money did not arrive (founder 2026-11-17, Raise Tabernacle R 95.37).
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("a failed payout that was paid again is marked REPLACED and linked", () => {
  const src = read("src/payouts.js");
  assert.match(src, /export async function markReplacedPayout/);
  assert.match(src, /set status = 'REPLACED', replaced_by_payout_id = \$1/);
  assert.match(src, /x\.net_to_church_amount = \$4/, "only the same amount");
  assert.match(src, /interval '45 days'/);
  assert.match(src, /await markReplacedPayout\(row\)/, "runs when a paid payout arrives");
});

test("Paystack repeating the old failure does not undo it", () => {
  assert.match(read("src/payouts.js"), /church_payouts\.status = 'REPLACED' and excluded\.status in \('FAILED','REVERSED'\) then 'REPLACED'/);
});

test("replaced payouts are left out of both payout lists and are not stuck", () => {
  assert.match(read("src/routes.super.js"), /const where = \["p\.status <> 'REPLACED'"\]/);
  assert.match(read("src/routes.payments.js"), /\["p\.church_id = \$1", "p\.status <> 'REPLACED'"\]/);
  assert.match(read("src/ops-reports.js"), /'REVERSED', 'REPLACED'\)/);
});

test("the migration allows the status and fixes the rows already there", () => {
  const sql = read("migrations/20261119_1000__payout_replaced.sql");
  assert.match(sql, /'UNKNOWN','REPLACED'/);
  assert.match(sql, /replaced_by_payout_id uuid/);
  assert.match(sql, /status = 'REPLACED', replaced_by_payout_id = s/);
});
