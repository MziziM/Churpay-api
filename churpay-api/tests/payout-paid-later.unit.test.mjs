// A failed payout paid inside a later, bigger payout is not linked automatically (only the same amount is, because a
// guess could hide money that never arrived). The owner marks it on the failed row (founder 2026-11-19: "fix both").
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

test("only the owner can mark a failed payout as paid later, and it is written to the audit log", () => {
  const src = read("src/routes.super.js");
  const at = src.indexOf('router.post("/payouts/:payoutId/paid-later", requireSuperOwner');
  assert.ok(at > 0);
  const body = src.slice(at, at + 1400);
  assert.match(body, /status='REPLACED'.*status in \('FAILED','REVERSED'\)/s, "never a paid or pending payout");
  assert.match(body, /payout\.marked_paid_later/);
  assert.match(body, /status\(409\)/);
});

test("the owner's payouts table offers Paid later on failed rows only", () => {
  const html = read("public/super/beta.html");
  assert.match(html, /\{label:'Status',key:'status'\},\{label:'Actions',render:payoutActions\}\]/);
  assert.match(html, /function payoutActions\(row\)\{ if\(!row\.failed \|\| !row\.id \|\| notOwnerSession\(\)\) return make\('span',''\);/);
  assert.match(html, /\/paid-later', \{ method:'POST'/);
  assert.match(html, /await actionModal\(\{ title:'Paid later'/, "asks first");
});
