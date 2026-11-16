import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://localhost/unused";

// Founder 2026-11-16: "Sineminci called High Favor Global · answered" arrived with the note "No answer". Done on a CRM
// row listed its outcomes in a drop-down that opened on Called, so an unanswered call was logged as answered.
test("Done on a row shows every outcome as a button, a call's three endings first", async () => {
  const crm = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(crm, /var CALL_ENDS=\[DONE_ACTIONS\[0\],DONE_ACTIONS\[1\],DONE_ACTIONS\[8\]\];/);
  assert.match(crm, /\['CALL','NO_ANSWER','No answer','phone-off',null\]/);
  assert.match(crm, /a===DONE_ACTIONS\[0\]\?'Answered':a\[2\]/);
  assert.ok(!crm.includes("{key:'action',label:'Done',type:'select'"), "no drop-down that hides No answer");
});

test("a call logged as answered whose note only says nobody picked up is saved as no answer", async () => {
  const { saysNoAnswer } = await import("../src/routes.super-sales.js");
  for (const yes of ["No answer", "no answer.", "Didn't pick up", "did not answer", "Not answered", "phone off"]) assert.equal(saysNoAnswer(yes), true, yes);
  for (const no of ["", "Answered", "Spoke to the pastor, no answer on the demo yet", "No answer from the treasurer but pastor said yes"]) assert.equal(saysNoAnswer(no), false, no);
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(src, /if \(kind === "CALL" && outcome === "REACHED" && saysNoAnswer\(body\.note\)\) outcome = "NO_ANSWER";/);
});
