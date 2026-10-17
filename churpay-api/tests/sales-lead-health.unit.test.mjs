import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { buildLeadHealth, LEAK_KINDS } from "../src/sales-lead-health.js";

// founder 2026-10-17: 'for us not to loose leads what measure do we have … can we get reports of where we need to improve'
test("Lead health names the leaking churches and flags an overloaded rep", async () => {
  const lead = { id: "a", churchName: "Grace", ownerName: "Sine", nextStep: "Call", nextStepAt: new Date(Date.now() - 3 * 864e5).toISOString(), createdAt: new Date(Date.now() - 5 * 864e5).toISOString(), source: "RESEARCH", stage: "NEW", noAnswers: 3, lastAt: new Date(Date.now() - 20 * 864e5).toISOString() };
  const seen = [];
  const fakeDb = {
    one: async () => ({ open: 150, won: 1, lost: 6, neverTried: 67, added: 160, tried: 90, reached: 63, demo: 8, noSize: 101, unsureInterest: 148, noContact: 7, noRegion: 5 }),
    any: async (sql) => { seen.push(sql);
      if (/as "dueWeek"/.test(sql)) return [{ rep: "Sine", email: "sine@x", open: 150, dueWeek: 111, doneWeek: 60 }];
      if (/where l\.stage = 'LOST'/.test(sql)) return [{ category: "HAS_SYSTEM", n: 2 }];
      if (/a\.kind = 'CALL'/.test(sql)) return [{ rep: "Sine", calls: 127, reached: 66 }];
      if (/select l\.id, l\.church_name/.test(sql)) return [lead];
      return [];
    },
  };
  const h = await buildLeadHealth(fakeDb, {});
  assert.deepEqual(Object.keys(h.leaks), LEAK_KINDS.map((k) => k[0]));
  assert.equal(h.leaks.overdue[0].churchName, "Grace");
  assert.match(h.leaks.overdue[0].detail, /3 days late/);
  assert.match(h.leaks.unreachable[0].detail, /No answer ×3/);
  assert.equal(h.capacity[0].overloaded, true, "111 steps due against 60 done is too many");
  assert.equal(h.pickup[0].rate, 52);
  assert.equal(h.lost[0].label, "Already has a system");
  // a rep sees only their own churches
  seen.length = 0; await buildLeadHealth(fakeDb, { repEmail: "Sine@x" });
  assert.ok(seen.filter((s) => /from sales_leads l/.test(s)).every((s) => /lower\(l\.owner_email\) = \$1/.test(s)));
});

test("the CRM page, the Monday email and the rules are wired", async () => {
  const routes = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(routes, /"\/sales\/health",\s*requireSales/);
  assert.match(routes, /no_answer_count >= 3 and \(next_step is null or next_step ~\* '\^\(call\|whatsapp/, "a third unanswered try changes the channel");
  assert.match(routes, /lost_category = case when \$12 = 'LOST'/);
  const jobs = await readFile(new URL("../src/sales-digest-jobs.js", import.meta.url), "utf8");
  assert.match(jobs, /export async function runLeadHealthWeekly/);
  assert.match(jobs, /day !== "Monday"/);
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /runLeadHealthWeekly\(\)/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /request\('\/health'/);
  assert.match(ui, /key:'lostCategory'/);
});
