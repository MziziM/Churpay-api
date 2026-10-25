// The rep review (founder 2026-10-25: 'yes build it'): numbers + CHUR AI reading in CRM › Coaching, a Monday email to
// each rep and the owner, a rep sees only their own.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { reviewPeriod, lastWeekKey, reviewFacts, reviewEmailRows } from "../src/sales-rep-review.js";

test("periods: a month or a week, in church time; last week from a Monday", () => {
  const now = new Date("2026-10-26T06:00:00Z"); // Monday 08:00 SAST
  assert.equal(lastWeekKey(now), "week:2026-10-19");
  const w = reviewPeriod("week:2026-10-19", now);
  assert.equal(w.from.toISOString(), "2026-10-18T22:00:00.000Z");
  assert.equal(w.label, "Week of 19 Oct to 25 Oct");
  const m = reviewPeriod("2026-10", now);
  assert.equal(m.kind, "month"); assert.match(m.label, /October 2026 so far/);
});

test("the facts CHUR AI gets carry every figure and no contact details", () => {
  const n = { period: { label: "October 2026 so far", kind: "month" }, effort: { entries: 735, days: 21, perDay: 35, visits: 5 }, speed: { added: 205, reached: 149, notReached: 56, medianDays: 0.8 },
    channels: { calls: 192, callsReached: 118, callRate: 61, whatsapp: 328, whatsappReplies: 76, whatsappRate: 23, emails: 105, emailReplies: 1, emailRate: 1, contacts: 634, noted: 241, noteRate: 38 },
    demos: { booked: 14, done: 4, moved: 4 }, result: { signingUp: 0, won: 0, lost: 7, lostHadSystem: 4, inDemo: 16, open: 200, target: 10 },
    hours: [{ h: 13, calls: 23, reached: 17, rate: 74 }], days: [{ day: "Thu", calls: 28, reached: 21, rate: 75 }], systems: [{ system: "Paper or Excel", n: 3 }] };
  const f = reviewFacts("Sine", n);
  for (const s of ["735", "61%", "23%", "1%", "38%", "Demos booked in the period: 14", "demos done: 4", "Target: 10", "Calls at 13:00: 23, answered 74%", "Paper or Excel"]) assert.ok(f.includes(s), s);
  assert.doesNotMatch(f, /@|\+27|0\d{9}/);
  assert.equal(reviewEmailRows(n)[1][1], "118 of 192 (61%)");
});

test("wired in: routes (a rep sees only their own), the panel, the Monday email", async () => {
  const ai = await readFile(new URL("../src/routes.super-sales-ai.js", import.meta.url), "utf8");
  assert.match(ai, /const reviewRep = \(req\) => \(isRep\(req\) \? actor\(req\) :/);
  assert.match(ai, /router\.get\("\/sales\/ai\/review"/);
  assert.match(ai, /router\.post\("\/sales\/ai\/review"/);
  const jobs = await readFile(new URL("../src/sales-digest-jobs.js", import.meta.url), "utf8");
  assert.match(jobs, /export async function runRepReviewWeekly/);
  assert.match(jobs, /`review:\$\{person\.email\}`/);
  const idx = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(idx, /await runRepReviewWeekly\(\);[\s\S]*?\}, 7, 15\);/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /function renderReview\(host\)/);
  assert.match(ui, /\[\['review','Review'\],\['notes','Notes'\]\]/);
  const mig = await readFile(new URL("../migrations/20261025_1400__sales_rep_reviews.sql", import.meta.url), "utf8");
  assert.match(mig, /create table if not exists sales_rep_reviews/);
});
