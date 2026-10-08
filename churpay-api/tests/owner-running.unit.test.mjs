import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// db.js insists on a connection string at import; nothing here runs a query
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { driftSignals } = await import("../src/routes.super-drift.js");
const { overdueChaseStage, OVERDUE_CHASE_STAGES } = await import("../src/subscription-notice-jobs.js");
const { audienceInput, broadcastEmail } = await import("../src/routes.super-broadcasts.js");

const NOW = new Date("2026-10-08T08:00:00Z");
const daysAgo = (n) => new Date(NOW.getTime() - n * 86400000).toISOString();

test("a church going quiet: giving stopped, giving halved, check-ins stopped, invoice late (2026-10-08)", () => {
  assert.deepEqual(driftSignals({ gifts14: 0, gifts15to60: 13, lastGiftAt: daysAgo(19) }, NOW).map((s) => s.key), ["GIVING_STOPPED"]);
  assert.match(driftSignals({ gifts14: 0, gifts15to60: 13, lastGiftAt: daysAgo(19) }, NOW)[0].text, /19 days/);
  // a church that never gave much is not "stopped"
  assert.deepEqual(driftSignals({ gifts14: 0, gifts15to60: 2 }, NOW), []);
  assert.deepEqual(driftSignals({ gifts14: 2, gifts30: 4, giftsPrev30: 12 }, NOW).map((s) => s.key), ["GIVING_DOWN"]);
  assert.deepEqual(driftSignals({ gifts14: 5, gifts30: 9, giftsPrev30: 12 }, NOW), []);
  assert.deepEqual(driftSignals({ checkins14: 0, checkins15to60: 40 }, NOW).map((s) => s.key), ["CHECKINS_STOPPED"]);
  assert.deepEqual(driftSignals({ lateInvoices: 1 }, NOW).map((s) => s.key), ["INVOICE_LATE"]);
  assert.deepEqual(driftSignals({ gifts14: 6, gifts15to60: 20, gifts30: 12, giftsPrev30: 14, checkins14: 30, checkins15to60: 90 }, NOW), []);
});

test("a late invoice is chased at 3, 7 and 14 days, only the latest stage, and not past 60 days", () => {
  assert.deepEqual(OVERDUE_CHASE_STAGES, [3, 7, 14]);
  assert.equal(overdueChaseStage({ dueAt: daysAgo(2), now: NOW }), null);
  assert.deepEqual(overdueChaseStage({ dueAt: daysAgo(3), now: NOW }), { stage: 3, daysLate: 3 });
  assert.deepEqual(overdueChaseStage({ dueAt: daysAgo(9), now: NOW }), { stage: 7, daysLate: 9 });
  assert.deepEqual(overdueChaseStage({ dueAt: daysAgo(20), now: NOW }), { stage: 14, daysLate: 20 });
  assert.equal(overdueChaseStage({ dueAt: daysAgo(61), now: NOW }), null);
});

test("the chaser runs with the daily subscription jobs, skips demo churches and never repeats a stage", async () => {
  const jobs = await readFile(new URL("../src/subscription-jobs.js", import.meta.url), "utf8");
  assert.match(jobs, /sendOverdueInvoiceChasers\(/);
  const src = await readFile(new URL("../src/subscription-notice-jobs.js", import.meta.url), "utf8");
  const body = src.slice(src.indexOf("export async function sendOverdueInvoiceChasers"));
  assert.match(body, /coalesce\(c\.is_demo, false\) = false/);
  assert.match(body, /i\.status = 'ISSUED' and i\.voided_at is null/);
  assert.match(body, /EMAIL:INVOICE_OVERDUE:\$\{row\.id\}:D\$\{due\.stage\}/);
  assert.match(body, /alreadySent\(later\)/);
});

test("messages to churches: owner only, confirmed, demo and bounced addresses left out", async () => {
  assert.deepEqual(audienceInput({ plan: "NOPE", province: "  Gauteng " }), { plan: "ALL", province: "Gauteng" });
  assert.deepEqual(audienceInput({ plan: "PAYING" }), { plan: "PAYING", province: "" });
  const mail = broadcastEmail({ subject: "Easter", body: "First <b>line</b>\n\nSecond", recipientName: "Pastor", pixelUrl: "https://x/open/abc.gif" });
  assert.match(mail.html, /First &lt;b&gt;line&lt;\/b&gt;/);
  assert.match(mail.html, /open\/abc\.gif/);
  const src = await readFile(new URL("../src/routes.super-broadcasts.js", import.meta.url), "utf8");
  for (const m of src.matchAll(/router\.(get|post)\(\s*"(\/broadcasts[^"]*)",\s*(\w+)/g)) assert.equal(m[3], "requireOwner", `${m[2]} is the owner's`);
  assert.match(src, /const requireOwner = requireSuperRole\("OWNER"\);/);
  assert.match(src, /req\.body\?\.confirm !== true/);
  assert.match(src, /coalesce\(c\.is_demo, false\) = false/);
  assert.match(src, /from email_bounces b/);
  const drift = await readFile(new URL("../src/routes.super-drift.js", import.meta.url), "utf8");
  assert.match(drift, /router\.get\("\/drifting-churches", requireSuperRole\("OWNER", "STANDBY"\)/);
  assert.match(drift, /coalesce\(c\.is_demo, false\) = false/);
});
