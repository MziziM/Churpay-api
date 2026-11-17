// Kept promises (founder 2026-11-16): how a promise ends, the weekly score, and that the CRM asks for a dated next step.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { settle, score, weekRange, CONTACT_KINDS } from "../src/sales-promises.js";

const at = (s) => new Date(`${s}+02:00`);

test("a promise done on its day is kept, done after is late", () => {
  const p = { dueAt: at("2026-11-17T10:00:00") };
  assert.equal(settle(p, { contactAt: at("2026-11-17T23:30:00") }).status, "KEPT");
  assert.equal(settle(p, { contactAt: at("2026-11-17T08:00:00") }).status, "KEPT"); // early counts
  assert.equal(settle(p, { contactAt: at("2026-11-18T00:05:00") }).status, "LATE");
});

test("re-planned without contact is moved, a closed church is dropped", () => {
  const p = { dueAt: at("2026-11-17T10:00:00") };
  assert.equal(settle(p, { contactAt: null, leadOpen: true }).status, "MOVED");
  assert.equal(settle(p, { contactAt: null, leadOpen: false }).status, "DROPPED");
});

test("a note or a stage change is not contact", () => {
  assert.ok(!CONTACT_KINDS.includes("NOTE"));
  assert.ok(!CONTACT_KINDS.includes("STAGE"));
  assert.ok(CONTACT_KINDS.includes("WHATSAPP"));
});

test("the score counts kept against everything that fell due; moved and not-yet-due are left out", () => {
  const now = at("2026-11-18T12:00:00");
  const s = score([
    { status: "KEPT", dueAt: at("2026-11-16T10:00:00") },
    { status: "KEPT", dueAt: at("2026-11-17T10:00:00") },
    { status: "LATE", dueAt: at("2026-11-16T14:00:00") },
    { status: "OPEN", dueAt: at("2026-11-17T09:00:00") }, // yesterday, still open: missed
    { status: "OPEN", dueAt: at("2026-11-18T09:00:00") }, // today, due but the day is not over
    { status: "OPEN", dueAt: at("2026-11-19T09:00:00") }, // tomorrow
    { status: "MOVED", dueAt: at("2026-11-16T09:00:00") },
  ], now);
  assert.deepEqual({ kept: s.kept, late: s.late, missed: s.missed, total: s.total, rate: s.rate, dueNow: s.dueNow }, { kept: 2, late: 1, missed: 1, total: 4, rate: 50, dueNow: 1 });
  assert.equal(score([], now).rate, null);
});

test("the week runs Monday to Monday, church time", () => {
  const { from, to } = weekRange(at("2026-11-18T12:00:00")); // a Wednesday
  assert.equal(from.toISOString(), "2026-11-15T22:00:00.000Z");
  assert.equal(to.toISOString(), "2026-11-22T22:00:00.000Z");
  assert.equal(weekRange(at("2026-11-16T00:10:00")).from.toISOString(), "2026-11-15T22:00:00.000Z"); // Monday just after midnight
});

test("the CRM form asks for a dated next step and the route checks it", () => {
  const crm = fs.readFileSync(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(crm, /var mustPlan=!closed\(lead\)&&kind!=='NOTE'&&kind!=='DEMO'&&!noAnswer&&!booked;/);
  assert.match(crm, /key:'nextStepAt'[^}]*required:booked\|\|mustPlan/);
  assert.match(crm, /if\(mustPlan\) body\.needsNext=true;/);
  const routes = fs.readFileSync(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(routes, /body\.needsNext === true && isRep\(req\)/);
  assert.match(routes, /failure\(422, "Say what happens next and when before saving/);
});

test("reminders go to the rep, never to the church", () => {
  const src = fs.readFileSync(new URL("../src/sales-promises.js", import.meta.url), "utf8");
  assert.ok(!/l\.phone|whatsappNumber|contact_name/.test(src), "the module reads no church phone or contact");
  assert.match(src, /r\.phone as "repPhone"/);
});

// Founder 2026-11-17, a rep's report: a WhatsApp to a church whose planned step was already "Demo" could not be logged
// with next step "Demo" and a new date ("Say what happens next and when"): the same words counted as the old step
// left as it was, so the new date was thrown away with it.
test("the same step with a new time is planned again, not left as it was", async () => {
  process.env.DATABASE_URL ||= "postgres://localhost/unused";
  const { keptPlannedStep, contactFinishesStep } = await import("../src/routes.super-sales.js");
  const lead = { nextStep: "Demo", nextStepAt: "2026-11-17T06:00:00.000Z" };
  assert.equal(keptPlannedStep(lead, {}), true);
  assert.equal(keptPlannedStep(lead, { nextStep: "Demo" }), true);
  const morning = new Date("2026-11-17T07:00:00Z"), before = new Date("2026-11-17T05:00:00Z");
  assert.equal(keptPlannedStep(lead, { nextStep: "Demo", nextStepAt: "2026-11-17T06:00:00.000Z" }, morning), true, "the same step and a time already past: left as it was");
  // the demo is later today and the rep writes its own date and time again after a reminder WhatsApp: it still stands
  assert.equal(keptPlannedStep(lead, { nextStep: "Demo", nextStepAt: "2026-11-17T06:00:00.000Z" }, before), false);
  assert.equal(keptPlannedStep(lead, { nextStep: "Demo", nextStepAt: "" }), true);
  assert.equal(keptPlannedStep(lead, { nextStep: "Demo", nextStepAt: "2026-11-20T08:00:00.000Z" }), false, "a new date is a new plan");
  assert.equal(keptPlannedStep(lead, { nextStep: "Send pricing", nextStepAt: "2026-11-17T06:00:00.000Z" }), false);
  assert.equal(keptPlannedStep({ nextStep: "Demo", nextStepAt: null }, { nextStep: "Demo", nextStepAt: "2026-11-20T08:00:00.000Z" }), false);
  // the case itself: the WhatsApp finishes the overdue step, but only when the rep really left it as it was
  assert.equal(contactFinishesStep(lead, "WHATSAPP", "REACHED", new Date("2026-11-17T07:00:00Z")), true);
  const src = (await import("node:fs")).readFileSync(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(src, /const keptSameStep = keptPlannedStep\(lead, body\);/);
});
