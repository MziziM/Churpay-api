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

// Founder 2026-11-24, with a photo of a rep's bell full of "Promised now: ..." lines: "sales rep doesnt want these so
// much reminders as they make her miss important ones".
const { runPromiseReminders } = await import("../src/sales-promises.js");
function fakeDb(promises) {
  const notes = [];
  return {
    notes,
    any: async (sql) => (/from sales_promises p join sales_leads l/.test(sql) && /p\.status = 'OPEN'/.test(sql) ? promises : []),
    oneOrNone: async (sql, params) => {
      if (/update sales_promises set reminders/.test(sql)) { const p = promises.find((x) => x.id === params[0]); if (!p || p.reminders[params[1]]) return null; p.reminders[params[1]] = true; return { id: p.id }; }
      return null;
    },
    none: async (sql, params) => { if (/insert into sales_notifications/.test(sql)) notes.push({ to: params[0], kind: params[1], leadId: params[2], title: params[3], body: params[4] }); },
    one: async () => ({}),
    manyOrNone: async () => [],
  };
}
const clock = (hhmm) => new Date(`2026-11-24T${hhmm}:00+02:00`);
const step = (id, church, what, hhmm, source = "STEP") => ({ id, leadId: "lead-" + id, ownerEmail: "sine@churpay.com", step: what, kind: source === "APPOINTMENT" ? "DEMO" : "CALL", source, dueAt: clock(hhmm), reminders: {}, churchName: church, repName: "Sine M", repPhone: "0820000000", phoneOn: true });

test("an ordinary promised step does not ring when it falls due", async () => {
  const db = fakeDb([step("a", "Redeemed Christian Church RSA", "First call: introduce Churpay and book a demo", "09:30"), step("b", "Great Light Bible Church", "Demo confirmation", "09:23")]);
  const sent = [];
  const out = await runPromiseReminders(db, { now: clock("09:35"), whatsapp: async (m) => { sent.push(m); return { ok: true }; } }).catch((e) => ({ error: e.message }));
  assert.equal(out.error, undefined, out.error);
  assert.deepEqual(db.notes.filter((n) => /^PROMISE_/.test(n.kind)), []);
  assert.deepEqual(sent, []);
  assert.doesNotMatch(fs.readFileSync(new URL("../src/sales-promises.js", import.meta.url), "utf8"), /`Promised now:/);
});

test("a demo keeps its reminder an hour before", async () => {
  const db = fakeDb([step("d", "Spirit-filled Word Tabernacle", "Demo via Google meet", "11:10", "APPOINTMENT")]);
  const sent = [];
  await runPromiseReminders(db, { now: clock("10:51"), whatsapp: async (m) => { sent.push(m); return { ok: true }; } });
  assert.deepEqual(db.notes.map((n) => [n.kind, n.title]), [["PROMISE_SOON", "11:10 today: Demo at Spirit-filled Word Tabernacle"]]);
  assert.equal(sent.length, 1);
});

test("steps still not done two hours later come as one reminder, not one each", async () => {
  const db = fakeDb([step("a", "Redeemed Christian Church RSA", "First call", "08:00"), step("b", "Great Light Bible Church", "Demo confirmation", "08:30"), step("c", "LightHouse Community Centre", "Feedback from board", "09:00")]);
  const sent = [];
  await runPromiseReminders(db, { now: clock("11:05"), whatsapp: async (m) => { sent.push(m); return { ok: true }; } });
  const late = db.notes.filter((n) => n.kind === "PROMISE_LATE");
  assert.equal(late.length, 1);
  assert.equal(late[0].title, "3 promised steps are late");
  assert.match(late[0].body, /Redeemed Christian Church RSA \(First call, 08:00\) · Great Light Bible Church \(Demo confirmation, 08:30\) · LightHouse Community Centre/);
  assert.equal(late[0].leadId, null);
  assert.equal(sent.length, 1);
  // run again: nothing more
  await runPromiseReminders(db, { now: clock("11:10"), whatsapp: async (m) => { sent.push(m); return { ok: true }; } });
  assert.equal(db.notes.filter((n) => n.kind === "PROMISE_LATE").length, 1);
});

test("one late step alone still names its church and opens it", async () => {
  const db = fakeDb([step("a", "Church of the Nazarene Jabulani", "Message to book demo", "08:00")]);
  await runPromiseReminders(db, { now: clock("10:05") });
  const late = db.notes.filter((n) => n.kind === "PROMISE_LATE");
  assert.deepEqual(late.map((n) => [n.title, n.body, n.leadId]), [["Two hours late: Message to book demo", "Church of the Nazarene Jabulani is waiting since 08:00.", "lead-a"]]);
});
