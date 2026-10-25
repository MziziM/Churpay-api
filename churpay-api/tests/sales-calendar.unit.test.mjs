// CRM calendar (founder 2026-10-22: "yes build all four", plan CdZ1wmRyQpMNKfy2Fyzi6P): a rep can no longer book two
// churches at once. Appointments (demos, visits) block time with driving between stops in person; calls and messages
// fit around them; every way a time gets booked goes through one check; the website offers only free times.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import {
  stepKind, eventOf, clashesFor, checkBooking, planFreeSlots, tidyMoves, drivingBlocks, freeForDemo, driveBetween, clashMessage,
} from "../src/sales-calendar.js";

const at = (sast) => new Date(`${sast}:00+02:00`); // "2026-10-28T12:00" church time
const ev = (id, step, when, more = {}) => eventOf({ id, churchName: id, nextStep: step, nextStepAt: at(when), ...more });
const NOW = at("2026-10-22T07:00");

test("what a step is, from the words reps really use", () => {
  const cases = {
    "Demo": "DEMO", "Demo with the board": "DEMO", "Demo online · Google Meet": "DEMO",
    "First call: introduce Churpay and book a demo": "CALL", "Call to book demo": "CALL", "Call again": "CALL",
    "Message to book demo": "MESSAGE", "Follow-up Email to book a demo": "MESSAGE", "WhatsApp: thank them and send the sign-up link": "MESSAGE",
    "Visit the church: introduce Churpay": "VISIT", "Visit the church": "VISIT",
    "Await reply": "TASK", "Check in a months time": "TASK",
  };
  for (const [words, kind] of Object.entries(cases)) assert.equal(stepKind(words), kind, words);
  assert.equal(ev("a", "Demo online · Google Meet", "2026-10-28T09:00").online, true);
  assert.equal(ev("a", "Demo", "2026-10-28T09:00").online, false);
  assert.equal(ev("a", "Demo", "2026-10-28T09:00").minutes, 45);
  assert.equal(ev("a", "Visit the church", "2026-10-28T09:00").minutes, 60);
});

test("a demo on another demo is refused with free times; Book anyway keeps it", () => {
  const week = [ev("St Pius X", "Demo", "2026-10-28T12:00", { city: "Pretoria" })];
  const booking = ev("Mighty Fortress", "Demo", "2026-10-28T12:00", { city: "Pretoria" });
  const r = checkBooking(booking, week, { now: NOW });
  assert.equal(r.ok, false);
  assert.equal(r.clashes[0].reason, "OVERLAP");
  // the first free time leaves the 45 minutes and 30 minutes of driving: 12:45 + 30 = 13:15
  assert.equal(r.suggestions[0].toISOString(), at("2026-10-28T13:15").toISOString());
  assert.ok(r.suggestions.length >= 3);
  assert.match(clashMessage(booking, r.clashes), /is your demo at St Pius X/);
  assert.equal(checkBooking(booking, week, { force: true, now: NOW }).forced, true);
});

test("driving time sits between stops in person, an hour across cities, none around an online demo", () => {
  const visit = ev("Grace", "Visit the church", "2026-10-28T09:00", { city: "Johannesburg" });
  const close = ev("Hope", "Visit the church", "2026-10-28T10:15", { city: "Johannesburg" });
  assert.equal(clashesFor(close, [visit])[0].reason, "DRIVE"); // 15 minutes after the visit ends
  assert.equal(clashesFor(ev("Hope", "Visit the church", "2026-10-28T10:30", { city: "Johannesburg" }), [visit]).length, 0);
  assert.equal(driveBetween(visit, ev("Zion", "Demo", "2026-10-28T11:00", { city: "Pretoria" })), 60);
  assert.equal(clashesFor(ev("Bethel", "Demo online · Google Meet", "2026-10-28T10:00"), [visit]).length, 0);
  assert.equal(driveBetween(visit, ev("x", "Visit the church", "2026-10-28T12:00", { driveMinutes: 45 })), 45); // what the rep set
});

test("a call on a demo moves to the next free gap by itself; a message only keeps off the demo", () => {
  const week = [ev("Living Waters", "Demo online · Google Meet", "2026-10-22T09:14")];
  const call = ev("Rhema", "First call: introduce Churpay and book a demo", "2026-10-22T09:30");
  const r = checkBooking(call, week, { now: NOW });
  assert.equal(r.ok, true);
  assert.equal(r.at.toISOString(), at("2026-10-22T10:00").toISOString()); // the demo ends 09:59
  assert.match(r.moved.because.churchName, /Living Waters/);
  // two calls at the same minute: the second one moves; two messages may share a minute
  assert.equal(clashesFor(ev("b", "Call again", "2026-10-23T09:00"), [ev("a", "Call again", "2026-10-23T09:00")]).length, 1);
  assert.equal(clashesFor(ev("b", "Message to book demo", "2026-10-23T09:00"), [ev("a", "Message to book demo", "2026-10-23T09:00")]).length, 0);
});

test("the planner puts first steps around demos, ten a day, never on the weekend", () => {
  const week = [ev("Zion", "Demo online · Google Meet", "2026-10-23T09:30")];
  const slots = planFreeSlots(["CALL", "CALL", "CALL"], week, { now: at("2026-10-22T08:00") }).map((d) => d.toISOString());
  assert.equal(slots[0], at("2026-10-23T09:00").toISOString()); // ends 09:15, before the demo
  assert.equal(slots[1], at("2026-10-23T10:30").toISOString()); // after it (09:30–10:15)
  // a demo at the church keeps 30 minutes of driving free on each side
  assert.equal(planFreeSlots(["CALL"], [ev("Zion", "Demo", "2026-10-23T09:30")], { now: at("2026-10-22T08:00") })[0].toISOString(), at("2026-10-23T11:00").toISOString());
  assert.ok(!slots.includes(at("2026-10-23T09:30").toISOString()) && !slots.includes(at("2026-10-23T10:00").toISOString()));
  const many = planFreeSlots(Array(12).fill("CALL"), [], { now: at("2026-10-22T08:00") });
  assert.equal(many[10].toISOString(), at("2026-10-26T09:00").toISOString()); // Friday full at ten: Monday next
});

test("tidying moves calls and messages off the demos and leaves demos and visits where they are", () => {
  const events = [
    ev("Living Waters", "Demo online · Google Meet", "2026-10-23T09:14"),
    ev("A", "Message to book demo", "2026-10-23T09:30"),
    ev("B", "First call: introduce Churpay and book a demo", "2026-10-23T09:30"),
    ev("C", "Visit the church", "2026-10-23T11:00"),
    ev("D", "Call again", "2026-10-23T14:00"),
  ];
  const moves = tidyMoves(events, { now: NOW });
  assert.deepEqual(moves.map((m) => m.leadId).sort(), ["A", "B"]);
  assert.ok(moves.every((m) => new Date(m.to) >= at("2026-10-23T10:00")));
  assert.equal(tidyMoves(events.map((e) => { const m = moves.find((x) => x.leadId === e.leadId); return m ? { ...e, start: new Date(m.to), end: new Date(new Date(m.to).getTime() + e.minutes * 60000) } : e; }), { now: NOW }).length, 0);
  // a call that was fine keeps its time; the one moved goes after it
  const two = tidyMoves([ev("Demo", "Demo", "2026-10-28T12:00"), ev("R", "Call to book demo", "2026-10-28T12:15"), ev("C", "Call to book demo", "2026-10-28T13:15")], { now: NOW });
  assert.deepEqual(two.map((m) => [m.leadId, m.to]), [["R", at("2026-10-28T13:30").toISOString()]]);
  const drive = drivingBlocks([ev("C", "Visit the church", "2026-10-23T09:00"), ev("E", "Demo", "2026-10-23T12:00")]);
  assert.equal(drive.length, 1); assert.equal(drive[0].minutes, 30); assert.equal(drive[0].short, false);
});

test("the website offers a demo time only when someone who takes demos is free", () => {
  const week = [ev("St Pius X", "Demo", "2026-10-28T12:00")];
  assert.equal(freeForDemo(week, at("2026-10-28T12:30")), false);
  assert.equal(freeForDemo(week, at("2026-10-28T13:00")), true); // online: no driving needed
  assert.equal(freeForDemo(week, at("2026-10-28T13:00"), "At the church"), false); // in person: 30 minutes to drive
  // nor while the rep drives between two visits (Soweto 09:00–10:00, then Pretoria at 12:00: an hour on the road)
  const day = [ev("Grace", "Visit the church", "2026-10-28T09:00", { city: "Johannesburg" }), ev("St Pius X", "Demo", "2026-10-28T12:00", { city: "Pretoria" })];
  assert.equal(freeForDemo(day, at("2026-10-28T10:00")), false);
  assert.equal(freeForDemo(day, at("2026-10-28T11:00")), true);
});

test("every way a time gets booked goes through the check", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const route = (path) => src.slice(src.indexOf(path), src.indexOf("router.", src.indexOf(path) + 10));
  assert.match(route('router.post(\n    "/sales/leads",'), /guardBooking\(db, \{ lead: \{ id: null/);
  assert.match(src.slice(src.indexOf('router.patch(\n    "/sales/leads/:leadId"'), src.indexOf('"/sales/leads/:leadId/activities"')), /guardBooking\(db,[\s\S]*refusedBooking/);
  assert.match(route('"/sales/leads/:leadId/activities"'), /guardBooking\(db, \{ lead, ownerEmail: lead\.ownerEmail/);
  assert.match(route('"/sales/leads/:leadId/postpone"'), /guardBooking\(db,[\s\S]*bookAnyway/);
  assert.match(route('"/sales/visits/plan"'), /freeTimes\(visit, \[\.\.\.others, \.\.\.placed\]/);
  assert.match(src, /const slots = planFreeSlots\(steps\.map\(stepKind\), events, \{ hours: /);
  assert.match(src, /const free = await repsFreeForLead\(db, pool\.map/);
  assert.match(src, /e\.details \? e\.details : \{\}/);
  const pub = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
  assert.match(pub, /await busyDemoSlots\(db, \{ days, slots: BOOK_DEMO_TIME_SLOTS \}\)/);
  assert.match(pub, /crmBusy\.some\(\(slot\) => slot\.date === preferredDate && slot\.time === preferredTime\)/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /res\.status===409&&json&&json\.code==='CLASH'/);
  assert.match(ui, /again\.bookAnyway=true/);
  assert.match(ui, /data-view','calendar'/);
  assert.match(ui, /noClash:true/); // the offline outbox never pops a dialog
  const mig = await readFile(new URL("../migrations/20261022_1500__sales_calendar.sql", import.meta.url), "utf8");
  assert.match(mig, /add column if not exists drive_minutes integer/);
});

test("the calendar's styles never touch the lead page's calendar links (founder 2026-10-24: 'below booked ui/ux it is cluttered')", async () => {
  // .sales-crm-cal is the Add to Google Calendar / Apple or Outlook pill; the calendar view has its own .sales-crm-calview
  const css = await readFile(new URL("../public/super/sales-crm.css", import.meta.url), "utf8");
  const rules = css.match(/(^|\})\s*\.sales-crm-cal\s*\{[^}]*\}/g) || [];
  assert.equal(rules.length, 1);
  assert.doesNotMatch(rules[0], /display/);
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /var wrap=make\('div','sales-crm-calview'\);/);
});
