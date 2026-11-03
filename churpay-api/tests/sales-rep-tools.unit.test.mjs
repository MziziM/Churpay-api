// Sales rep tools (founder 2026-10-25: 'yes build them all'): Sign up together, the demo reminder and its answers, a
// doable day, calls in the best hours, email last, a spoken note, and the first call's two questions.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { demoReplyMeaning, keepRank, balanceDays, createSignupHandoff, DEMO_REMINDER_BODY, DAY_CAP, whatsappNumber, runDemoReminders } from "../src/sales-rep-tools.js";
import { eventOf, planFreeSlots } from "../src/sales-calendar.js";

const at = (sast) => new Date(`${sast}:00+02:00`);
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("a reply to the demo reminder: the buttons, and the words people type", () => {
  assert.equal(demoReplyMeaning("Yes, see you then", "DEMO_YES"), "YES");
  assert.equal(demoReplyMeaning("Please move it", "DEMO_MOVE"), "MOVE");
  for (const t of ["YES", "yes", "Yebo", "ok", "Confirmed"]) assert.equal(demoReplyMeaning(t), "YES", t);
  for (const t of ["MOVE", "move please", "No", "can't make it", "Please move it"]) assert.equal(demoReplyMeaning(t), "MOVE", t);
  assert.equal(demoReplyMeaning("Who is this?"), "OTHER");
  assert.match(DEMO_REMINDER_BODY, /Reply YES to confirm, or MOVE/);
});

test("the demo reminder goes to the WhatsApp number when the phone field holds more than one (2026-10-26)", async () => {
  assert.equal(whatsappNumber("0113150020;+27787189649WhatsApp"), "+27787189649"); // House Of Faith
  assert.equal(whatsappNumber("011 315 0020 / 078 718 9649"), "+27787189649"); // a cellphone over a landline
  assert.equal(whatsappNumber("082 555 1234"), "+27825551234");
  assert.equal(whatsappNumber("+27 11 315 0020"), "+27113150020");
  assert.equal(whatsappNumber("WhatsApp 0787189649, office 0113150020"), "+27787189649");
  assert.equal(whatsappNumber(""), "");
  assert.equal(whatsappNumber("12345"), "");
  // a number WhatsApp refuses is not tried every few minutes: the rep is told once to call
  const sql = [];
  const lead = { id: "L1", churchName: "House Of Faith", contactName: "Ps T", phone: "0113150020", nextStep: "Demo", nextStepAt: new Date("2026-10-27T13:00:00+02:00"), ownerEmail: "sine@churpay.com", repName: "Sine" };
  const db = { any: async () => [lead], oneOrNone: async () => ({ id: "L1" }), none: async (q, p) => { sql.push([q, p]); } };
  const out = await runDemoReminders(db, { contentSid: async () => "HX1", send: async () => ({ ok: false, error: "The 'To' number +27113150020 is not a valid phone number." }), now: new Date("2026-10-26T16:30:00+02:00") });
  assert.equal(out.failed, 1);
  assert.ok(!sql.some(([q]) => /demo_reminder_for = null/.test(q)), "not tried again for this demo time");
  assert.ok(sql.some(([q, p]) => /sales_notifications/.test(q) && /Reminder not sent: House Of Faith/.test(p[3])));
  const sent = [];
  await runDemoReminders({ ...db, none: async () => {}, any: async () => [{ ...lead, phone: "0113150020;+27787189649WhatsApp" }] }, { contentSid: async () => "HX1", send: async (m) => { sent.push(m.to); return { ok: true }; }, now: new Date("2026-10-26T16:30:00+02:00") });
  assert.deepEqual(sent, ["+27787189649"]);
});

test("a full day keeps the most important and moves the rest to the next day with room", () => {
  assert.equal(keepRank({ stage: "DEMO" }), 0);
  assert.equal(keepRank({ stage: "CONTACTED", promisingAt: "2026-10-20" }), 1);
  assert.equal(keepRank({ stage: "NEW", lastActivityAt: null }), 2);
  assert.equal(keepRank({ stage: "CONTACTED", lastActivityAt: "2026-10-20" }), 3);
  const todos = [];
  for (let i = 0; i < 26; i += 1) {
    const e = eventOf({ id: `L${i}`, churchName: `Church ${i}`, nextStep: "Call again", nextStepAt: at(`2026-10-27T${String(8 + Math.floor(i / 4)).padStart(2, "0")}:${String((i % 4) * 15).padStart(2, "0")}`) });
    e.rank = i < 3 ? 0 : 3; // three churches in Demo
    todos.push(e);
  }
  const moves = balanceDays(todos, [], { cap: DAY_CAP, now: at("2026-10-27T06:00") });
  assert.equal(moves.length, 6);
  assert.ok(moves.every((m) => !["L0", "L1", "L2"].includes(m.leadId)), "churches in Demo stay");
  assert.ok(moves.every((m) => m.to.startsWith("2026-10-28")), "to the next day");
  assert.equal(balanceDays(todos.slice(0, 20), [], { cap: DAY_CAP, now: at("2026-10-27T06:00") }).length, 0);
});

test("the planner puts calls in the rep's best-answered hours first", () => {
  const slots = planFreeSlots(["CALL", "CALL", "CALL"], [], { now: at("2026-10-26T07:00"), hours: [13, 16, 9] }).map((d) => d.toISOString());
  assert.deepEqual(slots, [at("2026-10-27T13:00"), at("2026-10-27T13:30"), at("2026-10-27T16:00")].map((d) => d.toISOString()));
});

test("Sign up together fills in only church contact details, with the sign-up form's size codes", async () => {
  const saved = [];
  const fake = { none: async (sql, p) => { saved.push(p); } };
  const out = await createSignupHandoff(fake, { lead: { id: "11111111-1111-4111-8111-111111111111", churchName: "Grace Family", contactName: "Ps George", contactRole: "Senior pastor", phone: "082 555 1234", email: "g@grace.org", sizeBand: "MEDIUM", town: "Soweto" }, repEmail: "sine@churpay.com", repCode: "sine" });
  assert.match(out.url, /^https:\/\/churpay\.com\/onboarding\?rep=sine&signup=[A-Za-z0-9_-]{20,}$/);
  assert.equal(out.fields.churchSizeCategory, "100_499");
  assert.equal(out.fields.pastorFullName, "Ps George");
  assert.ok(!JSON.stringify(out.fields).match(/password|account|bank/i));
});

test("every piece is wired in", async () => {
  const sales = await read("../src/routes.super-sales.js");
  assert.match(sales, /"\/sales\/leads\/:leadId\/signup-handoff"/);
  assert.match(sales, /await settleSignupHandoffs\(db\)/);
  assert.match(sales, /planFreeSlots\(steps\.map\(stepKind\), events, \{ hours: await repBestHours\(t, ownerEmail\) \}\)/);
  assert.match(sales, /': WhatsApp them, then visit'/);
  assert.match(sales, /current_system = coalesce\(\$14, current_system\)/);
  const pub = await read("../src/routes.public.js");
  assert.match(pub, /router\.get\("\/church-onboarding\/prefill\/:token"/);
  assert.match(pub, /set sales_signup_ref = \$2/);
  const hooks = await read("../src/routes.webhooks.js");
  assert.match(hooks, /handleDemoReply\(db, \{ phone: String\(body\.From\)/);
  // the day-before demo reminder is switched off (founder 2026-11-03): reps message churches themselves
  assert.doesNotMatch(await read("../src/notification-jobs.js"), /runDemoReminders\(/);
  assert.match(await read("../src/sales-digest-jobs.js"), /const balanced = await balanceEveryone\(\)/);
  assert.match(await read("../src/routes.super-sales-ai.js"), /"\/sales\/leads\/:leadId\/ai\/transcribe"/);
  const ui = await read("../public/super/sales-crm.js");
  assert.match(ui, /function signupBox\(lead\)/);
  assert.match(ui, /function noteWithMic\(lead, opts\)/);
  assert.match(ui, /label:'What do they use now\?'/);
  assert.match(ui, /Reminder sent · no answer yet/);
  const site = await read("../../churpay-site/src/components/Onboarding.astro");
  assert.match(site, /salesSignupRef: signupRef/);
  assert.match(site, /\/api\/public\/church-onboarding\/prefill\//);
});
