import assert from "node:assert/strict";
import test from "node:test";
import { readFile } from "node:fs/promises";

// Visitors asked to stay in touch (founder 2026-10-19). db.js wants a connection string at import; nothing here queries.
process.env.DATABASE_URL = process.env.DATABASE_URL || "postgres://user:pass@127.0.0.1:5432/never";
const f = await import("../src/visitor-followups.js");
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("the thank-you comes the next morning at 09:00 church time", () => {
  assert.equal(f.thanksDueAt(new Date("2026-10-18T08:30:00Z")).toISOString(), "2026-10-19T07:00:00.000Z"); // Sun 10:30 → Mon 09:00 SAST
});

test("the invite comes on the Friday before the next Sunday, never within 36 hours of the visit", () => {
  assert.equal(f.sundayInviteDueAt(new Date("2026-10-18T08:30:00Z")).toISOString(), "2026-10-23T15:00:00.000Z"); // Sunday visit → Fri 17:00
  assert.equal(f.sundayInviteDueAt(new Date("2026-10-21T16:30:00Z")).toISOString(), "2026-10-23T15:00:00.000Z"); // Wednesday evening → this Friday
  assert.equal(f.sundayInviteDueAt(new Date("2026-10-23T09:00:00Z")).toISOString(), "2026-10-30T15:00:00.000Z"); // Friday visit → next week
});

test("STOP in English, isiZulu and Sesotho ends the messages; a normal reply does not", () => {
  for (const w of ["STOP", "stop", " Stop. ", "UNSUBSCRIBE", "Yeka", "emisa", "opt out"]) assert.ok(f.isStopWord(w), w);
  for (const w of ["Thank you", "stop by on Sunday", "Yes", ""]) assert.ok(!f.isStopWord(w), w);
});

test("the visitor's yes is kept with its words and device; the app link replaces the separate thank-you", async () => {
  const calls = [];
  const fake = { none: async (sql, p) => { calls.push([sql, p]); } };
  const r = await f.recordVisitorKeepInTouch({ tx: fake, churchId: "c", memberPk: "m", consentText: "May Grace Chapel stay in touch on WhatsApp? A thank-you, service times and events. Reply STOP any time.", device: "Door tablet", appLinkSent: true, now: new Date("2026-10-18T08:30:00Z") });
  assert.deepEqual(r.planned.map((x) => x.kind), ["SUNDAY_INVITE"], "no second thank-you after the app link thanked them");
  const consent = calls.find(([sql]) => /member_message_consent/.test(sql));
  assert.match(consent[1][2], /^May Grace Chapel stay in touch on WhatsApp\?/);
  assert.equal(consent[1][3], "Door tablet");
  const r2 = await f.recordVisitorKeepInTouch({ tx: fake, churchId: "c", memberPk: "m2", consentText: "x", appLinkSent: false, now: new Date("2026-10-18T08:30:00Z") });
  assert.deepEqual(r2.planned.map((x) => x.kind), ["THANKS", "SUNDAY_INVITE"]);
});

test("wired in: both desk routes, the job, the STOP webhook, the person sheet, and a template that says Reply STOP", async () => {
  const pay = await read("../src/routes.payments.js");
  assert.equal((pay.match(/recordVisitorKeepInTouch\(\{/g) || []).length, 2, "usher check-in and I'm new here");
  assert.match(pay, /visitorAppInvite = registerAsVisitor && toBoolean\(req\.body\?\.visitorAppInvite\) === true && \(visitorKeepInTouch \|\| req\.body\?\.visitorKeepInTouch === undefined\)/, "a new kiosk sends the app link only with the yes");
  assert.match(await read("../src/notification-jobs.js"), /results\.jobs\.visitorFollowups = await runVisitorFollowups/);
  assert.match(await read("../src/routes.webhooks.js"), /isStopWord\(inboundText\)[\s\S]*optOutByPhone/);
  assert.match(await read("../public/admin/beta-sunset.js"), /row\('ob-chat', 'Messages', messages\)/);
  const tw = await read("../src/messaging-twilio.js");
  assert.match(tw, /visitor_sunday_invite: "MARKETING"/);
  assert.match(tw, /visitor_sunday_invite: "Hi \{\{firstName\}\}[^"]*Reply STOP to stop these messages\."/);
  const kiosk = await read("../../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /t\("May \{church\} stay in touch on WhatsApp\?", \{ church \}\)/);
  assert.match(kiosk, /registerKeepInTouch && setRegisterAppInvite/, "the app link is offered only after the yes");
  const app = await read("../../App.js");
  assert.match(app, /visitorConsentText: kioskMode && registerKeepInTouch && phone/, "the words the visitor saw go with the yes");
});

test("the Sunday invite waits for Meta's approval instead of failing once", async () => {
  const lib = await read("../src/visitor-followups.js");
  assert.match(lib, /if \(sid && \(await approved\(sid\)\)\) return key;/);
  assert.match(lib, /2 \* 864e5\) await db\.none\(`update visitor_followups set status = 'SKIPPED', reason = 'TEMPLATE_NOT_APPROVED'/);
  let calls = 0;
  const fakeFetch = async () => { calls += 1; return { json: async () => ({ whatsapp: { status: "pending" } }) }; };
  assert.equal(await f.whatsappTemplateApproved("HXpending", { env: { TWILIO_ACCOUNT_SID: "a", TWILIO_AUTH_TOKEN: "b" }, fetchImpl: fakeFetch }), false);
  await f.whatsappTemplateApproved("HXpending", { env: {}, fetchImpl: fakeFetch });
  assert.equal(calls, 1, "asked of Twilio at most every 30 minutes");
});
