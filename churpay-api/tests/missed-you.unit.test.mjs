// Founder 2026-11-24: "on whatsapp add we missed you personal texted when member didnt come to church". One warm
// WhatsApp message to a member who usually comes and has missed two Sundays in a row; Churpay sends it and reports it.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { showMissedYou } from "../src/routes.visitor-messages.js";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const src = read("src/missed-you.js");

test("the wording is a WhatsApp template with the member's name and the church's name, and a way to stop", async () => {
  const tw = await import("../src/messaging-twilio.js");
  const body = tw.MESSAGE_TEMPLATE_BODIES.member_missed_you;
  assert.match(body, /^Hi \{\{firstName\}\}, we missed you at \{\{churchName\}\}/);
  assert.match(body, /Reply STOP to stop these messages\.$/);
  assert.deepEqual(tw.missingTemplateValues("member_missed_you", { firstName: "Lesedi", churchName: "Grace Family Church" }), []);
  assert.deepEqual(tw.missingTemplateValues("member_missed_you", { firstName: "Lesedi" }), ["churchName"]);
  assert.match(read("src/messaging-twilio.js"), /member_missed_you: "MARKETING",/);
});

test("nothing is planned or sent before WhatsApp has approved the wording", () => {
  const plan = src.slice(src.indexOf("export async function planMissedYou"), src.indexOf("const rows = await db.any("));
  assert.match(plan, /if \(!sid \|\| !\(await approved\(sid\)\)\) return 0;/);
  const run = src.slice(src.indexOf("export async function runMissedYou"));
  assert.match(run, /if \(!sid \|\| !\(await approved\(sid\)\)\) \{/);
  assert.match(run, /reason = 'TEMPLATE_NOT_APPROVED'/);
});

test("who gets it: a church that uses check-in, a member who usually comes, two Sundays missed, consent, no apology", () => {
  assert.match(src, /MISSED_YOU_RULES = Object\.freeze\(\{ MIN_CHECKED_IN: 5, REGULAR_SUNDAYS: 2, LOOK_BACK_SUNDAYS: 6, REPEAT_DAYS: 56, PLAN_WITHIN_DAYS: 3 \}\)/);
  // both Sundays had people checked in, one week apart
  assert.match(src, /having count\(distinct c\.member_pk\) >= \$\{R\.MIN_CHECKED_IN\}/);
  assert.match(src, /exists \(select 1 from sundays s where s\.church_id = l\.church_id and s\.d = l\.l1 - 7\)/);
  // a regular
  assert.match(src, /having count\(distinct s\.service_date\) >= \$\{R\.REGULAR_SUNDAYS\}/);
  // agreed to WhatsApp, not a visitor, an adult, not a device
  assert.match(src, /mmc\.whatsapp_opt_in and mmc\.opted_out_at is null/);
  assert.match(src, /and \$\{NOT_VISITOR\}/);
  assert.match(src, /m\.date_of_birth <= today\.d - interval '18 years'/);
  // came to nothing since, in the building or online, and sent no apology
  assert.match(src, /s\.service_date >= r\.l2\)/);
  assert.match(src, /from church_service_stream_checkins sc/);
  assert.match(src, /from church_apologies a left join church_services s on s\.id = a\.service_id/);
  // once per absence and not again for eight weeks; the Tuesday after, 10:00
  assert.match(src, /on conflict \(member_pk, missed_since\) do nothing/);
  assert.match(src, /x\.created_at > \$1::timestamptz - interval '\$\{R\.REPEAT_DAYS\} days'/);
  assert.match(src, /\(\(r\.l1 \+ 2\)::timestamp \+ interval '10 hours'\) at time zone/);
});

test("it is sent once, only on WhatsApp, and dropped if they came back or no longer agree", () => {
  assert.match(src, /update member_missed_you set status = 'SENT', sent_at = now\(\) where id = \$1 and status = 'PENDING' returning id/);
  assert.match(src, /if \(!f\.stillAgrees\) \{ await undo\("NO_CONSENT"\); continue; \}/);
  assert.match(src, /if \(back\) \{ await undo\("CAME_BACK"\); continue; \}/);
  assert.match(src, /templateKey: MISSED_YOU_TEMPLATE, vars: \{ firstName, churchName \}, preferredChannels: \["WHATSAPP"\]/);
  assert.match(read("src/notification-jobs.js"), /results\.jobs\.missedYou = await runMissedYou\(\{ dispatchMessage, contentSidFor: resolveTwilioContentSid \}\)/);
  assert.match(read("migrations/20261124_1400__member_missed_you.sql"), /unique \(member_pk, missed_since\)/);
});

test("the church sees it as a report: what went, and whether they are back", () => {
  assert.deepEqual(showMissedYou({ fullName: "Lesedi Makhene", status: "SENT", sentAt: "2026-11-24T08:00:00Z", missedSince: "2026-11-15", cameBack: true }),
    { id: null, memberPk: null, name: "Lesedi Makhene", phone: null, missedSince: "2026-11-15", message: "Sent", messageAt: "2026-11-24T08:00:00Z", why: "", status: "Came back" });
  assert.equal(showMissedYou({ status: "SKIPPED", reason: "CAME_BACK" }).message, "Not needed");
  assert.equal(showMissedYou({ status: "SKIPPED", reason: "NO_CONSENT" }).why, "They no longer agree to WhatsApp");
  assert.equal(showMissedYou({ status: "SENT" }).status, "Not back yet");
  const app = read("public/admin/beta-app.js");
  assert.match(app, /appendPageSubhead\(missedHost, 'Members Churpay told they were missed', ''\);/);
  assert.match(app, /if\(!missed\.length\) return;/);
});
