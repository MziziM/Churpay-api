// Founder 2026-11-20: "in portal admin please check each function flow to not confuse churches and communiction flow
// follow ups to visitors". What the check found and fixed in the visitor flow, and the dead header button.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { showVisitorMessage } from "../src/routes.visitor-messages.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");

test("each message to a visitor is shown with its state as a word, and why when it did not go", () => {
  const sent = showVisitorMessage({ kind: "THANKS", status: "SENT", sentAt: "2026-11-21T07:00:00Z", dueAt: "2026-11-21T07:00:00Z", fullName: "Lerato K", phone: "0715550000" });
  assert.deepEqual([sent.message, sent.state, sent.why, sent.at], ["Thank-you", "Sent", "", "2026-11-21T07:00:00Z"]);
  const waiting = showVisitorMessage({ kind: "SUNDAY_INVITE", status: "PENDING", dueAt: "2026-11-27T15:00:00Z" });
  assert.deepEqual([waiting.message, waiting.state, waiting.at, waiting.name], ["Sunday invite", "Waiting", "2026-11-27T15:00:00Z", "Visitor"]);
  assert.deepEqual(["state", "why"].map((k) => showVisitorMessage({ status: "CANCELLED", reason: "STOP" })[k]), ["Stopped", "They replied STOP"]);
  assert.equal(showVisitorMessage({ status: "SKIPPED", reason: "CAME_BACK" }).why, "They came back, so no invite was needed");
  assert.equal(showVisitorMessage({ status: "SKIPPED", reason: "NO_SUNDAY_SERVICE" }).why, "No Sunday service is set up to invite them to");
  assert.equal(showVisitorMessage({ status: "SKIPPED", reason: "TEMPLATE_NOT_APPROVED" }).why, "WhatsApp has not approved this message yet");
  assert.equal(showVisitorMessage({ status: "SKIPPED", reason: "monthly quota reached" }).why, "The month's message allowance is used up");
  // an unknown provider error never reaches the church as raw text
  const odd = showVisitorMessage({ status: "SKIPPED", reason: "Twilio 63016 x-y" });
  assert.deepEqual([odd.state, odd.why], ["Not sent", "The message could not be delivered"]);
});

test("the list is the signed-in church's only, behind staff sign-in", () => {
  const src = read("src/routes.visitor-messages.js");
  assert.match(src, /r\.get\("\/admin\/church-life\/visitor-messages", staff, permission\("followups\.read"\)/);
  assert.match(src, /where f\.church_id = \$1/);
  assert.match(src, /const churchId = req\.user\.church_id;/);
  assert.match(read("src/routes.payments.js"), /router\.use\(createVisitorMessagesRouter\(/);
});

test("the portal's visitor form asks the WhatsApp question the door tablet asks, and needs a phone for a yes", () => {
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /\{label:'May the church stay in touch on WhatsApp\?', name:'keepInTouch', type:'select', options:\[\{label:'Not asked', value:''\}, \{label:'They said yes', value:'yes'\}, \{label:'They said no', value:'no'\}\]\}/);
  assert.match(portal, /body\.visitorKeepInTouch = true;/);
  assert.match(portal, /if\(!body\.visitorPhone\) throw new Error\('Add the visitor/);
  // only a yes turns it on: "Not asked" and "They said no" send nothing
  assert.match(portal, /var saidYes = String\(payload\.keepInTouch \|\| ''\) === 'yes';/);
});

test("follow-ups show the phone number, and the messages sent to visitors", () => {
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /\{label:'Phone', render:function\(row\)\{ return row\.memberPhone \|\| row\.visitorContact \|\| '-'; \}\},\s+\{label:'Due'/);
  // 2026-11-21: the list of messages became a report, one line per visitor
  assert.match(portal, /appendPageSubhead\(visitorMessagesHost, 'Visitors followed up by Churpay', ''\)/);
  assert.match(portal, /\{label:'Status', render:function\(v\)\{ return v\.status \+ \(v\.why \? ' · ' \+ v\.why : ''\) \+ \(v\.assignedTo \? ' · with ' \+ v\.assignedTo : ''\); \}\}/);
});

test("a page's header button presses the button that is on the page now, not one that was replaced", () => {
  const sunset = read("public/admin/beta-sunset.js");
  assert.match(sunset, /if \(!target\.isConnected\) \{ var r = findRowA\(\);/);
  assert.match(sunset, /x\.addEventListener\('click', function \(\) \{ pressA\(b\); \}\)/);
  assert.match(sunset, /menu\.hidden = true; mBtn\.setAttribute\('aria-expanded', 'false'\); pressA\(b\); \}\)/);
  assert.doesNotMatch(sunset, /function \(\) \{ b\.click\(\); \}\); boxA\.appendChild/);
});
