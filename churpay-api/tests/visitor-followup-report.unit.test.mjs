// Founder 2026-11-21: "follow up should be done by system as it does but it should be better then the system reports
// than doing it in person". Churpay follows a visitor up itself; the portal reports it; a person is only asked for the
// visitors Churpay cannot message.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { showVisitorFollowup, visitorFollowupSummary } from "../src/routes.visitor-messages.js";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");

test("one word says where each visitor stands", () => {
  const base = { fullName: "Sipho Dube", phone: "0821234567", firstAt: "2026-11-15T08:00:00Z", visits: 1 };
  const waiting = showVisitorFollowup({ ...base, thanksStatus: "SENT", thanksSentAt: "2026-11-16T07:00:00Z", inviteStatus: "PENDING", inviteDueAt: "2099-01-02T15:00:00Z" });
  assert.equal(waiting.status, "Churpay is following up");
  assert.deepEqual(waiting.thanks, { word: "Sent", at: "2026-11-16T07:00:00Z", why: "" });
  assert.deepEqual(waiting.invite, { word: "Goes", at: "2099-01-02T15:00:00Z", why: "" });

  const late = showVisitorFollowup({ ...base, thanksStatus: "PENDING", thanksDueAt: "2026-01-01T07:00:00Z" });
  assert.deepEqual(late.thanks, { word: "Waiting", at: null, why: "" });
  assert.equal(late.status, "Churpay is following up");

  const done = showVisitorFollowup({ ...base, thanksStatus: "SENT", inviteStatus: "SENT" });
  assert.equal(done.status, "Followed up");
  assert.equal(done.why, "");

  // coming back is the result wanted, whatever happened to the messages
  const back = showVisitorFollowup({ ...base, visits: 2, thanksStatus: "SENT", inviteStatus: "SKIPPED", inviteReason: "CAME_BACK" });
  assert.equal(back.status, "Came back");
  assert.equal(back.invite.word, "Not needed");
  assert.equal(back.cameBack, true);
});

test("only a visitor Churpay cannot message is left for a person, with the reason", () => {
  const noYes = showVisitorFollowup({ fullName: "Thabo", phone: "0820000000", visits: 1 });
  assert.equal(noYes.status, "Needs a person");
  assert.equal(noYes.why, "Did not say yes to WhatsApp");
  const noPhone = showVisitorFollowup({ fullName: "Lerato", phone: null, visits: 1 });
  assert.equal(noPhone.why, "No phone number");
  const stopped = showVisitorFollowup({ fullName: "Zanele", phone: "0821111111", visits: 1, thanksStatus: "SENT", inviteStatus: "CANCELLED", inviteReason: "STOP" });
  assert.equal(stopped.status, "Needs a person");
  assert.equal(stopped.why, "They replied STOP");
  const failed = showVisitorFollowup({ fullName: "Musa", phone: "0822222222", visits: 1, thanksStatus: "SKIPPED", thanksReason: "TEMPLATE_NOT_APPROVED", inviteStatus: "SKIPPED", inviteReason: "TEMPLATE_NOT_APPROVED" });
  assert.equal(failed.status, "Needs a person");
  assert.equal(failed.why, "WhatsApp has not approved this message yet");
});

test("the figures count each visitor once", () => {
  const list = [{ status: "Came back" }, { status: "Came back" }, { status: "Churpay is following up" }, { status: "Followed up" }, { status: "Needs a person" }];
  assert.deepEqual(visitorFollowupSummary(list), { visitors: 5, cameBack: 2, followingUp: 1, followedUp: 1, needsPerson: 1 });
  assert.deepEqual(visitorFollowupSummary(null), { visitors: 0, cameBack: 0, followingUp: 0, followedUp: 0, needsPerson: 0 });
});

test("no task and no notice for a visitor Churpay is following up; a follow-up closes itself when they come back", () => {
  const jobs = read("src/church-growth-jobs.js"); // (it opens the database when loaded, so its words are read from the file)
  // both the list of candidates and the insert leave out visitors who have a plan in visitor_followups
  assert.equal((jobs.match(/and not exists \(select 1 from visitor_followups vf where vf\.member_pk = m\.id and vf\.church_id = \$1\)/g) || []).length, 2);
  assert.doesNotMatch(jobs, /notifyNewVisitorFollowups|VISITOR_FOLLOWUPS_OPENED/);
  assert.match(jobs, /await closeVisitorFollowupsThatCameBack\(churchId\)/);
  assert.match(jobs, /'Result: Came back\.'/);
  assert.match(jobs, /f\.followup_type = 'VISITOR_CALL'[\s\S]{0,200}c\.checked_in_at > f\.created_at \+ interval '12 hours'/);
});

test("the portal shows the report on People, Follow-ups", () => {
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /\['Came back', formatCount\(report\.cameBack\)\]/);
  assert.match(portal, /\['Need a person', formatCount\(report\.needsPerson\)\]/);
  assert.match(portal, /\{label:'Thank-you', render:function\(v\)\{ return stepWord\(v\.thanks\); \}\}/);
  assert.match(portal, /\{label:'Sunday invite', render:function\(v\)\{ return stepWord\(v\.invite\); \}\}/);
});
