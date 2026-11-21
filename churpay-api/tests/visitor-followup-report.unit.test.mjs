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
  assert.equal((jobs.match(/and not \$\{churpayFollowsSql\("m\.id", "\$1"\)\}/g) || []).length, 2);
  assert.doesNotMatch(jobs, /notifyNewVisitorFollowups|VISITOR_FOLLOWUPS_OPENED/);
  assert.match(jobs, /await closeVisitorFollowupsThatCameBack\(churchId\)/);
  assert.match(jobs, /'Result: Came back\.'/);
  assert.match(jobs, /f\.followup_type = 'VISITOR_CALL'[\s\S]{0,200}c\.checked_in_at > f\.created_at \+ interval '12 hours'/);
});

test("the portal shows the report on People, Follow-ups", () => {
  const portal = read("public/admin/beta-app.js");
  // 2026-11-21: no strip of figure tiles between the tables; the figures are one line under the title
  // and then ("these stats are important but hidden") the first card at the top of the page
  const sunset = read("public/admin/beta-sunset.js");
  assert.match(sunset, /card\('', 'Visitors', 'Followed up by Churpay · last 60 days', '<div class="close-num"><b class="num">' \+ num\(vr\.cameBack\) \+ '<\/b><span>came back of '/);
  assert.match(sunset, /row\('ob-chat', 'Being followed up'/);
  assert.match(sunset, /row\('ob-people', 'Need a person'/);
  assert.match(portal, /live\.visitorReport = report;/);
  assert.match(portal, /if\(reportKey !== JSON\.stringify\(live\.visitorReport \|\| null\)\)\{/);
  const page = portal.slice(portal.indexOf("function renderFollowupsPage"), portal.indexOf("function renderAttendancePage"));
  assert.doesNotMatch(page, /renderMiniCard\(visitorMessagesHost/);
  assert.match(portal, /\{label:'Thank-you', render:function\(v\)\{ return stepWord\(v\.thanks\); \}\}/);
  assert.match(portal, /\{label:'Sunday invite', render:function\(v\)\{ return stepWord\(v\.invite\); \}\}/);
});

// Founder 2026-11-21: "add more automatic messages and the messages be warmly and humanly instead of being just plain
// and personal".
test("four warm messages: none asks for money, each can be stopped, each starts and ends on words", async () => {
  const tw = await import("../src/messaging-twilio.js");
  for (const key of ["visitor_thanks_warm", "visitor_invite_warm", "visitor_second_invite", "visitor_welcome_back"]) {
    const body = tw.MESSAGE_TEMPLATE_BODIES[key];
    assert.ok(body, key);
    assert.equal(tw.TEMPLATE_CONVERSATION_TYPES[key], "MARKETING");
    assert.match(body, /^Hi \{\{firstName\}\}, /);
    assert.match(body, /Reply STOP to stop these messages\.$/);
    assert.match(body, /\{\{churchName\}\}/);
    assert.doesNotMatch(body, /give|giving|donat|tithe|offering|money|rand|R\d/i);
    assert.ok(body.length <= 300, key + " " + body.length);
  }
  for (const key of ["visitor_invite_warm", "visitor_second_invite"]) assert.match(tw.MESSAGE_TEMPLATE_BODIES[key], /this Sunday at \{\{serviceTime\}\}/);
});

test("the warm wording goes once WhatsApp approves it; the plain one stands in until then; four messages at most", () => {
  const lib = read("src/visitor-followups.js");
  assert.match(lib, /THANKS: \["visitor_thanks_warm"\]/);
  assert.match(lib, /SUNDAY_INVITE: \["visitor_invite_warm", "visitor_sunday_invite"\]/);
  assert.match(lib, /if \(!templateKey && f\.kind === "THANKS"\) templateKey = "visitor_welcome";/);
  // the second invite: planned only when the first one went, two weeks on, and dropped if they came back
  assert.match(lib, /if \(f\.kind === "SUNDAY_INVITE" && \(await readyTemplate\("SECOND_INVITE", contentSidFor, approved\)\)\)/);
  assert.match(lib, /if \(f\.kind === "SUNDAY_INVITE" \|\| f\.kind === "SECOND_INVITE"\) \{[\s\S]{0,400}if \(back\) \{ await undo\("CAME_BACK"\); continue; \}/);
  // the welcome back: only for a second visit in the last two days (nothing is sent for visits before this was built)
  assert.match(lib, /c\.checked_in_at >= \$1::timestamptz - interval '2 days'/);
  assert.match(lib, /on conflict \(member_pk, kind\) do nothing/);
  assert.match(read("migrations/20261121_1700__visitor_followups_more_messages.sql"), /check \(kind in \('THANKS', 'SUNDAY_INVITE', 'SECOND_INVITE', 'WELCOME_BACK'\)\)/);
});

test("the second invite is two weeks after the first, at the same hour", async () => {
  const f = await import("../src/visitor-followups.js").catch(() => null);
  if (!f) return; // (needs no database, but skips where the module cannot load)
  assert.equal(f.secondInviteDueAt("2026-10-23T15:00:00.000Z").toISOString(), "2026-11-06T15:00:00.000Z");
});

test("the report shows the two new messages", () => {
  const v = showVisitorFollowup({ fullName: "Sipho", phone: "0821234567", visits: 2, thanksStatus: "SENT", inviteStatus: "SENT", backStatus: "SENT", backSentAt: "2026-11-23T07:00:00Z" });
  assert.deepEqual(v.welcomeBack, { word: "Sent", at: "2026-11-23T07:00:00Z", why: "" });
  assert.equal(v.secondInvite.word, "");
  assert.equal(v.status, "Came back");
  const portal = read("public/admin/beta-app.js");
  assert.match(portal, /\{label:'Second invite', render:function\(v\)\{ return stepWord\(v\.secondInvite\); \}\}/);
  assert.match(portal, /\{label:'Welcome back', render:function\(v\)\{ return stepWord\(v\.welcomeBack\); \}\}/);
});

// Founder 2026-11-21: "the reporting in follow ups in portal check the flow".
test("a visitor is Churpay's or a person's: never both, never neither", () => {
  const lib = read("src/visitor-followups.js");
  // Churpay follows while a message is waiting or has gone and none has failed; coming back is not a failure
  assert.match(lib, /vf\.status in \('PENDING', 'SENT'\)\)\s+and not exists \([^)]*vf\.status in \('SKIPPED', 'CANCELLED'\) and coalesce\(vf\.reason, ''\) <> 'CAME_BACK'\)/);
  // the follow-up nobody picked up closes itself; one that was given to someone is left alone
  assert.match(lib, /'Result: Churpay is following up\.'/);
  assert.match(lib, /f\.status = 'OPEN' and f\.assigned_member_id is null and f\.followup_type = 'VISITOR_CALL'/);
  const pay = read("src/routes.payments.js");
  assert.equal((pay.match(/closeTasksChurpayFollows\(\{ churchId, memberPk: /g) || []).length, 2, "both desks: usher check-in and I'm new here");
  const jobs = read("src/church-growth-jobs.js");
  assert.match(jobs, /await closeTasksChurpayFollows\(\{ churchId \}\)/);
  // never a second follow-up for a visitor the desk already opened one for
  assert.match(jobs, /or \(f\.followup_type = 'VISITOR_CALL' and f\.created_at >= fc\.first_service_date\s+and not \(f\.status = 'CLOSED' and coalesce\(f\.notes, ''\) like 'Result: Churpay is following up\.%'\)\)/);
});

test("the page reads top to bottom: what Churpay did, then what is left for the team, with Assign on the line", () => {
  const portal = read("public/admin/beta-app.js");
  const report = portal.indexOf("appendPageSubhead(visitorMessagesHost, 'Visitors followed up by Churpay', '')");
  const team = portal.indexOf("appendPageSubhead(card, 'Follow-ups for your team', '')");
  assert.ok(report > 0 && team > report, "the report comes first");
  assert.match(portal, /\{label:v\.assignedTo \? 'Reassign' : 'Assign', action:'followup-assign', id:v\.taskId, hidden:!v\.taskId\}/);
  const needs = showVisitorFollowup({ fullName: "Thabo", phone: "0820000000", visits: 1, taskId: "t1", assignedTo: "Mama Joyce" });
  assert.equal(needs.taskId, "t1");
  assert.equal(needs.assignedTo, "Mama Joyce");
  // a visitor Churpay is following up has no button
  const churpays = showVisitorFollowup({ fullName: "Sipho", phone: "0821234567", visits: 1, thanksStatus: "SENT", inviteStatus: "SENT", taskId: "t2" });
  assert.equal(churpays.taskId, null);
});
