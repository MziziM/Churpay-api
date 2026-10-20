import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// auth.js loads db.js, which insists on a connection string at import. Nothing here runs a query.
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { phoneTail, kioskViewOfRequest } = await import("../src/visiting-members.js");
const { signChurpayPassToken, verifyChurpayPassToken, signGivingHandoffToken } = await import("../src/auth.js");
const { MESSAGE_TEMPLATE_BODIES, TEMPLATE_CONVERSATION_TYPES } = await import("../src/messaging-twilio.js");
const { fitSmsBody } = await import("../src/messaging-bulksms.js");

const moduleSource = await readFile(new URL("../src/visiting-members.js", import.meta.url), "utf8");
const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const migration = await readFile(new URL("../migrations/20260924_0900__visiting_members.sql", import.meta.url), "utf8");

test("the same number typed three ways is one number", () => {
  assert.equal(phoneTail("082 555 0147"), "825550147");
  assert.equal(phoneTail("+27 82 555 0147"), "825550147");
  assert.equal(phoneTail("27825550147"), "825550147");
  assert.equal(phoneTail("0825"), null);
});

test("the kiosk cannot tell a number that matched nobody from one that matched someone", () => {
  const now = new Date("2026-09-24T08:00:00Z");
  const later = "2026-09-24T08:10:00Z";
  const matched = kioskViewOfRequest({ status: "PENDING", member_pk: "m1", person_name: "Kagiso Molefe", home_church_name: "Living Waters", expires_at: later }, now);
  const nobody = kioskViewOfRequest({ status: "PENDING", member_pk: null, person_name: null, home_church_name: null, expires_at: later }, now);
  assert.deepEqual(matched, nobody);
  assert.equal(JSON.stringify(matched).includes("Kagiso"), false);
});

test("a no reads the same as no answer, so the kiosk never learns someone said 'not me'", () => {
  const now = new Date("2026-09-24T08:20:00Z");
  const declined = kioskViewOfRequest({ status: "DECLINED", expires_at: "2026-09-24T08:10:00Z" }, now);
  const expired = kioskViewOfRequest({ status: "PENDING", expires_at: "2026-09-24T08:10:00Z" }, now);
  assert.deepEqual(declined, { status: "NOT_CONFIRMED" });
  assert.deepEqual(expired, declined);
});

test("only a yes puts a name and a home church in front of the kiosk", () => {
  const view = kioskViewOfRequest({ status: "CONFIRMED", person_name: "Kagiso Molefe", home_church_name: "Living Waters Church", responded_at: "t" });
  assert.equal(view.name, "Kagiso Molefe");
  assert.equal(view.homeChurchName, "Living Waters Church");
  assert.equal("phone" in view, false);
});

test("a pass token is a pass token and nothing else", () => {
  const pass = signChurpayPassToken({ memberId: "11111111-1111-1111-1111-111111111111" });
  assert.equal(verifyChurpayPassToken(pass)?.memberId, "11111111-1111-1111-1111-111111111111");
  // another short-lived token signed with the same secret must not open a kiosk check-in
  const handoff = signGivingHandoffToken({ memberId: "11111111-1111-1111-1111-111111111111", churchId: "c" });
  assert.equal(verifyChurpayPassToken(handoff), null);
  assert.equal(verifyChurpayPassToken("not-a-token"), null);
  assert.match(routes + moduleSource, /expiresIn: "15m"|15 \* 60 \* 1000/);
});

test("the visiting church's row carries a name and nothing of the home record", () => {
  const helper = moduleSource.slice(moduleSource.indexOf("async function visitorRowFor"), moduleSource.indexOf("async function followupContact"));
  assert.match(helper, /memberPatch: \{ fullName: person\.full_name, phone: null, email: null, dateOfBirth: null \}/);
  assert.match(helper, /linked_member_pk/);
  assert.match(migration, /on members \(church_id, linked_member_pk\)/);
});

test("their number reaches the visiting church only if they allowed it", () => {
  assert.match(moduleSource, /visitorPhone: allowContact \? person\.phone : null/);
  assert.match(moduleSource, /allowContact: false, actorId: request\.created_by/); // a yes on the phone starts with contact off
});

test("every kiosk route carries the usher check-in guards", () => {
  for (const path of ["pass/resolve", "check-ins/pass\"", "visiting-ask\"", "visiting-ask/:requestId/resend", "visiting-ask/:requestId\""]) {
    const at = moduleSource.indexOf(path);
    assert.ok(at > 0, `${path} is missing`);
    assert.match(moduleSource.slice(at, at + 80), /\.\.\.usher/, `${path} is not guarded`);
  }
  const mount = routes.slice(routes.indexOf("createVisitingMembersRouter({"), routes.indexOf("router.use(visitingMembersRouter)"));
  assert.match(mount, /requireChurchLifePermission\("checkins\.usher\.write"\)/);
  assert.match(mount, /requireAdminPortalTabsAny\("operations"\)/);
});

test("only someone who can answer is asked", () => {
  const finder = moduleSource.slice(moduleSource.indexOf("async function findPersonByPhone"), moduleSource.indexOf("async function askedTooOften"));
  assert.match(finder, /not in \('DEVICE', 'OFFICE'\)/);
  assert.match(finder, /\{visitor,visitors\}/);
  assert.match(finder, /rows\.length === 1/);
});

test("registering someone by hand never tells the kiosk they are on Churpay", () => {
  const route = routes.slice(routes.indexOf('"/admin/church-life/check-ins/usher"'), routes.indexOf('"/admin/church-life/check-ins/members"'));
  assert.match(route, /visitingMembersRouter\.visiting\.askToLink\(/);
  assert.doesNotMatch(route, /VISITING_ASK_SENT/);
  assert.match(routes, /matchedBy: "churpay"/);
});

test("the ask fits one SMS at the caps the sender applies", () => {
  assert.equal(TEMPLATE_CONVERSATION_TYPES.visiting_checkin_ask, "UTILITY");
  const body = String(MESSAGE_TEMPLATE_BODIES.visiting_checkin_ask)
    .replace("{{firstName}}", "N".repeat(20))
    .replace("{{churchName}}", "C".repeat(40));
  assert.ok(body.length <= 160, `SMS body is ${body.length} characters`);
  assert.equal(fitSmsBody(body), body);
});

// The kiosk translates its words (t()/tk() from src/lib/i18n, 2026-09-28). Read it with the wrappers peeled off, so
// these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const kiosk = untranslated(await readFile(new URL("../../src/kiosk/ChurchLifeKioskRedesign.js", import.meta.url), "utf8"));
const app = await readFile(new URL("../../App.js", import.meta.url), "utf8");
const passScreen = await readFile(new URL("../../src/screens/ChurpayPassScreen.js", import.meta.url), "utf8");

test("the tablet asks without saying whether the number is on Churpay", () => {
  assert.match(kiosk, /If this number is on Churpay, they'll get a message to say yes/);
  assert.match(kiosk, /We've asked on their phone/);
  assert.doesNotMatch(kiosk, /This number is on Churpay"/);
});

test("the tablet scans a pass with the camera the app already ships", () => {
  assert.match(kiosk, /require\("expo-camera"\)/);
  assert.match(kiosk, /Scan their pass/);
  assert.match(kiosk, /checkInWithChurpayPass\(\{ serviceId: selectedService\.id, passToken: visiting\.token, allowContact \}\)/);
});

test("the tablet only says an app link was sent when one was", () => {
  assert.match(kiosk, /saved\?\.appInviteSent && saved\?\.phone \? t\("app link sent to \{phone\}"/);
  assert.doesNotMatch(kiosk, /saved\?\.phone \? `link sent to/);
  assert.match(app, /appInviteSent: response\?\.appInvite\?\.sent === true/);
  // since 2026-10-19 the link is offered only after the visitor's yes to WhatsApp from the church
  assert.match(app, /visitorAppInvite: kioskMode && registerKeepInTouch && registerAppInvite && phone \? true : undefined/);
});

test("a member of another church can be registered at the tablet, without their number on the row", () => {
  const route = routes.slice(routes.indexOf('"/admin/church-life/check-ins/register-member"'), routes.indexOf('"/admin/church-life/check-ins/live"'));
  assert.match(route, /findPersonInAnotherChurch\(churchId, phone\)/);
  assert.match(route, /const rowPhone = visitingPerson \? null : phone;/);
  assert.match(route, /phone: rowPhone \|\| null/);
  assert.match(route, /askToLink\(/);
});

test("the member app has the pass, and answers the ask on the member's own phone", () => {
  assert.match(app, /<Stack\.Screen name="ChurpayPass" component=\{ChurpayPassScreen\} \/>/);
  assert.match(app, /navigation\.navigate\("ChurpayPass"\)/);
  assert.match(app, /answerVisitingRequest\(ask\.requestId, answer\)/);
  assert.match(passScreen, /<QRCode value=\{pass\.token\}/);
  assert.match(passScreen, /PASS_REFRESH_MS = 10 \* 60 \* 1000/); // well inside the token's 15 minutes
});
