import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Visitors and church QR codes (founder 2026-10-20: 'fix the flow of visitors using qr codes in church for checking in
// and for giving when … they have app as visiting other churches and when not having app').
const read = (path) => readFile(new URL(path, import.meta.url), "utf8");
const visiting = await read("../src/visiting-members.js");
const checkInPage = await read("../public/check-in.html");
const givePage = await read("../public/give.html");
const app = await read("../../App.js");
const api = await read("../../src/api.js");

test("the server reads a QR, checks in a visiting member, and checks in someone with no app at the door", () => {
  assert.match(visiting, /r\.get\("\/public\/church-life\/visit-context"/);
  assert.match(visiting, /church: \{ id: churchId, \.\.\.\(await churchCard\(churchId\)\) \}/);
  assert.match(visiting, /r\.post\("\/church-life\/visit-checkin", requireAuth/);
  assert.match(visiting, /'SELF_QR', 'CONFIRMED'/);
  assert.match(visiting, /r\.post\("\/public\/church-life\/door-checkin"/);
  assert.match(visiting, /tooManyFrom\(/);
  assert.match(visiting, /"NOT_A_MEMBER"/);
  // a member of another church keeps their number at home
  assert.match(visiting, /phone: elsewhere \? null : phone/);
  // the WhatsApp yes is kept with its words, as at the door tablet
  assert.match(visiting, /recordVisitorKeepInTouch\(/);
});

test("the web check-in page asks, checks in, then offers giving and the app", () => {
  assert.match(checkInPage, /\/api\/public\/church-life\/visit-context/);
  assert.match(checkInPage, /\/api\/public\/church-life\/door-checkin/);
  assert.match(checkInPage, /Reply STOP any time\./);
  assert.match(checkInPage, /giveUrl/);
  assert.match(checkInPage, /appUrl/);
  // the online-service redirect survives the rewrite
  assert.match(checkInPage, /stream-checkin\.html/);
});

test("the give page offers check-in when the church has a service today", () => {
  assert.match(givePage, /id="hereToday"/);
  assert.match(givePage, /visit-context\?churchId=/);
});

test("in the app, another church's QR asks to check in as a visitor and then offers to give there", () => {
  assert.doesNotMatch(app, /This check-in QR belongs to another church\./);
  assert.match(app, /openPersonVisit\(\{ serviceId: deepLinkServiceId, churchId: deepLinkChurchId, campusId: deepLinkCampusId \}\)/);
  assert.match(app, /await checkInPersonVisit\(/);
  assert.match(app, /stackNavigation\.navigate\("ExternalGiving", \{ joinCode: code \}\)/);
  // own church's QR (or SAME_CHURCH from the server) goes back to the member's own check-in
  assert.match(app, /=== "SAME_CHURCH"\) \{\n\s+setPersonVisit\(null\);\n\s+checkInAtOwnChurch/);
  assert.equal((app.match(/\{personVisitModal\}/g) || []).length, 2);
  assert.match(api, /export function checkInPersonVisit\([\s\S]*?"\/church-life\/visit-checkin"/);
});
