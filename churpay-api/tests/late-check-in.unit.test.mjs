// Founder 2026-11-24: "can a person when not checkin can they chek in later on that serice" → "add it". A service
// closes at midnight; a church admin in the portal can still mark one member present for 7 days after it.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const api = read("src/routes.payments.js");
const app = read("public/admin/beta-app.js");

test("only an admin in the portal, a member or a visitor, only within 7 days, only when asked for", () => {
  const route = api.slice(api.indexOf('"/admin/church-life/check-ins/usher",'), api.indexOf('"/admin/church-life/check-ins/register-member",'));
  assert.match(api, /const LATE_CHECKIN_DAYS = 7;/);
  assert.match(route, /const adminInPortal = \["admin", "super"\]\.includes\(String\(req\.user\?\.role \|\| ""\)\.toLowerCase\(\)\) && !isKioskAccount\(req\.user\);/);
  assert.match(route, /if \(toBoolean\(req\.body\?\.late\) !== true \|\| !adminInPortal \|\| \(!memberRef && !\(visitorMode && visitorName\)\)\) \{\n\s+return res\.status\(409\)\.json\(\{ error: "This service is closed because its date has passed\.", code: "SERVICE_CLOSED" \}\);/);
  assert.match(route, /if \(lateDays == null \|\| lateDays > LATE_CHECKIN_DAYS\) \{/);
  // no door giving with it, and the record says it was added late
  assert.match(route, /if \(lateCheckIn && \(givingCashRequested \|\| givingAlreadyDigital\)\) \{/);
  assert.match(route, /const notes = \[lateCheckIn \? "Added late\." : "", baseNotes, givingNote\]/);
});

test("the member's app, the door tablet and the check-in link stay closed after the day", () => {
  assert.equal((api.match(/code: "SERVICE_CLOSED"/g) || []).length >= 4, true);
  assert.equal((api.match(/lateCheckIn = true;/g) || []).length, 1);
});

test("days since a service are counted on the church's calendar", () => {
  const src = api.slice(api.indexOf("function churchServiceDaysAgo("), api.indexOf("function isChurchServiceClosed("));
  const fn = new Function("toChurchLifeIsoDate", "todayChurchLifeIsoDate", src + "; return churchServiceDaysAgo;")((v) => String(v || "").slice(0, 10), () => "2026-11-24");
  assert.equal(fn({ serviceDate: "2026-11-22" }), 2);
  assert.equal(fn({ serviceDate: "2026-11-17" }), 7);
  assert.equal(fn({ serviceDate: "2026-11-15" }), 9);
  assert.equal(fn({ serviceDate: "" }), null);
});

test("the portal asks for it only for a service whose day has passed, and the list says added late", () => {
  assert.match(app, /var past = serviceDayHasPassed\(rowById\(live\.services, payload\.serviceId\)\);/);
  assert.match(app, /late:past \|\| undefined,/);
  assert.match(app, /return past \? who \+ ' marked present\. Added late\.' : who \+ ' checked in\.';/);
  const src = app.slice(app.indexOf("function isoDayOf(value){"), app.indexOf("function serviceSelectOptions(){"));
  const f = new Function(src + "; return { serviceDayHasPassed, checkInAddedLate };")();
  assert.equal(f.serviceDayHasPassed({ serviceDate: "2020-01-05" }), true);
  assert.equal(f.serviceDayHasPassed({ serviceDate: "2999-01-05" }), false);
  assert.equal(f.checkInAddedLate({ checkedInAt: "2026-11-24T10:00:00+02:00" }, { serviceDate: "2026-11-22" }), true);
  assert.equal(f.checkInAddedLate({ checkedInAt: "2026-11-22T09:10:00+02:00" }, { serviceDate: "2026-11-22" }), false);
  assert.match(app, /\(checkInAddedLate\(row, liveService\) \? ' · added late' : ''\)/);
});

// Founder 2026-11-24: "why not check in with name".
test("member check-in takes a name: the person is found first and the check-in goes by their own record", () => {
  const fn = app.slice(app.indexOf("checkInMember:function(payload){"), app.indexOf("checkInVisitor:function(payload){"));
  assert.match(app, /\{label:'Name, phone or member number', name:'memberRef', placeholder:'Thandi Mokoena or 0710000000', required:true, people:true\}/);
  assert.match(fn, /return findChurchMemberForLogin\(requirePayload\(payload, 'memberRef', 'Name, phone or member number'\)\)\.then\(function\(person\)\{/);
  assert.match(fn, /memberRef:String\(person\.memberPk\),/);
  // two people who match are never guessed between
  assert.match(app, /More than one person matches/);
});

// Founder 2026-11-24: "when searching no name dropping" → "the name dropping should be like on app and even
// visitors we need": a list of people under the box, initials, name, phone, and visitors among them.
test("a list of people opens under the box as the admin types, visitors too, and the pick is that exact person", () => {
  assert.match(app, /if\(field\.people && input\.tagName === 'INPUT'\) attachPeopleSuggestions\(input, label\);/);
  const src = app.slice(app.indexOf("function peopleSuggestionOptions(rows){"), app.indexOf("function attachPeopleSuggestions("));
  const opts = new Function("arrayOf", "personName", src + "; return peopleSuggestionOptions;")((v) => (Array.isArray(v) ? v : []), (r) => r.fullName || "");
  const out = opts([{ memberPk: "1", fullName: "Andile Khumalo", phone: "0831110011", profileType: "MEMBER" }, { memberPk: "2", fullName: "Thabo Testvisitor", phone: "0820000002", profileType: "VISITOR" }, { fullName: "No Record" }]);
  assert.deepEqual(out.map((o) => [o.name, o.line]), [["Andile Khumalo", "0831110011"], ["Thabo Testvisitor", "0820000002 · Visitor"]]);
  const attach = app.slice(app.indexOf("function attachPeopleSuggestions("), app.indexOf("function findChurchMemberForLogin("));
  assert.match(attach, /member-profiles' \+ buildQuery\(\{ search:q, limit:6, offset:0 \}\)/);
  assert.match(attach, /row\.appendChild\(personAvatar\(o\.person, o\.name\)\);/);
  assert.match(attach, /peoplePick = \{ text:o\.name, person:o\.person \};/);
  assert.match(attach, /make\('p','people-none','No matching person yet\.'\)/);
  // no browser drop-down any more
  assert.doesNotMatch(attach, /datalist/);
  // the save uses the picked person, so two people with one name are never mixed up
  assert.match(app, /if\(peoplePick && peoplePick\.text === String\(ref \|\| ''\)\.trim\(\) && peoplePick\.person && peoplePick\.person\.memberPk\)\{ var picked = peoplePick\.person; peoplePick = null; return Promise\.resolve\(picked\); \}/);
  const css = fs.readFileSync(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");
  assert.match(css, /\.people-drop \.people-row\{/);
  assert.doesNotMatch(css, /\.people-row:hover/);
});

// Founder 2026-11-24, with a screenshot: a person with a profile photo showed it at full size in the list.
test("a person's photo in the list is the same small circle as initials", () => {
  const css = fs.readFileSync(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");
  assert.match(css, /\.people-drop \.people-row \.av\{[^}]*width:30px!important;height:30px!important;[^}]*overflow:hidden/);
  assert.match(css, /\.people-drop \.people-row \.av img,[^{]*\{width:30px!important;height:30px!important;[^}]*object-fit:cover\}/);
});

// Founder 2026-11-24: "yes all vistors too".
test("a visitor, new or known, can be added to a past service from the portal", () => {
  const fn = app.slice(app.indexOf("checkInVisitor:function(payload){"), app.indexOf("assignFollowup:function(payload){"));
  assert.match(fn, /var past = serviceDayHasPassed\(rowById\(live\.services, payload\.serviceId\)\);/);
  assert.match(fn, /late:past \|\| undefined,/);
  assert.match(fn, /'Visitor marked present\. Added late\.'/);
});
