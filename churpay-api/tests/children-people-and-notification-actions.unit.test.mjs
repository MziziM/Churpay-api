// Founder 2026-11-21:
//  - "why children are in church life not in people?" -> "yes build it"
//  - "notification should have modal and notifications that need an action should be in that modal"
//  - "on app on children check in we cant check in children that came alone only can be registered and remove usher in
//    children check only teachers"
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (rel) => fs.readFileSync(path.join(root, rel), "utf8");
const portal = read("public/admin/beta-app.js");
const html = read("public/admin/beta.html");

test("who the children are is under People; Sunday's desk stays under Church Life", () => {
  assert.match(html, /<span class="qa-label">Visitors<\/span><\/button>[\s\S]{0,420}<span class="qa-label">Children<\/span><\/button>\s+<button type="button">[\s\S]{0,120}<span class="qa-label">Follow-ups<\/span>/);
  assert.match(portal, /children:\{ title:'Children', detail:'', render:renderChildProfilesPage, actions:\['addChildProfile','addChildAlone','importChildrenCsv'\] \},/);
  assert.match(portal, /render:renderChildrenPage, actions:\['childCheckIn','childPickup'\] \}/);
  assert.match(portal, /children:\['members','operations'\],/);
  // the list of children is drawn once, on the People page
  const desk = portal.slice(portal.indexOf("    function renderChildrenPage(card){"), portal.indexOf("    function renderCarePage(card){"));
  assert.doesNotMatch(desk, /action:'child-profile-edit'/);
  assert.match(desk, /'Open the children list'/);
  assert.match(desk, /appendPageSubhead\(card, 'Check-in history'/);
  const people = portal.slice(portal.indexOf("    function renderChildProfilesPage(card){"), portal.indexOf("    function renderChildrenPage(card){"));
  assert.match(people, /action:'child-profile-edit'/);
  assert.match(people, /\{label:'Check in', action:'child-alone-checkin', id:row\.id, hidden:!row\.comesAlone\}/);
});

test("a notification opens inside the window, and one that needs you carries its buttons", () => {
  const detail = portal.slice(portal.indexOf("function notificationDetail(item){"), portal.indexOf("function notificationPageShown(page){"));
  // the same row buttons the pages use, so they do exactly what they do there
  for (const action of ["followup-assign", "followup-close", "cash-confirm", "cash-reject", "apology-ack", "help-assign", "help-helped", "prayer-reply", "prayer-close"]) {
    assert.ok(detail.includes(`action:'${action}'`), action);
  }
  // what is already dealt with is said, not offered again
  assert.match(detail, /!cashGivingClosed\(cash\)/);
  assert.match(detail, /String\(apology\.status \|\| ''\)\.toUpperCase\(\) !== 'ACKNOWLEDGED'/);
  assert.match(detail, /out\.done = data\.followupId \? 'This follow-up is closed' : 'Every follow-up has someone';/);
  const render = portal.slice(portal.indexOf("function renderNotificationDigest(){"), portal.indexOf("function forgetNotificationFeeds(){"));
  assert.match(render, /var buttons = actionButtons\(entry\.buttons\);/);
  assert.match(render, /if\(!detail\.lines\.length && detail\.done\) list\.appendChild\(line\('ob-checklist', detail\.done, ''\)\);/);
  // a page the person's access hides is not offered
  assert.match(render, /if\(pageBtn && notificationPageShown\(detail\.page\)\)\{/);
  assert.match(html, /<button id="notificationDigestBack" class="btn ghost" type="button" hidden>All notifications<\/button>/);
  // the window always opens on the list
  assert.match(portal, /if\(!panel\) return;\s+notificationOpenId = '';\s+renderNotificationDigest\(\);/);
});

test("the app: a child who came alone is checked in to a service the sheet itself holds", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  const sheet = kiosk.slice(kiosk.indexOf("export function CameAloneSheet("), kiosk.indexOf("/* ---------- 5. Pickup code + label ---------- */"));
  assert.match(sheet, /const chosen = service\?\.id \? service : open\.find\(\(s\) => String\(s\.id\) === pickedServiceId\) \|\| \(open\.length === 1 \? open\[0\] : null\);/);
  assert.match(sheet, /t\("Which service\?"\)/);
  assert.match(sheet, /t\("No service is open for check-in\."\)/);
  // saved without a service says so, and never pretends the child was checked in
  assert.match(sheet, /if \(res\?\.child\?\.id && serviceId\) await checkIn\(res\.child\);/);
  assert.match(sheet, /setDone\(t\("\{name\} is saved\."/);
  assert.match(sheet, /serviceId \? t\("Save and check in"\) : t\("Save"\)/);
  assert.match(kiosk, /services=\{props\.kioskServices\}/);
  assert.match(read("../App.js"), /service=\{selectedService\}\s+services=\{services\}/);
});

test("the app: children are checked in by teachers; the Usher choice is gone", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.doesNotMatch(kiosk, /\{ key: "USHER", label: t\("Usher"\) \}, \{ key: "TEACHER", label: t\("Teacher"\) \}/);
  assert.doesNotMatch(kiosk, /t\("Checked in by"\)/);
  assert.match(kiosk, /const method = "TEACHER";/);
  const app = read("../App.js");
  assert.match(app, /const \[childrenMethod, setChildrenMethod\] = useState\("TEACHER"\);/);
  assert.match(app, /setChildrenMethod\("TEACHER"\);/);
  assert.doesNotMatch(app, /\{ value: "USHER", label: t\("Usher"\) \},\s+\{ value: "QR", label: "QR" \}/);
  assert.match(app, /checkoutMethod: "TEACHER",\s+collectorMemberPk/);
  for (const lang of ["en", "zu", "st"]) {
    const table = JSON.parse(read(`../src/i18n/${lang}.json`));
    for (const key of ["Which service?", "No service is open for check-in.", "Choose the service first.", "{name} is saved."]) assert.ok(table[key], `${lang}: ${key}`);
  }
});

test("People, Children opens with the People pages' blocks, not a bare row of figures (founder 2026-11-21)", () => {
  const sunset = read("public/admin/beta-sunset.js");
  assert.match(sunset, /var SUBVIEWS = \{ 'people:children': subPeopleChildren,/);
  const fn = sunset.slice(sunset.indexOf("function subPeopleChildren() {"), sunset.indexOf("function subHouseholds() {"));
  assert.match(fn, /return subwrap\('people:children', '<div class="nv-grid hy2">' \+/);
  assert.match(fn, /card\('', 'Children', mix,/);
  assert.match(fn, /card\('', 'Last seen', '',/);
  // the tab shows how many children there are, like Members and Visitors
  assert.match(sunset, /'Children': arr\(l\.childrenHousehold && l\.childrenHousehold\.children\)\.length, 'Follow-ups': care\.openFollowups/);
  const people = portal.slice(portal.indexOf("    function renderChildProfilesPage(card){"), portal.indexOf("    function renderChildrenPage(card){"));
  assert.doesNotMatch(people, /renderMiniCard\(/);
});

test("People, Children has a search box that narrows the list as you type (founder 2026-11-21)", () => {
  const people = portal.slice(portal.indexOf("    function renderChildProfilesPage(card){"), portal.indexOf("    // Church Life, Children: Sunday's desk"));
  assert.match(people, /var form = make\('form','drawer-form directory-search'\);/);
  assert.match(people, /input\.placeholder = 'Child, parent or phone';/);
  // by the child, the parent or adult at home, the phone, the grade, or "comes alone"; every word typed must match
  assert.match(people, /row\.comesAlone \? 'comes alone' : ''/);
  assert.match(people, /return q\.every\(function\(w\)\{ return hay\.indexOf\(w\) >= 0; \}\);/);
  assert.match(people, /input\.addEventListener\('input', draw\);/);
  assert.match(people, /q\.length \? 'No child matches that\.' : /);
});

test("the app's pop-ups move up above the keyboard while typing (founder 2026-11-21, on Came alone)", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  const sheet = kiosk.slice(kiosk.indexOf("function Sheet({ visible, onClose, children, width = 520 }) {"), kiosk.indexOf("/* ---------- 1. Idle ---------- */"));
  // the screen is edge to edge on Android, so the keyboard comes up over the app: the pop-up makes its own room
  assert.match(sheet, /<KeyboardAvoidingView behavior="padding" style=\{\{ flex: 1, backgroundColor: "rgba\(18,21,20,0\.38\)" \}\}>/);
  assert.match(sheet, /justifyContent: typing \? "flex-start" : "center"/);
  assert.match(sheet, /Keyboard\.addListener\(ios \? "keyboardWillShow" : "keyboardDidShow", \(\) => setTyping\(true\)\)/);
  assert.match(sheet, /return \(\) => \{ show\.remove\(\); hide\.remove\(\); \};/);
  assert.match(kiosk, /import \{[^}]*KeyboardAvoidingView,[^}]*Platform,[^}]*\} from "react-native";/);
  // still never closes on a tap outside
  assert.doesNotMatch(sheet, /onPress=\{onClose\}/);
});

test("the kids screen: Pickup and release is a button, not a line of underlined words (founder 2026-11-21)", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /<Big tone="ghost" label=\{t\("Pickup and release"\)\} onPress=\{onPickup\} \/>/);
  assert.doesNotMatch(kiosk, /textDecorationLine: "underline" \}\}>\{t\("Pickup and release"\)\}/);
});

test("the kiosk has no lines of underlined words acting as buttons (founder 2026-11-21: make those buttons)", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.doesNotMatch(kiosk, /textDecorationLine: "underline"/);
  assert.match(kiosk, /<Big tone="ghost" label=\{t\("Fill in their details"\)\} onPress=/);
  assert.match(kiosk, /<Big tone="ghost" label=\{more \? t\("Fewer details"\) : t\("More details"\)\} onPress=\{\(\) => setMore\(\(v\) => !v\)\} \/>/);
  assert.match(kiosk, /<Big tone="ghost" label=\{t\("Search again"\)\} onPress=\{onCancel\} style=\{\{ marginTop: "auto" \}\} \/>/);
});

// Founder 2026-11-21: "why on came alone after check out the child still shows his name what happens if there are ten
// kids and start button should be home and on pick up and release we dont have back button and three dots button can
// we have printer near home button and signout button".
test("Came alone: with no name typed the list is who is here now, so a child who has gone home leaves it", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /listAdminChildrenAlone\(\{ q, serviceId, hereOnly: !q \}\)/);
  assert.match(kiosk, /t\("No children here yet\."\)/);
  assert.match(read("../src/api.js"), /if \(hereOnly\) params\.append\("hereOnly", "1"\);/);
  const api = read("src/routes.children-alone.js");
  // only when no name is typed; an app from before this sends no hereOnly and is unchanged
  assert.match(api, /const hereOnly = !words\.length && \["1", "true"\]\.includes\(String\(req\.query\?\.hereOnly \|\| ""\)\.toLowerCase\(\)\);/);
  assert.match(api, /and \(not \$4::boolean or exists \(select 1 from church_children_checkins cc where cc\.household_child_id = c\.id and cc\.service_id = \$3::uuid\s+and cc\.checked_out_at is null and \(c\.parent_member_pk is null or cc\.came_alone\)\)\)/);
});

test("the kiosk bar: Home, Printer and Sign out are buttons side by side; Pickup has a Back button", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  const bar = kiosk.slice(kiosk.indexOf("function TopBar("), kiosk.indexOf("// the demo's small pill button (.kb)"));
  assert.match(bar, /\{onStart \? <KB label=\{t\("Home"\)\} onPress=\{onStart\} \/> : null\}\s+\{onPrinter \? <KB label=\{t\("Printer"\)\} onPress=\{onPrinter\} \/> : null\}\s+\{onSignOut \? <KB label=\{t\("Sign out"\)\} onPress=\{onSignOut\} \/> : null\}/);
  assert.doesNotMatch(bar, /t\("Start"\)/);
  assert.doesNotMatch(bar, /ellipsis-horizontal/);
  // signing out still asks first
  assert.match(kiosk, /const askSignOut = \(\) => appAlert\(t\("Sign this tablet out\?"\)/);
  assert.match(kiosk, /onPrinter=\{\(\) => props\.setPrinterSettingsOpen\?\.\(true\)\} onSignOut=\{askSignOut\}/);
  assert.match(kiosk, /\{onBack \? <Big tone="ghost" label=\{t\("Back"\)\} onPress=\{onBack\} \/> : null\}/);
  assert.match(kiosk, /onBack=\{\(\) => setChildrenDeskFlow\("PROFILED"\)\}/);
});

test("the kiosk start screen has Printer and Sign out as buttons too; the menu still opens on a long press", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /<KB label=\{t\("Printer"\)\} onPress=\{\(\) => props\.setPrinterSettingsOpen\?\.\(true\)\} \/>\s+<KB label=\{t\("Sign out"\)\} onPress=\{askSignOut\} \/>/);
  assert.doesNotMatch(kiosk, /ellipsis-horizontal/);
  assert.equal((kiosk.match(/onLongPress=\{\(\) => setMenuOpen\(true\)\}/g) || []).length, 2);
});

// Founder 2026-11-21: "remove explanations" -> asked where -> "Whole kiosk".
test("the kiosk has no explanation lines; safety, consent, privacy and money lines stay", () => {
  const kiosk = read("../src/kiosk/ChurchLifeKioskRedesign.js");
  for (const gone of ["Members and families", "Drop off and pick up", "Release to a guardian", "Visitor, or a decision today", "Staff, after the service",
    "Check in a child who isn't on Churpay", "A child with no adult today", "Walk-in, not on this list", "Tap each child staying today.",
    "Hold the band's QR code up to the camera.", "They open Profile › My Churpay pass", "Show it at pickup, or the usher scans it.",
    "The children and their registered guardian show here once the code matches.", "To give and check in from your phone",
    "The new-converts team follows up", "We'll send a link now, with a thank-you", "An usher will walk you in", "Today you're our guest",
    "In the app, or on WhatsApp if it's closed", "Ask again, or register them as a new visitor", "tick each one you find",
    "everything not in a ticked envelope", "Count everything as loose cash per fund.", "Reconcile against the count in the portal.",
    // missed the first time (founder: "you didnt remove tap what you're"): short lines are explanations too
    "Tap what you're here for.", "Phone or surname works too"]) {
    assert.ok(!kiosk.includes(gone), gone);
  }
  for (const kept of ["Call the kids lead. Never release on a name alone.", "Nobody here may collect yet. Call the kids lead.",
    "Visiting family. Ask their name and phone, then tap to confirm.", "Give this code to the guardian. They show it at pickup, with their name and phone.",
    "A thank-you, service times and events. Reply STOP any time.", "The pass shares a name and a home church. Nothing else.",
    "Their name shows only if they say yes", "Both counters confirm with their own PIN.", "Note it for the count. Nothing is booked here."]) {
    assert.ok(kiosk.includes(kept), kept);
  }
  // a line with nothing to say leaves no empty space
  assert.match(kiosk, /\{pickup\?\.visitor \? <Text/);
  assert.match(kiosk, /\{line \? <Text style=\{\{ color: "#FFFFFF"/);
});
