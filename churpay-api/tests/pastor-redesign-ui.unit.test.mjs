import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

// Source-text checks for the locked pastors app (public/admin/mockups/pastor-sunset.html, 2026-09-11):
// six tabs — Home, Services, Finance, Care, Comms, More — each answering "this week" and "this month".
// The pastors app translates its words (2026-09-28, t()/tk() from src/lib/i18n). Read it with the wrappers
// peeled off, so these checks still pin the locked English wording: title={t("X")} -> title="X", t("X") -> "X".
const untranslated = (s) => s
  .replace(/=\{t\("((?:[^"\\]|\\.)*)"\)\}/g, '="$1"')
  .replace(/>\{t\("((?:[^"\\]|\\.)*)"\)\}</g, ">$1<")
  .replace(/\b(?:t|tk)\("((?:[^"\\]|\\.)*)"\)/g, '"$1"');
const source = untranslated(fs.readFileSync(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8"));
const appSource = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
const paymentRoutesSource = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const between = (start, end) => source.slice(source.indexOf(start), source.indexOf(end));

test("the pastors app follows the language setting (founder 2026-09-28: it only changed the member app)", () => {
  const raw = fs.readFileSync(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8");
  assert.match(raw, /import \{ tr as t, tk, useI18n \} from "\.\.\/lib\/i18n";/);
  // every section heading and on-screen line goes through t(); a bare English one would stay English in isiZulu/Sesotho
  assert.doesNotMatch(raw, /<PMon>[A-Z]/);
  assert.doesNotMatch(raw, /\b(title|meta|label|placeholder)="[A-Z][a-z]+ [a-z]/);
  // screens redraw when the language changes
  assert.ok((raw.match(/useI18n\(\);/g) || []).length >= 20);
});

test("pastor main tabs use the locked time labels and the 392pt scale", () => {
  for (const label of ["This week", "Last Sunday", "Later this month", "This month", "Next service", "Say it once"]) {
    assert.ok(source.includes(`<PMon>${label}</PMon>`) || source.includes(`<PMon>{\`${label}`), `missing time label ${label}`);
  }
  assert.match(source, /import \{ ui, useWindowWidth \} from "\.\.\/components\/ui\/scale"/);
  // same gutter as the member tabs (16) so the tab bar is the same width in both
  assert.match(source, /horizontalPadding=\{16\} verticalPadding=\{ui\(12\)\} sectionGap=\{ui\(12\)\}/);
  assert.match(source, /const PMon = /);
  assert.match(source, /textTransform: "uppercase"/);
});

test("six-tab pill bar: Home, Services, Finance, Care, Comms, More", () => {
  const tabs = between("const PASTOR_TABS", "const usePastorScreenAccess");
  for (const key of ["home", "services", "finance", "care", "comms", "more"]) assert.match(tabs, new RegExp(`key: "${key}"`));
  // founder 2026-09-23: the pastor bar must be the member app's bar, not the lock's taller floating one
  const bar = between("const StaffPillBar", "const PastorHeaderRow"); // the pastor bar is StaffPillBar
  const member = appSource.slice(appSource.indexOf("const MemberTabBar"), appSource.indexOf("const GivingFlowProgress"));
  // new look 2026-11-11 (artifact .k-tab): 60 high, hairline, the chosen tab 48 high
  for (const measure of ["height: ui(60)", "padding: ui(5)", "height: ui(48)", "gap: ui(3)", "fontSize: ui(10), letterSpacing: -0.1", "borderWidth: 1"]) {
    assert.ok(member.includes(measure), `member bar lost ${measure}`);
    assert.ok(bar.includes(measure), `pastor bar differs from the member bar at ${measure}`);
  }
  assert.match(bar, /<MemberTabIcon tabKey=\{tab\.icon\} color=\{color\} \/>/);
  assert.match(bar, /icon: PASTOR_TAB_ICON\[tab\.key\]/);
  assert.doesNotMatch(bar, /marginHorizontal|marginBottom|Ionicons/);
  assert.doesNotMatch(source, /bottomBarHeight=\{ui\(80\)\}/);
  assert.match(appSource, /<Stack\.Screen name="PastorServices" component=\{PastorServicesScreen\}/);
  assert.match(appSource, /<Stack\.Screen name="ServiceComposerScreen" component=\{ServiceComposerScreen\}/);
});

// new look 2026-11-11 (pastor app demo 6ZCYcboMeuQZvUpgg8M6Xs): Home is one card, then This Sunday, Needs you,
// Last Sunday's figures and This month — the same data and the same ways in
test("home: one Home card, This Sunday, Needs you, figures, This month", () => {
  const home = between("function PastorHomeScreen", "function PastorServicesScreen");
  assert.match(home, /<NL\.HomeCard/);
  assert.match(home, /"Evening, Pastor \{name\}\.", \{ name: pastorFirstName \}\)/);
  assert.match(home, /<PGroup title="This Sunday">/);
  assert.match(home, /<PGroup title="Needs you">/);
  assert.match(home, /<PPurchaseWaiting navigation=\{navigation\} \/>/);
  assert.match(home, /"\{a\} of \{b\} confirmed", \{ a: nextServiceSchedule\.confirmed, b: nextServiceSchedule\.assignments \}\) \+ \(nextServiceSchedule\.gaps/);
  assert.match(home, /status=\{item\.key === "overdue" \? "Overdue" : "New"\}/);
  assert.match(home, /<PTrio attendance=\{lastAttendance\} delta=\{attendanceDelta\} visitors=\{lastVisitors\} converts=\{lastConverts\}/);
  assert.match(home, /"Given in \{month\}", \{ month: monthName \}\)/);
  assert.match(home, /title="First-time visitors"/);
  assert.match(source, /const PSundayCard = /);
  assert.match(paymentRoutesSource, /newConvertsThisSunday:/);
});

test("services: + circle, this Sunday card, later-this-month rows with Ready / Needs team, past link", () => {
  const services = between("function PastorServicesScreen", "function PastorCareScreen");
  assert.match(services, /<Circ icon="add" size=\{ui\(38\)\} onPress=\{\(\) => navigation\.navigate\("ServiceComposerScreen"\)\}/);
  assert.match(services, /status=\{readiness\.ready \? "Ready" : "Needs team"\} kind=\{readiness\.ready \? "ok" : "wait"\}/);
  assert.match(services, /label: "Past services and insights"/);
  assert.doesNotMatch(services, /\+ New service/);
});

test("care: one merged queue of person rows, month pair, teal log button", () => {
  const care = between("function PastorCareScreen", "function PastorCommsScreen");
  assert.match(care, /<PMon>\{t\("This week · \{n\} need someone", \{ n: careRows\.length \}\)\}<\/PMon>/);
  assert.match(care, /<PPersonRow key=\{item\.id\} name=\{item\.title\}/);
  assert.match(care, /kind=\{item\.urgent \? "late" : item\.statusLabel === "New" \? "new" : "wait"\}/);
  assert.match(care, /label: "Visits and calls made"/);
  assert.match(care, /label: "Prayers answered"/);
  assert.match(care, /<PWideButton label="Log a visit or call" icon="call-outline"/);
  assert.match(source, /const PASTOR_FOLLOWUP_LABELS = \{/);
  assert.doesNotMatch(care, /<ChoicePillRow/);
});

test("comms: compose card with audience chips, this week's sent rows, month pair, two links", () => {
  const comms = between("function PastorCommsScreen", "function PastorMoreScreen");
  assert.match(comms, /Message your church…/);
  // the chips beside Everyone are real server segments, not placeholders that were never sent (2026-09-26)
  assert.match(comms, /PASTOR_BROADCAST_SEGMENTS\.filter/);
  assert.match(source, /segmentKey: "FIRST_TIME_VISITORS"/);
  assert.match(comms, /status="Sent" kind="ok"/);
  assert.match(comms, /label: "Messages sent"/);
  assert.match(comms, /label: "Average read rate"/);
  assert.match(comms, /label: "All broadcasts"/);
  assert.match(comms, /label: "Automated messages"/);
  assert.match(comms, /isPastorThisWeek\(row\?\.sentAt/);
  assert.doesNotMatch(comms, /<ChoicePillRow/);
});

test("finance: given card with delta, 12-bar chart, cash count Approve, biggest gift, deeper screen", () => {
  const finance = between("function PastorFinanceScreen", "export {");
  assert.match(finance, /t\("Given in \{month\}", \{ month: monthName \}\)/);
  assert.match(finance, /formatPastorMoney\(currentMonth\)/);
  assert.match(finance, /<PMonthBars data=\{monthlyData\} currentIndex=\{currentIndex\} \/>/);
  assert.match(source, /backgroundColor: isOn\(index\) \? NL\.C\.teal : NL\.C\.plate/);
  assert.match(finance, /title="Sunday's cash count"/);
  assert.match(finance, /<SmallButton label=\{approvingId \? "Approving…" : "Approve"\} tone="teal" onPress=\{approvePending\}/);
  assert.match(finance, /title="Biggest gift this week"/);
  assert.match(finance, /label: "All giving and expenses"/);
  assert.match(finance, /if \(showAll\) return <PastorFinanceLegacyScreen navigation=\{navigation\} onBack=\{\(\) => setShowAll\(false\)\} \/>;/);
  assert.match(paymentRoutesSource, /"\/admin\/church-life\/cash-counts\/:cashCountId\/confirm"/);
  assert.match(paymentRoutesSource, /biggestGiftThisWeek: results\.biggestWeekRow/);
  assert.match(paymentRoutesSource, /thisWeekGiving: Number\(results\.weekRow\?\.total \|\| 0\)/);
});

test("more: the pastor's own white card with Edit, the rows in one card, Sign out", () => {
  const more = between("function PastorMoreScreen", "const todayISO");
  assert.match(more, /<Avatar size=\{NL\.s\(52\)\}/);
  assert.match(more, /<NL\.SmallButton onPress=\{\(\) => switchToMember\("Profile"\)\}>Edit</);
  // 2026-09-23 (founder): the check-ins desk is gone from the pastors app; Volunteers opens a real volunteers
  // screen instead of Church settings; the church and the pastor's own profile are two rows, not one row that
  // opened the personal profile.
  assert.doesNotMatch(more, /Check-ins desk/);
  assert.match(more, /title="Volunteers" meta="Who is serving, and who has confirmed"/);
  assert.match(more, /title="Church details" meta="Name, logo, join code, payouts"/);
  assert.match(more, /title="My profile" meta="Your own details and settings"/);
  assert.match(more, /title="Switch to member view" meta="Give and check in as yourself"/);
  assert.match(more, /label: "Sign out", tone: "danger"/);
});

test("data calls and detail screens remain wired", () => {
  for (const name of ["BroadcastComposerScreen", "CareDetailScreen", "RefreshControl", "getPastorOverview", "listAdminChurchLifeServices", "listChurchLifeVolunteerSchedules", "listAdminChurchLifeFollowups", "listAdminChurchLifePrayerRequests", "getPastorFinanceOverview", "listAdminChurchLifeCashCounts"]) {
    assert.match(source, new RegExp(name));
  }
});
