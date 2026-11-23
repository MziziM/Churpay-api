import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// The five errors that came back on Sunday 2026-10-04.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("a notification looks up WhatsApp before its transaction, never a second connection inside it", async () => {
  const src = await read("../src/notifications.js");
  const send = src.slice(src.indexOf("export async function sendInAppNotification"), src.indexOf("export async function createNotification"));
  assert.ok(send.indexOf("resolveWhatsAppDeliveryContext(") > 0 && send.indexOf("resolveWhatsAppDeliveryContext(") < send.indexOf("db.tx("));
  const enqueue = src.slice(src.indexOf("async function enqueueOutbox"), src.indexOf("export async function sendInAppNotification"));
  assert.doesNotMatch(enqueue, /resolveWhatsAppDeliveryContext\(/);
});

test("sign-in asks for the old users table only where it exists", async () => {
  const src = await read("../src/routes.auth.js");
  assert.match(src, /to_regclass\('public\.users'\)/);
  assert.ok(src.indexOf("await legacyUsersTableExists()") < src.indexOf('select * from users where phone=$1'));
});

test("the sales digest sends no SMS while SMS is off", async () => {
  const src = await read("../src/sales-digest-jobs.js");
  assert.match(src, /if \(!result\?\.ok && smsEnabled\(\)\) result = await sendProviderSms/);
});

test("the app's cash receipt has its translator before the first label", async () => {
  const app = await read("../../App.js");
  const screen = app.slice(app.indexOf("function CashReceiptScreen("), app.indexOf("function MemberTransactionsScreen("));
  assert.ok(screen.indexOf("const { t } = useI18n();") < screen.indexOf('t("Cash (Prepared)")'));
});

test("pastors and admins see members' help reports in the app, not only their own (founder 2026-10-04)", async () => {
  const screen = await read("../../src/screens/HelpNeededScreen.js");
  const api = await read("../../src/api.js");
  assert.match(api, /"\/admin\/church-life\/help-requests\?open=1"/);
  assert.match(screen, /isStaff \? listChurchHelpRequests\(\)\.catch\(\(\) => null\)/);
  assert.match(screen, /t\("Reported by members"\)/);
});

test("the pastor app's Care tab lists members' help reports", async () => {
  const pastor = await read("../../src/screens/PastorScreens.js");
  assert.match(pastor, /readPastorScreenData\(\(\) => listChurchHelpRequests\(\), \{ requests: \[\] \}\)/);
  assert.match(pastor, /t\("Someone needs help · \{n\}", \{ n: helpNeeds\.length \}\)/);
});

test("portal: a help request opens in a sheet, and row actions from an overview card open as a sheet", async () => {
  const app = await read("../public/admin/beta-app.js");
  const sunset = await read("../public/admin/beta-sunset.js");
  assert.match(app, /function openHelpRequestSheet\(row\)/);
  assert.match(app, /action === 'help-open'/);
  // since 2026-11-11 every row action opens as the sheet (founder: 'Yes, make them pop-ups'), overview cards included
  assert.match(app, /function openInlineActionCard\(action, title, detail, fields\)\{\s*\/\/[^\n]*\n\s*\/\/[^\n]*\n\s*return openActionModal\(action, \{ title:title, detail:detail/);
  assert.match(sunset, /data-beta-row-action="help-open"/);
  assert.doesNotMatch(sunset, /esc\(h\.forWhom \|\| h\.householdName/); // the card showed "COMMUNITY" as the name
});

test("a need opens as the app's own page, not the phone's plain alert; Care opens it straight away", async () => {
  const screen = await read("../../src/screens/HelpNeededScreen.js");
  const pastor = await read("../../src/screens/PastorScreens.js");
  assert.doesNotMatch(screen, /Alert\.alert\(r\.title/);
  assert.match(screen, /const act = \(r\) => setOpen\(r\);/);
  assert.match(pastor, /navigate\("HelpNeeded", \{ openId: r\.id \}\)/);
});

test("portal: service times have their own sheet, and a second Sunday service is its own line", async () => {
  const app = await read("../public/admin/beta-app.js");
  assert.match(app, /editServiceTimes:\{ title:'Service times'/);
  assert.match(app, /actions:\['editServiceTimes','saveChurchProfile','saveCampus','saveBranding','saveChurchLook','createNetwork'\]/); // 2026-11-23: Branding is part of Church
  assert.match(app, /body:\{ serviceSchedule:serviceSchedule \}/);
  assert.match(app, /saveChurchProfile:\{ title:'Edit church profile'/);
});

test("Back leaves a need opened from Care instead of reopening it; the phone's back closes the need first", async () => {
  const screen = await read("../../src/screens/HelpNeededScreen.js");
  assert.match(screen, /if \(!openId \|\| routeConsumed\.current\) return;/);
  assert.match(screen, /BackHandler\.addEventListener\("hardwareBackPress"/);
  assert.match(screen, /if \(navigation\.canGoBack\(\)\) navigation\.goBack\(\);/);
  assert.match(screen, /onPress=\{closeOpen\}/);
});

test("pastor app: a roster opens to who serves, their role and who confirmed", async () => {
  const pastor = await read("../../src/screens/PastorScreens.js");
  const api = await read("../../src/api.js");
  assert.match(api, /export function listAdminScheduleAssignments\(scheduleId\)/);
  assert.match(pastor, /onPress=\{\(\) => openRoster\(row\)\}/);
  assert.match(pastor, /if \(roster\) \{/);
  assert.doesNotMatch(pastor, /"Can't make it"\), "bad"/); // StatusWord has no "bad": it drew a green tick
});
