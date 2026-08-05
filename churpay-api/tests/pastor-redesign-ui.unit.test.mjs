import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const source = fs.readFileSync(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8");
const appSource = fs.readFileSync(new URL("../../App.js", import.meta.url), "utf8");
const paymentRoutesSource = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const between = (start, end) => source.slice(source.indexOf(start), source.indexOf(end));

test("pastor main tabs use the approved week, Sunday, and month hierarchy", () => {
  for (const label of ["THIS WEEK", "LAST SUNDAY", "LATER THIS MONTH", "THIS MONTH", "THIS SUNDAY", "SAY IT ONCE"]) {
    assert.match(source, new RegExp(label));
  }
  assert.match(source, /horizontalPadding=\{24\}/);
  assert.match(source, /fontSize: 30/);
  assert.match(source, /const PastorMetricBlock/);
});

test("pastor navigation is oversight-only and does not expose service management", () => {
  const tabs = between("const PASTOR_TABS", "const usePastorScreenAccess");
  assert.doesNotMatch(tabs, /PastorServices|Services/);
  assert.doesNotMatch(appSource, /<Stack\.Screen name="PastorServices"/);
  assert.doesNotMatch(appSource, /<Stack\.Screen name="ServiceComposerScreen"/);
  assert.match(source, /Service planning is managed by the admin team/);
});

test("care shows only current-month messages and comms has no filter chips", () => {
  const care = between("function PastorCareScreen", "function PastorCommsScreen");
  const comms = between("function PastorCommsScreen", "function PastorMoreScreen");
  assert.doesNotMatch(care, /<ChoicePillRow/);
  assert.doesNotMatch(comms, /<ChoicePillRow/);
  assert.match(care, /\.filter\(\(item\) => isPastorThisMonth\(item\.monthTimestamp\)\)/);
  assert.match(care, /No care messages this month/);
  assert.match(care, /mergedItems\.slice\(0, 8\)/);
  assert.match(care, /contentContainerStyle=\{\{ flexGrow: 1 \}\}/);
  assert.match(comms, /contentContainerStyle=\{\{ flexGrow: 1 \}\}/);
  assert.match(care, /justifyContent: "space-between"/);
  assert.match(comms, /justifyContent: "space-between"/);
  assert.match(comms, /isPastorThisWeek\(row\?\.sentAt/);
});

test("pastor home shows profile-tag converts this month and service converts last Sunday", () => {
  const home = between("function PastorHomeScreen", "function PastorServicesScreen");
  assert.match(home, /const monthConverts =/);
  assert.match(home, /overview\?\.snapshot\?\.newConverts/);
  assert.match(home, /overview\?\.snapshot\?\.newConvertsThisSunday/);
  assert.match(home, />New converts</);
  assert.match(home, /newConverts=\{lastConverts\} newConvertsAvailable/);
  assert.match(paymentRoutesSource, /lower\(new_convert_tag\.value\) = 'new_convert'/);
  assert.match(paymentRoutesSource, /newConvertsThisSunday:/);
  assert.match(paymentRoutesSource, /newConverts: Number\(results\?\.newConvertProfilesRow\?\.count \|\| 0\)/);
});

test("pastor finance is summary-only while care, comms, and refresh remain wired", () => {
  const finance = between("function PastorFinanceScreen", "export {");
  for (const name of ["BroadcastComposerScreen", "CareDetailScreen", "RefreshControl"]) {
    assert.match(source, new RegExp(name));
  }
  assert.match(finance, /GIVING SUMMARY/);
  assert.match(finance, /label="This week"/);
  assert.match(finance, /label="This month"/);
  assert.match(finance, /label="Last month"/);
  assert.doesNotMatch(finance, /MonthlyBarChart|thisMonthExpenses|listAdminCashGivings|getAdminRecentTransactions|All giving & expenses|setShowAll/);
  assert.match(paymentRoutesSource, /thisWeekGiving: Number\(results\.weekRow\?\.total \|\| 0\)/);
  assert.match(paymentRoutesSource, /lastMonthGiving:/);
});
