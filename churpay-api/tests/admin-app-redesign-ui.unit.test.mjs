import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const appSource = await readFile(new URL("../../App.js", import.meta.url), "utf8");
const workspaceSource = await readFile(new URL("../../src/screens/AdminWorkspaceScreens.js", import.meta.url), "utf8");
const pastorSource = await readFile(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8");
const metricsSource = await readFile(new URL("../../src/components/workspace/WorkspaceMetrics.js", import.meta.url), "utf8");
const apiSource = await readFile(new URL("../../src/api.js", import.meta.url), "utf8");

test("admin roles land on the workspace while kiosk and pastor routing stay separate", () => {
  assert.match(appSource, /return "AdminWorkspace"/);
  assert.match(appSource, /kioskSession\s*\?\s*"AdminCheckIns"/);
  assert.match(appSource, /return "PastorHome"/);
  assert.match(appSource, /name="AdminWorkspace" component=\{AdminWorkspaceScreen\}/);
  assert.match(workspaceSource, /if \(isDevice\(profile\)\) \{ navigation\.replace\("AdminCheckIns"\)/);
});

test("workspace contains the approved five tabs and time hierarchy", () => {
  for (const label of ["Home", "Money", "People", "Sunday", "Setup", "THIS WEEK", "LAST SUNDAY", "THIS MONTH", "WAITING ON YOU", "DESKS", "TABLETS"]) {
    assert.ok(workspaceSource.includes(label), `missing workspace label: ${label}`);
  }
  assert.match(workspaceSource, /horizontalPadding=\{24\}/);
  assert.match(workspaceSource, /fontSize: 40/);
  assert.match(workspaceSource, /slice\(0, 2\)/);
});

test("legacy admin tools remain one tap deeper", () => {
  for (const route of ["AdminTransactions", "AdminFunds", "AdminCheckIns", "AdminQr", "AdminChurch"]) {
    assert.match(workspaceSource, new RegExp(`navigate\\(\\"${route}`));
    assert.match(appSource, new RegExp(`name=\\"${route}\\"`));
  }
});

test("last Sunday metrics are shared by pastor and admin surfaces", () => {
  assert.match(metricsSource, /export function LastSundayTrio/);
  // The pastors app now draws the locked trio itself (PTrio, pastor-sunset.html); the admin app keeps the shared one.
  assert.match(pastorSource, /const PTrio = /);
  assert.match(workspaceSource, /LastSundayTrio, WorkspaceMonthlyGivingChart/);
  assert.match(metricsSource, /newConvertsAvailable \?/);
});

test("payout and tablet status depend on real optional sources", () => {
  assert.match(apiSource, /export function getAdminNextPayoutEstimate/);
  assert.match(apiSource, /export function listAdminDeviceAccounts/);
  assert.match(workspaceSource, /payoutAvailable/);
  assert.match(workspaceSource, /device\?\.lastSeenAt \?/);
  assert.doesNotMatch(workspaceSource, /lastSeenAt:\s*new Date/);
});
