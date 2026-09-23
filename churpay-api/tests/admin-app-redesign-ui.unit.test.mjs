import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const appSource = await readFile(new URL("../../App.js", import.meta.url), "utf8");
const workspaceSource = await readFile(new URL("../../src/screens/AdminWorkspaceScreens.js", import.meta.url), "utf8");
const pastorSource = await readFile(new URL("../../src/screens/PastorScreens.js", import.meta.url), "utf8");
const apiSource = await readFile(new URL("../../src/api.js", import.meta.url), "utf8");

test("admin roles land on the workspace while kiosk and pastor routing stay separate", () => {
  assert.match(appSource, /return "AdminWorkspace"/);
  assert.match(appSource, /kioskSession\s*\?\s*"AdminCheckIns"/);
  assert.match(appSource, /return "PastorHome"/);
  assert.match(appSource, /name="AdminWorkspace" component=\{AdminWorkspaceScreen\}/);
  assert.match(workspaceSource, /if \(isDevice\(profile\)\) \{ navigation\.replace\("AdminCheckIns"\)/);
});

test("workspace contains the approved five tabs and time hierarchy", () => {
  for (const label of ["Home", "Money", "People", "Sunday", "Setup", "This week", "Last Sunday", "This month", "Waiting on you", "Desks", "Tablets"]) {
    assert.ok(workspaceSource.includes(label), `missing workspace label: ${label}`);
  }
  assert.match(workspaceSource, /slice\(0, 2\)/); // at most two waiting-on-you rows on Home
});

test("the admin app is drawn in the lock's staff language, the same pieces as the pastors app", () => {
  // founder 2026-09-23: "admin app still uses the old ui/ux" — the workspace was glass cards, Ionicons tabs and
  // 30pt display titles; it now uses the pastor app's lock pieces and the member app's pill bar.
  for (const piece of ["StaffPillBar", "PMon", "PTtl", "PChurchHd", "PRow", "PTwo", "PTrio", "PMonthBars"]) {
    assert.match(workspaceSource, new RegExp(`\\b${piece}\\b`), `workspace does not use ${piece}`);
  }
  assert.doesNotMatch(workspaceSource, /LiquidGlassSurface|TextField|Ionicons name=\{selected/);
  assert.match(workspaceSource, /bottomBar=\{<StaffPillBar tabs=\{TABS\} active=\{tab\} onChange=\{setTab\} \/>\}/);
  // the admin pages one tap deeper: back to the workspace, no old hero header, no second tab bar
  for (const screen of ["AdminChurchScreen", "AdminFundsScreen", "AdminQrScreen", "AdminTransactionsScreen"]) {
    const start = appSource.indexOf(`function ${screen}(`);
    const body = appSource.slice(start, appSource.indexOf("\nfunction ", start + 10));
    assert.match(body, /<Ttl\s+title="[^"]+"\s+left=\{<Circ icon="chevron-back" label="Back" onPress=\{\(\) => adminBack\(navigation\)\} \/>\}/, `${screen} has no back to the workspace`);
    assert.doesNotMatch(body, /TopHeroHeader|BrandHeader|PrimaryButton|<Card\b|TextField/, `${screen} still draws the old UI`);
  }
  assert.doesNotMatch(appSource, /AdminTabBar/);
});

test("legacy admin tools remain one tap deeper", () => {
  for (const route of ["AdminTransactions", "AdminFunds", "AdminCheckIns", "AdminQr", "AdminChurch"]) {
    assert.match(workspaceSource, new RegExp(`navigate\\(\\"${route}`));
    assert.match(appSource, new RegExp(`name=\\"${route}\\"`));
  }
});

test("last Sunday metrics are shared by pastor and admin surfaces", () => {
  // one trio for both staff apps: the locked PTrio from the pastors app
  assert.match(pastorSource, /const PTrio = /);
  assert.match(workspaceSource, /<PTrio attendance=\{data\.lastSunday\.attendance\}/);
});

test("payout and tablet status depend on real optional sources", () => {
  assert.match(apiSource, /export function getAdminNextPayoutEstimate/);
  assert.match(apiSource, /export function listAdminDeviceAccounts/);
  assert.match(workspaceSource, /payoutAvailable/);
  assert.match(workspaceSource, /device\?\.lastSeenAt \?/);
  assert.doesNotMatch(workspaceSource, /lastSeenAt:\s*new Date/);
});
