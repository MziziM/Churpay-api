import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Branches stage 2 (founder 2026-09-24): staff, pastors and kiosk tablets can be limited to some branches.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const migration = await read("../migrations/20260924_1800__branch_teams.sql");
const branches = await read("../src/church-branches.js");
const cache = await read("../src/summary-cache.js");
const routes = await read("../src/routes.payments.js");
const app = await read("../public/admin/beta-app.js");

test("no rows means the whole church; a limited person's list is their branches", async () => {
  assert.match(migration, /create table if not exists church_staff_branches/);
  // the pure helpers, lifted out of the module (it imports the database)
  const src = branches.slice(branches.indexOf("export function branchFilterIds"));
  const mod = {};
  new Function("mod", "const isBranchId = (v) => /^[0-9a-f-]{36}$/i.test(String(v || ''));\n" + src.replace(/export function /g, "function ") + "\nmod.f = branchFilterIds; mod.w = branchForLimitedWrite;")(mod);
  const A = "11111111-1111-1111-1111-111111111111", B = "22222222-2222-2222-2222-222222222222";
  assert.equal(mod.f(null, null), null, "whole church, nothing asked");
  assert.deepEqual(mod.f(null, A), [A]);
  assert.deepEqual(mod.f([A], null), [A]);
  assert.deepEqual(mod.f([A], B), [], "asking for a branch you may not see shows nothing");
  assert.equal(mod.w([A, B], B), B);
  assert.equal(mod.w([A], B), A, "a limited person writes into their own branch");
  assert.equal(mod.w(null, B), B);
});

test("cached figures are keyed by the person's branches", () => {
  assert.match(cache, /const key = `\$\{churchId\}\|\$\{role\}\|\$\{branches\}\|/);
});

test("lists, figures and approvals respect the limit; whole-church things refuse limited people", () => {
  for (const marker of [
    "campusIds: branchFilterIds(await branchScopeForRequest(req, churchId), req.query?.campusId)",
    "const totalsBranches = branchFilterIds(",
    "const expenseBranches = branchFilterIds(",
    "const countBranches = branchFilterIds(",
    "const memberBranches = hasMemberProfiles ? branchFilterIds(",
  ]) assert.ok(routes.includes(marker), marker);
  assert.equal((routes.match(/refuseOutsideBranches\(req, res, churchId, \(await db\.oneOrNone\("select campus_id from church_expenses/g) || []).length, 4, "approve, reject, void, edit");
  assert.match(routes, /const bankInboxGuards = \[[^\]]*requireWholeChurchStaff\]/);
  assert.match(routes, /Payroll is looked after for the whole church/);
  assert.match(routes, /The church needs at least one admin who is not limited to a branch\./);
});

test("the portal sends the switcher's branch and lets admins set branch access", () => {
  assert.match(app, /var feedPath = path;/);
  assert.match(app, /if\(typeof withBranchFilter === 'function'\) path = withBranchFilter\(path\);/);
  assert.match(app, /setStaffBranches:\{ title:'Branch access'/);
  assert.match(app, /if\(field\.type === 'branchPicker'\)\{/);
});
