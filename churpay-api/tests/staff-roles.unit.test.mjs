import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// db.js insists on a connection string at import; the checks below stop before any query
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
process.env.JWT_SECRET ||= "unit-test-secret-unit-test-secret-1234";
const { normalizeSuperRole, LIMITED_SUPER_ROLES, signSuperToken, requireSuperAdmin, requireSuperRole } = await import("../src/auth.js");

function run(guard, token) {
  return new Promise((resolve) => {
    const req = { headers: { authorization: `Bearer ${token}` }, method: "GET" };
    const res = { statusCode: 200, status(c) { this.statusCode = c; return this; }, json() { resolve(this.statusCode); return this; }, on() {} };
    guard(req, res, () => resolve("next"));
  });
}

test("staff roles (2026-10-08) are their own roles, never read as owner", () => {
  for (const role of ["ACCOUNTANT", "HR", "STANDBY"]) {
    assert.equal(normalizeSuperRole(role), role);
    assert.ok(LIMITED_SUPER_ROLES.has(role));
  }
  assert.equal(normalizeSuperRole("SUPPORT"), "SUPPORT");
});

test("an accountant, HR or standby token is refused by every owner route and by routes that do not name it", async () => {
  for (const role of ["ACCOUNTANT", "HR", "STANDBY", "SALES"]) {
    assert.equal(await run(requireSuperAdmin, signSuperToken("staff@example.test", role)), 403, `${role} on requireSuperAdmin`);
    assert.equal(await run(requireSuperRole("OWNER"), signSuperToken("staff@example.test", role)), 403, `${role} on an owner route`);
  }
  assert.equal(await run(requireSuperRole("OWNER", "HR"), signSuperToken("staff@example.test", "ACCOUNTANT")), 403);
  assert.equal(await run(requireSuperAdmin, signSuperToken("owner@example.test", "OWNER")), "next");
});

test("each staff role is named only on its own routes", async () => {
  const read = (f) => readFile(new URL(`../src/${f}`, import.meta.url), "utf8");
  const [superJs, finance, hr, today, staff, sales] = await Promise.all(["routes.super.js", "routes.super-finance.js", "routes.super-hr.js", "routes.super-today.js", "routes.super-staff.js", "routes.super-sales.js"].map(read));
  const naming = (src, role) => src.split("\n").filter((l) => new RegExp(`requireSuperRole\\([^)]*"${role}"`).test(l));
  assert.equal(naming(superJs, "ACCOUNTANT").length, 2, "routes.super.js: /me and the money approver guard");
  assert.equal(naming(superJs, "HR").length, 2, "routes.super.js: /me and the money approver guard");
  assert.equal(naming(superJs, "STANDBY").length, 3, "routes.super.js: /me, the alerts list and the money approver guard");
  assert.ok(naming(superJs, "STANDBY").some((l) => /router\.get\("\/app-errors"/.test(l)));
  assert.equal(naming(finance, "ACCOUNTANT").length, 1);
  assert.equal(naming(finance, "HR").length + naming(finance, "STANDBY").length, 0);
  assert.equal(naming(hr, "HR").length, 1);
  assert.equal(naming(today, "STANDBY").length, 1);
  assert.match(staff, /const requireOwner = requireSuperRole\("OWNER"\);/);
  assert.equal(naming(staff, "STANDBY").length, 1, "the staff router opens only /approvals to staff");
  assert.match(staff, /router\.get\("\/approvals", requireSuperRole\("OWNER", "STANDBY", "ACCOUNTANT", "HR"\)/);
  // approving and paying a pay run stay the owner's
  const guards = new Map([...sales.matchAll(/router\.(\w+)\(\s*"(\/sales\/team-pay[^"]*)",\s*(\w+)/g)].map(([, v, p, g]) => [`${v} ${p}`, g]));
  for (const key of ["post /sales/team-pay/runs/:id/approve", "post /sales/team-pay/runs/:id/reopen", "post /sales/team-pay/runs/:id/paid", "patch /sales/team-pay/settings", "delete /sales/team-pay/runs/:id"]) {
    assert.equal(guards.get(key), "requireOwner", `${key} stays the owner's`);
  }
});

test("staff sign in to their own page, and a code never goes to the owner's phone", async () => {
  const login = await readFile(new URL("../public/super/login/app.js", import.meta.url), "utf8");
  assert.match(login, /role === "ACCOUNTANT" \|\| role === "HR" \|\| role === "STANDBY"\) return "\/super\/team-beta.html"/);
  const superJs = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(superJs, /ownPhoneOnly: \["SALES", "ACCOUNTANT", "HR", "STANDBY"\]\.includes/);
  const page = await readFile(new URL("../public/super/team-beta.html", import.meta.url), "utf8");
  assert.match(page, /window\.CHURPAY_FINANCE_READONLY=true/);
});
