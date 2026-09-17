import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// auth.js loads db.js, which insists on a connection string at import. Nothing here runs a query.
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { normalizeSuperRole, requireSuperAdmin, requireSuperRole, signSuperToken } = await import("../src/auth.js");
const { leadStatus } = await import("../src/routes.super-sales.js");

function run(middleware, token) {
  return new Promise((resolve) => {
    const req = { method: "GET", headers: { authorization: `Bearer ${token}` } };
    const res = {
      status(code) {
        return { json: (body) => resolve({ passed: false, code, body }) };
      },
      on() {},
    };
    middleware(req, res, () => resolve({ passed: true, role: req.superAdmin?.superRole }));
  });
}

const owner = signSuperToken("owner@example.test", "OWNER");
const support = signSuperToken("support@example.test", "SUPPORT");
const sales = signSuperToken("rep@example.test", "SALES");

test("SALES is a real super role and does not collapse to OWNER", () => {
  assert.equal(normalizeSuperRole("sales"), "SALES");
  assert.equal(normalizeSuperRole("anything-else"), "OWNER");
});

test("a sales rep's token is refused by every ordinary super route", async () => {
  assert.deepEqual(await run(requireSuperAdmin, sales), { passed: false, code: 403, body: { error: "Forbidden" } });
  assert.equal((await run(requireSuperAdmin, owner)).passed, true);
  assert.equal((await run(requireSuperAdmin, support)).passed, true);
});

test("owner-only routes refuse a sales rep", async () => {
  const result = await run(requireSuperRole("OWNER"), sales);
  assert.equal(result.passed, false);
  assert.equal(result.code, 403);
});

test("only routes that name SALES let a rep through", async () => {
  const crm = requireSuperRole("OWNER", "SALES");
  assert.deepEqual(await run(crm, sales), { passed: true, role: "SALES" });
  assert.deepEqual(await run(crm, owner), { passed: true, role: "OWNER" });
  assert.equal((await run(crm, support)).passed, false);
});

test("SALES is named only where a rep is meant to reach", async () => {
  const superRoutes = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  const named = superRoutes.split("\n").filter((line) => /requireSuperRole\([^)]*"SALES"/.test(line));
  assert.equal(named.length, 1, "routes.super.js should open exactly one route to SALES");
  assert.match(named[0], /router\.get\("\/me"/);

  const salesRoutes = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const guards = [...salesRoutes.matchAll(/router\.(get|post|patch|put|delete)\(\s*"([^"]+)",\s*([A-Za-z]+(?:\("SALES"\))?)/g)];
  assert.ok(guards.length >= 9);
  for (const [, , path, guard] of guards) {
    assert.match(guard, /^(requireSales|requireOwner|requireSuperRole\("SALES"\))$/, `${path} must be guarded`);
    assert.match(path, /^\/sales\//, `${path} must stay under /sales`);
  }
  // Managing reps and deleting leads are the owner's alone.
  for (const [, verb, path, guard] of guards) {
    if ((path.startsWith("/sales/reps") && verb !== "get") || verb === "delete") assert.equal(guard, "requireOwner", `${verb} ${path}`);
  }
});

test("lead status is derived from the facts on the lead", () => {
  const now = new Date("2026-09-17T08:00:00Z");
  const soon = "2026-09-18T08:00:00Z";
  const past = "2026-09-16T08:00:00Z";
  assert.deepEqual(leadStatus({ stage: "DEMO", nextStepAt: soon }, now), { label: "Booked", tone: "new" });
  assert.deepEqual(leadStatus({ stage: "DEMO", nextStepAt: past }, now), { label: "Overdue", tone: "late" });
  assert.deepEqual(leadStatus({ stage: "CONTACTED", noAnswerCount: 2, nextStepAt: soon }, now), { label: "No answer ×2", tone: "late" });
  assert.deepEqual(leadStatus({ stage: "CONTACTED", nextStepAt: soon }, now), { label: "Follow up", tone: "wait" });
  assert.deepEqual(leadStatus({ stage: "TRIAL", nextStepAt: soon }, now), { label: "Nudge", tone: "wait" });
  assert.deepEqual(leadStatus({ stage: "NEW" }, now), { label: "New", tone: "new" });
  assert.deepEqual(leadStatus({ stage: "WON", nextStepAt: past }, now), { label: "Won", tone: "ok" });
  assert.deepEqual(leadStatus({ stage: "LOST" }, now), { label: "Lost", tone: "off" });
});
