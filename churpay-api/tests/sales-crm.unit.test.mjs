import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// auth.js loads db.js, which insists on a connection string at import. Nothing here runs a query.
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { normalizeSuperRole, requireSuperAdmin, requireSuperRole, signSuperToken } = await import("../src/auth.js");
const { leadStatus, commissionKind, statementMonth } = await import("../src/routes.super-sales.js");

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
  // /me (who am I) and CHUR AI, which answers from the rep's own snapshot; nothing else
  assert.equal(named.length, 2, "routes.super.js should open exactly two routes to SALES");
  assert.ok(named.some((line) => /router\.get\("\/me"/.test(line)));
  assert.ok(named.some((line) => /router\.post\("\/ai\/ask"/.test(line)));

  const salesRoutes = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const guards = [...salesRoutes.matchAll(/router\.(get|post|patch|put|delete)\(\s*"([^"]+)",\s*([A-Za-z]+(?:\("SALES"\))?)/g)];
  assert.ok(guards.length >= 9);
  for (const [, , path, guard] of guards) {
    assert.match(guard, /^(requireSales|requireOwner|requireSuperRole\("SALES"\))$/, `${path} must be guarded`);
    assert.match(path, /^\/sales\//, `${path} must stay under /sales`);
  }
  // Paying commission and handing leads around are the owner's alone; a rep can only read their own statement.
  const guardOf = (verb, path) => (guards.find(([, v, p]) => v === verb && p === path) || [])[3];
  assert.equal(guardOf("post", "/sales/commission/pay"), "requireOwner");
  assert.equal(guardOf("post", "/sales/leads/assign"), "requireOwner");
  assert.equal(guardOf("get", "/sales/commission"), "requireSales");
  assert.match(salesRoutes, /const repEmail = isRep\(req\) \? me\.email :/, "a rep's statement is always their own");
  // Managing reps and deleting leads are the owner's alone.
  for (const [, verb, path, guard] of guards) {
    if ((path.startsWith("/sales/reps") && verb !== "get") || verb === "delete") assert.equal(guard, "requireOwner", `${verb} ${path}`);
  }
  // Import, CSV export and attachments are reachable by a rep, and the fixed paths are registered before the
  // /sales/leads/:leadId routes, else Express would read "export.csv" as a lead id.
  for (const path of ["/sales/leads/import", "/sales/leads/export.csv", "/sales/commission/export.csv", "/sales/report", "/sales/activities/:activityId/files/:fileId"]) {
    assert.ok(guards.some(([, , p]) => p === path), `${path} exists`);
    if (path.startsWith("/sales/leads/")) assert.ok(salesRoutes.indexOf(`"${path}"`) < salesRoutes.indexOf('"/sales/leads/:leadId"'), `${path} comes before /sales/leads/:leadId`);
  }
  assert.match(salesRoutes, /const repFilter = isRep\(req\) \? me\.email :/, "a rep's report is always their own");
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

test("commission follows the workbook: annual beats tier, Starter earns nothing", () => {
  assert.equal(commissionKind("GROWTH"), "GROWTH_MONTHLY");
  assert.equal(commissionKind("CHURPAY_GROWTH_MONTHLY_499"), "GROWTH_MONTHLY");
  assert.equal(commissionKind("CHURCH_PLUS_MONTHLY"), "CHURCH_PLUS_MONTHLY");
  assert.equal(commissionKind("GROWTH_ANNUAL"), "ANNUAL");
  assert.equal(commissionKind("CHURCH_PLUS_ANNUAL"), "ANNUAL");
  assert.equal(commissionKind("STARTER"), null);
  assert.equal(commissionKind(""), null);
});

test("a statement month is a real month, else this month in church time", () => {
  assert.equal(statementMonth("2026-08"), "2026-08-01");
  assert.equal(statementMonth("2026-13", new Date("2026-09-17T08:00:00Z")), "2026-09-01");
  assert.equal(statementMonth("drop table", new Date("2026-09-17T08:00:00Z")), "2026-09-01");
  // 23:30 UTC on the 30th is already October in South Africa
  assert.equal(statementMonth(null, new Date("2026-09-30T23:30:00Z")), "2026-10-01");
});

test("the onboarding form's rep code is cleaned before it is stored", async () => {
  const publicRoutes = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
  assert.match(publicRoutes, /salesRepCode[^;]+replace\(\/\[\^a-z0-9-\]\/g, ""\)\.slice\(0, 40\)/);
});
