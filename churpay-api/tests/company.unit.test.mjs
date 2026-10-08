import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// db.js insists on a connection string at import; nothing here runs a query
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { cleanValues, goalProgress, sharePercents, ITEM_STATUSES, GOAL_MEASURES } = await import("../src/routes.super-company.js");

test("Company › Who we are: values are cleaned, at most eight, icons from the list (2026-10-08)", () => {
  assert.deepEqual(cleanValues([{ title: " Trust ", text: "Be honest", icon: "shield-check" }, { title: "", text: "dropped" }, { title: "X", icon: "<script>" }]),
    [{ title: "Trust", text: "Be honest", icon: "shield-check" }, { title: "X", text: "", icon: "star" }]);
  assert.equal(cleanValues(Array.from({ length: 12 }, (_, i) => ({ title: `V${i}` }))).length, 8);
  assert.deepEqual(cleanValues("nope"), []);
});

test("Company › Goals and Owners: progress and share percentages", () => {
  assert.equal(goalProgress(10, 40), 25);
  assert.equal(goalProgress(50, 40), 100);
  assert.equal(goalProgress(5, 0), 0);
  const people = sharePercents([{ fullName: "A", shares: 75 }, { fullName: "B", shares: 25 }, { fullName: "C", shares: 50, leftOn: "2026-01-01" }, { fullName: "D", shares: 0 }]);
  assert.deepEqual(people.map((p) => p.percent), [75, 25, 0, 0]);
  assert.deepEqual(Object.keys(ITEM_STATUSES), ["TODO", "DONE", "NOT_YET", "NOT_NEEDED"]);
  assert.ok(GOAL_MEASURES.PAYING_CHURCHES && GOAL_MEASURES.CUSTOM);
});

test("Company: the owner edits everything; the team only reads who we are and accepts published policies", async () => {
  const src = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  const routes = [...src.matchAll(/router\.(get|post|patch|delete)\("([^"]+)",\s*(\w+)/g)].map(([, v, p, g]) => [`${v} ${p}`, g]);
  assert.ok(routes.length >= 20);
  const team = new Set(["get /company/me", "post /company/policies/:id/accept", "get /company/files/:id"]);
  for (const [route, guard] of routes) assert.equal(guard, team.has(route) ? "requireTeam" : "requireOwner", route);
  // a team member opens a file only when it belongs to a published policy
  assert.match(src, /row\.kind === "POLICY" && \(await db\.oneOrNone\(`select 1 from company_policies where id = \$1 and status = 'PUBLISHED'`/);
  // publishing changes asks everyone again; a renewal date becomes an HR deadline
  assert.match(src, /version = case when \$2 then version \+ 1 else version end/);
  assert.match(src, /insert into company_deadlines \(title, kind, due_on, repeat, remind_days, note\)/);
  const routesSuper = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(routesSuper, /router\.use\(createCompanyRouter\(\{ db, requireSuperRole \}\)\)/);
});

test("Company: the starting words are drafts from the founder's documents, and policies start unpublished", async () => {
  const sql = await readFile(new URL("../migrations/20261008_1400__company.sql", import.meta.url), "utf8");
  assert.match(sql, /approved_at timestamptz,\s+-- null while the words are still the drafts/);
  assert.match(sql, /Help every South African church receive its tithes and offerings digitally/);
  assert.match(sql, /One day, the Church will have its own bank/);
  assert.match(sql, /status text not null default 'DRAFT'/);
  for (const title of ["Code of conduct", "Handling church money", "Privacy and member data (POPIA)", "Leave", "Expense claims", "Disciplinary", "Social media"]) assert.ok(sql.includes(`('${title}'`), title);
  for (const title of ["CIPC registration", "POPIA Information Officer", "PAIA manual", "B-BBEE affidavit", "Shareholders'' agreement"]) assert.ok(sql.includes(`'${title}'`), title);
});

test("Churpay's values are CARE: Church first, Accountability, Respect, Ethics, under 'Churpay exists because we care' (2026-10-08)", async () => {
  const sql = await readFile(new URL("../migrations/20261008_1500__company_values_care.sql", import.meta.url), "utf8");
  const titles = [...sql.matchAll(/"title":"([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(titles, ["Church first", "Accountability", "Respect", "Ethics"]);
  assert.equal(titles.map((t) => t[0]).join(""), "CARE");
  assert.match(sql, /values_line = 'Churpay exists because we care\.'/);
  // only replaces the drafts: a founder who already saved his own words keeps them
  assert.match(sql, /where id = 1 and approved_at is null and values_approved_at is null/);
});

test("Churpay's mission and vision are the founder's words (2026-10-08)", async () => {
  const sql = await readFile(new URL("../migrations/20261008_1600__company_mission_vision.sql", import.meta.url), "utf8");
  assert.match(sql, /mission = 'To gather the Church''s tithes and offerings, safely and simply, for a greater purpose\.'/);
  assert.match(sql, /vision = 'To build a Kingdom financial institution: owned by the Church, serving the Church\.'/);
  assert.match(sql, /where id = 1 and approved_at is null/);
});

test("only reps and staff are asked to accept policies, never the owner's own sign-ins", async () => {
  const src = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(src, /c\.super_role = 'SALES'\)\s*\n\s*union select lower\(email\), full_name from company_staff where active = true/);
});
