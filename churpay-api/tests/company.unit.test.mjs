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
  const team = new Set(["get /company/me", "post /company/policies/:id/accept", "get /company/files/:id", "post /company/incidents"]);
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
  assert.match(src, /c\.super_role = 'SALES'\)\s*\n\s*union select lower\(email\), full_name, role from company_staff where active = true/);
});

test("the financial year end gives the provisional tax, statements and tax return dates, the next one on or after today", async () => {
  const { taxDates } = await import("../src/routes.super-company.js");
  assert.deepEqual(taxDates("02-28", "2026-10-08"), { yearEnd: "2027-02-28", IRP6_1: "2027-08-31", IRP6_2: "2027-02-28", AFS: "2027-08-31", ITR14: "2027-02-28" });
  assert.deepEqual(taxDates("02-28", "2026-03-15"), { yearEnd: "2027-02-28", IRP6_1: "2026-08-31", IRP6_2: "2027-02-28", AFS: "2026-08-31", ITR14: "2027-02-28" });
  assert.equal(taxDates("02-28", "2028-01-10").yearEnd, "2028-02-29", "a leap year's February ends on the 29th");
  assert.equal(taxDates("06-30", "2026-10-08").IRP6_1, "2026-12-31");
  assert.equal(taxDates("13-01"), null);
});

test("owner portal gaps (2026-10-08): IRP6 and statements lines, a data incident register anyone reports into, km claims, policy emails", async () => {
  const sql = await readFile(new URL("../migrations/20261008_1700__company_tax_incidents_km.sql", import.meta.url), "utf8");
  for (const key of ["IRP6_1", "IRP6_2", "AFS"]) assert.ok(sql.includes(`('${key}', 'RECORD'`), key);
  assert.match(sql, /create table if not exists company_incidents/);
  assert.match(sql, /km_rate_cents integer not null default 476/);
  const src = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(src, /router\.post\("\/company\/incidents", requireTeam,/);
  assert.match(src, /router\.patch\("\/company\/incidents\/:id", requireOwner,/);
  assert.match(src, /router\.patch\("\/company\/year-end", requireOwner,/);
  assert.match(src, /router\.post\("\/company\/policies\/:id\/remind", requireOwner,/);
  assert.match(src, /if \(people\.length\) await tellTeam\(policy, people, again\)/);
  const hr = await readFile(new URL("../src/routes.super-hr.js", import.meta.url), "utf8");
  assert.match(hr, /const amount = byKm \? Math\.round\(Math\.round\(km \* 10\) \/ 10 \* rate\) : cents\(b\.amountCents\)/);
  assert.match(hr, /router\.patch\("\/hr\/km-rate", requireOwner,/);
  const today = await readFile(new URL("../src/routes.super-today.js", import.meta.url), "utf8");
  assert.match(today, /data incident is open/);
});

test("round 2 (2026-10-08): leaving, reviews, documents, suppliers and the Company lines on Today", async () => {
  const { goalBehind } = await import("../src/routes.super-company.js");
  const mid = new Date("2026-07-01T12:00:00Z");
  assert.equal(goalBehind({ liveMeasure: true, year: 2026, target: 40, current: 5 }, mid), true, "5 of 40 at mid-year is behind");
  assert.equal(goalBehind({ liveMeasure: true, year: 2026, target: 40, current: 18 }, mid), false);
  assert.equal(goalBehind({ liveMeasure: false, year: 2026, target: 40, current: 0 }, mid), false, "a goal the owner updates is never flagged");
  assert.equal(goalBehind({ liveMeasure: true, year: 2026, target: 40, current: 0 }, new Date("2026-01-20T12:00:00Z")), false, "not in the first weeks");
  const hr = await readFile(new URL("../src/routes.super-hr.js", import.meta.url), "utf8");
  assert.match(hr, /router\.post\("\/hr\/employees\/:id\/offboard", requireOwner,/);
  assert.match(hr, /update sales_reps set active = false where lower\(email\) = \$1/);
  assert.match(hr, /stage not in \('WON', 'LOST'\)/, "won churches stay with the rep who won them");
  assert.match(hr, /Collect \$\{a\.name\} from \$\{e\.fullName\}/);
  assert.match(hr, /r\.shared = true/, "a person reads only the reviews shared with them");
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(sales, /status = 'ACTIVE' or \(status = 'LEFT' and end_date >= \$1::date\)/, "someone who left this month is paid for it");
  const co = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(co, /row\.kind === "DOC" && \(await db\.oneOrNone\(`select 1 from company_documents where id = \$1 and shared = true`/);
  assert.match(co, /Give notice or renew: \$\{i\.title\}/);
  assert.match(co, /if \(link && !\/\^https/);
  const today = await readFile(new URL("../src/routes.super-today.js", import.meta.url), "utf8");
  for (const key of ["goals", "reviews", "policies", "record"]) assert.match(today, new RegExp(`add\\("wait", "${key}"`));
});

test("supplier suggestions compare finance_entries.end_month (a date) with a date, not text (prod error 2026-10-08)", async () => {
  const co = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(co, /end_month >= date_trunc\('month', now\(\)\)::date/);
  assert.doesNotMatch(co, /end_month >= to_char/);
});

test("Company › Share raise shows the share raise plan to the owner only (founder 2026-10-17)", async () => {
  const { readFile } = await import("node:fs/promises");
  const src = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(src, /router\.get\("\/company\/share-raise-plan", requireOwner/);
  const html = await readFile(new URL("../src/data/share-raise-plan.html", import.meta.url), "utf8");
  assert.match(html, /Share raise/);
  assert.doesNotMatch(html, /\{\{/, "built, no template markers left");
  const page = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(page, /qa-label">Share raise</);
  assert.match(page, /shares:\$\('suCoShares'\)/);
});

test("Company › Strategy shows the strategy for generations to the owner only (founder 2026-10-22)", async () => {
  const { readFile } = await import("node:fs/promises");
  const src = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(src, /router\.get\("\/company\/strategy-plan", requireOwner/);
  const html = await readFile(new URL("../src/data/strategy-plan.html", import.meta.url), "utf8");
  assert.match(html, /Strategy for generations/);
  assert.doesNotMatch(html, /\{\{/, "built, no template markers left");
  const page = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(page, /qa-label">Strategy</);
  assert.match(page, /strategy:\$\('suCoStrategy'\)/);
  const company = await readFile(new URL("../public/super/company.js", import.meta.url), "utf8");
  assert.match(company, /LockUI\.planPage\(host,\{path:'\/company\/strategy-plan'/);
});

test("Company › CP Bank future shows the picture of year five to the owner only (founder 2026-11-25)", async () => {
  const { readFile } = await import("node:fs/promises");
  const src = await readFile(new URL("../src/routes.super-company.js", import.meta.url), "utf8");
  assert.match(src, /router\.get\("\/company\/cp-bank-future", requireOwner/);
  const html = await readFile(new URL("../src/data/cp-bank-future.html", import.meta.url), "utf8");
  assert.match(html, /CP Bank in year five/);
  assert.match(html, /not an offer of credit or a financial product/);
  assert.doesNotMatch(html, /\{\{/, "built, no template markers left");
  const page = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(page, /qa-label">CP Bank future</);
  assert.match(page, /future:\$\('suCoFuture'\)/);
  const company = await readFile(new URL("../public/super/company.js", import.meta.url), "utf8");
  assert.match(company, /LockUI\.planPage\(host,\{path:'\/company\/cp-bank-future'/);
});
