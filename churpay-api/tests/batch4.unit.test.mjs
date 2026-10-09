import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { assetsIn, PAGES, SITE_PAGES } = await import("../src/page-check.js");
const { RETENTION_RULES } = await import("../src/retention-job.js");

test("nightly page check (batch 4, 2026-10-09): every portal page, each local script and stylesheet it references", () => {
  assert.ok(PAGES.includes("/super/beta.html") && PAGES.includes("/admin/beta.html") && PAGES.includes("/super/sales-beta.html"));
  assert.ok(SITE_PAGES.includes("https://churpay.com/"), "the website is checked on its own host");
  const html = `<script src="/super/live.js?v=abc"></script><link rel="stylesheet" href="/brand/tokens.css" /><script src="https://cdn.x/y.js"></script><link rel="icon" href="/favicon.ico">`;
  assert.deepEqual(assetsIn(html), ["/super/live.js?v=abc", "/brand/tokens.css"]);
});

test("retention removes only what the policy allows; money, members, tickets and audit logs are never touched", () => {
  const sql = RETENTION_RULES.map((r) => r.sql).join("\n");
  for (const t of ["auth_login_challenges", "app_error_events", "email_bounces", "sales_notifications"]) assert.ok(sql.includes(`delete from ${t}`), t);
  for (const t of ["transactions", "members", "churches", "support_tickets", "super_audit_logs", "church_subscription_invoices", "team_pay", "sales_leads"]) assert.ok(!sql.includes(t), `${t} must never be deleted by a job`);
  for (const r of RETENTION_RULES) assert.match(r.sql, /interval '\d+ days'/);
});

test("batch 4 is wired: request kinds, several contacts per church, the first-30-days plan, the two new jobs", async () => {
  const cont = await readFile(new URL("../src/routes.support-continuity.js", import.meta.url), "utf8");
  assert.match(cont, /\["QUESTION", "PROBLEM", "IDEA"\]\.includes\(req\.body\.kind\)/);
  const sup = await readFile(new URL("../public/admin/beta-support.js", import.meta.url), "utf8");
  assert.match(sup, /data-sp-kind/);
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  for (const v of ["post", "patch"]) assert.match(sales, new RegExp(`router\\.${v}\\("/sales/leads/:leadId/contacts(/:contactId)?", requireSales`));
  assert.match(sales, /router\.delete\("\/sales\/leads\/:leadId\/contacts\/:contactId", requireOwner/, "a rep edits; only the owner removes");
  assert.match(sales, /router\.patch\("\/sales\/me\/plan", requireSales/);
  assert.match(sales, /throw failure\(400, "That step is ticked by the records, not by hand\."\)/);
  const idx = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(idx, /scheduleDailySast\(run, 5, 30\)/);
  assert.match(idx, /if \(day !== 1\) return;/);
  const mig = await readFile(new URL("../migrations/20261009_1200__batch4.sql", import.meta.url), "utf8");
  assert.match(mig, /'Data retention'/);
});

test("What's new (batch 4b): the owner publishes, a church reads only published notes for its plan", async () => {
  const bc = await readFile(new URL("../src/routes.super-broadcasts.js", import.meta.url), "utf8");
  for (const v of ["get", "post", "patch", "delete"]) assert.match(bc, new RegExp(`router\\.${v}\\("/updates(/:id)?", requireOwner`));
  assert.match(bc, /if \(link && !\/\^https:/);
  const cont = await readFile(new URL("../src/routes.support-continuity.js", import.meta.url), "utf8");
  assert.match(cont, /"\/admin\/whats-new"/);
  assert.match(cont, /where published_at is not null and audience in \('ALL', \$1\)/);
  const sunset = await readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");
  assert.match(sunset, /\/api\/admin\/whats-new/);
});
