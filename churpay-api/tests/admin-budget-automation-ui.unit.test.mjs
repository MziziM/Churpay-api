import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const classicHtml = await readFile(new URL("../public/admin/index.html", import.meta.url), "utf8");
const classicApp = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const betaHtml = (await readFile(new URL("../public/admin/beta.html", import.meta.url), "utf8")) + (await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));
const migration = await readFile(new URL("../migrations/20260814_0900__budget_drafts_and_approval.sql", import.meta.url), "utf8");
const documentMigration = await readFile(new URL("../migrations/20260814_1000__church_budget_documents.sql", import.meta.url), "utf8");

test("monthly budget preparation carries forward approved lines and suggests missing categories", () => {
  assert.match(routes, /"\/admin\/budgets\/prepare"/);
  assert.match(routes, /b\.status = 'APPROVED'/);
  assert.match(routes, /'AUTO_ROLLOVER'/);
  assert.match(routes, /interval '3 months'/);
  assert.match(routes, /'AUTO_AVERAGE'/);
  assert.match(routes, /on conflict \(church_id, period_month, lower\(category\)\) do nothing/);
});

test("budget edits remain drafts until a church admin approves the month", () => {
  assert.match(migration, /status in \('DRAFT', 'APPROVED'\)/);
  assert.match(routes, /"\/admin\/budgets\/approve"[\s\S]*requireAdmin/);
  assert.match(routes, /set status='APPROVED', approved_by=\$3, approved_at=now\(\)/);
  assert.match(routes, /'DRAFT', 'MANUAL', null, null/);
});

test("Classic and Beta budget portals prepare, approve, and print monthly budgets", () => {
  assert.match(classicHtml, /id="approveBudgetBtn"/);
  assert.match(classicHtml, /id="printBudgetBtn"/);
  assert.match(classicApp, /\/api\/admin\/budgets\/prepare/);
  assert.match(classicApp, /function printFinanceBudget\(\)/);
  assert.match(betaHtml, /\/api\/admin\/budgets\/prepare/);
  assert.match(betaHtml, /function printBetaBudget\(\)/);
  assert.match(betaHtml, /\/api\/admin\/budgets\/approve/);
});

test("board budget document includes income, reserves, assumptions, identity, and approval governance", () => {
  assert.match(documentMigration, /expected_income/);
  assert.match(documentMigration, /minimum_reserve/);
  assert.match(documentMigration, /resolution_reference/);
  assert.match(routes, /"\/admin\/budgets\/document"/);
  assert.match(routes, /expectedSurplus/);
  assert.match(classicHtml, /Board budget details/);
  assert.match(classicApp, /Income and allocation plan/);
  assert.match(classicApp, /Governing-body approval/);
  assert.match(betaHtml, /Assumptions and material commitments/);
});

test("classic budget data never shadows the browser document object", () => {
  assert.doesNotMatch(classicApp, /\b(?:const|let|var)\s+document\s*=/);
  assert.match(classicApp, /const budgetDocument = data\?\.document \|\| \{\};/);
});

test("Beta budget document matches the Classic governance and identity content", () => {
  for (const label of [
    "Church reference",
    "Capital and project expenditure",
    "Planned reserve contribution",
    "approvedByName",
    "preparedByName",
    "internal governance",
    "founding document",
  ]) {
    assert.match(betaHtml, new RegExp(label));
    assert.match(classicApp, new RegExp(label));
  }
});

test("Classic board details use a grouped responsive layout and planned budget allocation pie", () => {
  assert.match(classicHtml, /styles\.css\?v=20260901authscene2/);
  assert.match(classicHtml, /id="budgetPlanGroupTitle">Plan and liquidity/);
  assert.match(classicHtml, /id="budgetGovernanceGroupTitle">Governance/);
  assert.match(classicHtml, /<h3>Budget allocation<\/h3>/);
  assert.match(classicApp, /amount: row\.budgetAmount/);
  assert.match(classicApp, /centerLabel: "Planned", showCount: false/);
});
