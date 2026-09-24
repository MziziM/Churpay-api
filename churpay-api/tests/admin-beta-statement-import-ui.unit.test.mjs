import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const betaHtml = (fs.readFileSync(new URL("../public/admin/beta.html", import.meta.url), "utf8") + fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8"));
const paymentRoutes = fs.readFileSync(new URL("../src/routes.payments.js", import.meta.url), "utf8");

test("Beta statement upload does not ask for a default giving fund", () => {
  const config = betaHtml.match(/importStatement:\{ title:'Import bank statement'[\s\S]*?\] \},/)?.[0] || "";
  assert.ok(config);
  assert.doesNotMatch(config, /Default giving fund|name:'fundId'/);
  assert.match(config, /cta:'Review statement'/);
  assert.match(config, /name:'statementFile'/);
});

test("Beta action pages do not show generic live-action pills", () => {
  assert.doesNotMatch(betaHtml, />Live action</);
  assert.doesNotMatch(betaHtml, /cfg\.mode \|\| 'Live action'/);
  assert.doesNotMatch(betaHtml, /action \|\| actions\.length \? 'Live action'/);
});

test("Beta statement import classifies rows before posting", () => {
  assert.match(betaHtml, /function annotateBetaStatementRows\(rows\)/);
  assert.match(betaHtml, /importType:'PAYSTACK_SETTLEMENT'/);
  assert.match(betaHtml, /importType:'GIVING_INCOME'[\s\S]*fundId:fund\.id/);
  assert.match(betaHtml, /importType:'OTHER_INCOME'/);
  assert.match(betaHtml, /Bank inbox/); // the review happens in the Bank inbox now

  const handler = betaHtml.match(/importStatement:function\(payload\)\{[\s\S]*?\n      \},\n      loadStatement:/)?.[0] || "";
  assert.ok(handler);
  assert.doesNotMatch(handler, /requirePayload\(payload, 'fundId'/);
  assert.doesNotMatch(handler, /body:\{\s*fundId:/);
});

test("Beta statement upload lands in the Bank inbox, where each line is sorted before posting", () => {
  // founder 2026-09-24: the one-off review dialog became the Bank inbox (lines wait on the server until sorted)
  assert.doesNotMatch(betaHtml, /function reviewBetaStatementRows\(/);
  assert.match(betaHtml, /STATEMENT_INCOME_CATEGORY_OPTIONS/);
  assert.match(betaHtml, /STATEMENT_EXPENSE_CATEGORY_OPTIONS/);
  assert.match(betaHtml, /apiRequest\('\/api\/admin\/statement-inbox', \{\n\s*method:'POST'/);
  assert.match(betaHtml, /apiRequest\('\/api\/admin\/statement-imports', \{ method:'POST', body:\{ fundId:fund\.id, donationMode:'UNATTRIBUTED', fileName:'Bank inbox', rows:ready\.map\(bankInboxPostRow\) \} \}\)/);
  assert.match(betaHtml, /action:'statement-clear'/);
  assert.match(betaHtml, /statement-imports\/' \+ encodeURIComponent\(id\) \+ '\/clear/);
});

test("Statement import API accepts batches without a top-level fund", () => {
  const route = paymentRoutes.match(/router\.post\(\s*"\/admin\/statement-imports"[\s\S]*?\n\);/)?.[0] || "";
  assert.ok(route);
  assert.doesNotMatch(route, /Valid fundId is required/);
  assert.doesNotMatch(route, /Church or fund not found/);
  assert.match(route, /const rowFundId =/);
  assert.match(route, /if \(!rowFund\?\.id\)/);
});

test("Statement income is matched before unmatched credits are posted", () => {
  const route = paymentRoutes.match(/router\.post\(\s*"\/admin\/statement-imports"[\s\S]*?\n\);/)?.[0] || "";
  const matchIndex = route.indexOf("const incomeMatch = await findStatementIncomeMatch");
  const otherIncomeIndex = route.indexOf('if (importType === "OTHER_INCOME")');
  assert.ok(matchIndex >= 0);
  assert.ok(otherIncomeIndex > matchIndex);
  assert.equal(route.match(/const incomeMatch = await findStatementIncomeMatch/g)?.length, 1);
});
