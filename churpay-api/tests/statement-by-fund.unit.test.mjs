// Founder 2026-11-24: "statement can we view it also by funds if one wants to". Every statement form has a Fund
// choice; one fund's statement is its gifts, the expenses paid from it, and no other income.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const api = read("src/routes.payments.js");
const app = read("public/admin/beta-app.js");
const loader = api.slice(api.indexOf("async function loadAdminStatementData({"), api.indexOf("    summary: combinedSummary,"));

test("every statement form offers All funds or one fund, and sends it", () => {
  assert.equal(app.split("{label:'Fund', name:'fundId', type:'select', options:statementFundOptions},").length - 1, 5);
  assert.match(app, /return \[\{ label:'All funds', value:'' \}\]\.concat\(activeFunds\(\)/);
  const query = app.slice(app.indexOf("function statementQuery(payload){"), app.indexOf("function memberImportPayload"));
  assert.match(query, /fundId:String\(payload\.fundId \|\| ''\)\.trim\(\),/);
});

test("one fund: only the church's own fund, its expenses, no other income", () => {
  assert.match(loader, /const oneFundId = fundId && UUID_REGEX\.test\(String\(fundId\)\) \? String\(fundId\) : null;/);
  assert.match(loader, /select id, name from funds where id = \$1 and church_id = \$2/);
  assert.match(loader, /if \(!oneFundId\) otherIncomeSummary = await db\.one\(/);
  assert.equal(loader.split("${CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL}${expenseFundSql}").length - 1, 2);
  assert.match(loader, /\$\{CHURCH_EXPENSE_CASH_COUNTED_STATUS_NO_ALIAS_SQL\}\$\{expenseFundNoAliasSql\}/);
});

test("the statement says which fund it is", () => {
  assert.match(api, /<p class="sub">Statement · \$\{data\.fund\?\.name \? `\$\{escapeHtml\(data\.fund\.name\)\} · ` : ""\}/);
  assert.match(api, /drawStatementHeader\(doc, \{ church, logoBuffer, fromIso, toIso, totals, fundName: data\?\.fund\?\.name \|\| "" \}\)/);
  assert.match(app, /meta:\[statementFundName\(payload\), /);
});
