// Founder 2026-11-24, on Statements "By method": the WAPPOINT line showed no fee and net = gross. WAPPoint keeps its
// fee before it pays the church, so the statement takes it from what WAPPoint kept on each sale.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const api = read("src/routes.payments.js");
const app = read("public/admin/beta-app.js");
const loader = api.slice(api.indexOf("async function loadAdminStatementData({"), api.indexOf("    summary: combinedSummary,"));

test("a card machine gift's fee is what WAPPoint kept, or the church's last rate with VAT before it is paid out", () => {
  assert.match(api, /select \(w\.amount - w\.net_amount\) as fee from wappoint_transactions w\s+where w\.payment_intent_id = t\.payment_intent_id and w\.approved and w\.net_amount is not null/);
  assert.match(api, /\) cf on lower\(coalesce\(t\.provider, ''\)\) = 'wappoint'/);
  assert.match(api, /\) cr on lower\(coalesce\(t\.provider, ''\)\) = 'wappoint' and cf\.fee is null/);
  assert.match(api, /const STATEMENT_CARD_FEE_SQL = `coalesce\(cf\.fee, round\(t\.amount \* cr\.rate \* 1\.15 \/ 100, 2\), 0\)`;/);
});

test("the totals, each fund, each method and each line all use it", () => {
  assert.equal(loader.split("${STATEMENT_CARD_FEE_JOIN_SQL}").length - 1, 4);
  assert.equal(loader.split("${STATEMENT_PROVIDER_FEE_SQL}").length - 1, 4);
  assert.equal(loader.split("${STATEMENT_NET_SQL}").length - 1, 4);
  assert.doesNotMatch(loader, /sum\(coalesce\(t\.payfast_fee_amount,0\)\)/);
});

test("the column is the provider's fee, not only Paystack's", () => {
  assert.match(app, /\{label:'Provider fee', align:'right', render:function\(row\)\{ return formatMoney\(providerFeeOf\(row\)\); \}\}/);
  const pdf = api.slice(api.indexOf("async function buildStatementPdf("), api.indexOf("function formatDateOnly(value) {"));
  assert.doesNotMatch(pdf, /Paystack fee/);
});
