import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import vm from "node:vm";

const shared = await readFile(new URL("../public/admin/statement-csv.js", import.meta.url), "utf8");
const church = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");

test("the owner's statement reader is the church portal's, byte for byte (founder 2026-10-16)", () => {
  const block = shared.split("  // ---- copied from admin/beta-app.js: begin ----\n")[1].split("  // ---- copied from admin/beta-app.js: end ----")[0];
  assert.ok(block.includes("function parseStatementCsv(text)"));
  assert.ok(church.includes(block), "admin/beta-app.js and admin/statement-csv.js differ: make the same change in both");
  assert.ok(church.includes("    function arrayOf(value){ return Array.isArray(value) ? value : []; }") && shared.includes("  function arrayOf(value){ return Array.isArray(value) ? value : []; }"));
});

test("the owner's Finance import uses it, and both owner pages load it", async () => {
  const fin = await readFile(new URL("../public/super/finance.js", import.meta.url), "utf8");
  assert.match(fin, /ChurpayStatementCsv\.parse\(raw\)/);
  for (const page of ["../public/super/beta.html", "../public/super/team-beta.html"]) {
    const html = await readFile(new URL(page, import.meta.url), "utf8");
    assert.ok(html.indexOf("/admin/statement-csv.js") >= 0 && html.indexOf("/admin/statement-csv.js") < html.indexOf("/super/finance.js"), page);
  }
});

test("it reads separate debit and credit columns, an amount with a Dr/Cr column, and never takes Value Date as the amount", () => {
  const window = {}; vm.runInNewContext(shared, { window });
  const fnb = window.ChurpayStatementCsv.parse("Date,Description,Debit,Credit,Balance\n2026/10/01,GOOGLE CLOUD,1250.00,,5000.00\n2026/10/02,CHURCH SUBSCRIPTION,,499.00,5499.00\n");
  assert.deepEqual(JSON.parse(JSON.stringify(fnb.rows.map((r) => [r.date, r.incomeAmount, r.expenseAmount]))), [["2026-10-01", 0, 1250], ["2026-10-02", 499, 0]]);
  assert.equal(fnb.closingBalance, 5499);
  const drcr = window.ChurpayStatementCsv.parse("Value Date;Narrative;Amount;Dr/Cr\n15/10/2026;TELKOM DEBIT ORDER;1400,00;Dr\n15/10/2026;PAYSTACK SETTLEMENT;2 150,50;Cr\n");
  assert.deepEqual(JSON.parse(JSON.stringify(drcr.rows.map((r) => [r.date, r.incomeAmount, r.expenseAmount]))), [["2026-10-15", 0, 1400], ["2026-10-15", 2150.5, 0]]);
});
