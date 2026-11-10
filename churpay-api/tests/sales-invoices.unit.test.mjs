// Remaining gaps batches C and D (founder 2026-11-10 "build them"): invoices the church sends, what is owed to it, VAT.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { invoiceTotals, invoiceOutstanding, salesInvoiceNumber, vatPeriodFor, vatSummary } from "../src/sales-invoices.js";

test("invoice totals: VAT only for a VAT-registered church, comma cents, every line checked", () => {
  const lines = [{ description: "Hall hire", quantity: 1, unitPrice: "1 500,00", vatRate: 15 }, { description: "Chairs", quantity: "2", unitPrice: "100" }];
  assert.deepEqual([invoiceTotals(lines, { vatRegistered: true }).subtotal, invoiceTotals(lines, { vatRegistered: true }).vat, invoiceTotals(lines, { vatRegistered: true }).total], [1700, 225, 1925]);
  assert.deepEqual([invoiceTotals(lines).vat, invoiceTotals(lines).total], [0, 1700], "no VAT when not registered");
  assert.match(invoiceTotals([]).error, /at least one line/);
  assert.match(invoiceTotals([{ description: "", unitPrice: 5 }]).error, /say what it is for/);
  assert.match(invoiceTotals([{ description: "x", unitPrice: "abc" }]).error, /price in rand/);
  assert.match(invoiceTotals([{ description: "x", unitPrice: 0 }]).error, /more than R0/);
  assert.equal(invoiceOutstanding(1925, 1000), 925);
  assert.equal(invoiceOutstanding(100, 150), 0);
  assert.equal(salesInvoiceNumber(2026, 7), "INV-2026-0007");
});

test("VAT periods and what is owed to or by SARS", () => {
  assert.deepEqual(vatPeriodFor("2026-11-10", 2, 1), { from: "2026-11-01", to: "2026-12-31" });
  assert.deepEqual(vatPeriodFor("2026-01-31", 2, 2), { from: "2025-12-01", to: "2026-01-31" });
  assert.deepEqual(vatPeriodFor("2024-02-10", 1, 1), { from: "2024-02-01", to: "2024-02-29" }, "a leap year");
  assert.deepEqual(vatSummary({ outputVat: 225, inputVat: 300.5 }), { salesInclVat: 0, outputVat: 225, purchasesInclVat: 0, inputVat: 300.5, net: -75.5, payable: false });
  assert.equal(vatSummary({ outputVat: 500, inputVat: 120 }).net, 380);
});

test("wiring", async () => {
  const read = (rel) => readFile(new URL("../" + rel, import.meta.url), "utf8");
  const fc = await read("src/routes.finance-close.js");
  for (const path of ["/admin/finance/invoices", "/admin/finance/customers", "/admin/finance/invoices/:id/payments", "/admin/finance/invoices/:id/print", "/admin/finance/vat"]) assert.ok(fc.includes(`"${path}"`), path);
  assert.match(fc, /A South African VAT number has 10 digits and starts with 4\./);
  assert.match(fc, /Money has been received on this invoice, so it cannot be cancelled\./);
  assert.match(await read("src/routes.payments.js"), /Owed to the church \(/);
  assert.match(await read("public/admin/beta.html"), /data-section="invoices"/);
  assert.match(await read("public/admin/beta-app.js"), /invoices:\['finance','transactions','statements'\]/);
});
