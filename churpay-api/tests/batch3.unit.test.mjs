import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { shareMismatch, parseSplit } = await import("../src/paystack-fee-check.js");
const { withinLimit } = await import("../src/approvals.js");

test("Paystack check (batch 3, 2026-10-09): a cent of rounding is not a leak, anything more is", () => {
  assert.equal(shareMismatch(5.63, 563), false);
  assert.equal(shareMismatch(5.63, 562), false);
  assert.equal(shareMismatch(5.63, 500), true);
  assert.equal(shareMismatch(5.63, null), false, "not yet checked is not a mismatch");
  assert.deepEqual(parseSplit('{"paystack":969,"integration":"563"}'), { paystack: 969, integration: "563" }, "Paystack's list gives fees_split as a string");
  assert.equal(parseSplit("nope"), null);
});

test("staff approvals: within the limit only, never with no limit", () => {
  assert.equal(withinLimit(49900, 200000), true);
  assert.equal(withinLimit(200000, 200000), true);
  assert.equal(withinLimit(200001, 200000), false);
  assert.equal(withinLimit(1, 0), false);
  assert.equal(withinLimit(-1, 200000), false);
});

test("batch 3 is wired: approver guards, audit + owner email, Today lines, nightly Paystack job", async () => {
  const sup = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(sup, /router\.post\("\/subscription-invoices\/:invoiceId\/mark-paid", requireMoneyApprover/);
  assert.match(sup, /router\.post\("\/subscription-invoices\/:invoiceId\/void", requireMoneyApprover/);
  assert.match(sup, /const requireMoneyApprover = requireSuperRole\("OWNER", "STANDBY", "ACCOUNTANT", "HR"\)/);
  assert.match(sup, /router\.post\("\/transactions\/:id\/refund", requireSuperOwner/, "refunds stay the owner's");
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(sales, /"\/sales\/commission\/pay",\s*requireApprover/);
  assert.match(sales, /const requireApprover = requireSuperRole\("OWNER", "STANDBY", "ACCOUNTANT", "HR"\)/);
  assert.match(sales, /delegatedApproval\(db, req, \{ amountCents: statement\.totalCents/);
  const ap = await readFile(new URL("../src/approvals.js", import.meta.url), "utf8");
  assert.match(ap, /'delegated\.approval'/);
  assert.match(ap, /APPROVED BY STAFF/);
  const today = await readFile(new URL("../src/routes.super-today.js", import.meta.url), "utf8");
  assert.match(today, /add\("late", "paystack"/);
  assert.match(today, /add\("wait", "delegated"/);
  const idx = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(idx, /scheduleDailySast\(run, 3, 30\)/);
  const staff = await readFile(new URL("../src/routes.super-staff.js", import.meta.url), "utf8");
  assert.match(staff, /router\.get\("\/approvals", requireSuperRole\("OWNER", "STANDBY", "ACCOUNTANT", "HR"\)/);
});
