import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
process.env.DATABASE_URL ||= "postgres://localhost/not-used-by-these-tests";
const { payrollAddonFor, includedPayrollStaffForPlan } = await import("../src/payroll-pricing.js");
const { acceptableSubscriptionAmountsCents } = await import("../src/branch-pricing.js");

// Payroll pricing (founder 2026-09-30): Growth includes 5 payroll staff, Church+ 15, R25 a month per extra employee.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("what each plan includes and what extra payroll staff cost", () => {
  assert.equal(includedPayrollStaffForPlan("GROWTH_MONTHLY"), 5);
  assert.equal(includedPayrollStaffForPlan("CHURCH_PLUS_ANNUAL"), 15);
  assert.equal(includedPayrollStaffForPlan("STARTER"), 0);
  assert.deepEqual(payrollAddonFor("GROWTH_MONTHLY", 5), { activeStaff: 5, included: 5, extra: 0, unitCents: 2500, addonCents: 0 });
  assert.equal(payrollAddonFor("GROWTH_MONTHLY", 8).addonCents, 7500);
  assert.equal(payrollAddonFor("CHURCH_PLUS_MONTHLY", 16).addonCents, 2500);
  assert.equal(payrollAddonFor("GROWTH_ANNUAL", 6).addonCents, 25000, "annual: ten months for twelve");
});

test("a card renewal may carry extra branches and extra payroll staff together", async () => {
  const fake = { oneOrNone: async () => null };
  const ok = await acceptableSubscriptionAmountsCents("c", "GROWTH_MONTHLY", 49900, fake);
  assert.ok(ok.has(49900) && ok.has(49900 + 14900) && ok.has(49900 + 2500 * 3) && ok.has(49900 + 14900 + 2500 * 2));
  assert.ok(!ok.has(49900 + 100));
});

test("an extra employee needs the admin's yes; invoices, checkout and the portal carry it", async () => {
  const routes = await read("../src/routes.payments.js");
  const invoices = await read("../src/subscription-invoices.js");
  const beta = await read("../public/admin/beta-app.js");
  assert.match(routes, /code: "PAYROLL_CHARGE_CONFIRM"/);
  assert.match(routes, /if \(await refuseUnconfirmedPayrollCharge\(req, res, churchId, 1\)\) return;/);
  assert.match(invoices, /extra_payroll_staff, payroll_addon_cents/);
  assert.match(beta, /err\.code !== 'PAYROLL_CHARGE_CONFIRM'/);
});
