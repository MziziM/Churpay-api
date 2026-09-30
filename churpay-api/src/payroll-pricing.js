// Payroll pricing (founder 2026-09-30): payroll stays in Growth and Church+, with staff included: 5 on Growth, 15 on
// Church+. Each active employee beyond that is R25 a month (R250 on an annual plan, the plans' ten-months-for-twelve).
// Starter has no payroll. An employee here is an ACTIVE row in church_payroll_employees.
import { db } from "./db.js";

export const PAYROLL_STAFF_MONTHLY_CENTS = 2500;
export const PAYROLL_STAFF_ANNUAL_CENTS = 25000;

/** Payroll employees a plan includes. */
export function includedPayrollStaffForPlan(planCode) {
  const code = String(planCode || "").toUpperCase();
  if (code.startsWith("CHURCH_PLUS")) return 15;
  if (code.startsWith("GROWTH")) return 5;
  return 0;
}

export function payrollStaffUnitCents(planCode) {
  return String(planCode || "").toUpperCase().endsWith("_ANNUAL") ? PAYROLL_STAFF_ANNUAL_CENTS : PAYROLL_STAFF_MONTHLY_CENTS;
}

/** What a number of active payroll employees costs on a plan, per billing period of that plan. */
export function payrollAddonFor(planCode, activeStaff) {
  const active = Math.max(0, Math.trunc(Number(activeStaff) || 0));
  const included = includedPayrollStaffForPlan(planCode);
  const extra = Math.max(0, active - included);
  const unitCents = payrollStaffUnitCents(planCode);
  return { activeStaff: active, included, extra, unitCents, addonCents: extra * unitCents };
}

export async function countActivePayrollStaff(churchId, client = db) {
  try {
    const row = await client.one(`select count(*)::int as n from church_payroll_employees where church_id = $1 and upper(coalesce(status, 'ACTIVE')) = 'ACTIVE'`, [churchId]);
    return Number(row.n || 0);
  } catch (err) {
    if (err?.code === "42P01") return 0;
    throw err;
  }
}

/** The church's payroll staff charge on its current (or a given) plan. */
export async function churchPayrollAddon(churchId, planCode, client = db) {
  return payrollAddonFor(planCode, await countActivePayrollStaff(churchId, client));
}
