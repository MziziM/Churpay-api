// Founder 2026-11-24: "same design of pay slip in owner use it also in churches payroll". A church's payslip is drawn
// by the owner portal's payslip (team-payslip-pdf.js), with the church's own logo and details.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { buildTeamPayslipsPdf } from "../src/team-payslip-pdf.js";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const routes = read("src/routes.payments.js");
const team = read("src/team-payslip-pdf.js");

test("the church payslip PDF is the owner payslip's own page", () => {
  const fn = routes.slice(routes.indexOf("async function buildPayrollPayslipPdf(payslip) {"), routes.indexOf("/** The same payslip on screen"));
  assert.match(fn, /return buildTeamPayslipsPdf\(\{/);
  assert.match(fn, /logo: await loadChurchLogoBuffer\(church\?\.logoUrl \|\| church\?\.logo_url\)/);
  // the old layout of label and value blocks is gone from the payslip
  assert.doesNotMatch(routes, /"Employer statutory cost"/);
  assert.doesNotMatch(routes, /Employee acknowledgement/);
});

test("on a church's payslip the church's logo or initials stand where Churpay's mark is, and Churpay's own notes stay out", () => {
  assert.match(team, /if \(settings\.church\) \{[\s\S]*?doc\.image\(settings\.logo, L, y, \{ fit: \[26, 26\]/);
  assert.match(team, /\} else mark\(L, y, 26\);/);
  assert.match(team, /item\.employeeNo != null \? clean\(item\.employeeNo\) \|\| "—" : `CP-/);
  assert.match(team, /if \(!run\.sarsApplied && !run\.noSarsNote\) notes\.push\(/);
});

test("a church payslip draws to a one-page PDF", async () => {
  const pdf = await buildTeamPayslipsPdf({
    settings: { church: true, employerName: "Grace Family Church", employerAddress: "12 Vilakazi Street, Soweto" },
    run: { month: "2026-11", payDate: "2026-11-25", sarsApplied: true, noSarsNote: true },
    items: [{ id: "i1", employeeId: "e1", employeeName: "Thandi Test", employeeNo: "", salaryCents: 1500000, grossCents: 1500000, payeCents: 120000, uifEmployeeCents: 15000, otherDeductionsCents: 0, uifEmployerCents: 15000, sdlCents: 15000, netCents: 1365000 }],
    employees: { e1: { roleTitle: "Administrator" } },
  });
  assert.equal(pdf.subarray(0, 4).toString(), "%PDF");
  assert.equal((pdf.toString("latin1").match(/\/Type \/Page\b/g) || []).length, 1);
});

test("the page on screen lays the same payslip out: net pay, the employee grid, earnings beside deductions, year to date", () => {
  const fn = routes.slice(routes.indexOf("function renderChurchPayslipHtml("), routes.indexOf("// IRP5 or IT3(a)"));
  for (const piece of ['<span>Net pay</span>', 'table("Earnings"', 'table("Deductions"', '"Paid by the employer on top of your pay"', "Year to date · tax year", "Private and confidential."]) assert.ok(fn.includes(piece), piece);
  assert.match(routes, /return res\.send\(renderChurchPayslipHtml\(payslip, \{ autoprint \}\)\);/);
  // the year to date counts approved and paid runs of the tax year, and this run
  assert.match(routes, /and \(r\.status in \('APPROVED', 'PAID'\) or r\.id = \$5\)/);
});
