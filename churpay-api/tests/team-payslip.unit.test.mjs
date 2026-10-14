import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { buildTeamPayslipsPdf, taxYearOf, payslipFileName } from "../src/team-payslip-pdf.js";

test("the team payslip is a one-page-a-person PDF (founder 2026-10-14)", async () => {
  const buf = await buildTeamPayslipsPdf({
    settings: { employerName: "Churpay (Pty) Ltd", payeReference: "7000000000" },
    run: { month: "2026-10", commissionMonth: "2026-09", payDate: "2026-10-25", sarsApplied: true },
    items: [
      { id: "a", employeeId: "e1", employeeName: "A Person", salaryCents: 1000000, grossCents: 1000000, payeCents: 50000, uifEmployeeCents: 10000, netCents: 940000 },
      { id: "b", employeeId: "e2", employeeName: "B Person", salaryCents: 800000, grossCents: 800000, payeCents: 0, uifEmployeeCents: 8000, netCents: 792000 },
    ],
  });
  assert.equal(buf.slice(0, 4).toString(), "%PDF");
  assert.equal((buf.toString("latin1").match(/\/Type \/Page\b/g) || []).length, 2);
});

test("the tax year runs March to February", () => {
  assert.deepEqual(taxYearOf("2026-10"), { start: "2026-03", end: "2027-02", label: "2027" });
  assert.deepEqual(taxYearOf("2027-01"), { start: "2026-03", end: "2027-02", label: "2027" });
  assert.equal(payslipFileName({ month: "2026-10" }, { employeeName: "Sine M" }), "Payslip-October-2026-Sine-M.pdf");
});

test("payslips are emailed only once the run is approved, each person their own PDF", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const route = src.slice(src.indexOf('"/sales/team-pay/runs/:id/email-payslips"'), src.indexOf('"/sales/team-pay/runs/:id/approve"'));
  assert.match(route, /\["APPROVED", "PAID"\]\.includes\(data\.run\.status\)/);
  assert.match(route, /buildTeamPayslipsPdf\(\{ \.\.\.data, items: \[item\] \}\)/);
  assert.match(route, /attachments: \[\{ filename: payslipFileName/);
});
