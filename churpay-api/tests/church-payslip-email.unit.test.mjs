// Founder 2026-11-24: "theres no email payslip" (church payroll). Each person gets their own payslip as a PDF, as the
// owner portal does for Churpay's team.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const api = read("src/routes.payments.js");
const app = read("public/admin/beta-app.js");
const route = api.slice(api.indexOf('"/admin/payroll/runs/:runId/payslips/email",'), api.indexOf('"/admin/payroll/runs/:runId/payslips/:itemId/print",'));

test("only a church admin with payroll, and only for an approved or paid run", () => {
  assert.match(route, /requireAdmin,\n\s+requireAdminPortalTabsAny\("payroll"\),\n\s+requirePayrollFeature,/);
  assert.match(route, /if \(!\["APPROVED", "PAID"\]\.includes\(String\(run\.status \|\| ""\)\.toUpperCase\(\)\)\) \{\n\s+return res\.status\(409\)\.json\(\{ error: "Approve the run first, so the payslips are final before they are sent\." \}\);/);
  // the run is read for this church only
  assert.match(route, /const run = await loadPayrollRunWithItems\(runId, churchId\);/);
});

test("the payslip goes as the same PDF, to the address on the person's payroll record, from the church", () => {
  assert.match(route, /const to = String\(payslip\.employee\?\.email \|\| ""\)\.trim\(\)\.toLowerCase\(\);/);
  assert.match(route, /const pdf = await buildPayrollPayslipPdf\(payslip\);/);
  assert.match(route, /fromName: `\$\{employer\} payroll`\.slice\(0, 70\), replyTo: model\.settings\.employerEmail \|\| null,/);
  assert.match(route, /attachments: \[\{ filename: `payslip-/);
  assert.match(route, /update church_payroll_items set payslip_emailed_at = now\(\), payslip_emailed_to = \$3 where id = \$1 and church_id = \$2/);
  assert.match(read("migrations/20261124_1700__church_payslip_emailed.sql"), /add column if not exists payslip_emailed_at timestamptz;/);
});

test("nobody is skipped silently: no address and a failed send are both named", () => {
  assert.match(route, /skipped\.push\(\{ name: item\.employeeName, reason: "No email address on their payroll record" \}\); continue;/);
  assert.match(route, /if \(delivery\?\.provider === "log" && delivery\?\.detail !== "test address, not sent"\) throw new Error\("email not delivered"\);/);
  assert.match(route, /skipped\.push\(\{ name: item\.employeeName, reason: "The email could not be sent\. Try again\." \}\);/);
});

test("the portal offers it on an approved or paid run, asks first, and says who got it", () => {
  assert.match(app, /\{label:'Email payslips', action:'payroll-payslip-email', id:row\.id, hidden:\['APPROVED','PAID'\]\.indexOf\(String\(row\.status \|\| ''\)\.toUpperCase\(\)\) < 0\},/);
  assert.match(app, /if\(!await betaConfirm\('Email each person their payslip as a PDF\?', \{ title:'Email payslips', confirmText:'Send emails' \}\)\) return;/);
  assert.match(app, /if\(skipped\.length\) message \+= ' Not sent: '/);
});
