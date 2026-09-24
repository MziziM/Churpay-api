import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-09-24: a church with one admin could never approve payroll ("A different administrator must approve").
// Two people still approve pay wherever the church has a second admin; a sole admin may approve their own run after
// ticking that they know, and the run is marked self-approved for the treasurer or auditor.
const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const app = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");
const sunset = await readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");

const approve = routes.slice(routes.indexOf('"/admin/payroll/runs/:runId/approve"'), routes.indexOf('"/admin/payroll/runs/:runId/mark-paid"'));

test("the preparer is still blocked while another admin could approve", () => {
  assert.match(approve, /const others = await countPayrollApprovers\(churchId, t, req\.user\.id\);\s*if \(others > 0\) \{\s*throw Object\.assign\([^;]*status: 403, code: "PAYROLL_SECOND_APPROVER_REQUIRED"/);
});

test("a sole admin must say so explicitly, and the approval is recorded as self-approved", () => {
  assert.match(approve, /if \(req\.body\?\.selfApprove !== true\) \{\s*throw Object\.assign\([^;]*status: 409, code: "PAYROLL_SELF_APPROVAL_CONFIRM"/);
  assert.match(approve, /selfApproval \? 'RUN_APPROVE_SELF' : 'RUN_APPROVE'/);
  assert.match(routes, /\(approved_by is not null and approved_by = created_by\) as "selfApproved"/);
  // approvers are people with the Admin role, not kiosk devices or deleted accounts
  const count = routes.slice(routes.indexOf("async function countPayrollApprovers"), routes.indexOf("async function loadPayrollRunWithItems"));
  assert.match(count, /lower\(role\) = 'admin' and coalesce\(account_type, 'PERSONAL'\) <> 'DEVICE'\s*and deleted_at is null/);
});

test("the portal asks for the tick, shows the mark, and nudges for a second approver", () => {
  assert.match(app, /acknowledge:'I checked this run and I am approving it myself\.'/);
  assert.match(app, /confirm\.disabled = !!options\.acknowledge;/);
  assert.match(app, /err\.code !== 'PAYROLL_SELF_APPROVAL_CONFIRM'/);
  assert.match(app, /if\(json && json\.code\) err\.code=json\.code;/);
  assert.match(sunset, /'Add a second approver'/);
  assert.match(sunset, /r\.selfApproved \? 'Self-approved' : 'Approved'/);
});
