import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-09-24: "payroll … can't even print a payslip". The print view opened with window.open(…, 'noopener')
// after a fetch: noopener always reports no tab, so it downloaded an .html file; and only the first employee's
// payslip of a run was ever reachable. Payslips now open in the portal's own document viewer.
const app = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");

test("payslips open in the in-portal viewer, never a blob tab or an .html download", () => {
  assert.doesNotMatch(app, /function openAuthenticatedDocument\(/);
  assert.doesNotMatch(app, /window\.open\(url, '_blank', 'noopener,noreferrer'\)/);
  assert.match(app, /\}else if\(action === 'payroll-payslip' \|\| action === 'payroll-payslip-print'\)\{\n\s*\/\/[^\n]*\n\s*resultPromise = openPayslipViewer\(id,/);
  assert.match(app, /function openDocumentViewer\(options\)\{/);
  assert.match(app, /frame\.srcdoc = html;/);
});

test("every person in the run is reachable, and all of them print together one per page", () => {
  const viewer = app.slice(app.indexOf("function openPayslipViewer"), app.indexOf("function publicBase"));
  assert.match(viewer, /var choices = items\.map\(function\(item\)\{ return \{ value:item\.id, label:payslipItemName\(item\) \}; \}\);/);
  assert.match(viewer, /choices\.push\(\{ value:'ALL', label:'All ' \+ items\.length \+ ' payslips' \}\)/);
  assert.match(viewer, /then\(combinePrintDocuments\)/);
  assert.match(app, /break-before:page;page-break-before:always/);
  // the statement uses the same viewer
  assert.match(app, /function openStatementViewer\(payload, printNow\)\{[\s\S]*?return openDocumentViewer\(\{/);
});
