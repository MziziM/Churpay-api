import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("documents: Churpay's logo is the real file, never a drawn copy (founder 2026-11-18: 'fix our logo to be the real one')", async () => {
  const drawn = /<rect x="2" y="2\.5" width="20" height="5\.6" rx="1\.8"/;
  for (const p of ["../public/admin/beta-app.js", "../src/routes.payments.js", "../public/event-ticket.html", "../public/super/finance.js", "../public/super/lock-ui.js"]) {
    assert.ok(!drawn.test(await read(p)), `${p} still draws the mark`);
  }
  const pdf = await read("../src/print-doc-pdf.js");
  assert.match(pdf, /brand\/churpay-mark\.png/); assert.ok(!/roundedRect\(x \+ 2 \* u/.test(pdf), "the PDF mark is the file, not rectangles");
  assert.match(await read("../public/admin/beta-app.js"), /var MARK = '<img src="' \+ location\.origin \+ '\/assets\/brand\/churpay-mark\.svg"/);
  assert.match(await read("../public/event-ticket.html"), /<img src="\/assets\/brand\/churpay-wordmark\.png/);
});

test("documents: a church's own logo heads its documents (founder 2026-11-18: 'churches use their logos on documents')", async () => {
  const [app, pay, close, pdf] = await Promise.all([read("../public/admin/beta-app.js"), read("../src/routes.payments.js"), read("../src/routes.finance-close.js"), read("../src/print-doc-pdf.js")]);
  // the portal's shared builder: the logo from Branding, unless the caller says otherwise or the document is someone else's
  assert.ok(app.includes("function logoFor(o){") && app.includes("if (o.logo === false || !P.logoUrl) return '';") && app.includes("o.org === P.churchName) ? P.logoUrl : '';"));
  assert.ok(app.includes("var logo = logoFor(o);"));
  assert.match(app, /window\.ChurpayPrintDoc\.logoUrl = live\.church && \(live\.church\.logoUrl \|\| live\.church\.logo_url\) \|\| ''/);
  // the server's pages and PDFs
  assert.match(pay, /function printDocOrgMark\(name, logoUrl\)/);
  assert.equal((pay.match(/printDocOrgMark\(/g) || []).length, 3, "18A page, employee tax certificate page, and the helper itself");
  assert.equal((pay.match(/logo: await loadChurchLogoBuffer\(/g) || []).length, 3, "payslip, employee tax certificate and 18A PDFs");
  assert.match(close, /select name, logo_url, contact_email/); assert.match(close, /class="doc-mark logo"><img src="\$\{htmlEsc\(c\.logo_url/);
  assert.match(pdf, /export function drawDocHead\(doc, \{ org, orgSub, kind, title, meta, churpay = false, logo = null \}/);
});

test("documents: Churpay's own documents share one page with the real logo (founder 2026-11-18: 'use this ui/ux')", async () => {
  const [lock, fin] = await Promise.all([read("../public/super/lock-ui.js"), read("../public/super/finance.js")]);
  assert.match(lock, /var DOC_LOGO='\/assets\/brand\/churpay-wordmark\.png/); assert.match(lock, /function doc\(title, sub, body, css\)/); assert.match(lock, /blocks:blocks,doc:doc,/);
  assert.match(fin, /function booksDoc\(title, sub, body\)\{ return LockUI\.doc\(title, sub, body\); \}/);
  assert.match(fin, /return LockUI\.doc\('How the business is doing'/);
  // the old pack colours are gone
  for (const old of ["#FBF0E6", "#1D9E75", "#141B22"]) assert.ok(!fin.includes(old), old);
});

test("documents in every portal: the remaining ones are in the new look with the right logo (founder 2026-11-18: 'Yes, do them all')", async () => {
  const [pdf, receipts, subs, crm, pay, plan, update] = await Promise.all(["../src/invoice-pdf.js", "../src/routes.receipts.js", "../src/subscription-invoices.js", "../public/super/sales-crm.js", "../src/routes.payments.js", "../src/data/cp-bank-plan.html", "../src/data/investor-update.html"].map(read));
  // giving receipts: a white page, the real logo, and the church's own logo when it has one
  assert.match(pdf, /const INK = "#FFFFFF";/); assert.match(pdf, /const WHITE = "#121514";/); assert.match(pdf, /brand\/churpay-wordmark\.png/);
  assert.ok(!/churpay-logo-light\.png|#0A0A0A|#3B82F6/.test(pdf), "nothing of the black page is left");
  assert.match(pdf, /function drawLogo\(doc, x, y, churchLogo = null\)/);
  assert.equal((receipts.match(/c\.logo_url as "churchLogoUrl"/g) || []).length, 3);
  assert.match(receipts, /const churchLogo = await loadLogoBuffer\(tx\.churchLogoUrl\)/);
  // Churpay's invoices, the giving statement and the reps' statement: no navy, no coral
  for (const [name, text] of [["subscription invoices", subs.split("const VAT_RATE")[0]], ["giving statement", pay.split("const STATEMENT_TONE")[1].slice(0, 400)], ["commission statement", crm.split("Commission · ")[1].slice(0, 900)]]) {
    assert.ok(!/#141B22|#1B2430|#FBF0E6|#A84B34/i.test(text), name);
  }
  // the CP Bank plan and the investor update are the rebuilt new-look files, with every blank the server fills
  for (const html of [plan, update]) assert.ok(!/--ink:#141B22/.test(html));
  assert.match(update, /--ink:#121514/);
  // the CP Bank plan is a portal page since 2026-11-25 (Company › CP Bank plan): built from the portal's own pieces
  assert.match(plan, /<section class="card beta-guide"/); assert.match(plan, /<div class="plan-sec" id="lesaka">/);
  for (const key of ["MONTH", "PREPARED", "MRR", "ARR", "PAYING", "NARRATIVE", "HIGHLIGHTS", "ASKS", "RUNWAY"]) assert.ok(update.includes(`{{${key}}}`), key);
});

test("the old navy is gone from the pages and emails that were left (founder 2026-11-18: 'fix all'); the two locked pages keep the members' app colours", async () => {
  for (const p of ["../public/supplier.html", "../public/proposal.html", "../public/feedback.html", "../public/check-in.html", "../public/stream-checkin.html", "../src/pastor-month.js", "../src/sales-team-activity.js"]) {
    assert.ok(!/#1B2430|#141B22/i.test(await read(p)), p);
  }
  assert.match(await read("../public/admin/beta-sunset.js"), /z-index:2000;background:#121514;color:#fff;/);
  // the service plan's running order prints under the church's logo
  assert.match(await read("../public/admin/beta-plans.js"), /var logo = \(window\.ChurpayPrintDoc && window\.ChurpayPrintDoc\.logoUrl\) \|\| '';/);
});
