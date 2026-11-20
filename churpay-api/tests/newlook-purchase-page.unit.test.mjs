import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Founder 2026-11-16: "fix this page to be proper and pro using new ui/ux". Finance › Purchase keeps the new-look
// pieces: its pages are pills on the header card, its buttons sit on the header card, and nothing was dropped.
const src = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
const css = await readFile(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");

test("Purchase pages are header-card pills and every old tab is still reachable", () => {
  for (const page of ["requests", "suppliers", "owed", "standing", "contracts", "rules", "report"]) assert.ok(src.includes(`['${page}', '`), page);
  for (const step of ["waiting", "quoting", "approved", "ordered", "paid", "closed"]) assert.ok(src.includes(`['${step}', '`), step);
  assert.match(src, /class="page-pill/);
  assert.match(src, /data-pu-pages/);
  assert.match(css, /\.panel \.section-tabs \+ \.page-pills/);
});

test("Purchase buttons go on the header card and still press the real ones", () => {
  assert.match(src, /class="page-actions" data-pu-acts/);
  for (const hook of ["data-pu-ask", 'data-pu-supplier=\\"\\"', "data-pu-standing-new", 'data-pu-contract=\\"\\"']) assert.ok(src.includes(hook.replace(/\\"/g, '"')), hook);
  for (const hook of ["data-pu-card=", "data-pu-keep=", "data-pu-stop", "data-pu-trial", "data-pu-open=", "data-pu-tab="]) assert.ok(src.includes(hook), hook);
});

test("no explanation lines came back on the Purchase page", () => {
  assert.ok(!src.includes("Press Ask to buy to start one"));
  assert.ok(!src.includes("change them under Rules"));
});

// Founder 2026-11-16 ("Yes, fix the pop-up"): no browser-default file button in any Purchase pop-up, and a supplier
// link's status and buttons stay in one group so they cannot overlap.
test("Purchase pop-ups use the portal's file choice and keep link buttons together", () => {
  assert.ok(!/<input name="\w+" type="file"[^>]*>(?!<\/label>)/.test(src), "every file input sits inside filePick's label");
  assert.equal((src.match(/filePick\('/g) || []).length, 7);
  assert.match(src, /class="fld pu-file"><span class="mig-pick"><span class="btn ghost sm">Choose file<\/span>/);
  assert.match(src, /class="pu-acts">/);
  assert.match(css, /#betaPuModal div\.fld :is\(input/);
});

// Founder 2026-11-16: "remove explanations" on Purchase, then "even here" on the owner's Our subscriptions pop-up.
test("explanation lines stay off Purchase and off pop-up titles", async () => {
  for (const gone of ["Approved once for the whole term", "The church office gets an email on the day notice", "Add the shops and companies", "For regular services: cleaning", "Leases, insurance and service agreements", "Every supplier invoice in Purchase is paid", "Upload the file to the church", "It appears under Approved", "A bigger total goes through the approvals"]) assert.ok(!src.includes(gone), gone);
  // the safety notes about supplier bank accounts stay
  assert.ok(src.includes("A new or changed account counts only when someone else confirms it."));
  const crm = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(crm, /openPanel\(opts\.title,explains\(opts\.detail\)\?'':opts\.detail/);
  const explains = new Function(crm.match(/function explains\(t\)\{[^\n]+\}/)[0] + "; return explains;")();
  assert.equal(explains("The services Churpay runs on. Fill in what you pay."), true);
  assert.equal(explains("Raise Tabernacle"), false);
  assert.equal(explains("R1 800 a month · since 1 Nov 2026."), false);
  const app = await readFile(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");
  assert.match(app, /titleWrap\.appendChild\(make\('p','', headLine\)\);/);
  // every pop-up is 1080px wide since 2026-11-20 (founder: "all modals i meant"); it was 760px
  assert.match(css, /\.modal\{[^}]*width:min\(1080px,100%\)/);
});
