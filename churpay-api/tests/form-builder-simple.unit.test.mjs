import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");

// Founder 2026-11-20: "i think its hidden in admin" (Forms was the ninth pill under Admin), then 2026-11-23: "i think
// forms should be moved to church life". Forms opens from a pill in Church Life, after Church Jobs; its own tab stays in
// the bar, hidden, so #forms and every jump to it still work, and Church Life lights up while it is open.
test("Forms is a pill in Church Life, not under Admin", () => {
  const html = read("public/admin/beta.html");
  assert.match(html, /<button type="button" data-tab="forms" data-in-life><i class="ti ti-forms"/);
  assert.doesNotMatch(html, /data-tab="forms" data-in-admin/);
  const life = html.slice(html.indexOf('<section class="panel" data-panel="life">'), html.indexOf('<section class="panel" data-panel="forms">'));
  assert.match(life, /Church Jobs<\/span><\/button>\n\s*<button type="button" data-section="forms" data-open-panel="forms">/);
  const app = read("public/admin/beta-app.js");
  assert.ok(app.includes(`document.querySelectorAll('#nav button[data-tab="life"]').forEach(function(x){x.classList.toggle('is-parent',tab==='forms');});`));
  assert.ok(!app.includes(`document.querySelectorAll('#nav button[data-tab="admin"]').forEach(function(x){x.classList.toggle('is-parent',tab==='forms');});`));
  assert.ok(app.includes("if(panelName === 'life') return betaHasPortalAccess(['operations','communications','jobs','forms'])"));
  assert.ok(read("public/admin/beta-sunset.css").includes("#nav button[data-in-life]{display:none!important}"));
  assert.ok(read("public/admin/beta-sunset.js").includes("['forms', 'Forms', []]\n  ];"));
});

test("the form builder shows fewer fields at once and uses the page's width", () => {
  const app = read("public/admin/beta-app.js");
  assert.match(app, /if\(action === 'createChurchForm'\) simplifyChurchFormBuilder\(card, form\);/);
  assert.match(app, /if\(action === 'createChurchForm'\)\{ modal\.classList\.add\('fb-modal'\); simplifyChurchFormBuilder\(block, form\); \}/);
  const fn = app.slice(app.indexOf("function simplifyChurchFormBuilder"), app.indexOf("/* A read-only record page"));
  assert.match(fn, /fee\.hidden = m === 'none'/); // the fee only when the form takes money
  assert.match(fn, /deposit\.hidden = m !== 'deposit'/); // the deposit only for "Deposit first"
  assert.match(fn, /\['connectedTo','closesAt','allowEdit'\]/); // behind More settings
  assert.match(fn, /if\(used && more\.getAttribute\('data-touched'\) !== '1'\) setOpen\(true\);/); // opens when a saved form uses one
  const css = read("public/admin/beta-sunset.css");
  assert.ok(css.includes(".beta-action-page-card.form-builder-page:not(#_){max-width:none!important;width:100%!important}"));
});

test("editing a saved form keeps its type and its payment setting", () => {
  const app = read("public/admin/beta-app.js");
  // the template list could not show every saved type, and a blank list saved the form as Custom and as free
  assert.match(app, /formType:formId \? undefined : formTypeCode\(payload\.template\),/);
  assert.match(app, /PAYSTACK:'full', FULL:'full', CHECKOUT:'full', DEPOSIT:'deposit', POP:'pop', MANUAL:'pop', NONE:'none'/);
  assert.match(read("src/routes.payments.js"), /formType: Object\.prototype\.hasOwnProperty\.call\(body, "formType"\) \? body\.formType : existing\.formType,/);
});

// Founder 2026-11-20: "remove explanations in forms".
test("the Forms pages carry no explanation cards, tables or lines", () => {
  const kit = read("public/admin/beta-sunset.js");
  const app = read("public/admin/beta-app.js");
  for (const gone of ["'Trip workflow'", "'Needs controls'", "responses so far keep their answers"]) assert.ok(!kit.includes(gone), gone);
  for (const gone of ["{label:'Best for'", "{label:'Typical fields'", "Every answer stays with its question", "Name, email and phone are always asked", "standalone organizer forms stay verification gated"]) assert.ok(!app.includes(gone), gone);
  // no line under the title when creating a church or an organizer form
  assert.match(app, /if\(!\/\^create\(Church\|Organizer\)Form\$\/\.test\(String\(action\)\)\) titleWrap\.appendChild/);
});

// Founder 2026-11-20: "why create church form and organizer form not the same in terms of modal" → "all pops up".
test("every form in Forms opens as a pop-up: create church form, create organizer form and edit", () => {
  const app = read("public/admin/beta-app.js");
  assert.match(app, /var MODAL_ACTIONS = \{[^}]*createChurchForm:true[^}]*\};/);
  // a template tile still chooses its template, now inside the pop-up
  assert.match(read("public/admin/beta-sunset.js"), /\$\('#betaFormModal select\[name="template"\]'\) \|\|/);
  assert.ok(read("public/admin/beta-sunset.css").includes("body .beta-modal.beta-form-modal.fb-modal:not(#_){max-width:1080px!important"));
});
