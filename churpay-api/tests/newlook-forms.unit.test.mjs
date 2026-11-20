import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");

// Founder 2026-11-11: "all forms make sure they are like demo" (forms demo FGHh8ZBWc68qs4FZ3gvfuN, CRM demo 4kgjZmikr5tbb7EZQYmhEX).
test("every portal loads the demo forms sheet last", () => {
  for (const page of ["public/admin/beta.html", "public/super/beta.html", "public/super/sales-beta.html", "public/super/support-beta.html", "public/super/team-beta.html"]) {
    const html = read(page);
    const at = html.indexOf("/assets/newlook/forms.css?v=");
    assert.ok(at > 0, `${page} loads forms.css`);
    const lastSheet = html.lastIndexOf('rel="stylesheet"', html.indexOf("</head>"));
    assert.ok(html.indexOf("/assets/newlook/forms.css", lastSheet) > 0, `${page}: forms.css is the last stylesheet`);
  }
});

// founder 2026-11-16: "make our modals to be wide" (560px to 760px); 2026-11-20: "can we make all forms wide?" …
// "all modals i meant" (760px to 1080px, every pop-up family)
test("forms sheet: 1080px card, ruled header and footer, labels above 46px fields, no mode chip", () => {
  const css = read("public/assets/newlook/forms.css");
  assert.match(css, /max-width:1080px!important/);
  assert.doesNotMatch(css, /max-width:760px!important/);
  assert.match(css, /\.sunset-modal-backdrop \.modal:not\(\.look-modal\)\{width:min\(1080px,100%\)!important\}/);
  assert.match(css, /\.beta-form-panel\.is-form > \.beta-full-shell\{width:100%!important;max-width:1080px!important;/);
  assert.doesNotMatch(css, /max-width:560px!important/);
  assert.match(css, /\.sales-crm-lead:not\(\.team-pay-viewer\):not\(\.ticket-sheet\)\{max-width:1080px!important\}/);
  assert.match(css, /\.beta-form-modal__head \.page-pill\{display:none!important\}/);
  assert.match(css, /height:46px!important/);
  assert.match(css, /\.inline-page-actions\{\s*position:sticky;bottom:0/);
  assert.match(css, /\.beta-full-panel\.beta-form-panel\.is-form/);
});

test("CRM church card is laid out as the demo and keeps its actions", () => {
  const js = read("public/super/sales-crm.js");
  assert.match(js, /function sheetLayout\(lead, parts\)/);
  assert.match(js, /make\('div','ls-stages'\)/);
  assert.match(js, /markLost\(lead\)/);
  assert.match(js, /help\.textContent='What did you do\?'/);
  assert.match(js, /make\('dl','ls-dl'\)/);
  for (const kept of ["Sign up together", "Add a person", "Log an idea", "Add comment", "Mark promising"]) assert.match(js, new RegExp(kept), `${kept} kept`);
});

test("form drawings cover CRM and owner titles", () => {
  const js = read("public/admin/beta-sunset.js");
  assert.match(js, /\[\/call\|voicemail\|no answer\/i, 'ob-call'\]/);
  assert.match(js, /\.beta-form-panel\.is-form \.page-head:not\(\[data-art\]\)/);
});

test("church portal forms open as pop-ups, not pages (founder 2026-11-11: 'Yes, make them pop-ups')", () => {
  const js = read("public/admin/beta-app.js");
  assert.match(js, /var PAGE_ACTIONS = \{ importStatement:true \};/);
  assert.match(js, /var PAGE_FIELD_TYPES = \{ formFields:true, bar:true, line:true, doughnut:true \};/);
  assert.doesNotMatch(js, /cfg\.fields\.length > 14/, "long forms are pop-ups too");
  const row = js.slice(js.indexOf("function openInlineActionCard("), js.indexOf("function openInlineActionCard(") + 400);
  assert.match(row, /return openActionModal\(action,/, "row forms open as the pop-up");
  assert.doesNotMatch(row, /row-action-panel/);
});

// Founder 2026-11-16: "hr in owner still uses old ui/ux". No browser-grey file button in any portal pop-up, and the
// Pay page's SARS notice is a white hairline card, not the old peach band.
test("file choices and the Pay notice are new-look pieces", () => {
  const css = read("public/assets/newlook/forms.css");
  assert.match(css, /body input\[type="file"\]::file-selector-button\{height:34px;[^}]*border-radius:999px;border:1px solid var\(--line,#E1E4E1\)/);
  assert.match(css, /body \.team-pay \.team-pay-note,body \.lock \.team-pay-note\{background:var\(--card,#fff\)!important;color:var\(--ink,#121514\)!important/);
  assert.match(css, /body \.sales-crm-notif-count\{background:var\(--ink,#121514\)!important/);
});

// Founder 2026-11-16 (owner HR, "Yes, like Home"): every HR page opens with Home's top row of three tall blocks.
test("owner HR pages open with three Home-style blocks", () => {
  const lock = read("public/super/lock-ui.js"), hr = read("public/super/hr.js"), pay = read("public/super/team-pay.js"), clock = read("public/super/hr-clock.js");
  assert.match(lock, /function blocks\(items\)\{ var g=make\('div','nv-grid hy lock-grid lock-blocks'\)/);
  assert.match(lock, /window\.LockUI=\{blocks:blocks,/);
  assert.equal((hr.match(/host\.appendChild\(LockUI\.blocks\(\[/g) || []).length, 5);
  assert.equal((pay.match(/LockUI\.blocks\(\[/g) || []).length, 2);
  assert.match(clock, /host\.appendChild\(L\(\)\.blocks\(\[/);
  for (const t of ["'Gross pay'", "'Net to pay'", "'PAYE'", "'UIF (staff + Churpay)'"]) assert.ok(pay.includes(t), t);
});

// Founder 2026-11-17, Purchase › Ask to buy: "this is an old modal". The church portal's own pop-ups
// (.sunset-modal-backdrop .modal, twenty pages) take the same form look as every other pop-up.
test("the church portal's own pop-ups use the new form look", () => {
  const css = read("public/assets/newlook/forms.css");
  const at = "body:not\\(\\.print-order\\) \\.sunset-modal-backdrop \\.modal";
  assert.match(css, new RegExp(at + " > \\.mh b\\{font-size:22px!important;font-weight:600!important"));
  assert.match(css, new RegExp(at + " \\.fld :is\\(input[^{]*\\{height:46px!important;[^}]*border:1px solid var\\(--line,#E1E4E1\\)!important;border-radius:12px!important;background-color:var\\(--card,#fff\\)!important"));
  assert.match(css, new RegExp(at + " > \\.mf\\{position:sticky;bottom:0;[^}]*border-top:1px solid var\\(--line,#E1E4E1\\)!important"));
  assert.match(css, new RegExp(at + " > \\.mf :is\\(\\.dark,\\.primary,\\.solid,button\\[type=submit\\],\\.btn:not\\(\\.ghost\\)\\)\\{background:var\\(--action,#121514\\)!important"));
  assert.match(css, new RegExp(at + " label\\.fld\\.half \\+ label\\.fld\\.half \\+ label\\.fld\\.half\\{margin-left:0!important\\}"));
});

// Founder 2026-11-20: "When editing churches on super the modal appears behind and even when try to send them email for
// verification code". The form look set pop-up forms to layer 1200, under an open church record (9997) or sign-up record (9999).
test("a pop-up form opens above an open record", () => {
  const z = (text, selector) => Number((text.split(selector)[1] || "").match(/z-index:(\d+)/)?.[1]);
  const form = z(read("public/assets/newlook/forms.css"), "body .beta-full-panel.beta-form-panel.is-form{");
  for (const page of ["public/super/beta.html", "public/super/sales-beta.html", "public/super/support-beta.html", "public/super/team-beta.html"]) {
    const html = read(page);
    assert.ok(form > z(html, ".beta-full-panel{"), `${page}: form above a full page`);
    assert.ok(form > z(html, ".beta-form-panel{"), `${page}: form above a record sheet`);
  }
});

// Founder 2026-11-20: "onboarding more and less buttons next view are useless", then "remove the buttons". A staff-portal
// rule shows every row button, so More and Less had nothing to open or close: the toggle is gone, the actions stay.
test("staff portal rows have no More/Less button and keep every action showing", () => {
  const css = read("public/admin/beta-sunset.css");
  assert.ok(css.includes("html.portal-staff .panel .beta-row-actions .beta-row-more-toggle:not(#_){display:none!important}"));
  assert.ok(!css.includes("html.portal-staff .panel .beta-row-actions:not(.show-more) .btn.beta-row-more"));
});
