import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

// Portal consistency check (2026-10-02): the same job had several looks — Approve/Reject in three sizes, page
// buttons at 30, 32, 34 and 36px, two corner sizes on cards, a square pager and a pill pager. The standard is
// 28px in a row, 32px for a page's actions, 36px in sheets, every button a pill, and 22px card corners.
const sunset = fs.readFileSync(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");
const crm = fs.readFileSync(new URL("../public/super/sales-crm.css", import.meta.url), "utf8");
const sunsetJs = fs.readFileSync(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");
const app = fs.readFileSync(new URL("../public/admin/beta-app.js", import.meta.url), "utf8");

test("cards use one corner: 22px (dashboard.css reads --r for .card)", () => {
  assert.match(sunset, /--r:22px;/);
  assert.doesNotMatch(sunset, /page-table-wrap\{[^}]*border-radius:20px/);
  assert.doesNotMatch(sunset, /page-subhead\{[^}]*border-radius:20px 20px 0 0/);
  assert.doesNotMatch(crm, /sales-crm-records\{[^}]*border-radius:20px/);
});

test("buttons inside a card row are the table row's 28px pill, main action teal, destructive warm", () => {
  assert.match(sunset, /\.row-acts button\{display:inline-flex;align-items:center;justify-content:center;height:28px;[^}]*border-radius:999px/);
  assert.match(sunset, /\.row-acts button:first-child:not\(\.danger\):not\(\.ghost\),\.row-acts button\.primary\{background:var\(--action\)/); // new look 2026-11-11: the main action is black, teal is for what is chosen
  assert.doesNotMatch(sunset, /\.row-acts button\{[^}]*font-size:11\.5px/);
});

test("full-width and small ghost buttons are pills like every other button", () => {
  assert.match(sunset, /\.btn\.block\{border-radius:999px\}/);
  assert.match(sunset, /\.btn\.ghost\.sm,\.toolbar \.btn\{border-radius:999px\}/);
});

test("one pager for a full list: Previous and Next written out", () => {
  assert.match(sunset, /\.directory-pager \.btn\{width:auto;height:32px;[^}]*font-size:12px/);
  assert.match(sunset, /\.directory-pager \.btn::before,[^{]*\{content:none\}/);
});

test("money waiting for a second pair of eyes is rejected, never declined", () => {
  assert.doesNotMatch(sunsetJs, /\['Decline', 'cash(-count)?-reject'/);
  assert.doesNotMatch(app, /\{label:'Decline', action:'cash-count-reject'/);
});

test("hiding a page's repeated heading never hides a heading that carries buttons (the CRM's Add lead lives in one)", () => {
  assert.doesNotMatch(sunset, /\.card > \.page-head\{display:none/);
  assert.match(sunset, /\.page-head:not\(:has\(button, a\.btn, \.page-head-actions\)\)\{display:none!important\}/);
});
