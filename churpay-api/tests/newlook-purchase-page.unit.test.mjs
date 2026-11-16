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
