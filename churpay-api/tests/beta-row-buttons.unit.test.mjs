import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Founder 2026-09-24: row actions looked like highlighted text, the same as statuses. On a row you can press, an
// action word is drawn as a button (.rowbtn); a status stays plain words with a faint chevron.
const sunset = await readFile(new URL("../public/admin/beta-sunset.js", import.meta.url), "utf8");
const css = await readFile(new URL("../public/admin/beta-sunset.css", import.meta.url), "utf8");

test("rows choose button or status from the word and whether the row can be pressed", () => {
  const src = sunset.slice(sunset.indexOf("var ROW_ACTION_WORD"), sunset.indexOf("function row(") + 400);
  const ctx = {};
  new Function("ctx", "function esc(s){return String(s);} function stw(k,w){return '<em class=\"stw '+k+'\"><i></i>'+w+'</em>';}\n" + src.slice(0, src.indexOf("function row(")) + "\nctx.rowEnd = rowEnd; ctx.isRowAction = isRowAction;")(ctx);
  for (const w of ["Connect", "Set up", "Approve", "Add", "Upgrade", "Review batch", "Open close"]) assert.equal(ctx.isRowAction(w), true, w);
  for (const w of ["Planned", "Not yet", "Today", "Paid", "Self-approved", "Pay run", "Invite sent", "Clear"]) assert.equal(ctx.isRowAction(w), false, w);
  assert.match(ctx.rowEnd("wait", "Set up", true), /class="rowbtn wait"/);
  assert.match(ctx.rowEnd("wait", "Set up", false), /class="stw wait"/, "an action word on a row that cannot be pressed is not a button");
  assert.match(ctx.rowEnd("ok", "Planned", true), /ti-chevron-right nav/);
  assert.doesNotMatch(ctx.rowEnd("ok", "Planned", false), /chevron/);
});

test("Awaiting you rows use the same ends, and the button style exists", () => {
  assert.match(sunset, /class="act" role="button" tabindex="0" data-go-panel="' \+ a\.go\[0\][\s\S]{0,200}rowEnd\(a\.kind, a\.word, true\)/);
  assert.match(css, /\.rowbtn\{display:inline-flex/);
  assert.match(css, /\.rows>div\.act:hover \.rowbtn/);
});
