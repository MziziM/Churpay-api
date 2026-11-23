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
  // new look 2026-11-11: Awaiting you rows go through row(), like every other row (status in the line, a button at the end)
  assert.match(sunset, /awaiting\.map\(function \(a\) \{ return row\(a\.illo, a\.title, a\.meta, a\.kind, a\.word, ' data-go-panel="' \+ a\.go\[0\]/);
  assert.match(css, /\.rowbtn\{display:inline-flex/);
  assert.match(css, /\.rows>div\.act:focus-visible \.rowbtn/); // 2026-11-23: no hover colours; the keyboard's mark stays
});

test("table actions are buttons again, not underlined coloured words", () => {
  const rule = css.slice(css.indexOf("Table actions are buttons, not coloured words"));
  assert.match(rule, /\.beta-row-actions \.btn\{min-height:0!important;height:28px!important;padding:0 12px!important;border:0!important;border-radius:999px!important;background:var\(--card\)!important;box-shadow:inset 0 0 0 1px var\(--line\)!important/);
  assert.match(rule, /\.btn\.beta-row-primary\{background:var\(--action\)!important/); // new look 2026-11-11: buttons that do something are black
  assert.doesNotMatch(css, /beta-row-actions \.btn\{[^}]*background:transparent!important/);
  assert.doesNotMatch(css, /beta-row-actions \.btn:hover\{text-decoration:underline\}/);
});

test("form action buttons fit their words and secondary buttons carry a visible outline", () => {
  assert.match(css, /\.panel\.has-sunset \.inline-page-actions \.btn,\.panel\.has-sunset \.inline-page-actions button\{min-width:0;justify-content:center/);
  assert.match(css, /border-color:color-mix\(in srgb,var\(--ink\) 22%,var\(--card\)\);font-weight:600/);
});
