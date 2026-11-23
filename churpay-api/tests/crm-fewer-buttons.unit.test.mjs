// Founder 2026-11-23: "how can we clean these up also we see action buttons more than messages" -> "build it".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../" + p, import.meta.url), "utf8");
const crm = read("public/super/sales-crm.js");
const css = read("public/super/sales-crm.css");

test("seldom-used buttons sit behind one More, shown in place when pressed (never on hover)", () => {
  assert.match(crm, /function foldRow\(row, keep\)\{/);
  assert.match(crm, /if\(extra\.length<2\) return row;/);
  assert.match(crm, /more\.textContent=open\?'Less':'More';/);
  assert.match(crm, /more\.setAttribute\('aria-expanded',open\?'true':'false'\)/);
  assert.doesNotMatch(css, /sales-crm-(partline|comment-tools)[^{]*:hover[^{]*\{[^}]*display/);
});

test("Comment and the reaction are never hidden; only Edit and Delete go behind More", () => {
  assert.match(crm, /var stay=\[cb\]; if\(typeof rd!=='undefined'&&rd\) stay\.push\(rd\); if\(rb\) stay\.push\(rb\);/);
  assert.match(crm, /foldRow\(fix, stay\);/);
  assert.match(crm, /foldRow\(tools, crb\?\[crb\]:\[\]\);/);
});

test("the buttons under what was said are smaller than the words", () => {
  const size = (re) => Number(re.exec(css)[1]);
  const button = size(/\.sales-crm-notes \.sales-crm-quick \.btn,[^{]*\{height:22px;min-height:0;padding:0 8px;font-size:([\d.]+)px/);
  const note = size(/\.sales-crm-notes>div>span>small\{font-size:([\d.]+)px/);
  const chat = size(/\.sales-crm-bubble p\{margin:0;font-size:([\d.]+)px/);
  assert.ok(button < chat && button < note, `${button} < ${chat} and ${note}`);
});

test("one line a conversation part, and a comment reads as name, time, words", () => {
  assert.match(crm, /var pline=make\('div','sales-crm-partline'\);/);
  assert.match(crm, /entryExtras\(a, pline, true\); cspan\.appendChild\(pline\);/);
  assert.match(css, /\.sales-crm-comment-top b\{display:inline!important\}/);
  assert.match(css, /\.sales-crm-notes \.sales-crm-comment p\{font-size:15px!important/);
  // every action is still there: nothing was removed, only folded
  for (const word of ["editActivity(lead,a)", "deleteActivity(a)", "commentOn(a)", "editComment(a,c)"]) assert.ok(crm.includes(word), word);
});
