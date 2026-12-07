// Rep 2026-12-07 (video): "What happened?" kept popping up over the Demo done form while she typed and would not go
// away. The 5-minute check and the re-ask on close must wait until no form or church window is open.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const src = readFileSync(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
const fn = src.slice(src.indexOf("function askWhatHappened(){"), src.indexOf("function openNotifications("));

test("What happened? never opens while a window is open", () => {
  assert.match(fn, /if\(state\.role!=='SALES'\|\|askingWhatHappened\|\|panelStack\.length\) return;/);
  assert.match(fn, /if\(!list\.length\|\|panelStack\.length\)\{ askingWhatHappened=false; return; \}/);
});

test("closing the church window still asks again", () => {
  assert.match(src, /p\.onClose=function\(\)\{ if\(openLeadLive&&openLeadLive\.panel===p\.panel\) openLeadLive=null; load\(\); askWhatHappened\(\); \};/);
});
