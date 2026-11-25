// Founder 2026-11-25, on the CRM's "WhatsApp sent" window: "why cant we add reply here than going to their reply".
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const crm = fs.readFileSync(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");

test("the WhatsApp sent window has a Their reply box; the reply window does not get a second one", () => {
  assert.match(crm, /if\(kind==='WHATSAPP'&&!replyLog\) chatFields\.push\(\{key:'reply',label:'Their reply',type:'custom',wide:true,/);
});

test("whatever is written there is from the church, and is saved with what was sent", () => {
  const field = crm.slice(crm.indexOf("function replyField(lead, meName){"), crm.indexOf("function photoField(){"));
  assert.match(field, /add\('CHURCH'\);/); // the first box is their reply
  assert.match(field, /parseWaChat\(t\.ta\.value,t\.from,lead,meName\)\.forEach\(function\(m\)\{ m\.from=t\.from; out\.push\(m\); \}\)/);
  // a chat goes back and forth: more of what was sent and more replies, kept in the order added ("allow multiple conversions")
  assert.match(field, /\[\['REP','send',' What you sent next'\],\['CHURCH','message-reply',' Their next reply'\]\]/);
  assert.match(crm, /if\(values\.chat\|\|values\.reply\) body\.chat=\(values\.chat\|\|\[\]\)\.concat\(values\.reply\|\|\[\]\);/);
});

// Founder 2026-11-25: "conversion not showing on mmuso". The chat had saved; it sat below the fold.
test("after logging, the church's page goes to What happened so the new entry is seen", () => {
  assert.match(crm, /function showWhatHappened\(\)\{ var hs=p\.panel\.querySelectorAll\('h3'\);/);
  assert.match(crm, /return refresh\(\)\.then\(showWhatHappened\); \}\);/);
});
