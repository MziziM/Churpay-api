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
  assert.match(field, /parseWaChat\(ta\.value,'CHURCH',lead,meName\)\.map\(function\(m\)\{ m\.from='CHURCH'; return m; \}\)/);
  assert.match(crm, /if\(values\.chat\|\|values\.reply\) body\.chat=\(values\.chat\|\|\[\]\)\.concat\(values\.reply\|\|\[\]\);/);
});
