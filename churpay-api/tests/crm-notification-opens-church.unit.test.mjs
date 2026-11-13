import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

// founder 2026-11-11: "on crm on notification when i open church it should go the church in question not to all churches"
test("CRM notifications: one about a church opens that church before anything else", () => {
  const src = readFileSync(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  // notifications are grouped per church since 2026-11-13; the click handler still opens the church first
  const start = src.indexOf("var go=function(){", src.indexOf("function openNotifications("));
  const go = src.slice(start, src.indexOf("row.addEventListener('click',go)", start));
  const lead = go.indexOf("if(n.leadId){ p.close(null); openLead(n.leadId); return; }");
  const team = go.indexOf("if(n.kind==='TEAM'&&n.actorEmail&&IS_OWNER_PORTAL)");
  assert.ok(lead > 0 && team > 0, "both branches present");
  assert.ok(lead < team, "the church opens before a rep's Team activity");
});
