// Founder 2026-11-23, with a screenshot of the owner Directory: "why these churches say activate growth while they
// on growth trial". The server reports a running trial as PENDING; the button was hidden only for ACTIVE / TRIALING.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const html = fs.readFileSync(new URL("../public/super/beta.html", import.meta.url), "utf8");
const src = html.slice(html.indexOf("function churchGrowthState(row){"), html.indexOf("function findChurch(id)"));
const pick = (o, ...keys) => { for (const k of keys) if (o && o[k] != null && o[k] !== "") return o[k]; return ""; };
const churchGrowthState = new Function("pick", src + "; return churchGrowthState;")(pick);
const ahead = new Date(Date.now() + 9 * 864e5).toISOString(), past = new Date(Date.now() - 9 * 864e5).toISOString();

test("a church on its Growth trial is on trial, so Activate Growth is not offered", () => {
  assert.equal(churchGrowthState({ churchOperationsSubscription: { status: "PENDING", currentPeriodEnd: ahead } }), "TRIAL");
  assert.match(html, /if\(growth!=='ACTIVE' && growth!=='TRIALING' && growth!=='TRIAL'\) items\.push\(\{label:'Activate Growth'/);
});

test("a church whose trial is over, or that only asked for Growth, can still be activated", () => {
  assert.equal(churchGrowthState({ churchOperationsSubscription: { status: "PENDING", currentPeriodEnd: past } }), "PENDING");
  assert.equal(churchGrowthState({ churchOperationsSubscription: { status: "PENDING" } }), "PENDING");
  assert.equal(churchGrowthState({ churchOperationsSubscription: { status: "INACTIVE", currentPeriodEnd: ahead } }), "INACTIVE");
  assert.equal(churchGrowthState({ churchOperationsSubscription: { status: "ACTIVE" } }), "ACTIVE");
});
