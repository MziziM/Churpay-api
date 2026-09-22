import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const SUPER_ROUTES = new URL("../src/routes.super.js", import.meta.url);
const SUPER_UI = new URL("../public/super/super-sunset.js", import.meta.url);
const ADMIN_UI = new URL("../public/admin/beta-sunset.js", import.meta.url);
const GATEWAY = new URL("../src/payments/paystack-gateway.js", import.meta.url);

test("approval connects the church to Paystack, outside the transaction and without ever throwing", async () => {
  const routes = await readFile(SUPER_ROUTES, "utf8");
  const helper = await readFile(new URL("../src/paystack-church.js", import.meta.url), "utf8");
  const approve = routes.slice(routes.indexOf('router.post("/church-onboarding/:requestId/approve"'), routes.indexOf('router.post("/church-onboarding/:requestId/reject"'));
  assert.ok(approve.length > 500, "could not isolate the approve handler");
  assert.match(approve, /autoConnectChurchPaystackAfterApproval\(\{/);
  // after db.tx has returned: a network call inside a transaction holds it open
  assert.ok(approve.indexOf("autoConnectChurchPaystackAfterApproval({") > approve.indexOf("await db.tx("), "auto-connect must run after the transaction");
  // approval must survive Paystack being down, because the portals' warning is the safety net
  assert.match(helper, /Never throws: approval must not fail/);
  assert.match(helper, /catch \(err\) \{[\s\S]{0,400}return \{ connected: false, reason \}/);
  // and it only connects a bank account onboarding actually verified
  assert.match(helper, /verificationStatus \|\| ""\)\.toLowerCase\(\) !== "verified"/);
});

test("the gateway refuses every gift while a church is unconnected", async () => {
  const gateway = await readFile(GATEWAY, "utf8");
  assert.match(gateway, /Paystack is not connected for this church/);
});

test("the owner portal says which churches cannot take gifts", async () => {
  const routes = await readFile(SUPER_ROUTES, "utf8");
  const ui = await readFile(SUPER_UI, "utf8");
  assert.match(routes, /as "paystackConnected"/);
  // strict === false, so churches from endpoints that do not return the field are left alone
  assert.match(ui, /c\.paystackConnected === false\) return \['late', "Can't take gifts"\]/);
});

test("the church's own home says it before a member finds out", async () => {
  const ui = await readFile(ADMIN_UI, "utf8");
  assert.match(ui, /pay\.connected === false/);
  assert.match(ui, /Your church cannot receive gifts yet/);
  assert.match(ui, /go: \['admin', 'Payments'\]/);
});

test("a demo church reads as Demo, not as a fault, and is never auto-connected", async () => {
  const routes = await readFile(SUPER_ROUTES, "utf8");
  const ui = await readFile(SUPER_UI, "utf8");
  const helper = await readFile(new URL("../src/paystack-church.js", import.meta.url), "utf8");
  assert.match(routes, /as "isDemo"/);
  // Demo is checked BEFORE the unconnected warning: a warning shown every day stops being read,
  // and that is exactly when a real church needs it to be noticed.
  assert.ok(ui.indexOf("c.isDemo") < ui.indexOf("c.paystackConnected === false"), "demo must be checked before the warning");
  assert.match(ui, /c\.isDemo\) return \['off', 'Demo/);
  // and a practice church must never get a real settlement account pointed at a real bank
  assert.match(helper, /demo church: left unconnected on purpose/);
});
