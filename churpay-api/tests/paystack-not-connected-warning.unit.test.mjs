import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const SUPER_ROUTES = new URL("../src/routes.super.js", import.meta.url);
const SUPER_UI = new URL("../public/super/super-sunset.js", import.meta.url);
const ADMIN_UI = new URL("../public/admin/beta-sunset.js", import.meta.url);
const GATEWAY = new URL("../src/payments/paystack-gateway.js", import.meta.url);

test("a church is not connected to Paystack by onboarding — approval never touches it", async () => {
  const routes = await readFile(SUPER_ROUTES, "utf8");
  const approve = routes.slice(routes.indexOf('router.post("/church-onboarding/:requestId/approve"'), routes.indexOf('router.post("/church-onboarding/:requestId/reject"'));
  assert.ok(approve.length > 500, "could not isolate the approve handler");
  assert.doesNotMatch(approve, /paystack/i, "approval now touches Paystack: this warning may be obsolete");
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
