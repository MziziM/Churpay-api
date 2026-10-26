// A giver on a church Churpay paused (founder 2026-10-26: 'yes change it', after a giver on Raise Tabernacle was told to
// ask the church admin to connect Paystack) reads that giving is paused; a church never connected keeps the setup words.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("a paused church says giving is paused, in the app and on the giving page", async () => {
  const gw = await readFile(new URL("../src/payments/paystack-gateway.js", import.meta.url), "utf8");
  assert.match(gw, /GIVING_PAUSED_MESSAGE = "Giving to this church is paused for now\. Please try again later\."/);
  assert.match(gw, /paystack_last_connect_status as status from churches/);
  assert.equal((gw.match(/throw await notConnectedError\(churchId\)/g) || []).length, 2);
  assert.doesNotMatch(gw, /throw makeGatewayError\("Paystack is not connected for this church/);
  const pub = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
  assert.equal((pub.match(/error: err\?\.paused \? err\.message : "Payments are not activated for this church\. Ask your church admin to connect Paystack\."/g) || []).length, 2);
  // the pause is what marks it
  const sup = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(sup, /paystack_last_connect_status = 'paused'/);
});
