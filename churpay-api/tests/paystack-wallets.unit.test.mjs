import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Churches were told "Google Pay via card" whenever card was on (founder 2026-10-21: 'yes fix it'). Paystack has no
// Google Pay in South Africa, so it shows only if Paystack ever gives a google_pay channel.
const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const portal = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");

test("Google Pay is not claimed from card", () => {
  assert.doesNotMatch(routes, /googlePay: channelSet\.has\("card"\)/);
  assert.match(routes, /googlePay: channelSet\.has\("google_pay"\)/);
  assert.doesNotMatch(portal, /Google Pay via card/);
});
