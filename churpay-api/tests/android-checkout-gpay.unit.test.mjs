// Android gives in Chrome's in-app tab like iPhone gives in Safari's sheet, so Paystack can offer Google Pay
// (founder 2026-10-27: 'why i dont see google pay on android'); the failed-gift WhatsApp help goes to Churpay's own line.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("Android checkout uses the browser sheet, not the in-app web page", async () => {
  const sheet = await readFile(new URL("../../src/paymentSheet.js", import.meta.url), "utf8");
  assert.match(sheet, /export const usesPaymentSheet = Platform\.OS === "ios" \|\| Platform\.OS === "android";/);
  assert.match(sheet, /if \(Platform\.OS !== "ios"\) return checkoutPresentation;/, "the Safari-app setting stays iPhone-only");
});

test("Get help on WhatsApp opens Churpay's WhatsApp with the gift reference", async () => {
  const app = await readFile(new URL("../../App.js", import.meta.url), "utf8");
  assert.match(app, /const CHURPAY_WHATSAPP = "27608706840";/);
  assert.match(app, /Linking\.openURL\(`whatsapp:\/\/send\?phone=\$\{CHURPAY_WHATSAPP\}\$\{query\}`\)/);
  assert.match(app, /failed \? \{ label: t\("Get help on WhatsApp"\), onPress: \(\) => openChurpayWhatsApp\(/);
  assert.doesNotMatch(app, /wa\.me\/\$\{String\(profile\.churchContactPhone\)/);
});
