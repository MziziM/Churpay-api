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

test("the default Paystack channel list names google_pay wherever card is offered, even from the server setting", async () => {
  // read from the source: importing the module would open the database
  const gateway = await readFile(new URL("../src/payments/paystack-gateway.js", import.meta.url), "utf8");
  const src = gateway.slice(gateway.indexOf("function withGooglePay"), gateway.indexOf("function normalizePaystackChannels"));
  const paystackCheckoutChannels = new Function(`${src}; return paystackCheckoutChannels;`)();
  const saved = process.env.PAYSTACK_CHECKOUT_CHANNELS;
  try {
    delete process.env.PAYSTACK_CHECKOUT_CHANNELS;
    assert.ok(paystackCheckoutChannels().includes("google_pay"));
    process.env.PAYSTACK_CHECKOUT_CHANNELS = "card,apple_pay,eft";
    assert.deepEqual(paystackCheckoutChannels(), ["card", "apple_pay", "eft", "google_pay"]);
    process.env.PAYSTACK_CHECKOUT_CHANNELS = "eft";
    assert.deepEqual(paystackCheckoutChannels(), ["eft"], "no card, no Google Pay");
  } finally {
    if (saved === undefined) delete process.env.PAYSTACK_CHECKOUT_CHANNELS; else process.env.PAYSTACK_CHECKOUT_CHANNELS = saved;
  }
  const church = await readFile(new URL("../src/paystack-church.js", import.meta.url), "utf8");
  assert.match(church, /if \(configured\.length\) return withGooglePay\(configured\);/, "the church-side copy does the same");
});
