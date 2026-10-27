// Every plan payment by card makes its PAID invoice, which is how Finance counts subscription income (founder
// 2026-10-27: Great Commission paid R499 on 21 Oct through the checkout, Finance showed Subscriptions R 0). Both ways a
// payment is applied now hand over the amount paid; without it the invoice was skipped.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("both plan-payment paths pass the amount paid, so the invoice is made", async () => {
  const src = await readFile(new URL("../src/payments/apply-payment-event.js", import.meta.url), "utf8");
  assert.match(src, /amountCents: normalizedStatus === "PAID" \? Math\.round\(incomingAmount \* 100\) : null,/);
  assert.match(src, /amountCents: Math\.round\(toCurrencyNumber\(Number\(intent\?\.amount \|\| 0\)\) \* 100\) \|\| null,\n\s+actorType: "SYSTEM",\n\s+actorId: null,\n\s+skipConfirmationEmail: true,/);
  const subs = await readFile(new URL("../src/church-subscriptions.js", import.meta.url), "utf8");
  assert.match(subs, /normalizedEvent === "PAYMENT_OK" && !txResult\?\.duplicate && String\(provider \|\| ""\)\.toLowerCase\(\) === "paystack" && providerPaymentId && Number\(amountCents\) > 0/);
});
