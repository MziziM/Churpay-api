import assert from "node:assert/strict";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://churpay_test:churpay_test@127.0.0.1:5432/churpay_test";
process.env.PAYSTACK_CHECKOUT_CHANNELS = "card,eft";

const {
  buildCheckoutPaymentMethodCapabilities,
  resolveCheckoutPaymentMethod,
} = await import("../src/payments/payment-methods.js");

test("one-time checkout prefers lower-cost EFT when Paystack enables it", () => {
  const capabilities = buildCheckoutPaymentMethodCapabilities({ provider: "paystack" });

  assert.equal(capabilities.defaultMethod, "eft");
  assert.equal(capabilities.methods.find((method) => method.key === "eft")?.available, true);
  assert.equal(capabilities.methods.find((method) => method.key === "card")?.available, true);
});

test("card remains explicitly selectable for saved and recurring payment paths", () => {
  const method = resolveCheckoutPaymentMethod({ paymentMethod: "card", provider: "paystack" });

  assert.equal(method.key, "card");
  assert.deepEqual(method.channels, ["card"]);
});

test("PayShap stays unavailable until a provider is connected", () => {
  assert.throws(
    () => resolveCheckoutPaymentMethod({ paymentMethod: "payshap", provider: "paystack" }),
    (error) => error?.code === "PAYMENT_METHOD_UNAVAILABLE" && error?.statusCode === 503
  );
});
