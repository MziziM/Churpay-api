import assert from "node:assert/strict";
import test from "node:test";
import {
  decideRecurringChargeAction,
  paystackEventLooksFailed,
  paystackEventLooksPaid,
} from "../src/recurring-giving-policy.js";

test("a paid Paystack event is treated as collected", () => {
  assert.equal(paystackEventLooksPaid({ status: "paid", type: "PAYMENT_COMPLETED" }), true);
  assert.equal(paystackEventLooksPaid({ status: "pending" }), false);
  assert.equal(paystackEventLooksFailed({ status: "failed" }), true);
  assert.equal(paystackEventLooksFailed({ status: "cancelled" }), true);
});

test("already-paid cycle never charges again", () => {
  assert.equal(
    decideRecurringChargeAction({
      existingIntent: { status: "PAID", m_payment_id: "SUB-1" },
    }),
    "skip"
  );
});

test("pending cycle that Paystack already collected is applied, not charged", () => {
  assert.equal(
    decideRecurringChargeAction({
      existingIntent: { status: "PENDING", m_payment_id: "SUB-1" },
      verifiedEvent: { status: "paid", type: "PAYMENT_COMPLETED" },
    }),
    "apply"
  );
});

test("failed apply still does not charge while Paystack says paid", () => {
  assert.equal(
    decideRecurringChargeAction({
      existingIntent: { status: "FAILED", m_payment_id: "SUB-1" },
      verifiedEvent: { status: "paid", type: "PAYMENT_COMPLETED" },
    }),
    "apply"
  );
});

test("pending cycle waits when verify is inconclusive", () => {
  assert.equal(
    decideRecurringChargeAction({
      existingIntent: { status: "PENDING", m_payment_id: "SUB-1" },
      verifyError: new Error("timeout"),
    }),
    "wait"
  );
  assert.equal(
    decideRecurringChargeAction({
      existingIntent: { status: "PENDING", m_payment_id: "SUB-1" },
      verifiedEvent: { status: "pending" },
    }),
    "wait"
  );
});

test("declined charge may create a new authorization for the same cycle", () => {
  assert.equal(
    decideRecurringChargeAction({
      existingIntent: { status: "FAILED", m_payment_id: "SUB-1" },
      verifiedEvent: { status: "failed", type: "PAYMENT_FAILED" },
    }),
    "charge"
  );
});

test("first attempt with no existing intent may charge", () => {
  assert.equal(decideRecurringChargeAction({ existingIntent: null }), "charge");
});
