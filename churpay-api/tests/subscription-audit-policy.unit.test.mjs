import assert from "node:assert/strict";
import test from "node:test";

import { normalizeSubscriptionAuditActorId } from "../src/subscription-audit-policy.js";

test("subscription audit keeps member UUID actors", () => {
  assert.equal(
    normalizeSubscriptionAuditActorId("6447b27c-fa15-ca4d-b418-5c0d7047ed6e"),
    "6447b27c-fa15-ca4d-b418-5c0d7047ed6e"
  );
});

test("subscription audit drops super-admin emails instead of failing the transaction", () => {
  assert.equal(normalizeSubscriptionAuditActorId("super@churpay.com"), null);
  assert.equal(normalizeSubscriptionAuditActorId(""), null);
  assert.equal(normalizeSubscriptionAuditActorId(null), null);
});
