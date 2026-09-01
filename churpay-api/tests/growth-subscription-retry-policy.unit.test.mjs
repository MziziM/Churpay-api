import assert from "node:assert/strict";
import test from "node:test";
import {
  growthSubscriptionRetryAt,
  makeGrowthSubscriptionRetryReference,
  nextGrowthSubscriptionRetryAt,
} from "../src/growth-subscription-retry-policy.js";

test("Growth renewal retries are scheduled three and six days after failure", () => {
  const failedAt = "2026-08-24T20:39:50.782Z";
  assert.equal(growthSubscriptionRetryAt(failedAt, 1)?.toISOString(), "2026-08-27T20:39:50.782Z");
  assert.equal(nextGrowthSubscriptionRetryAt(failedAt, 1)?.toISOString(), "2026-08-30T20:39:50.782Z");
  assert.equal(nextGrowthSubscriptionRetryAt(failedAt, 2), null);
});

test("Growth renewal retry references are deterministic per cycle and attempt", () => {
  const reference = makeGrowthSubscriptionRetryReference(
    "27938bf1-5a96-4044-9fa0-a30286be2a70",
    "2026-08-24T20:39:50.782Z",
    2
  );
  assert.equal(reference, "CGR-27938BF15A964044-20260824203950-R2");
});
