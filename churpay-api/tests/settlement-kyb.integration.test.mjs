import assert from "node:assert/strict";
import test from "node:test";

import { validateChurchSettlementAccountName } from "../src/settlement-kyb.js";

test("settlement KYB accepts church account holder names", () => {
  assert.equal(
    validateChurchSettlementAccountName({
      churchName: "New Life Tabernacle",
      accountName: "New Life Tabernacle NPC",
    }).ok,
    true
  );
  assert.equal(
    validateChurchSettlementAccountName({
      churchName: "The Great Commission Church of Christ",
      accountName: "Great Commission Church",
    }).ok,
    true
  );
});

test("settlement KYB rejects personal account holder names", () => {
  const result = validateChurchSettlementAccountName({
    churchName: "New Life Tabernacle",
    accountName: "Sihle Ndumela",
  });

  assert.equal(result.ok, false);
  assert.equal(result.code, "SETTLEMENT_ACCOUNT_NAME_MISMATCH");
});

test("settlement KYB requires an account holder name", () => {
  const result = validateChurchSettlementAccountName({
    churchName: "New Life Tabernacle",
    accountName: "",
  });

  assert.equal(result.ok, false);
  assert.equal(result.code, "SETTLEMENT_ACCOUNT_NAME_REQUIRED");
});
