import test from "node:test";
import assert from "node:assert/strict";

import {
  buildNewConvertProfileTags,
  isEligibleCashCounterRole,
  normalizeCashCountEntries,
  normalizeCounterPin,
  normalizeDecisionDate,
  validateCashCountPeople,
} from "../src/church-kiosk-policy.js";

const recorderMemberId = "11111111-1111-4111-8111-111111111111";
const witnessMemberId = "22222222-2222-4222-8222-222222222222";
const fundId = "33333333-3333-7333-1333-333333333333";

test("cash counters require distinct members and personal 4-digit PINs", () => {
  assert.deepEqual(
    validateCashCountPeople({ recorderMemberId, witnessMemberId, recorderPin: "1234", witnessPin: "5678" }),
    { recorderMemberId, witnessMemberId, recorderPin: "1234", witnessPin: "5678" }
  );
  assert.throws(
    () => validateCashCountPeople({ recorderMemberId, witnessMemberId: recorderMemberId, recorderPin: "1234", witnessPin: "5678" }),
    /different people/
  );
  assert.deepEqual(
    validateCashCountPeople({
      recorderMemberId: "aaaaaaaa-aaaa-0aaa-0aaa-aaaaaaaaaaaa",
      witnessMemberId: "bbbbbbbb-bbbb-0bbb-0bbb-bbbbbbbbbbbb",
      recorderPin: "1234",
      witnessPin: "5678",
    }),
    {
      recorderMemberId: "aaaaaaaa-aaaa-0aaa-0aaa-aaaaaaaaaaaa",
      witnessMemberId: "bbbbbbbb-bbbb-0bbb-0bbb-bbbbbbbbbbbb",
      recorderPin: "1234",
      witnessPin: "5678",
    }
  );
  assert.equal(normalizeCounterPin("12345"), "");
});

test("cash-count entries are positive cents and unique by fund", () => {
  assert.deepEqual(normalizeCashCountEntries([{ fundId, amountCents: 230000 }]), [{ fundId, amountCents: 230000 }]);
  assert.throws(() => normalizeCashCountEntries([{ fundId, amountCents: 0 }]), /positive integer/);
  assert.throws(
    () => normalizeCashCountEntries([{ fundId, amountCents: 100 }, { fundId, amountCents: 200 }]),
    /only once/
  );
});

test("ordinary members can receive counter-only access without becoming staff", () => {
  assert.equal(isEligibleCashCounterRole("usher"), true);
  assert.equal(isEligibleCashCounterRole("finance"), true);
  assert.equal(isEligibleCashCounterRole("member"), true);
});

test("new converts retain member tag and receive new_convert tag", () => {
  assert.deepEqual(buildNewConvertProfileTags(["volunteer"], true), ["member", "volunteer", "new_convert"]);
  assert.deepEqual(buildNewConvertProfileTags([], false), ["member"]);
  assert.equal(normalizeDecisionDate("2026-07-14", "2026-01-01"), "2026-07-14");
  assert.equal(normalizeDecisionDate("bad", "2026-07-14"), "2026-07-14");
});
