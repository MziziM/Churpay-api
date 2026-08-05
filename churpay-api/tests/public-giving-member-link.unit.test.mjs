import assert from "node:assert/strict";
import test from "node:test";

import { shouldTrackExternalDonorIntent } from "../src/church-donor-policy.js";
import {
  publicGivingPhoneVariants,
  resolveExistingChurchMemberByContact,
} from "../src/public-giving-member-link.js";

test("public giving matches one existing church member by canonical email or phone", async () => {
  const member = {
    id: "member-1",
    churchId: "church-1",
    fullName: "Existing Member",
    email: "member@example.org",
    phone: "0639581340",
  };
  const calls = [];
  const executor = {
    async manyOrNone(sql, params) {
      calls.push({ sql, params });
      return [member];
    },
  };

  const resolved = await resolveExistingChurchMemberByContact({
    executor,
    churchId: "church-1",
    payerEmail: " MEMBER@EXAMPLE.ORG ",
    payerPhone: "+27 63 958 1340",
  });

  assert.equal(resolved, member);
  assert.deepEqual(calls[0].params, ["church-1", "member@example.org", ["27639581340", "0639581340"]]);
});

test("public giving refuses ambiguous contact matches", async () => {
  const executor = {
    async manyOrNone() {
      return [{ id: "member-email" }, { id: "member-phone" }];
    },
  };

  const resolved = await resolveExistingChurchMemberByContact({
    executor,
    churchId: "church-1",
    payerEmail: "shared@example.org",
    payerPhone: "0712345678",
  });
  assert.equal(resolved, null);
});

test("South African local and international phone forms produce equivalent variants", () => {
  assert.deepEqual(publicGivingPhoneVariants("063 958 1340"), ["0639581340", "27639581340"]);
  assert.deepEqual(publicGivingPhoneVariants("+27 63 958 1340"), ["27639581340", "0639581340"]);
});

test("linked members are not duplicated in the external donor table", () => {
  assert.equal(shouldTrackExternalDonorIntent({ source: "PUBLIC_GIVE", payer_type: "member" }), false);
  assert.equal(shouldTrackExternalDonorIntent({ source: "PUBLIC_GIVE", payer_type: "visitor" }), true);
  assert.equal(shouldTrackExternalDonorIntent({ source: "PUBLIC_GIVE", payer_type: "anonymous" }), false);
});
