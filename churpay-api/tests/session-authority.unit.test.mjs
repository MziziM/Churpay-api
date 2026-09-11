import test from "node:test";
import assert from "node:assert/strict";
import { currentMemberAuthority, isMemberSessionCurrent } from "../src/session-authority.js";

test("demotion, church removal and device changes never inherit old token authority", () => {
  const payload = { id: "a", role: "admin", church_id: "old", organizationId: "old", accountType: "DEVICE" };
  const current = currentMemberAuthority(payload, { id: "a", role: "member", church_id: null }, { kioskMode: false });
  assert.equal(current.role, "member");
  assert.equal(current.church_id, null);
  assert.equal(current.organizationId, null);
  assert.equal(current.accountType, null);
  assert.equal(current.capabilities.kioskMode, false);
});

test("revocation rejects old and same-instant tokens including refresh; later sign-in works", () => {
  const revoked = Date.parse("2026-09-10T12:00:00.450Z");
  const member = { id: "a", sessions_revoked_at: new Date(revoked).toISOString() };
  assert.equal(isMemberSessionCurrent({ id: "a", iat: Math.floor(revoked / 1000) }, member), false);
  assert.equal(isMemberSessionCurrent({ id: "a", sessionIssuedAtMs: revoked }, member), false);
  assert.equal(isMemberSessionCurrent({ id: "a", sessionIssuedAtMs: revoked + 1 }, member), true);
  assert.equal(isMemberSessionCurrent({ id: "b", sessionIssuedAtMs: revoked + 1 }, member), false);
  assert.equal(isMemberSessionCurrent({ id: "a" }, { ...member, deleted_at: "2026-09-10" }), false);
  assert.equal(isMemberSessionCurrent({ id: "a", iat: 1 }, { id: "a" }), true);
});
