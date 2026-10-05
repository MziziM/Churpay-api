import assert from "node:assert/strict";
import test from "node:test";

process.env.DATABASE_URL ||= "postgres://localhost/unused";
const { normalizePhone } = await import("../src/messaging-twilio.js");

// 2026-10-05: "The 'To' number 0810560183 is not a valid phone number." Twilio takes international numbers only.
test("a South African number typed the local way goes to Twilio as +27", () => {
  assert.equal(normalizePhone("0810560183"), "+27810560183");
  assert.equal(normalizePhone("081 056 0183"), "+27810560183");
  assert.equal(normalizePhone("27810560183"), "+27810560183");
  assert.equal(normalizePhone("0027810560183"), "+27810560183");
  assert.equal(normalizePhone("whatsapp:0810560183"), "whatsapp:+27810560183");
});

test("an international number is left as typed, without spaces", () => {
  assert.equal(normalizePhone("+27810560183"), "+27810560183");
  assert.equal(normalizePhone("+44 7700 900123"), "+447700900123");
  assert.equal(normalizePhone(""), "");
});
