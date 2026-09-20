import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";

process.env.DATABASE_URL = process.env.DATABASE_URL || "postgres://localhost:5432/churpay_test_unused";
const { verifyResendWebhookSignature } = await import("../src/email-bounces.js");

const secretBytes = crypto.randomBytes(24);
const secret = `whsec_${secretBytes.toString("base64")}`;
const rawBody = JSON.stringify({ type: "email.bounced", data: { to: ["info@example.org.za"], subject: "R 481,87 paid into your account ending 1234" } });

function sign(id, timestamp, body = rawBody, key = secretBytes) {
  return `v1,${crypto.createHmac("sha256", key).update(`${id}.${timestamp}.${body}`).digest("base64")}`;
}

test("a correctly signed Resend webhook is accepted", () => {
  const timestamp = String(Math.floor(Date.now() / 1000));
  const verdict = verifyResendWebhookSignature({ secret, id: "msg_1", timestamp, signature: sign("msg_1", timestamp), rawBody });
  assert.deepEqual(verdict, { ok: true });
});

test("one good signature among rotated ones is enough", () => {
  const timestamp = String(Math.floor(Date.now() / 1000));
  const signature = `v1,${Buffer.from("old").toString("base64")} ${sign("msg_2", timestamp)}`;
  assert.equal(verifyResendWebhookSignature({ secret, id: "msg_2", timestamp, signature, rawBody }).ok, true);
});

test("a changed body, a wrong key, a stale timestamp and a missing secret are all refused", () => {
  const timestamp = String(Math.floor(Date.now() / 1000));
  const good = sign("msg_3", timestamp);
  assert.equal(verifyResendWebhookSignature({ secret, id: "msg_3", timestamp, signature: good, rawBody: `${rawBody} ` }).reason, "signature_mismatch");
  assert.equal(
    verifyResendWebhookSignature({ secret, id: "msg_3", timestamp, signature: sign("msg_3", timestamp, rawBody, crypto.randomBytes(24)), rawBody }).reason,
    "signature_mismatch"
  );
  const old = String(Math.floor(Date.now() / 1000) - 3600);
  assert.equal(verifyResendWebhookSignature({ secret, id: "msg_3", timestamp: old, signature: sign("msg_3", old), rawBody }).reason, "timestamp_out_of_range");
  assert.equal(verifyResendWebhookSignature({ secret: "", id: "msg_3", timestamp, signature: good, rawBody }).reason, "secret_missing");
  assert.equal(verifyResendWebhookSignature({ secret, id: "", timestamp, signature: good, rawBody }).reason, "headers_missing");
});
