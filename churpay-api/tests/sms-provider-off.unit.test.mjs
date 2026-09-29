import test from "node:test";
import assert from "node:assert/strict";

// the router pulls in the database module; nothing here connects, it only needs an address
process.env.DATABASE_URL ||= "postgres://localhost/unused";

// SMSPortal was removed 2026-09-29. A server still set to smsportal must send no SMS, never fall back to Twilio.
test("smsportal, none and unknown settings mean SMS is off", async () => {
  const { smsProviderName, smsEnabled, sendProviderSms } = await import("../src/messaging-router.js");
  const before = process.env.SMS_PROVIDER;
  try {
    for (const v of ["smsportal", "none", "off", "SMSPortal"]) {
      process.env.SMS_PROVIDER = v;
      assert.equal(smsProviderName(), "none", v);
      assert.equal(smsEnabled(), false, v);
    }
    const r = await sendProviderSms({ to: "0821234567", templateKey: "visitor_welcome", vars: {} });
    assert.equal(r.ok, false);
    assert.equal(r.skipped, true);
    process.env.SMS_PROVIDER = "bulksms";
    assert.equal(smsProviderName(), "bulksms");
    process.env.SMS_PROVIDER = "twilio";
    assert.equal(smsProviderName(), "twilio");
  } finally {
    if (before === undefined) delete process.env.SMS_PROVIDER; else process.env.SMS_PROVIDER = before;
  }
});
