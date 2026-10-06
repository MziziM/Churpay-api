import test from "node:test";
import assert from "node:assert/strict";
import { isReservedTestAddress, sendEmail } from "../src/email-delivery.js";

test("reserved test domains are recognised, real ones are not", () => {
  for (const email of ["a@example.com", "x@mail.example.org", "b@example.net", "sarah@example.test", "c@foo.invalid", "d@localhost"]) {
    assert.equal(isReservedTestAddress(email), true, email);
  }
  for (const email of ["b@churpay.com", "c@gmail.com", "d@examples.com", "e@example.co.za"]) {
    assert.equal(isReservedTestAddress(email), false, email);
  }
});

test("an email to a test domain is logged, never sent to the provider", async () => {
  const before = process.env.RESEND_API_KEY;
  process.env.RESEND_API_KEY = "re_should_not_be_used";
  const realFetch = globalThis.fetch;
  let called = false;
  globalThis.fetch = async () => { called = true; throw new Error("provider called"); };
  try {
    const out = await sendEmail({ to: "pastor@example.com", subject: "Hello", html: "<p>Hi</p>", text: "Hi" });
    assert.equal(out.provider, "log");
    assert.equal(called, false);
  } finally {
    globalThis.fetch = realFetch;
    if (before === undefined) delete process.env.RESEND_API_KEY; else process.env.RESEND_API_KEY = before;
  }
});
