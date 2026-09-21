import assert from "node:assert/strict";
import test from "node:test";
import { readFile } from "node:fs/promises";
import { authRateLimitSubject } from "../src/auth-rate-limit-policy.js";

test("the sign-in limit follows the account, so a congregation on one address is not locked out together", () => {
  assert.equal(authRateLimitSubject({ body: { identifier: " Thandi@Example.test " } }), "thandi@example.test");
  assert.equal(authRateLimitSubject({ body: { phone: "082 555 0101" } }), "0825550101");
  assert.notEqual(authRateLimitSubject({ body: { email: "a@x.test" } }), authRateLimitSubject({ body: { email: "b@x.test" } }));
});

test("a two-step or reset request is limited by its challenge, and junk bodies by address only", () => {
  assert.equal(authRateLimitSubject({ body: { challengeId: "abc", code: "123456" } }), "abc");
  assert.equal(authRateLimitSubject({ body: { identifier: { $ne: 1 } } }), "");
  assert.equal(authRateLimitSubject({}), "");
});

test("the server applies an address ceiling and a per-account limit to the sign-in routes", async () => {
  const index = await readFile(new URL("../src/index.js", import.meta.url), "utf8");
  assert.match(index, /const authRateLimiter = \[authAddressRateLimiter, authAccountRateLimiter\]/);
  assert.match(index, /RATE_LIMIT_IP_MAX", 6000/);
  assert.match(index, /AUTH_RATE_LIMIT_IP_MAX", 1500/);
});
