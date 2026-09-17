import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

import {
  isAuthenticatedRateLimitIdentity,
  shouldSkipAuthRateLimit,
} from "../src/auth-rate-limit-policy.js";

const ADMIN_PUBLIC_DIR = new URL("../public/admin/", import.meta.url);

test("authenticated session profile reads do not consume the login rate limit", () => {
  assert.equal(shouldSkipAuthRateLimit({ method: "GET", path: "/me" }, "uid:member-1"), true);
  assert.equal(shouldSkipAuthRateLimit({ method: "HEAD", path: "/church/me/" }, "church:church-1"), true);
  assert.equal(shouldSkipAuthRateLimit({ method: "GET", url: "/me?fresh=1" }, "super:owner@example.com"), true);

  assert.equal(shouldSkipAuthRateLimit({ method: "GET", path: "/me" }, "ip:127.0.0.1"), false);
  assert.equal(shouldSkipAuthRateLimit({ method: "POST", path: "/church/me" }, "uid:member-1"), false);
  assert.equal(shouldSkipAuthRateLimit({ method: "GET", path: "/verify-email" }, "uid:member-1"), false);
});

test("only verified token identities are treated as authenticated", () => {
  assert.equal(isAuthenticatedRateLimitIdentity("uid:member-1"), true);
  assert.equal(isAuthenticatedRateLimitIdentity("church:church-1"), true);
  assert.equal(isAuthenticatedRateLimitIdentity("super:owner@example.com"), true);
  assert.equal(isAuthenticatedRateLimitIdentity("ip:127.0.0.1"), false);
  assert.equal(isAuthenticatedRateLimitIdentity(""), false);
});

test("classic and beta admin register the same stable service-worker URL", async () => {
  const [classic, beta] = await Promise.all([
    readFile(new URL("index.html", ADMIN_PUBLIC_DIR), "utf8"),
    Promise.all([readFile(new URL("beta.html", ADMIN_PUBLIC_DIR), "utf8"), readFile(new URL("beta-app.js", ADMIN_PUBLIC_DIR), "utf8")]).then((parts) => parts.join("\n")),
  ]);

  for (const [name, html] of [
    ["classic", classic],
    ["beta", beta],
  ]) {
    const registrations = [...html.matchAll(/serviceWorker\.register\((['"])(.*?)\1/g)].map((match) => match[2]);
    assert.deepEqual(registrations, ["/admin/sw.js"], `${name} admin service-worker registration drifted`);
    assert.equal(html.includes("/admin/sw.js?v="), false, `${name} admin must not version the registration URL`);
  }
});
