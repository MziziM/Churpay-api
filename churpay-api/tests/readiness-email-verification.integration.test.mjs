import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";

if (process.env.TEST_READINESS_DB !== "1") {
  test("email verification regression requires disposable localhost database", { skip: true }, () => {});
} else {
  const url = new URL(process.env.DATABASE_URL);
  assert.ok(["127.0.0.1", "localhost"].includes(url.hostname) && url.pathname.endsWith("_test"));
  const { db } = await import("../src/db.js");
  const { createVerificationChallenge } = await import("../src/email-verification.js");
  const express = (await import("express")).default;
  const auth = (await import("../src/routes.auth.js")).default;
  const app = express();
  app.use(express.json());
  app.use("/auth", auth);
  let server, base, member;
  test.before(async () => {
    server = await new Promise((resolve) => {
      const s = app.listen(0, "127.0.0.1", () => resolve(s));
    });
    base = "http://127.0.0.1:" + server.address().port;
    member = await db.one(
      "insert into members(full_name,email,password_hash,role,email_verified) values('Verification fixture',$1,'test-hash','member',true) returning id,email",
      [crypto.randomUUID() + "@example.invalid"]
    );
  });
  test.after(async () => {
    if (server) await new Promise((resolve) => server.close(resolve));
    if (member) await db.none("delete from members where id=$1", [member.id]);
    await db.close();
  });
  async function verify(method, code) {
    const payload = { email: member.email, code };
    const response = await fetch(
      base + "/auth/verify-email" + (method === "GET" ? "?" + new URLSearchParams(payload) : ""),
      {
        method,
        headers: { Accept: "application/json", "Content-Type": "application/json" },
        body: method === "POST" ? JSON.stringify(payload) : undefined,
      }
    );
    return { status: response.status, data: await response.json() };
  }
  test("already verified accounts never receive a session or profile from an arbitrary code", async () => {
    for (const method of ["GET", "POST"]) {
      const result = await verify(method, "invalid-code");
      assert.equal(result.status, 200);
      assert.equal(result.data.signInRequired, true);
      assert.equal(result.data.token, undefined);
      assert.equal(result.data.profile, undefined);
      assert.equal(result.data.member, undefined);
    }
  });
  test("verification checks expiry and consumes a valid challenge once across concurrent routes", async () => {
    const challenge = createVerificationChallenge();
    await db.none(
      "update members set email_verified=false,email_verification_code_hash=$2,email_verification_token_hash=$3,email_verification_expires_at=now()-interval '1 minute' where id=$1",
      [member.id, challenge.codeHash, challenge.tokenHash]
    );
    assert.equal((await verify("POST", challenge.code)).status, 400);
    await db.none("update members set email_verification_expires_at=$2 where id=$1", [member.id, challenge.expiresAt]);
    assert.equal((await verify("GET", "not-the-code")).status, 400);
    const results = await Promise.all([verify("POST", challenge.code), verify("GET", challenge.code)]);
    assert.equal(results.filter((result) => !!result.data.token).length, 1);
    assert.ok(results.every((result) => [200, 409].includes(result.status)));
    const replay = await verify("POST", challenge.code);
    assert.equal(replay.data.signInRequired, true);
    assert.equal(replay.data.token, undefined);
    const row = await db.one(
      "select email_verified,email_verification_code_hash,email_verification_token_hash from members where id=$1",
      [member.id]
    );
    assert.equal(row.email_verified, true);
    assert.equal(row.email_verification_code_hash, null);
    assert.equal(row.email_verification_token_hash, null);
  });
}
