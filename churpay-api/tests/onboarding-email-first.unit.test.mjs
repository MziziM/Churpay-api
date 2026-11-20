// founder 2026-11-20: "why do we allow churches to send their application while the email is not verified". The
// sign-up form now confirms the admin email with a code before the application can be sent.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import {
  EMAIL_CODE_TRIES,
  confirmEmailCheck,
  hasEmailProof,
  makeEmailCode,
  sendAllowance,
  startEmailCheck,
} from "../src/onboarding-email-check.js";

const read = (p) => fs.readFileSync(new URL(`../${p}`, import.meta.url), "utf8");

// one row, kept in memory: enough of the table for the three functions
function fakeDb() {
  let row = null;
  return {
    get row() { return row; },
    async oneOrNone() { return row; },
    async none(sql, params) {
      if (/^insert into onboarding_email_checks/i.test(sql.trim())) {
        const [email, codeHash, expiresAt, sends, windowStartedAt, lastSentAt] = params;
        row = { email, code_hash: codeHash, code_expires_at: expiresAt, attempts: 0, sends, window_started_at: windowStartedAt, last_sent_at: lastSentAt, proof_hash: null, proof_expires_at: null };
      } else if (/set attempts = attempts \+ 1/.test(sql)) {
        row.attempts += 1;
      } else if (/set code_hash = null/.test(sql)) {
        row = { ...row, code_hash: null, code_expires_at: null, attempts: 0, proof_hash: params[1], proof_expires_at: params[2] };
      }
    },
  };
}

test("a code is six digits, zero-padded", () => {
  assert.equal(makeEmailCode(() => 42), "000042");
  assert.match(makeEmailCode(), /^\d{6}$/);
});

test("codes are 30 seconds apart and six an hour", () => {
  const now = Date.now();
  assert.equal(sendAllowance(null, now).ok, true);
  assert.equal(sendAllowance({ last_sent_at: new Date(now - 5000), window_started_at: new Date(now - 5000), sends: 1 }, now).reason, "gap");
  assert.equal(sendAllowance({ last_sent_at: new Date(now - 60000), window_started_at: new Date(now - 120000), sends: 6 }, now).reason, "hour");
  assert.equal(sendAllowance({ last_sent_at: new Date(now - 2 * 3600000), window_started_at: new Date(now - 2 * 3600000), sends: 6 }, now).sends, 1, "a new hour starts again");
});

test("the right code gives a proof that belongs to that email only", async () => {
  const db = fakeDb();
  const sent = await startEmailCheck(db, " Office@Church.Test ", { pick: () => 482913 });
  assert.equal(sent.email, "office@church.test");
  assert.equal(db.row.code_hash === "482913", false, "only a hash is kept");
  await assert.rejects(() => confirmEmailCheck(db, "office@church.test", "111111"), /not right/);
  const done = await confirmEmailCheck(db, "office@church.test", "482 913");
  assert.match(done.proof, /^[a-f0-9]{48}$/);
  assert.equal(await hasEmailProof(db, "OFFICE@church.test", done.proof), true);
  assert.equal(await hasEmailProof(db, "office@church.test", "0".repeat(48)), false);
  assert.equal(await hasEmailProof(db, "office@church.test", ""), false);
  assert.equal(await hasEmailProof(db, "office@church.test", done.proof, { now: Date.now() + 25 * 3600000 }), false, "a proof lasts a day");
});

test("five wrong tries end a code, and an old code is refused", async () => {
  const db = fakeDb();
  await startEmailCheck(db, "a@b.test", { pick: () => 123456 });
  for (let i = 0; i < EMAIL_CODE_TRIES; i += 1) await assert.rejects(() => confirmEmailCheck(db, "a@b.test", "000000"));
  await assert.rejects(() => confirmEmailCheck(db, "a@b.test", "123456"), /Too many wrong codes/);
  const db2 = fakeDb();
  await startEmailCheck(db2, "a@b.test", { pick: () => 123456 });
  await assert.rejects(() => confirmEmailCheck(db2, "a@b.test", "123456", { now: Date.now() + 16 * 60000 }), /expired/);
});

test("an application is refused without a confirmed email, except when the owner adds the church", () => {
  const src = read("src/routes.public.js");
  assert.match(src, /const emailConfirmed = await hasEmailProof\(db, adminEmail, req\.body\?\.emailProof\);/);
  assert.match(src, /if \(!emailConfirmed && pageKnowsCodeStep && !superEmailFromRequest\(req\)\) \{\s+return res\.status\(400\)/);
  assert.match(src, /const pageKnowsCodeStep = typeof req\.body\?\.emailProof !== "undefined";/, "a page opened before the change still works");
  assert.match(src, /code: "EMAIL_NOT_CONFIRMED"/);
  assert.match(src, /if \(emailConfirmed\) \{[\s\S]{0,400}set admin_email_verified = true/, "it arrives verified");
  assert.match(src, /verificationRequired: !emailConfirmed/);
});

test("the form asks for the code at the You step, and the owner portal copy does not", () => {
  const form = read("../churpay-site/src/components/Onboarding.astro");
  assert.match(form, /const EMAIL_FIRST = true;/);
  assert.match(form, /if \(step === 2\) \{ b\.disabled = true; const ok = await confirmEmailStep\(\)/);
  assert.match(form, /data-email-change>Use a different email</);
  assert.match(form, /emailProof: emailConfirmed\(\) \? emailProof\.proof : ''/);
  assert.match(read("public/super/add-church.html"), /const EMAIL_FIRST = false;/);
  // the portal reads the live website page at run time (portal-signup-mirror.js), so the switch must be turned there too
  assert.match(read("src/portal-signup-mirror.js"), /script = script\.replace\("const EMAIL_FIRST = true;", "const EMAIL_FIRST = false;"\);/);
});
